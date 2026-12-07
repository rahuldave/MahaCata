"""Catalog-addressed ``model://``, ``agent://`` and ``prompt://`` resolution.

``ModelResolver`` pins and loads registered manifests through ``provcat`` so runs
record immutable commits, enforce ``allowed_envs`` and never store raw API keys
inside catalog YAML files. Offline pricing from ``model.yaml`` overrides the
bundled price table without network calls.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

from provcat import Catalog, NotFound, ProvcatError, parse
from provevi.events import sha256_bytes
from provevi.telemetry import load_yaml

from .errors import RunSettingError

__all__ = [
    "AgentManifest",
    "ModelEndpoint",
    "ModelManifest",
    "ModelResolver",
]

_VALID_PROVIDERS = frozenset({"anthropic", "openai", "azure-foundry", "aws-bedrock", "gcp-vertex", "local"})
_VALID_ENDPOINT_KINDS = frozenset({"direct", "azure_foundry", "bedrock", "vertex", "openai_compatible"})
_VALID_CRED_PREFIXES = ("env:", "vault:", "role:")


def _check_credential_ref(ref: Any, where: str) -> str | None:
    """Reject raw secrets in credential_ref; allow only env:, vault:, role:, or None."""
    if ref is None:
        return None
    if not isinstance(ref, str) or not ref.strip():
        raise RunSettingError(f"{where}: credential_ref must be null or a reference string")
    text = ref.strip()
    if not text.startswith(_VALID_CRED_PREFIXES) or len(text.split(":", 1)[1].strip()) == 0:
        raise RunSettingError(
            f"{where}: credential_ref {text!r} must use env:<VAR>, vault:<KEY> or role:<ARN> (never a raw secret)"
        )
    return text


def _check_strict_pin(catalog: Catalog, uri: str, pinned: str, mode: str, where: str) -> None:
    """In strict mode, reject unversioned file stores and unpinned URIs."""
    if mode != "strict":
        return
    resolved = catalog.resolve(uri).physical
    store = catalog.stores.get(resolved.scheme)
    if store is not None and getattr(store, "driver", None) == "file":
        raise RunSettingError(f"{where}: strict mode refuses unversioned file store for {uri!r}")
    if parse(pinned).selector is None:
        raise RunSettingError(f"{where}: strict mode requires a pinned commit or version for {uri!r}")


def _read_manifest_bytes(catalog: Catalog, pinned_uri: str, filename: str) -> bytes:
    """Read filename inside a pinned folder URI or read the URI directly if it is a file."""
    fs = catalog.fs(register=False)
    u = parse(pinned_uri)
    if fs.isdir(pinned_uri):
        target = u.child(filename)
        try:
            with fs.open(str(target), "rb") as f:
                return f.read()
        except (FileNotFoundError, NotFound) as e:
            raise RunSettingError(f"{pinned_uri}: missing {filename}") from e
    try:
        with fs.open(pinned_uri, "rb") as f:
            return f.read()
    except (FileNotFoundError, NotFound) as e:
        raise RunSettingError(f"{pinned_uri}: cannot read manifest: {e}") from e


@dataclass(frozen=True)
class ModelEndpoint:
    """Serving endpoint descriptor for a registered ``model://`` manifest."""

    kind: str = "direct"  # direct | azure_foundry | bedrock | vertex | openai_compatible
    base_url: str | None = None  # Optional endpoint URL for OpenAI-compatible or Foundry endpoints
    region: str | None = None  # Optional cloud region (Bedrock / Vertex)
    deployment_name: str | None = None  # Optional deployment name (Azure AI Foundry)
    api_version: str | None = None  # Optional API version string
    credential_ref: str | None = None  # env:<VAR>, vault:<KEY> or role:<ARN>; never a raw secret

    @classmethod
    def from_dict(
        cls,
        doc: Any,  # Parsed endpoint mapping from a model.yaml manifest
        where: str,  # Source location label used in error messages
    ) -> ModelEndpoint:  # Validated ModelEndpoint instance
        """Validate and build a ModelEndpoint from a YAML mapping."""
        if doc is None:
            return cls()
        if not isinstance(doc, dict):
            raise RunSettingError(f"{where}: endpoint must be a mapping")
        kind = str(doc.get("kind") or "direct")
        if kind not in _VALID_ENDPOINT_KINDS:
            raise RunSettingError(f"{where}: endpoint.kind must be one of {sorted(_VALID_ENDPOINT_KINDS)}")
        cred = _check_credential_ref(doc.get("credential_ref"), f"{where}.endpoint")
        return cls(
            kind=kind,
            base_url=doc.get("base_url") if isinstance(doc.get("base_url"), str) else None,
            region=doc.get("region") if isinstance(doc.get("region"), str) else None,
            deployment_name=doc.get("deployment_name") if isinstance(doc.get("deployment_name"), str) else None,
            api_version=doc.get("api_version") if isinstance(doc.get("api_version"), str) else None,
            credential_ref=cred,
        )


@dataclass(frozen=True)
class ModelManifest:
    """Validated ``model://`` manifest resolved through ``provcat``."""

    uri: str  # Canonical logical model:// URI
    provider: str  # anthropic | openai | azure-foundry | aws-bedrock | gcp-vertex | local
    pinned_model_id: str  # Exact serving snapshot identifier, e.g. claude-haiku-4-5-20251001
    backend: str = "litellm"  # Preferred provrun backend name
    endpoint: ModelEndpoint = field(default_factory=ModelEndpoint)  # Serving endpoint metadata
    limits: dict[str, Any] = field(default_factory=dict)  # max_context_tokens, max_output_tokens
    pricing_usd_per_1m: dict[str, float] = field(default_factory=dict)  # Offline USD per 1M tokens
    allowed_envs: tuple[str, ...] = ()  # Permitted deployment environments; empty permits all
    data_classification_max: str | None = None  # Optional maximum data classification level
    pinned_uri: str = ""  # Resolved pinned catalog URI (?at=commit:... or ?at=version:...)
    sha256: str = ""  # SHA-256 of the raw model.yaml bytes

    def backend_model_id(
        self,
        backend_name: str,  # Target backend ("litellm" or "pydantic-ai")
    ) -> str:  # Model identifier formatted for backend_name
        """Format this manifest's provider and pinned_model_id for a provrun backend."""
        if backend_name == "pydantic-ai":
            if ":" in self.pinned_model_id:
                return self.pinned_model_id
            return f"{self.provider}:{self.pinned_model_id}"
        if "/" in self.pinned_model_id or self.provider == "local":
            return self.pinned_model_id
        return f"{self.provider}/{self.pinned_model_id}"

    def custom_price_table(
        self,
        backend_name: str,  # Target backend name whose model string will be priced
    ) -> dict[str, dict[str, float]] | None:  # Price table for estimate_call_cost, or None
        """Build an offline custom_prices mapping for ``provrun.cost.estimate_call_cost``."""
        if "input" not in self.pricing_usd_per_1m or "output" not in self.pricing_usd_per_1m:
            return None
        entry = dict(self.pricing_usd_per_1m)
        return {
            self.pinned_model_id: entry,
            self.backend_model_id(backend_name): entry,
            self.uri: entry,
        }


@dataclass(frozen=True)
class AgentManifest:
    """Validated ``agent://`` manifest pinning model, prompt, skills, tools and limits."""

    uri: str  # Canonical logical agent:// URI
    model: str  # Registered model:// URI (or bare model string in lenient dev mode)
    system_prompt: str | None = None  # Optional prompt:// URI or literal system prompt
    skills: tuple[str, ...] = ()  # Pinned skill:// folder URIs
    tools: tuple[str, ...] = ()  # Allowed tool names
    output_schema: dict[str, Any] | None = None  # Optional JSON Schema mapping
    limits: dict[str, Any] = field(default_factory=dict)  # Execution limits
    pinned_uri: str = ""  # Resolved pinned catalog URI
    sha256: str = ""  # SHA-256 of the raw agent.yaml bytes


class ModelResolver:
    """Resolve and pin ``model://``, ``agent://`` and ``prompt://`` objects through ``provcat``."""

    def resolve_model(
        self,
        catalog: Catalog,  # Open catalog used to pin and read model:// manifests
        model_ref: str,  # Logical model:// URI or bare model string
        *,
        env: str,  # Active run environment checked against allowed_envs
        mode: str = "lenient",  # "strict" enforces pinned model:// and rejects unversioned file stores
    ) -> ModelManifest | None:  # Resolved ModelManifest, or None when bare model string is allowed
        """Pin and validate a ``model://`` manifest, or permit a bare model string in lenient mode."""
        if not isinstance(model_ref, str) or not model_ref.strip():
            raise RunSettingError("model must be a non-empty string")
        if not model_ref.startswith("model://"):
            has_model_scheme = "model" in getattr(catalog.resolver, "specs", {})
            if mode == "strict" and has_model_scheme:
                raise RunSettingError(
                    f"strict mode requires a registered pinned model:// URI when the model scheme is configured; "
                    f"got {model_ref!r}"
                )
            return None
        try:
            pinned = catalog.fs(register=False).pin(model_ref)
        except (ProvcatError, FileNotFoundError) as e:
            raise RunSettingError(f"cannot pin model {model_ref!r}: {e}") from e
        _check_strict_pin(catalog, model_ref, pinned, mode, f"model {model_ref!r}")
        raw = _read_manifest_bytes(catalog, pinned, "model.yaml")
        try:
            doc = load_yaml(raw.decode("utf-8"))
        except Exception as e:
            raise RunSettingError(f"model {model_ref!r}: invalid model.yaml: {e}") from e
        if not isinstance(doc, dict):
            raise RunSettingError(f"model {model_ref!r}: model.yaml must be a mapping")
        provider = str(doc.get("provider") or "").strip()
        if provider not in _VALID_PROVIDERS:
            raise RunSettingError(f"model {model_ref!r}: provider must be one of {sorted(_VALID_PROVIDERS)}")
        pinned_model_id = str(doc.get("pinned_model_id") or "").strip()
        if not pinned_model_id:
            raise RunSettingError(f"model {model_ref!r}: pinned_model_id must be a non-empty string")
        backend = str(doc.get("backend") or "litellm").strip()
        endpoint = ModelEndpoint.from_dict(doc.get("endpoint"), f"model {model_ref!r}")
        limits_raw = doc.get("limits") or {}
        if not isinstance(limits_raw, dict):
            raise RunSettingError(f"model {model_ref!r}: limits must be a mapping")
        pricing_raw = doc.get("pricing_usd_per_1m") or {}
        if not isinstance(pricing_raw, dict):
            raise RunSettingError(f"model {model_ref!r}: pricing_usd_per_1m must be a mapping")
        pricing: dict[str, float] = {}
        for k, v in pricing_raw.items():
            if not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v) or v < 0:
                raise RunSettingError(f"model {model_ref!r}: pricing_usd_per_1m.{k} must be a non-negative number")
            pricing[str(k)] = float(v)
        policy_raw = doc.get("policy") or {}
        if not isinstance(policy_raw, dict):
            raise RunSettingError(f"model {model_ref!r}: policy must be a mapping")
        allowed_raw = policy_raw.get("allowed_envs") or []
        if not isinstance(allowed_raw, list) or not all(isinstance(x, str) and x for x in allowed_raw):
            raise RunSettingError(f"model {model_ref!r}: policy.allowed_envs must be a list of env names")
        allowed_envs = tuple(allowed_raw)
        if allowed_envs and env not in allowed_envs:
            raise RunSettingError(
                f"model {model_ref!r} is not allowed in env {env!r}; allowed_envs={list(allowed_envs)}"
            )
        classification = policy_raw.get("data_classification_max")
        return ModelManifest(
            uri=str(doc.get("uri") or model_ref.split("?", 1)[0]),
            provider=provider,
            pinned_model_id=pinned_model_id,
            backend=backend,
            endpoint=endpoint,
            limits=dict(limits_raw),
            pricing_usd_per_1m=pricing,
            allowed_envs=allowed_envs,
            data_classification_max=str(classification) if isinstance(classification, str) else None,
            pinned_uri=pinned,
            sha256=sha256_bytes(raw),
        )

    def resolve_agent(
        self,
        catalog: Catalog,  # Open catalog used to pin and read agent:// manifests
        agent_ref: str,  # Logical agent:// URI
        *,
        env: str,  # Active run environment
        mode: str = "lenient",  # "strict" enforces pinned manifests and rejects unversioned file stores
    ) -> AgentManifest:  # Validated AgentManifest
        """Pin and load an ``agent://`` manifest from the catalog."""
        if not isinstance(agent_ref, str) or not agent_ref.startswith("agent://"):
            raise RunSettingError(f"agent manifest URI must start with agent://; got {agent_ref!r}")
        try:
            pinned = catalog.fs(register=False).pin(agent_ref)
        except (ProvcatError, FileNotFoundError) as e:
            raise RunSettingError(f"cannot pin agent {agent_ref!r}: {e}") from e
        _check_strict_pin(catalog, agent_ref, pinned, mode, f"agent {agent_ref!r}")
        raw = _read_manifest_bytes(catalog, pinned, "agent.yaml")
        try:
            doc = load_yaml(raw.decode("utf-8"))
        except Exception as e:
            raise RunSettingError(f"agent {agent_ref!r}: invalid agent.yaml: {e}") from e
        if not isinstance(doc, dict):
            raise RunSettingError(f"agent {agent_ref!r}: agent.yaml must be a mapping")
        model = doc.get("model")
        if not isinstance(model, str) or not model.strip():
            raise RunSettingError(f"agent {agent_ref!r}: model must be a non-empty string")
        # Validate model ref (and allowed_envs) eagerly when it is a model:// URI.
        self.resolve_model(catalog, model, env=env, mode=mode)
        skills_raw = doc.get("skills") or []
        if not isinstance(skills_raw, list) or not all(isinstance(s, str) for s in skills_raw):
            raise RunSettingError(f"agent {agent_ref!r}: skills must be a list of URI strings")
        tools_raw = doc.get("tools") or []
        if not isinstance(tools_raw, list) or not all(isinstance(t, str) for t in tools_raw):
            raise RunSettingError(f"agent {agent_ref!r}: tools must be a list of tool names")
        output_schema = doc.get("output_schema")
        if output_schema is not None and not isinstance(output_schema, dict):
            raise RunSettingError(f"agent {agent_ref!r}: output_schema must be a mapping")
        limits_raw = doc.get("limits") or {}
        if not isinstance(limits_raw, dict):
            raise RunSettingError(f"agent {agent_ref!r}: limits must be a mapping")
        sys_prompt = doc.get("system_prompt")
        if sys_prompt is not None and not isinstance(sys_prompt, str):
            raise RunSettingError(f"agent {agent_ref!r}: system_prompt must be a string")
        return AgentManifest(
            uri=str(doc.get("uri") or agent_ref.split("?", 1)[0]),
            model=model,
            system_prompt=sys_prompt,
            skills=tuple(skills_raw),
            tools=tuple(tools_raw),
            output_schema=output_schema,
            limits=dict(limits_raw),
            pinned_uri=pinned,
            sha256=sha256_bytes(raw),
        )

    def resolve_prompt(
        self,
        catalog: Catalog,  # Open catalog used to pin and read prompt:// files
        prompt_ref: str,  # Logical prompt:// URI
        *,
        mode: str = "lenient",  # "strict" enforces pinned prompts and rejects unversioned file stores
    ) -> tuple[str, str]:  # (UTF-8 prompt text, resolved pinned URI)
        """Pin and read a UTF-8 prompt file from ``prompt://`` through ``catalog.fs()``."""
        if not isinstance(prompt_ref, str) or not prompt_ref.startswith("prompt://"):
            raise RunSettingError(f"prompt URI must start with prompt://; got {prompt_ref!r}")
        try:
            pinned = catalog.fs(register=False).pin(prompt_ref)
        except (ProvcatError, FileNotFoundError) as e:
            raise RunSettingError(f"cannot pin prompt {prompt_ref!r}: {e}") from e
        _check_strict_pin(catalog, prompt_ref, pinned, mode, f"prompt {prompt_ref!r}")
        fs = catalog.fs(register=False)
        try:
            with fs.open(pinned, "rb") as f:
                text = f.read().decode("utf-8")
        except (FileNotFoundError, NotFound, UnicodeDecodeError, ProvcatError) as e:
            raise RunSettingError(f"cannot read prompt {prompt_ref!r}: {e}") from e
        return text, pinned
