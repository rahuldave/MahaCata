"""Catalog-addressed ``model://``, ``agent://`` and ``prompt://`` resolution.

``ModelResolver`` pins and loads registered manifests through ``provcat`` so runs
record immutable commits, enforce ``allowed_envs`` and never store raw API keys
inside catalog YAML files. Offline pricing from ``model.yaml`` overrides the
bundled price table without network calls.
"""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlparse

import yaml
from provcat import Catalog, NotFound, ProvcatError, UriError, parse
from provcat import is_valid_credential_ref
from provevi.events import sha256_bytes
from provevi.telemetry import load_yaml

from .backends import Backend, get_backend_class, list_backends
from .errors import RunSettingError

__all__ = [
    "AgentManifest",
    "ModelEndpoint",
    "ModelManifest",
    "ModelResolver",
    "collect_model_credential_refs",
    "list_agents",
    "list_models",
    "parse_agent_manifest",
    "parse_model_manifest",
    "read_agent",
    "read_model",
    "write_agent",
    "write_model",
]

_PLACEHOLDER_RE = re.compile(r"^\{[a-z_][a-z0-9_]*\}$")
_MAX_MANIFEST_SCAN = 500
_MAX_SCHEME_VISITS = 2000

_VALID_PROVIDERS = frozenset(
    {"anthropic", "openai", "google", "openrouter", "azure-foundry", "aws-bedrock", "gcp-vertex", "local"}
)
_VALID_ENDPOINT_KINDS = frozenset({"direct", "azure_foundry", "bedrock", "vertex", "openai_compatible"})


def _check_base_url(raw: Any, where: str) -> str | None:
    """Validate optional endpoint base_url as http(s) without embedded credentials."""
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise RunSettingError(f"{where}: base_url must be null or a non-empty http(s) URL")
    url = raw.strip()
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise RunSettingError(f"{where}: base_url {url!r} must use http:// or https:// with a host")
    if parsed.username is not None or parsed.password is not None:
        raise RunSettingError(f"{where}: base_url must not contain embedded credentials")
    return url


def _check_opt_str(raw: Any, field_name: str, where: str) -> str | None:
    """Validate an optional string field on a manifest."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise RunSettingError(f"{where}: {field_name} must be null or a string")
    stripped = raw.strip()
    return stripped or None


def _check_credential_ref(ref: Any, where: str) -> str | None:
    """Reject raw secrets in credential_ref; allow only supported reference schemes or None."""
    if ref is None:
        return None
    if not isinstance(ref, str) or not ref.strip():
        raise RunSettingError(f"{where}: credential_ref must be null or a reference string")
    text = ref.strip()
    if not is_valid_credential_ref(text):
        raise RunSettingError(
            f"{where}: credential_ref must use env:, local-vault:, azure-kv:, vault:, role: "
            "or auth-file: (never a raw secret)"
        )
    return text


def _check_strict_pin(catalog: Catalog, uri: str, pinned: str, mode: str, where: str) -> None:
    """In strict mode, reject unversioned file stores and unpinned URIs."""
    if mode != "strict":
        return
    resolved = catalog.resolve(uri).physical
    store = catalog.stores.get(resolved.scheme)
    if store is not None and bool(getattr(store, "is_local_file", getattr(store, "driver", None) == "file")):
        raise RunSettingError(f"{where}: strict mode refuses unversioned file store for {uri!r}")
    if parse(pinned).selector is None:
        raise RunSettingError(f"{where}: strict mode requires a pinned commit or version for {uri!r}")


def _check_manifest_uri_filename(uri: str, filename: str) -> None:
    """Reject alternate .yaml/.yml manifest filenames before pinning or reading."""
    try:
        u = parse(uri)
    except UriError:
        return
    if u.segments and u.segments[-1].lower().endswith((".yaml", ".yml")) and u.segments[-1] != filename:
        raise RunSettingError(f"{uri}: cannot read manifest: file URI must end with {filename!r}")


def _read_manifest_bytes(catalog: Catalog, pinned_uri: str, filename: str) -> bytes:
    """Read filename inside a pinned folder URI or read the URI directly if it is a file."""
    fs = catalog.fs(register=False)
    u = parse(pinned_uri)
    if fs.isdir(pinned_uri):
        target = u.child(filename)
        try:
            with fs.open(str(target), "rb") as f:
                return f.read()
        except (FileNotFoundError, IsADirectoryError, NotFound, ProvcatError) as e:
            raise RunSettingError(f"{pinned_uri}: missing {filename}") from e
    if not u.segments or u.segments[-1] != filename:
        raise RunSettingError(f"{pinned_uri}: cannot read manifest: file URI must end with {filename!r}")
    try:
        with fs.open(pinned_uri, "rb") as f:
            return f.read()
    except (FileNotFoundError, IsADirectoryError, NotFound, ProvcatError) as e:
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
        base_url = _check_base_url(doc.get("base_url"), f"{where}.endpoint")
        region = _check_opt_str(doc.get("region"), "region", f"{where}.endpoint")
        deployment_name = _check_opt_str(doc.get("deployment_name"), "deployment_name", f"{where}.endpoint")
        api_version = _check_opt_str(doc.get("api_version"), "api_version", f"{where}.endpoint")
        return cls(
            kind=kind,
            base_url=base_url,
            region=region,
            deployment_name=deployment_name,
            api_version=api_version,
            credential_ref=cred,
        )


@dataclass(frozen=True)
class ModelManifest:
    """Validated ``model://`` manifest resolved through ``provcat``."""

    uri: str  # Canonical logical model:// URI
    provider: str  # anthropic | openai | google | openrouter | azure-foundry | aws-bedrock | gcp-vertex | local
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
        backend_name: str,  # Target backend ("litellm", "pydantic-ai" or "workflow")
    ) -> str:  # Model identifier formatted for backend_name
        """Format this manifest's provider and pinned_model_id for a provrun backend."""
        backend_cls = get_backend_class(backend_name)
        if backend_cls is not None:
            return backend_cls.format_model_id(self.provider, self.pinned_model_id)
        return Backend.format_model_id(self.provider, self.pinned_model_id)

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

    def to_dict(
        self,
    ) -> dict[str, Any]:  # JSON-safe manifest dictionary
        """Serialize this model manifest to a plain dictionary."""
        return {
            "uri": self.uri,
            "provider": self.provider,
            "pinned_model_id": self.pinned_model_id,
            "backend": self.backend,
            "endpoint": {
                "kind": self.endpoint.kind,
                "base_url": self.endpoint.base_url,
                "region": self.endpoint.region,
                "deployment_name": self.endpoint.deployment_name,
                "api_version": self.endpoint.api_version,
                "credential_ref": self.endpoint.credential_ref,
            },
            "limits": dict(self.limits),
            "pricing_usd_per_1m": dict(self.pricing_usd_per_1m),
            "policy": {
                "allowed_envs": list(self.allowed_envs),
                "data_classification_max": self.data_classification_max,
            },
            "pinned_uri": self.pinned_uri,
            "sha256": self.sha256,
        }


@dataclass(frozen=True)
class AgentManifest:
    """Validated ``agent://`` manifest pinning model, prompt, skills, tools and limits."""

    uri: str  # Canonical logical agent:// URI
    model: str  # Registered model:// URI (or bare model string in lenient dev mode)
    system_prompt: str | None = None  # Optional prompt:// URI or literal system prompt
    skills: tuple[str, ...] = ()  # Pinned skill:// folder URIs
    tools: tuple[str, ...] = ()  # Allowed tool names
    mcp_servers: tuple[str, ...] = ()  # Optional cataloged mcp:// server URIs
    provcat_ro_prefixes: tuple[str, ...] = ()  # Optional read-only provcat-ro URI prefixes
    llm_models: tuple[str, ...] = ()  # Optional cataloged model:// URIs exposed via Host LLM Egress Proxy
    tool_mode: str = "direct"  # Tool execution mode: "direct", "code", or "hybrid"
    code_runtime_image: str | None = None  # Optional image:// URI for Docker-backed Code Mode runs
    code_pkg_uri: str | None = None  # Optional code+pkg:// URI for bwrap/sandbox-exec Code Mode runs
    rlm_default_model: str | None = None  # Optional default model:// URI or pinned model ID for /llm/complete
    direct_mcp_tools: tuple[str, ...] = ()  # Direct MCP tools exposed alongside CodeMode in hybrid mode
    output_schema: dict[str, Any] | None = None  # Optional JSON Schema mapping
    limits: dict[str, Any] = field(default_factory=dict)  # Execution limits
    pinned_uri: str = ""  # Resolved pinned catalog URI
    sha256: str = ""  # SHA-256 of the raw agent.yaml bytes

    def to_dict(
        self,
    ) -> dict[str, Any]:  # JSON-safe manifest dictionary
        """Serialize this agent manifest to a plain dictionary."""
        return {
            "uri": self.uri,
            "model": self.model,
            "system_prompt": self.system_prompt,
            "skills": list(self.skills),
            "tools": list(self.tools),
            "mcp_servers": list(self.mcp_servers),
            "provcat_ro_prefixes": list(self.provcat_ro_prefixes),
            "llm_models": list(self.llm_models),
            "tool_mode": self.tool_mode,
            "code_runtime_image": self.code_runtime_image,
            "code_pkg_uri": self.code_pkg_uri,
            "rlm_default_model": self.rlm_default_model,
            "direct_mcp_tools": list(self.direct_mcp_tools),
            "output_schema": dict(self.output_schema) if self.output_schema is not None else None,
            "limits": dict(self.limits),
            "pinned_uri": self.pinned_uri,
            "sha256": self.sha256,
        }


def parse_model_manifest(
    raw: bytes | str,  # Raw UTF-8 YAML bytes or text of a model.yaml manifest
    *,
    uri: str,  # Canonical logical model:// URI
    pinned_uri: str = "",  # Optional resolved pinned catalog URI
) -> ModelManifest:  # Validated ModelManifest without active-environment filtering
    """Parse and validate ``model.yaml`` bytes into a ``ModelManifest`` without checking an active env."""
    raw_bytes = raw.encode("utf-8") if isinstance(raw, str) else raw
    try:
        doc = load_yaml(raw_bytes.decode("utf-8"))
    except Exception as e:
        raise RunSettingError(f"model {uri!r}: invalid model.yaml: {e}") from e
    if not isinstance(doc, dict):
        raise RunSettingError(f"model {uri!r}: model.yaml must be a mapping")
    provider = str(doc.get("provider") or "").strip()
    if provider not in _VALID_PROVIDERS:
        raise RunSettingError(f"model {uri!r}: provider must be one of {sorted(_VALID_PROVIDERS)}")
    raw_pinned_model = doc.get("pinned_model_id")
    if not isinstance(raw_pinned_model, str) or not raw_pinned_model.strip():
        raise RunSettingError(f"model {uri!r}: pinned_model_id must be a non-empty string")
    pinned_model_id = raw_pinned_model.strip()
    backend = str(doc.get("backend") or "litellm").strip()
    valid_backends = sorted(list_backends())
    if backend not in valid_backends:
        raise RunSettingError(f"model {uri!r}: backend must be one of {valid_backends}")
    endpoint = ModelEndpoint.from_dict(doc.get("endpoint"), f"model {uri!r}")
    limits_raw = doc.get("limits") if doc.get("limits") is not None else {}
    if not isinstance(limits_raw, dict):
        raise RunSettingError(f"model {uri!r}: limits must be a mapping")
    limits: dict[str, int] = {}
    for k, v in limits_raw.items():
        if not isinstance(v, int) or isinstance(v, bool) or v < 0:
            raise RunSettingError(f"model {uri!r}: limits.{k} must be a non-negative integer")
        limits[str(k)] = v
    pricing_raw = doc.get("pricing_usd_per_1m") if doc.get("pricing_usd_per_1m") is not None else {}
    if not isinstance(pricing_raw, dict):
        raise RunSettingError(f"model {uri!r}: pricing_usd_per_1m must be a mapping")
    pricing: dict[str, float] = {}
    for k, v in pricing_raw.items():
        if not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v) or v < 0:
            raise RunSettingError(f"model {uri!r}: pricing_usd_per_1m.{k} must be a non-negative number")
        pricing[str(k)] = float(v)
    policy_raw = doc.get("policy") if doc.get("policy") is not None else {}
    if not isinstance(policy_raw, dict):
        raise RunSettingError(f"model {uri!r}: policy must be a mapping")
    allowed_raw = policy_raw.get("allowed_envs") if policy_raw.get("allowed_envs") is not None else []
    if not isinstance(allowed_raw, list) or not all(isinstance(x, str) and x.strip() for x in allowed_raw):
        raise RunSettingError(f"model {uri!r}: policy.allowed_envs must be a list of env names")
    allowed_envs = tuple(x.strip() for x in allowed_raw)
    classification = _check_opt_str(
        policy_raw.get("data_classification_max"),
        "policy.data_classification_max",
        f"model {uri!r}",
    )
    return ModelManifest(
        uri=str(doc.get("uri") or uri.split("?", 1)[0]),
        provider=provider,
        pinned_model_id=pinned_model_id,
        backend=backend,
        endpoint=endpoint,
        limits=limits,
        pricing_usd_per_1m=pricing,
        allowed_envs=allowed_envs,
        data_classification_max=classification,
        pinned_uri=pinned_uri,
        sha256=sha256_bytes(raw_bytes),
    )


def parse_agent_manifest(
    raw: bytes | str,  # Raw UTF-8 YAML bytes or text of an agent.yaml manifest
    *,
    uri: str,  # Canonical logical agent:// URI
    pinned_uri: str = "",  # Optional resolved pinned catalog URI
) -> AgentManifest:  # Validated AgentManifest without eager dependency resolution
    """Parse and validate ``agent.yaml`` bytes into an ``AgentManifest`` without resolving linked URIs."""
    raw_bytes = raw.encode("utf-8") if isinstance(raw, str) else raw
    try:
        doc = load_yaml(raw_bytes.decode("utf-8"))
    except Exception as e:
        raise RunSettingError(f"agent {uri!r}: invalid agent.yaml: {e}") from e
    if not isinstance(doc, dict):
        raise RunSettingError(f"agent {uri!r}: agent.yaml must be a mapping")
    model = doc.get("model")
    if not isinstance(model, str) or not model.strip():
        raise RunSettingError(f"agent {uri!r}: model must be a non-empty string")
    skills_raw = doc.get("skills") if doc.get("skills") is not None else []
    if not isinstance(skills_raw, list) or not all(isinstance(s, str) and s.strip() for s in skills_raw):
        raise RunSettingError(f"agent {uri!r}: skills must be a list of URI strings")
    tools_raw = doc.get("tools") if doc.get("tools") is not None else []
    if not isinstance(tools_raw, list) or not all(isinstance(t, str) and t.strip() for t in tools_raw):
        raise RunSettingError(f"agent {uri!r}: tools must be a list of tool names")
    mcp_raw = doc.get("mcp_servers") if doc.get("mcp_servers") is not None else []
    if not isinstance(mcp_raw, list) or not all(isinstance(m, str) and m.strip() for m in mcp_raw):
        raise RunSettingError(f"agent {uri!r}: mcp_servers must be a list of mcp:// URIs")
    mcp_servers: list[str] = []
    for raw_mcp in mcp_raw:
        clean_mcp = raw_mcp.strip()
        try:
            parsed_mcp = parse(clean_mcp)
        except UriError as exc:
            raise RunSettingError(f"agent {uri!r}: invalid mcp_servers URI {clean_mcp!r}: {exc}") from exc
        if parsed_mcp.scheme != "mcp":
            raise RunSettingError(f"agent {uri!r}: mcp_servers entry {clean_mcp!r} must use the mcp:// scheme")
        mcp_servers.append(clean_mcp)
    ro_raw = doc.get("provcat_ro_prefixes") if doc.get("provcat_ro_prefixes") is not None else []
    if not isinstance(ro_raw, list) or not all(isinstance(p, str) and p.strip() for p in ro_raw):
        raise RunSettingError(f"agent {uri!r}: provcat_ro_prefixes must be a list of URI prefixes")
    ro_prefixes: list[str] = []
    for raw_pref in ro_raw:
        clean_pref = raw_pref.strip()
        try:
            parsed_pref = parse(clean_pref)
        except UriError as exc:
            raise RunSettingError(f"agent {uri!r}: invalid provcat_ro_prefixes URI {clean_pref!r}: {exc}") from exc
        if parsed_pref.scheme == "file":
            raise RunSettingError(f"agent {uri!r}: provcat_ro_prefixes cannot allow file:// ({clean_pref!r})")
        if parsed_pref.selector is not None:
            raise RunSettingError(
                f"agent {uri!r}: provcat_ro_prefixes entry {clean_pref!r} must not carry a ?at= selector"
            )
        ro_prefixes.append(clean_pref)
    llm_raw = doc.get("llm_models") if doc.get("llm_models") is not None else []
    if not isinstance(llm_raw, list) or not all(isinstance(m, str) and m.strip() for m in llm_raw):
        raise RunSettingError(f"agent {uri!r}: llm_models must be a list of model:// URIs")
    llm_models: list[str] = []
    for raw_llm in llm_raw:
        clean_llm = raw_llm.strip()
        try:
            parsed_llm = parse(clean_llm)
        except UriError as exc:
            raise RunSettingError(f"agent {uri!r}: invalid llm_models URI {clean_llm!r}: {exc}") from exc
        if parsed_llm.scheme != "model":
            raise RunSettingError(f"agent {uri!r}: llm_models entry {clean_llm!r} must use the model:// scheme")
        llm_models.append(clean_llm)
    output_schema = doc.get("output_schema")
    if output_schema is not None and not isinstance(output_schema, dict):
        raise RunSettingError(f"agent {uri!r}: output_schema must be a mapping")
    limits_raw = doc.get("limits") if doc.get("limits") is not None else {}
    if not isinstance(limits_raw, dict):
        raise RunSettingError(f"agent {uri!r}: limits must be a mapping")
    sys_prompt = doc.get("system_prompt")
    if sys_prompt is not None and not isinstance(sys_prompt, str):
        raise RunSettingError(f"agent {uri!r}: system_prompt must be a string")
    raw_tm = doc.get("tool_mode", "direct")
    if not isinstance(raw_tm, str) or raw_tm.strip().lower() not in ("direct", "code", "hybrid"):
        raise RunSettingError(f"agent {uri!r}: tool_mode must be 'direct', 'code', or 'hybrid', got {raw_tm!r}")
    tool_mode = raw_tm.strip().lower()
    raw_cri = doc.get("code_runtime_image")
    code_runtime_image: str | None = None
    if raw_cri is not None:
        if not isinstance(raw_cri, str) or not raw_cri.strip():
            raise RunSettingError(f"agent {uri!r}: code_runtime_image must be an image:// URI string")
        clean_cri = raw_cri.strip()
        try:
            parsed_cri = parse(clean_cri)
        except UriError as exc:
            raise RunSettingError(f"agent {uri!r}: invalid code_runtime_image URI {clean_cri!r}: {exc}") from exc
        if parsed_cri.scheme != "image":
            raise RunSettingError(f"agent {uri!r}: code_runtime_image {clean_cri!r} must use the image:// scheme")
        code_runtime_image = clean_cri
    raw_cpu = doc.get("code_pkg_uri")
    code_pkg_uri: str | None = None
    if raw_cpu is not None:
        if not isinstance(raw_cpu, str) or not raw_cpu.strip():
            raise RunSettingError(f"agent {uri!r}: code_pkg_uri must be a code+pkg:// URI string")
        clean_cpu = raw_cpu.strip()
        try:
            parsed_cpu = parse(clean_cpu)
        except UriError as exc:
            raise RunSettingError(f"agent {uri!r}: invalid code_pkg_uri URI {clean_cpu!r}: {exc}") from exc
        if parsed_cpu.scheme != "code+pkg":
            raise RunSettingError(f"agent {uri!r}: code_pkg_uri {clean_cpu!r} must use the code+pkg:// scheme")
        code_pkg_uri = clean_cpu
    if code_runtime_image is not None and code_pkg_uri is not None:
        raise RunSettingError(f"agent {uri!r}: cannot set both code_runtime_image and code_pkg_uri")
    raw_rdm = doc.get("rlm_default_model")
    rlm_default_model: str | None = None
    if raw_rdm is not None:
        if not isinstance(raw_rdm, str) or not raw_rdm.strip():
            raise RunSettingError(f"agent {uri!r}: rlm_default_model must be a non-empty string")
        clean_rdm = raw_rdm.strip()
        if clean_rdm.startswith("model://"):
            try:
                parse(clean_rdm)
            except UriError as exc:
                raise RunSettingError(f"agent {uri!r}: invalid rlm_default_model URI {clean_rdm!r}: {exc}") from exc
        rlm_default_model = clean_rdm
    raw_dmt = doc.get("direct_mcp_tools") if doc.get("direct_mcp_tools") is not None else []
    if not isinstance(raw_dmt, list) or not all(isinstance(t, str) and t.strip() for t in raw_dmt):
        raise RunSettingError(f"agent {uri!r}: direct_mcp_tools must be a list of '<server>/<tool>' strings")
    direct_mcp_tools: list[str] = []
    for raw_t in raw_dmt:
        clean_t = raw_t.strip()
        srv_p, sep, tool_p = clean_t.rpartition("/")
        if not sep or not srv_p.strip() or not tool_p.strip():
            raise RunSettingError(
                f"agent {uri!r}: direct_mcp_tools entry {raw_t!r} must be '<server>/<tool>' or 'mcp://.../<tool>'"
            )
        if srv_p.startswith("mcp://"):
            try:
                parse(srv_p)
            except UriError as exc:
                raise RunSettingError(f"agent {uri!r}: invalid direct_mcp_tools URI {clean_t!r}: {exc}") from exc
        direct_mcp_tools.append(clean_t)
    return AgentManifest(
        uri=str(doc.get("uri") or uri.split("?", 1)[0]),
        model=model.strip(),
        system_prompt=sys_prompt,
        skills=tuple(s.strip() for s in skills_raw),
        tools=tuple(t.strip() for t in tools_raw),
        mcp_servers=tuple(mcp_servers),
        provcat_ro_prefixes=tuple(ro_prefixes),
        llm_models=tuple(llm_models),
        tool_mode=tool_mode,
        code_runtime_image=code_runtime_image,
        code_pkg_uri=code_pkg_uri,
        rlm_default_model=rlm_default_model,
        direct_mcp_tools=tuple(direct_mcp_tools),
        output_schema=output_schema,
        limits=dict(limits_raw),
        pinned_uri=pinned_uri,
        sha256=sha256_bytes(raw_bytes),
    )


def _split_manifest_folder_and_file(uri: str, scheme: str, filename: str) -> tuple[str, str, str]:
    """Validate an unpinned logical manifest URI and return ``(org, folder_uri, file_uri)``."""
    if not isinstance(uri, str) or not uri.startswith(f"{scheme}://"):
        raise RunSettingError(f"{uri!r} must start with {scheme}://")
    if "?" in uri:
        raise RunSettingError(f"{uri}: write requires an unpinned {scheme}:// URI without ?at= selector")
    try:
        parsed = parse(uri)
    except UriError as exc:
        raise RunSettingError(f"{uri!r} is not a valid {scheme}:// URI: {exc}") from exc
    if not parsed.authority or not parsed.segments:
        raise RunSettingError(f"{uri}: a {scheme}:// URI must include an org and path segments")
    clean_base = str(parsed).rstrip("/")
    last = parsed.segments[-1]
    if last.lower().endswith((".yaml", ".yml")):
        if last != filename:
            raise RunSettingError(f"{uri}: manifest URI must name the folder or {filename}")
        folder = clean_base[: -(len(filename) + 1)]
        parsed_folder = parse(folder)
        if not parsed_folder.authority or not parsed_folder.segments:
            raise RunSettingError(f"{uri}: a {scheme}:// URI must include an org and path segments")
    else:
        folder = clean_base
    return parsed.authority, folder, f"{folder}/{filename}"


def _write_manifest_bytes(catalog: Catalog, folder_uri: str, file_uri: str, raw_bytes: bytes, message: str) -> str:
    """Write manifest bytes and commit the folder when the backing store supports commits."""
    resolved = catalog.resolve(file_uri).physical
    store = catalog.stores.get(resolved.scheme)
    fs = catalog.fs(register=False)
    if (
        store is not None
        and callable(getattr(store, "commit", None))
        and bool(getattr(store, "supports_commits", False))
    ):
        with fs.transaction(commit_folder=folder_uri, message=message) as txn:
            with fs.open(file_uri, "wb") as fh:
                fh.write(raw_bytes)
        return txn.committed_uri or folder_uri
    with fs.open(file_uri, "wb") as fh:
        fh.write(raw_bytes)
    try:
        return fs.pin(folder_uri)
    except Exception:
        return folder_uri


def write_model(
    catalog: Catalog,  # Open provcat Catalog used to store model.yaml
    uri: str,  # Target unpinned model:// folder or model.yaml URI
    doc: Mapping[str, Any],  # Model manifest mapping to validate and persist
    *,
    message: str = "commit model",  # Folder commit message on versioned stores
) -> tuple[str, str]:  # (committed_or_pinned_uri, sha256)
    """Validate, write and commit ``model.yaml`` under a ``model://`` folder URI."""
    if not isinstance(doc, Mapping):
        raise RunSettingError("model manifest must be a mapping")
    _, folder_uri, file_uri = _split_manifest_folder_and_file(uri, "model", "model.yaml")
    payload = dict(doc)
    payload["uri"] = folder_uri
    raw_bytes = yaml.safe_dump(payload, sort_keys=False, allow_unicode=True).encode("utf-8")
    manifest = parse_model_manifest(raw_bytes, uri=folder_uri)
    pinned = _write_manifest_bytes(catalog, folder_uri, file_uri, raw_bytes, message)
    return pinned, manifest.sha256


def write_agent(
    catalog: Catalog,  # Open provcat Catalog used to store agent.yaml
    uri: str,  # Target unpinned agent:// folder or agent.yaml URI
    doc: Mapping[str, Any],  # Agent manifest mapping to validate and persist
    *,
    message: str = "commit agent",  # Folder commit message on versioned stores
) -> tuple[str, str]:  # (committed_or_pinned_uri, sha256)
    """Validate, write and commit ``agent.yaml`` under an ``agent://`` folder URI."""
    if not isinstance(doc, Mapping):
        raise RunSettingError("agent manifest must be a mapping")
    org, folder_uri, file_uri = _split_manifest_folder_and_file(uri, "agent", "agent.yaml")
    if org.lower() == "observed":
        raise RunSettingError(f"{uri}: org 'observed' is reserved for SQLite observed agent routes")
    payload = dict(doc)
    payload["uri"] = folder_uri
    raw_bytes = yaml.safe_dump(payload, sort_keys=False, allow_unicode=True).encode("utf-8")
    manifest = parse_agent_manifest(raw_bytes, uri=folder_uri)
    pinned = _write_manifest_bytes(catalog, folder_uri, file_uri, raw_bytes, message)
    return pinned, manifest.sha256


def _discover_manifest_folders(catalog: Catalog, scheme: str, filename: str) -> list[str]:
    """Discover sorted logical folder URIs under ``scheme://`` containing ``filename``."""
    from provcat import discover_manifest_folders

    return discover_manifest_folders(
        catalog,
        scheme,
        filename,
        max_items=_MAX_MANIFEST_SCAN,
        max_visits=_MAX_SCHEME_VISITS,
    )


def read_model(
    catalog: Catalog,  # Open provcat Catalog holding model:// manifests
    uri: str,  # Logical model:// folder or model.yaml URI (optionally pinned with ?at=...)
) -> ModelManifest:  # Validated ModelManifest without active-environment filtering
    """Read and parse one ``model://`` manifest from the catalog across any environment."""
    if not isinstance(uri, str) or not uri.startswith("model://"):
        raise RunSettingError(f"model URI must start with model://; got {uri!r}")
    _check_manifest_uri_filename(uri, "model.yaml")
    try:
        pinned = catalog.fs(register=False).pin(uri)
    except (ProvcatError, FileNotFoundError) as e:
        raise RunSettingError(f"cannot pin model {uri!r}: {e}") from e
    raw = _read_manifest_bytes(catalog, pinned, "model.yaml")
    return parse_model_manifest(raw, uri=uri, pinned_uri=pinned)


def read_agent(
    catalog: Catalog,  # Open provcat Catalog holding agent:// manifests
    uri: str,  # Logical agent:// folder or agent.yaml URI (optionally pinned with ?at=...)
) -> AgentManifest:  # Validated AgentManifest without eager dependency resolution
    """Read and parse one ``agent://`` manifest from the catalog without resolving linked URIs."""
    if not isinstance(uri, str) or not uri.startswith("agent://"):
        raise RunSettingError(f"agent URI must start with agent://; got {uri!r}")
    _check_manifest_uri_filename(uri, "agent.yaml")
    try:
        pinned = catalog.fs(register=False).pin(uri)
    except (ProvcatError, FileNotFoundError) as e:
        raise RunSettingError(f"cannot pin agent {uri!r}: {e}") from e
    raw = _read_manifest_bytes(catalog, pinned, "agent.yaml")
    return parse_agent_manifest(raw, uri=uri, pinned_uri=pinned)


def list_models(
    catalog: Catalog,  # Open provcat Catalog whose model:// scheme is scanned
) -> list[ModelManifest]:  # Validated ModelManifest entries ordered by URI
    """Discover and parse all ``model://`` manifests configured in ``catalog``."""
    out: list[ModelManifest] = []
    for folder_uri in _discover_manifest_folders(catalog, "model", "model.yaml"):
        try:
            out.append(read_model(catalog, folder_uri))
        except (RunSettingError, ProvcatError, OSError):
            continue
    return out


def list_agents(
    catalog: Catalog,  # Open provcat Catalog whose agent:// scheme is scanned
) -> list[AgentManifest]:  # Validated AgentManifest entries ordered by URI
    """Discover and parse all ``agent://`` manifests configured in ``catalog``."""
    out: list[AgentManifest] = []
    for folder_uri in _discover_manifest_folders(catalog, "agent", "agent.yaml"):
        try:
            out.append(read_agent(catalog, folder_uri))
        except (RunSettingError, ProvcatError, OSError):
            continue
    return out


class ModelResolver:
    """Resolve and pin ``model://``, ``agent://`` and ``prompt://`` objects through ``provcat``."""

    def resolve_model(
        self,
        catalog: Catalog,  # Open catalog used to pin and read model:// manifests
        model_ref: str,  # Logical model:// URI or bare model string
        *,
        env: str,  # Active run environment checked against allowed_envs
        mode: str = "lenient",  # "strict" enforces pinned model:// and rejects unversioned file stores
        backend: str | None = None,  # Optional agent backend name (only "workflow" permits code+pkg:// pass-through)
    ) -> ModelManifest | None:  # Resolved ModelManifest, or None when bare model string is allowed
        """Pin and validate a ``model://`` manifest, or permit a bare model string in lenient mode."""
        if not isinstance(model_ref, str) or not model_ref.strip():
            raise RunSettingError("model must be a non-empty string")
        if not model_ref.startswith("model://"):
            if model_ref.startswith("code+pkg://") and (backend is None or backend.strip().lower() == "workflow"):
                return None
            has_model_scheme = "model" in getattr(catalog.resolver, "specs", {})
            if mode == "strict" and has_model_scheme:
                raise RunSettingError(
                    f"strict mode requires a registered pinned model:// URI when the model scheme is configured; "
                    f"got {model_ref!r}"
                )
            return None
        _check_manifest_uri_filename(model_ref, "model.yaml")
        try:
            pinned = catalog.fs(register=False).pin(model_ref)
        except (ProvcatError, FileNotFoundError) as e:
            raise RunSettingError(f"cannot pin model {model_ref!r}: {e}") from e
        _check_strict_pin(catalog, model_ref, pinned, mode, f"model {model_ref!r}")
        raw = _read_manifest_bytes(catalog, pinned, "model.yaml")
        manifest = parse_model_manifest(raw, uri=model_ref, pinned_uri=pinned)
        if manifest.allowed_envs and env not in manifest.allowed_envs:
            raise RunSettingError(
                f"model {model_ref!r} is not allowed in env {env!r}; allowed_envs={list(manifest.allowed_envs)}"
            )
        return manifest

    def resolve_agent(
        self,
        catalog: Catalog,  # Open catalog used to pin and read agent:// manifests
        agent_ref: str,  # Logical agent:// URI
        *,
        env: str,  # Active run environment
        mode: str = "lenient",  # "strict" enforces pinned manifests and rejects unversioned file stores
        validate_model: bool = True,  # When False, skip eager validation of manifest.model (e.g. setup override)
    ) -> AgentManifest:  # Validated AgentManifest
        """Pin and load an ``agent://`` manifest from the catalog."""
        if not isinstance(agent_ref, str) or not agent_ref.startswith("agent://"):
            raise RunSettingError(f"agent manifest URI must start with agent://; got {agent_ref!r}")
        _check_manifest_uri_filename(agent_ref, "agent.yaml")
        try:
            pinned = catalog.fs(register=False).pin(agent_ref)
        except (ProvcatError, FileNotFoundError) as e:
            raise RunSettingError(f"cannot pin agent {agent_ref!r}: {e}") from e
        _check_strict_pin(catalog, agent_ref, pinned, mode, f"agent {agent_ref!r}")
        raw = _read_manifest_bytes(catalog, pinned, "agent.yaml")
        manifest = parse_agent_manifest(raw, uri=agent_ref, pinned_uri=pinned)
        # Validate model ref (and allowed_envs) eagerly when not overridden by caller.
        if validate_model:
            self.resolve_model(catalog, manifest.model, env=env, mode=mode)
        return manifest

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
        except (FileNotFoundError, IsADirectoryError, NotFound, UnicodeDecodeError, ProvcatError) as e:
            raise RunSettingError(f"cannot read prompt {prompt_ref!r}: {e}") from e
        return text, pinned


def collect_model_credential_refs(
    catalog: Catalog,  # Open catalog used to read model:// and agent:// manifests
    model_uris: Iterable[str | None] = (),  # Candidate model identifiers or model:// URIs
    agent_uris: Iterable[str | None] = (),  # Candidate agent:// URIs whose model.yaml may define credential_ref
) -> list[str]:  # Deduplicated ordered list of credential_ref strings
    """Extract unique ``endpoint.credential_ref`` strings from ``model://`` and ``agent://`` manifests."""
    models_to_check: list[str] = []
    for raw_agent in agent_uris:
        if isinstance(raw_agent, str) and raw_agent.strip().startswith("agent://"):
            a_rec = read_agent(catalog, raw_agent.strip())
            if a_rec.model.startswith("model://"):
                models_to_check.append(a_rec.model)
            for lm in a_rec.llm_models:
                if lm.startswith("model://"):
                    models_to_check.append(lm)
            if a_rec.rlm_default_model and a_rec.rlm_default_model.startswith("model://"):
                models_to_check.append(a_rec.rlm_default_model)
    for raw_model in model_uris:
        if isinstance(raw_model, str) and raw_model.strip().startswith("model://"):
            models_to_check.append(raw_model.strip())
    refs: list[str] = []
    seen: set[str] = set()
    for m_uri in dict.fromkeys(models_to_check):
        m_rec = read_model(catalog, m_uri)
        cref = m_rec.endpoint.credential_ref
        if isinstance(cref, str) and cref.strip() and cref.strip() not in seen:
            seen.add(cref.strip())
            refs.append(cref.strip())
    return refs
