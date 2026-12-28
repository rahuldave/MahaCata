"""Unified ``mcp.yaml`` catalog manifest schema, validation, and discovery.

External MCP servers, Agent-as-MCP exports, and built-in broker MCP services
share one ``provcat.mcp/v1`` manifest format stored at
``mcp://<org>/<domain>/<env>/<name>/mcp.yaml``.

```yaml
api_version: provcat.mcp/v1
kind: external_mcp
name: github-readonly
description: Read-only GitHub repository metadata MCP
transport: streamable_http
url: https://mcp-internal.example/github/mcp
auth:
  credential_ref: local-vault:github_ro_token
  header: Authorization
  prefix: "Bearer "
policy:
  read_only: true
  allowed_tools: [list_repos, list_commits]
  allowed_callers: ["project://acme/*"]
  max_rows: null
  max_response_bytes: 262144
  rate_limit_rpm: 120
  timeout_seconds: 30
propagate_provenance: false
```

Manifests never carry raw API tokens or passwords. Authentication references a
host ``SecretsManager`` credential reference (for example ``local-vault:name``
or ``env:NAME``) resolved only on the host Broker Gateway.
"""

from __future__ import annotations

import hashlib
import math
import re
import urllib.parse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from .discover import discover_manifest_folders
from .errors import CommitsNotSupported, ConfigError, NotFound, NothingToCommit, ProvcatError, StoreError, UriError
from .shared import CREDENTIAL_REF_RE as _CRED_REF_RE
from .shared import FORBIDDEN_AUTH_HEADERS as _FORBIDDEN_AUTH_HEADERS
from .uri import Selector, Uri, parse

if TYPE_CHECKING:
    from .catalog import Catalog

__all__ = [
    "AGENT_MCP_HOSTING_MODES",
    "MCP_API_VERSION",
    "MCP_DELIVERY_SEMANTICS",
    "MCP_KINDS",
    "MCP_TRANSPORTS",
    "AgentMcpBoundContext",
    "AgentMcpHosting",
    "AgentMcpSignature",
    "AgentMcpTarget",
    "McpAuthConfig",
    "McpManifest",
    "McpPolicyConfig",
    "list_mcps",
    "parse_mcp_manifest",
    "read_mcp",
    "validate_mcp_uri",
    "write_mcp",
]

MCP_API_VERSION: str = "provcat.mcp/v1"
MCP_DELIVERY_SEMANTICS: tuple[str, ...] = (
    "idempotent_with_key",
    "connector_deduplicated",
    "at_least_once",
    "unsafe_to_retry",
)
MCP_KINDS: tuple[str, ...] = ("external_mcp", "agent_mcp", "builtin_mcp")
MCP_TRANSPORTS: tuple[str, ...] = ("streamable_http",)
AGENT_MCP_HOSTING_MODES: tuple[str, ...] = ("broker_gateway", "internal_service")

_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}\Z")
_HEADER_RE = re.compile(r"^[A-Za-z0-9-]{1,128}\Z")
_FORBIDDEN_AUTH_KEY_PARTS: tuple[str, ...] = (
    "token",
    "secret",
    "password",
    "passwd",
    "key",
    "bearer",
    "credential",
    "cookie",
    "value",
)
_TOP_KEYS = frozenset(
    {
        "api_version",
        "kind",
        "name",
        "description",
        "transport",
        "url",
        "builtin",
        "auth",
        "policy",
        "propagate_provenance",
        "hosting",
        "target",
        "bound_context",
        "signature",
    }
)
_AUTH_KEYS = frozenset({"credential_ref", "header", "prefix"})
_POLICY_KEYS = frozenset(
    {
        "read_only",
        "allowed_tools",
        "allowed_callers",
        "max_rows",
        "max_response_bytes",
        "rate_limit_rpm",
        "timeout_seconds",
        "delivery_semantics",
    }
)
_HOSTING_KEYS = frozenset({"mode", "url"})
_TARGET_KEYS = frozenset({"agent", "code", "profile", "experiment"})
_BOUND_CONTEXT_KEYS = frozenset({"inputs", "skills", "mcps"})
_SIGNATURE_KEYS = frozenset({"tool_name", "input_schema", "output_schema"})


def _check_section_keys(section: str, mapping: Mapping[str, Any], allowed: frozenset[str]) -> None:
    """Reject unknown keys inside a nested mcp.yaml section so typos fail closed."""
    unknown = sorted(str(k) for k in mapping if k not in allowed)
    if unknown:
        raise ConfigError(f"mcp.yaml {section} has unknown keys: {unknown}")


def _check_http_url(raw: str, *, field_name: str) -> str:
    """Validate an http(s) endpoint URL without whitespace, control chars, or userinfo."""
    if not isinstance(raw, str) or not raw.strip():
        raise ConfigError(f"mcp.yaml {field_name} must be a non-empty URL string")
    if any(ord(ch) <= 32 or ord(ch) == 127 for ch in raw):
        raise ConfigError(f"mcp.yaml {field_name} must not contain whitespace or control characters")
    try:
        parsed = urllib.parse.urlsplit(raw)
        _ = parsed.port
    except ValueError as exc:
        raise ConfigError(f"mcp.yaml {field_name} is not a valid URL: {exc}") from None
    if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
        raise ConfigError(f"mcp.yaml {field_name} must be an http:// or https:// URL with a hostname")
    if parsed.username is not None or parsed.password is not None:
        raise ConfigError(f"mcp.yaml {field_name} must not embed credentials in URL userinfo")
    return raw


def _check_str_tuple(raw: Any, *, field_name: str) -> tuple[str, ...]:
    """Validate an optional sequence of non-empty strings without control characters."""
    if raw is None:
        return ()
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        raise ConfigError(f"mcp.yaml {field_name} must be a list of strings")
    out: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip() or any(ord(ch) < 32 or ord(ch) == 127 for ch in item):
            raise ConfigError(f"mcp.yaml {field_name} entries must be non-empty printable strings")
        out.append(item.strip())
    return tuple(out)


def _check_uri_scheme(raw: str, *, allowed_schemes: tuple[str, ...], field_name: str) -> str:
    """Validate a catalog URI string against allowed URI schemes."""
    if not isinstance(raw, str) or not raw.strip():
        raise ConfigError(f"mcp.yaml {field_name} must be a non-empty URI")
    clean = raw.strip()
    try:
        u = parse(clean)
    except UriError as exc:
        raise ConfigError(f"mcp.yaml {field_name} has invalid URI {raw!r}: {exc}") from None
    if u.scheme not in allowed_schemes:
        raise ConfigError(f"mcp.yaml {field_name} scheme must be one of {allowed_schemes}, got {u.scheme!r}")
    return clean


@dataclass(frozen=True)
class McpAuthConfig:
    """Host-side credential reference configuration for an ``mcp.yaml`` manifest."""

    credential_ref: str  # Host SecretsManager reference such as local-vault:github_ro_token
    header: str = "Authorization"  # Outbound HTTP header name carrying the resolved credential
    prefix: str = "Bearer "  # Optional prefix prepended to the resolved credential value

    def __post_init__(self) -> None:
        if not isinstance(self.credential_ref, str) or not _CRED_REF_RE.fullmatch(self.credential_ref.strip()):
            raise ConfigError(
                f"mcp.yaml auth.credential_ref must use a known secret scheme "
                f"(env, local-vault, azure-kv, vault, role, auth-file), got {self.credential_ref!r}"
            )
        if not isinstance(self.header, str) or not _HEADER_RE.fullmatch(self.header.strip()):
            raise ConfigError(f"mcp.yaml auth.header must be a valid HTTP header token, got {self.header!r}")
        clean_header = self.header.strip()
        hdr_lower = clean_header.lower()
        if hdr_lower in _FORBIDDEN_AUTH_HEADERS or hdr_lower.startswith("x-mahacata-"):
            raise ConfigError(f"mcp.yaml auth.header forbids reserved or provenance header {clean_header!r}")
        if not isinstance(self.prefix, str) or any(ch in self.prefix for ch in ("\r", "\n", "\x00")):
            raise ConfigError("mcp.yaml auth.prefix must be a string without CR, LF, or NUL")
        object.__setattr__(self, "credential_ref", self.credential_ref.strip())
        object.__setattr__(self, "header", clean_header)

    def to_dict(self) -> dict[str, Any]:  # YAML-serializable auth mapping without raw secrets
        """Return a dictionary representation of this auth configuration."""
        return {"credential_ref": self.credential_ref, "header": self.header, "prefix": self.prefix}


@dataclass(frozen=True)
class McpPolicyConfig:
    """Execution guardrails and caller limits declared in ``mcp.yaml``."""

    read_only: bool = True  # True when calls use retrieval access mode rather than write-capable api mode
    allowed_tools: tuple[str, ...] = ()  # Non-empty allowlist restricts callable tool names on this server
    allowed_callers: tuple[str, ...] = ()  # Optional fnmatch patterns matching caller project:// or app:// URIs
    max_rows: int | None = None  # Optional maximum row count returned from structured list results
    max_response_bytes: int = 262_144  # Maximum upstream response size in bytes
    rate_limit_rpm: int = 120  # Maximum calls per rolling 60-second window per run
    timeout_seconds: float = 30.0  # Upstream request timeout in seconds
    delivery_semantics: str | None = None  # Optional retry barrier contract; omitted preserves existing digests

    def __post_init__(self) -> None:
        if not isinstance(self.read_only, bool):
            raise ConfigError("mcp.yaml policy.read_only must be a boolean")
        allowed_tools = _check_str_tuple(self.allowed_tools, field_name="policy.allowed_tools")
        allowed_callers = _check_str_tuple(self.allowed_callers, field_name="policy.allowed_callers")
        if self.max_rows is not None and (
            isinstance(self.max_rows, bool) or not isinstance(self.max_rows, int) or self.max_rows < 1
        ):
            raise ConfigError(f"mcp.yaml policy.max_rows must be a positive integer or null, got {self.max_rows!r}")
        if (
            isinstance(self.max_response_bytes, bool)
            or not isinstance(self.max_response_bytes, int)
            or self.max_response_bytes < 1
        ):
            raise ConfigError("mcp.yaml policy.max_response_bytes must be a positive integer")
        if isinstance(self.rate_limit_rpm, bool) or not isinstance(self.rate_limit_rpm, int) or self.rate_limit_rpm < 1:
            raise ConfigError("mcp.yaml policy.rate_limit_rpm must be a positive integer")
        if (
            isinstance(self.timeout_seconds, bool)
            or not isinstance(self.timeout_seconds, (int, float))
            or not math.isfinite(self.timeout_seconds)
            or self.timeout_seconds <= 0
            or self.timeout_seconds > 3600.0
        ):
            raise ConfigError("mcp.yaml policy.timeout_seconds must be a finite number in (0, 3600]")
        if self.delivery_semantics is not None:
            if not isinstance(self.delivery_semantics, str) or self.delivery_semantics not in MCP_DELIVERY_SEMANTICS:
                raise ConfigError(
                    f"mcp.yaml policy.delivery_semantics must be one of {MCP_DELIVERY_SEMANTICS} or null, "
                    f"got {self.delivery_semantics!r}"
                )
        object.__setattr__(self, "allowed_tools", allowed_tools)
        object.__setattr__(self, "allowed_callers", allowed_callers)
        object.__setattr__(self, "timeout_seconds", float(self.timeout_seconds))

    @property
    def effective_delivery_semantics(self) -> str:  # Effective retry barrier contract at runtime
        """Return declared delivery_semantics, defaulting to idempotent_with_key or unsafe_to_retry."""
        if self.delivery_semantics is not None:
            return self.delivery_semantics
        return "idempotent_with_key" if self.read_only else "unsafe_to_retry"

    def to_dict(self) -> dict[str, Any]:  # YAML-serializable policy mapping
        """Return a dictionary representation of this MCP policy."""
        out: dict[str, Any] = {
            "read_only": self.read_only,
            "allowed_tools": list(self.allowed_tools),
            "allowed_callers": list(self.allowed_callers),
            "max_rows": self.max_rows,
            "max_response_bytes": self.max_response_bytes,
            "rate_limit_rpm": self.rate_limit_rpm,
            "timeout_seconds": self.timeout_seconds,
        }
        if self.delivery_semantics is not None:
            out["delivery_semantics"] = self.delivery_semantics
        return out


@dataclass(frozen=True)
class AgentMcpHosting:
    """Hosting mode for an exported ``agent_mcp`` service."""

    mode: str = "broker_gateway"  # Hosting mode: "broker_gateway" or "internal_service"
    url: str | None = None  # Service URL required when mode == "internal_service"

    def __post_init__(self) -> None:
        if self.mode not in AGENT_MCP_HOSTING_MODES:
            raise ConfigError(f"mcp.yaml hosting.mode must be one of {AGENT_MCP_HOSTING_MODES}, got {self.mode!r}")
        if self.mode == "internal_service":
            if self.url is None:
                raise ConfigError("mcp.yaml hosting.url is required when hosting.mode is 'internal_service'")
            clean_url = _check_http_url(self.url, field_name="hosting.url")
            object.__setattr__(self, "url", clean_url)
        elif self.url is not None:
            raise ConfigError("mcp.yaml hosting.url must be null when hosting.mode is 'broker_gateway'")

    def to_dict(self) -> dict[str, Any]:  # YAML-serializable hosting mapping
        """Return a dictionary representation of this hosting configuration."""
        return {"mode": self.mode, "url": self.url}


@dataclass(frozen=True)
class AgentMcpTarget:
    """Pinned agent or code package target for an ``agent_mcp`` service."""

    agent: str | None = None  # Optional pinned agent:// URI
    code: str | None = None  # Optional pinned code+pkg:// URI
    profile: str | None = None  # Optional pinned profile:// URI governing the exported agent
    experiment: str | None = None  # Optional experiment:// URI recording child runs

    def __post_init__(self) -> None:
        if self.agent is None and self.code is None:
            raise ConfigError("mcp.yaml target must set at least one of 'agent' or 'code'")
        if self.agent is not None:
            object.__setattr__(
                self, "agent", _check_uri_scheme(self.agent, allowed_schemes=("agent",), field_name="target.agent")
            )
        if self.code is not None:
            object.__setattr__(
                self, "code", _check_uri_scheme(self.code, allowed_schemes=("code+pkg",), field_name="target.code")
            )
        if self.profile is not None:
            object.__setattr__(
                self,
                "profile",
                _check_uri_scheme(self.profile, allowed_schemes=("profile",), field_name="target.profile"),
            )
        if self.experiment is not None:
            object.__setattr__(
                self,
                "experiment",
                _check_uri_scheme(self.experiment, allowed_schemes=("experiment",), field_name="target.experiment"),
            )

    def to_dict(self) -> dict[str, Any]:  # YAML-serializable target mapping
        """Return a dictionary representation of this agent target."""
        return {"agent": self.agent, "code": self.code, "profile": self.profile, "experiment": self.experiment}


@dataclass(frozen=True)
class AgentMcpBoundContext:
    """Export-bound inputs, skills, and downstream MCPs owned by an ``agent_mcp``."""

    inputs: tuple[str, ...] = ()  # Pinned data:// or run:// URIs bound into the exported agent
    skills: tuple[str, ...] = ()  # Pinned skill:// URIs bound into the exported agent
    mcps: tuple[str, ...] = ()  # Downstream mcp:// URIs bound into the exported agent

    def __post_init__(self) -> None:
        inputs = _check_str_tuple(self.inputs, field_name="bound_context.inputs")
        skills = _check_str_tuple(self.skills, field_name="bound_context.skills")
        mcps = _check_str_tuple(self.mcps, field_name="bound_context.mcps")
        for inp in inputs:
            try:
                parse(inp)
            except UriError as exc:
                raise ConfigError(f"mcp.yaml bound_context.inputs has invalid URI {inp!r}: {exc}") from None
        for s in skills:
            _check_uri_scheme(s, allowed_schemes=("skill",), field_name="bound_context.skills")
        for m in mcps:
            validate_mcp_uri(m)
        object.__setattr__(self, "inputs", inputs)
        object.__setattr__(self, "skills", skills)
        object.__setattr__(self, "mcps", mcps)

    def to_dict(self) -> dict[str, Any]:  # YAML-serializable bound context mapping
        """Return a dictionary representation of this bound context."""
        return {"inputs": list(self.inputs), "skills": list(self.skills), "mcps": list(self.mcps)}


@dataclass(frozen=True)
class AgentMcpSignature:
    """Typed tool contract exported by an ``agent_mcp`` service."""

    tool_name: str  # Exported MCP tool name
    input_schema: str | None = None  # Optional catalog URI for the tool input JSON Schema
    output_schema: str | None = None  # Optional catalog URI for the tool output JSON Schema

    def __post_init__(self) -> None:
        if not isinstance(self.tool_name, str) or not _NAME_RE.fullmatch(self.tool_name.strip()):
            raise ConfigError(f"mcp.yaml signature.tool_name must match {_NAME_RE.pattern}, got {self.tool_name!r}")
        object.__setattr__(self, "tool_name", self.tool_name.strip())
        if self.input_schema is not None:
            if not isinstance(self.input_schema, str) or not self.input_schema.strip():
                raise ConfigError("mcp.yaml signature.input_schema must be a non-empty URI or null")
            try:
                parse(self.input_schema.strip())
            except UriError as exc:
                raise ConfigError(
                    f"mcp.yaml signature.input_schema has invalid URI {self.input_schema!r}: {exc}"
                ) from None
            object.__setattr__(self, "input_schema", self.input_schema.strip())
        if self.output_schema is not None:
            if not isinstance(self.output_schema, str) or not self.output_schema.strip():
                raise ConfigError("mcp.yaml signature.output_schema must be a non-empty URI or null")
            try:
                parse(self.output_schema.strip())
            except UriError as exc:
                raise ConfigError(
                    f"mcp.yaml signature.output_schema has invalid URI {self.output_schema!r}: {exc}"
                ) from None
            object.__setattr__(self, "output_schema", self.output_schema.strip())

    def to_dict(self) -> dict[str, Any]:  # YAML-serializable tool signature mapping
        """Return a dictionary representation of this tool signature."""
        return {
            "tool_name": self.tool_name,
            "input_schema": self.input_schema,
            "output_schema": self.output_schema,
        }


@dataclass(frozen=True)
class McpManifest:
    """Validated ``mcp.yaml`` manifest for external, agent, or built-in MCP services."""

    name: str  # Logical service name matching [a-z0-9][a-z0-9._-]*
    kind: str  # Service kind: external_mcp, agent_mcp, or builtin_mcp
    description: str = ""  # Human-readable description of the MCP service
    transport: str = "streamable_http"  # Wire transport (currently streamable_http)
    url: str | None = None  # Upstream Streamable HTTP URL (required for external_mcp)
    builtin: str | None = None  # Built-in handler identifier (required for builtin_mcp)
    auth: McpAuthConfig | None = None  # Optional host-side SecretsManager credential reference
    policy: McpPolicyConfig = field(default_factory=McpPolicyConfig)  # Guardrails, caps, and caller ACLs
    propagate_provenance: bool = False  # True to inject signed MahaCata provenance headers on upstream calls
    hosting: AgentMcpHosting | None = None  # Hosting mode for kind == agent_mcp
    target: AgentMcpTarget | None = None  # Target agent/code for kind == agent_mcp
    bound_context: AgentMcpBoundContext | None = None  # Optional export-bound context for kind == agent_mcp
    signature: AgentMcpSignature | None = None  # Tool signature for kind == agent_mcp
    api_version: str = MCP_API_VERSION  # Schema version identifier (provcat.mcp/v1)
    uri: str | None = None  # Selectorless canonical mcp://org/domain/env/name URI when read from catalog
    pinned_uri: str | None = None  # Pinned mcp:// URI when read from catalog
    sha256: str | None = None  # SHA-256 digest of raw mcp.yaml bytes when read from catalog

    def __post_init__(self) -> None:
        if self.api_version != MCP_API_VERSION:
            raise ConfigError(f"mcp.yaml api_version must be {MCP_API_VERSION!r}, got {self.api_version!r}")
        if self.kind not in MCP_KINDS:
            raise ConfigError(f"mcp.yaml kind must be one of {MCP_KINDS}, got {self.kind!r}")
        if not isinstance(self.name, str) or not _NAME_RE.fullmatch(self.name.strip()):
            raise ConfigError(f"mcp.yaml name must match {_NAME_RE.pattern}, got {self.name!r}")
        object.__setattr__(self, "name", self.name.strip())
        if not isinstance(self.description, str):
            raise ConfigError("mcp.yaml description must be a string")
        if self.transport not in MCP_TRANSPORTS:
            raise ConfigError(f"mcp.yaml transport must be one of {MCP_TRANSPORTS}, got {self.transport!r}")
        if not isinstance(self.propagate_provenance, bool):
            raise ConfigError("mcp.yaml propagate_provenance must be a boolean")
        if self.kind == "external_mcp":
            if self.url is None:
                raise ConfigError("mcp.yaml url is required for kind 'external_mcp'")
            if any(
                x is not None for x in (self.builtin, self.hosting, self.target, self.bound_context, self.signature)
            ):
                raise ConfigError(
                    "mcp.yaml external_mcp forbids builtin, hosting, target, bound_context, and signature"
                )
            object.__setattr__(self, "url", _check_http_url(self.url, field_name="url"))
        elif self.kind == "builtin_mcp":
            if not isinstance(self.builtin, str) or not _NAME_RE.fullmatch(self.builtin.strip()):
                raise ConfigError("mcp.yaml builtin handler name is required for kind 'builtin_mcp'")
            object.__setattr__(self, "builtin", self.builtin.strip())
            if self.url is not None:
                raise ConfigError("mcp.yaml url must be null for kind 'builtin_mcp'")
            if any(x is not None for x in (self.auth, self.hosting, self.target, self.bound_context, self.signature)):
                raise ConfigError("mcp.yaml builtin_mcp forbids auth, hosting, target, bound_context, and signature")
        else:  # agent_mcp
            if self.hosting is None:
                raise ConfigError("mcp.yaml hosting is required for kind 'agent_mcp'")
            if self.target is None:
                raise ConfigError("mcp.yaml target is required for kind 'agent_mcp'")
            if self.signature is None:
                raise ConfigError("mcp.yaml signature is required for kind 'agent_mcp'")
            if self.url is not None:
                raise ConfigError("mcp.yaml url must be set under hosting.url, not top-level, for kind 'agent_mcp'")
            if self.builtin is not None:
                raise ConfigError("mcp.yaml agent_mcp forbids builtin")

    @property
    def effective_url(self) -> str | None:  # Upstream HTTP endpoint URL, or None for broker-hosted/builtin services
        """Return the upstream HTTP URL for external or internal-service MCP manifests."""
        if self.kind == "external_mcp":
            return self.url
        if self.kind == "agent_mcp" and self.hosting is not None:
            return self.hosting.url
        return None

    def to_dict(self) -> dict[str, Any]:  # YAML-serializable manifest dictionary
        """Serialize this manifest into its canonical ``mcp.yaml`` dictionary shape."""
        doc: dict[str, Any] = {
            "api_version": self.api_version,
            "kind": self.kind,
            "name": self.name,
            "description": self.description,
            "transport": self.transport,
        }
        if self.url is not None:
            doc["url"] = self.url
        if self.builtin is not None:
            doc["builtin"] = self.builtin
        if self.auth is not None:
            doc["auth"] = self.auth.to_dict()
        if self.hosting is not None:
            doc["hosting"] = self.hosting.to_dict()
        if self.target is not None:
            doc["target"] = self.target.to_dict()
        if self.bound_context is not None:
            doc["bound_context"] = self.bound_context.to_dict()
        if self.signature is not None:
            doc["signature"] = self.signature.to_dict()
        doc["policy"] = self.policy.to_dict()
        doc["propagate_provenance"] = self.propagate_provenance
        return doc


def validate_mcp_uri(
    uri: str,  # Logical mcp://org/domain/env/name URI (with optional ?at= selector or /mcp.yaml suffix)
) -> tuple[str, str]:  # (selectorless folder URI, mcp.yaml file URI preserving selector)
    """Validate canonical 4-segment ``mcp://org/domain/env/name`` shape and return folder and file URIs."""
    clean = uri.strip() if isinstance(uri, str) else ""
    try:
        parsed = parse(clean)
    except UriError as exc:
        raise ConfigError(f"invalid mcp URI {uri!r}: {exc}") from None
    if parsed.scheme != "mcp":
        raise ConfigError(f"MCP manifest URI must use scheme 'mcp://', got {uri!r}")
    base = str(parsed.without_selector()).rstrip("/")
    if base.lower().endswith("/mcp.yaml"):
        folder = base[: -len("/mcp.yaml")]
        parsed_folder = parse(folder)
    else:
        folder = base
        parsed_folder = parsed.without_selector()
    if not parsed_folder.authority or len(parsed_folder.segments) != 3:
        raise ConfigError(f"mcp URI must use 4 segments mcp://org/domain/env/name, got {uri!r}")
    file_uri = str(parsed_folder.child("mcp.yaml").with_selector(parsed.selector))
    return folder, file_uri


def parse_mcp_manifest(
    raw: str | bytes | Mapping[str, Any],  # Raw YAML text/bytes or already-parsed dictionary
    *,
    uri: str | None = None,  # Optional canonical selectorless mcp:// folder URI
    pinned_uri: str | None = None,  # Optional pinned mcp:// URI
    sha256: str | None = None,  # Optional SHA-256 digest of raw mcp.yaml bytes
) -> McpManifest:  # Validated McpManifest instance
    """Parse and strictly validate an ``mcp.yaml`` manifest."""
    if isinstance(raw, bytes):
        try:
            doc = yaml.safe_load(raw.decode("utf-8"))
        except (UnicodeDecodeError, yaml.YAMLError) as exc:
            raise ConfigError(f"invalid YAML in mcp.yaml: {exc}") from None
    elif isinstance(raw, str):
        try:
            doc = yaml.safe_load(raw)
        except yaml.YAMLError as exc:
            raise ConfigError(f"invalid YAML in mcp.yaml: {exc}") from None
    elif isinstance(raw, Mapping):
        doc = raw
    else:
        raise ConfigError("mcp.yaml input must be YAML text, bytes, or a mapping")
    if not isinstance(doc, Mapping):
        raise ConfigError("mcp.yaml must be a YAML mapping")
    unknown = sorted(str(k) for k in doc if k not in _TOP_KEYS)
    if unknown:
        raise ConfigError(f"mcp.yaml has unknown top-level keys: {unknown}")

    auth_cfg: McpAuthConfig | None = None
    raw_auth = doc.get("auth")
    if raw_auth is not None:
        if not isinstance(raw_auth, Mapping):
            raise ConfigError("mcp.yaml auth must be a mapping")
        for key in raw_auth:
            key_lower = str(key).lower()
            if key_lower != "credential_ref" and any(part in key_lower for part in _FORBIDDEN_AUTH_KEY_PARTS):
                raise ConfigError(f"mcp.yaml auth forbids raw secret key {key!r}; use credential_ref instead")
        _check_section_keys("auth", raw_auth, _AUTH_KEYS)
        auth_cfg = McpAuthConfig(
            credential_ref=raw_auth.get("credential_ref", ""),
            header=raw_auth.get("header", "Authorization"),
            prefix=raw_auth.get("prefix", "Bearer "),
        )

    raw_pol = doc.get("policy")
    if raw_pol is None:
        policy_cfg = McpPolicyConfig()
    else:
        if not isinstance(raw_pol, Mapping):
            raise ConfigError("mcp.yaml policy must be a mapping")
        _check_section_keys("policy", raw_pol, _POLICY_KEYS)
        policy_cfg = McpPolicyConfig(
            read_only=raw_pol.get("read_only", True),
            allowed_tools=raw_pol.get("allowed_tools", ()),
            allowed_callers=raw_pol.get("allowed_callers", ()),
            max_rows=raw_pol.get("max_rows"),
            max_response_bytes=raw_pol.get("max_response_bytes", 262_144),
            rate_limit_rpm=raw_pol.get("rate_limit_rpm", 120),
            timeout_seconds=raw_pol.get("timeout_seconds", 30.0),
            delivery_semantics=raw_pol.get("delivery_semantics"),
        )

    hosting_cfg: AgentMcpHosting | None = None
    if doc.get("hosting") is not None:
        raw_h = doc["hosting"]
        if not isinstance(raw_h, Mapping):
            raise ConfigError("mcp.yaml hosting must be a mapping")
        _check_section_keys("hosting", raw_h, _HOSTING_KEYS)
        hosting_cfg = AgentMcpHosting(mode=raw_h.get("mode", "broker_gateway"), url=raw_h.get("url"))

    target_cfg: AgentMcpTarget | None = None
    if doc.get("target") is not None:
        raw_t = doc["target"]
        if not isinstance(raw_t, Mapping):
            raise ConfigError("mcp.yaml target must be a mapping")
        _check_section_keys("target", raw_t, _TARGET_KEYS)
        target_cfg = AgentMcpTarget(
            agent=raw_t.get("agent"),
            code=raw_t.get("code"),
            profile=raw_t.get("profile"),
            experiment=raw_t.get("experiment"),
        )

    bound_cfg: AgentMcpBoundContext | None = None
    if doc.get("bound_context") is not None:
        raw_b = doc["bound_context"]
        if not isinstance(raw_b, Mapping):
            raise ConfigError("mcp.yaml bound_context must be a mapping")
        _check_section_keys("bound_context", raw_b, _BOUND_CONTEXT_KEYS)
        bound_cfg = AgentMcpBoundContext(
            inputs=raw_b.get("inputs", ()),
            skills=raw_b.get("skills", ()),
            mcps=raw_b.get("mcps", ()),
        )

    sig_cfg: AgentMcpSignature | None = None
    if doc.get("signature") is not None:
        raw_s = doc["signature"]
        if not isinstance(raw_s, Mapping):
            raise ConfigError("mcp.yaml signature must be a mapping")
        _check_section_keys("signature", raw_s, _SIGNATURE_KEYS)
        sig_cfg = AgentMcpSignature(
            tool_name=raw_s.get("tool_name", ""),
            input_schema=raw_s.get("input_schema"),
            output_schema=raw_s.get("output_schema"),
        )

    raw_api_version = doc["api_version"] if "api_version" in doc else MCP_API_VERSION
    return McpManifest(
        api_version=raw_api_version,
        kind=doc.get("kind", ""),
        name=doc.get("name", ""),
        description=doc.get("description", ""),
        transport=doc.get("transport", "streamable_http"),
        url=doc.get("url"),
        builtin=doc.get("builtin"),
        auth=auth_cfg,
        policy=policy_cfg,
        propagate_provenance=doc.get("propagate_provenance", False),
        hosting=hosting_cfg,
        target=target_cfg,
        bound_context=bound_cfg,
        signature=sig_cfg,
        uri=uri,
        pinned_uri=pinned_uri,
        sha256=sha256,
    )


_HEX_COMMIT_RE = re.compile(r"^[0-9a-f]{40,64}\Z")


def _preserve_pin_selector(folder: str, pinned_physical: Uri) -> str:
    """Attach the pinned version/commit selector from a physical URI onto a logical folder URI."""
    parsed_folder = parse(folder)
    if pinned_physical.selector is not None:
        return str(parsed_folder.with_selector(pinned_physical.selector))
    if pinned_physical.segments and _HEX_COMMIT_RE.fullmatch(pinned_physical.segments[0]):
        return str(parsed_folder.with_selector(Selector(kind="commit", value=pinned_physical.segments[0])))
    return folder


def read_mcp(
    catalog: Catalog,  # Open provcat Catalog resolving mcp://
    uri: str,  # Logical mcp://org/domain/env/name[?at=commit:...] URI
    *,
    strict: bool = False,  # When True, require the resolved manifest to be pinned to a fixed version or commit
) -> McpManifest:  # Validated McpManifest with uri, pinned_uri, and sha256 populated
    """Read, snapshot, hash, and validate ``mcp.yaml`` for an ``mcp://`` service."""
    folder, file_uri = validate_mcp_uri(uri)
    try:
        snap = catalog.snapshot(file_uri)
    except (NotFound, FileNotFoundError, ProvcatError) as exc:
        raise ConfigError(f"cannot read mcp manifest {uri}: {exc}") from exc
    pinned = _preserve_pin_selector(folder, snap.pinned)
    if strict and "?at=" not in pinned:
        raise ConfigError(f"strict mode requires a pinned commit or version for mcp manifest {uri}")
    snap_path = Path(snap.path)
    if snap_path.is_symlink() or not snap_path.is_file():
        raise ConfigError(f"mcp manifest {uri} is not a regular file")
    raw_bytes = snap_path.read_bytes()
    digest = hashlib.sha256(raw_bytes).hexdigest()
    return parse_mcp_manifest(raw_bytes, uri=folder, pinned_uri=pinned, sha256=digest)


def write_mcp(
    catalog: Catalog,  # Writable provcat Catalog resolving mcp://
    uri: str,  # Selectorless logical mcp://org/domain/env/name URI
    manifest: McpManifest | Mapping[str, Any],  # Validated McpManifest or raw mcp.yaml mapping
    *,
    message: str = "commit mcp manifest",  # Commit message when the backing store supports commits
) -> tuple[str, str]:  # (pinned_uri, sha256) of the committed mcp.yaml
    """Validate, write, and commit ``mcp.yaml`` under an ``mcp://`` folder."""
    folder, file_uri = validate_mcp_uri(uri)
    if "?at=" in file_uri:
        raise ConfigError(f"write_mcp requires a selectorless URI, got {uri!r}")
    parsed = manifest if isinstance(manifest, McpManifest) else parse_mcp_manifest(manifest, uri=folder)
    leaf = parse(folder).segments[-1]
    if parsed.name != leaf:
        raise ConfigError(f"mcp.yaml name {parsed.name!r} must match URI leaf segment {leaf!r}")
    raw_bytes = yaml.safe_dump(parsed.to_dict(), sort_keys=False, allow_unicode=True).encode("utf-8")
    digest = hashlib.sha256(raw_bytes).hexdigest()
    catalog.put(file_uri, raw_bytes)
    try:
        commit_uri = catalog.commit(folder, message)
        pinned = _preserve_pin_selector(folder, commit_uri)
    except NothingToCommit:
        pinned = _preserve_pin_selector(folder, catalog.pin(folder))
    except CommitsNotSupported:
        pinned = file_uri
    except StoreError as exc:
        msg = str(exc).lower()
        if "nothing to commit" in msg or "no changes" in msg:
            pinned = _preserve_pin_selector(folder, catalog.pin(folder))
        elif "has no commits" in msg or "does not support" in msg or "not versioned" in msg:
            pinned = file_uri
        else:
            raise
    return pinned, digest


def list_mcps(
    catalog: Catalog,  # Open provcat Catalog
    *,
    prefix: str | None = None,  # Optional logical mcp:// URI prefix filter
) -> list[str]:  # Sorted canonical mcp:// folder URIs containing mcp.yaml
    """Discover registered 4-segment ``mcp://`` folders holding an ``mcp.yaml`` manifest."""
    found = discover_manifest_folders(catalog, "mcp", "mcp.yaml", prefix=prefix)
    canonical: list[str] = []
    for folder in found:
        try:
            norm, file_uri = validate_mcp_uri(folder)
        except ConfigError:
            continue
        try:
            entry = catalog.stat(file_uri)
        except (NotFound, FileNotFoundError, ProvcatError):
            continue
        if entry.kind != "file":
            continue
        canonical.append(norm)
    return canonical
