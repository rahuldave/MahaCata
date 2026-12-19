"""Host Broker Gateway for Streamable HTTP (WebMCP) tool calls and sandbox relays.

``BrokerGateway`` mediates every ``mcp://`` call on the host outside the agent
sandbox. It authenticates per-run bearer tokens, enforces ``ProfilePolicy`` and
``mcp.yaml`` guardrails, resolves upstream credentials via ``SecretsManager``,
propagates signed MahaCata provenance headers, and logs every call into
``provevi`` with ``confidence="observed"``.
"""

from __future__ import annotations

import contextlib
import fnmatch
import hashlib
import hmac
import http.client
import http.server
import ipaddress
import json
import math
import os
import re
import secrets
import selectors
import socket
import socketserver
import ssl
import stat
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from provcat.mcp import McpManifest
from provevi import ProveviError
from provevi.telemetry import LEVELS as _TELEMETRY_LEVELS, attributes_for as _telemetry_attributes_for

from .cost import estimate_call_cost
from .errors import ProvrunError
from .models import ModelManifest
from .secrets import SecretError, SecretsManager

if TYPE_CHECKING:
    from .access import Broker
    from .context import RunContext

__all__ = [
    "DEFAULT_LLM_RATE_LIMIT_RPM",
    "DEFAULT_LLM_REQUEST_TIMEOUT",
    "DEFAULT_OTLP_RATE_LIMIT_RPM",
    "MAX_GATEWAY_REQUEST_BYTES",
    "MAX_LLM_REQUEST_BYTES",
    "MAX_LLM_RESPONSE_BYTES",
    "MAX_OTLP_REQUEST_BYTES",
    "MAX_OTLP_SPANS_PER_BATCH",
    "PROVENANCE_HEADER_APP_URI",
    "PROVENANCE_HEADER_EXP",
    "PROVENANCE_HEADER_EXPERIMENT_ID",
    "PROVENANCE_HEADER_EXPERIMENT_PIN",
    "PROVENANCE_HEADER_GRANT_ID",
    "PROVENANCE_HEADER_JTI",
    "PROVENANCE_HEADER_PARENT_RUN",
    "PROVENANCE_HEADER_PROFILE_PIN",
    "PROVENANCE_HEADER_SIG",
    "BrokerGateway",
    "BrokerGatewayServer",
    "BrokerGatewaySession",
    "BuiltinMcpHandler",
    "McpGatewayError",
    "ProvenanceContext",
    "TcpToUdsRelay",
    "collect_mcp_credential_refs",
    "sign_provenance_headers",
    "validate_mcp_and_paged_preflight",
    "verify_provenance_headers",
]

MAX_GATEWAY_REQUEST_BYTES: int = 1 * 1024 * 1024
MAX_LLM_REQUEST_BYTES: int = 16 * 1024 * 1024
MAX_LLM_RESPONSE_BYTES: int = 32 * 1024 * 1024
MAX_OTLP_REQUEST_BYTES: int = 4 * 1024 * 1024
MAX_OTLP_SPANS_PER_BATCH: int = 512
DEFAULT_LLM_REQUEST_TIMEOUT: float = 300.0
DEFAULT_LLM_RATE_LIMIT_RPM: int = 60
DEFAULT_OTLP_RATE_LIMIT_RPM: int = 120
_MAX_UNIX_SOCKET_BYTES = 103
_CHUNK_BYTES = 65_536
_SSE_READ_BYTES = 16_384
_LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "localhost", "::1"})
_DIRECT_LLM_PROVIDER_BASE_URLS: Mapping[str, str] = MappingProxyType(
    {
        "anthropic": "https://api.anthropic.com",
        "openai": "https://api.openai.com",
    }
)
_ALLOWED_LLM_ROUTES: Mapping[tuple[str, str], tuple[str, str]] = MappingProxyType(
    {
        ("anthropic", "/v1/messages"): ("anthropic", "/v1/messages"),
        ("openai", "/v1/chat/completions"): ("openai", "/v1/chat/completions"),
        ("openai", "/v1/responses"): ("openai", "/v1/responses"),
        ("codex", "/v1/responses"): ("openai", "/v1/responses"),
    }
)
_SECRET_ATTR_SEGMENTS: frozenset[str] = frozenset(
    {
        "authorization",
        "apikey",
        "token",
        "cookie",
        "cookies",
        "secret",
        "secrets",
        "password",
        "passwd",
        "credential",
        "credentials",
        "bearer",
        "jwt",
        "csrf",
        "xsrf",
        "privatekey",
        "authtoken",
        "accesstoken",
        "refreshtoken",
        "idtoken",
        "sessiontoken",
        "csrftoken",
    }
)
_SECRET_ATTR_PHRASES: tuple[str, ...] = (
    "api_key",
    "apikey",
    "private_key",
    "privatekey",
    "auth_token",
    "authtoken",
    "access_token",
    "accesstoken",
    "refresh_token",
    "refreshtoken",
    "id_token",
    "idtoken",
    "session_token",
    "sessiontoken",
    "csrf_token",
    "csrftoken",
    "x_csrf",
    "password",
    "passwd",
    "secret",
)
_CHUNK_HEX_RE = re.compile(rb"^[0-9A-Fa-f]+\Z")
_UpstreamCaller = Callable[[str, Mapping[str, str], dict[str, Any], float, int], dict[str, Any]]
_UMASK_LOCK = threading.Lock()
_JTI_LOCK = threading.Lock()
_JTI_EXPIRIES: dict[int, dict[str, int]] = {}
_MAX_TRACKED_JTI_SETS = 256
_CAP_LIST_KEYS: tuple[str, ...] = ("rows", "items", "records", "entries", "matches")
_AWS_IPV6_IMDS = ipaddress.IPv6Address("fd00:ec2::254")
_RFC1918_NETS: tuple[ipaddress.IPv4Network, ...] = (
    ipaddress.IPv4Network("10.0.0.0/8"),
    ipaddress.IPv4Network("172.16.0.0/12"),
    ipaddress.IPv4Network("192.168.0.0/16"),
)
_CGNAT_NET = ipaddress.IPv4Network("100.64.0.0/10")
_THIS_NET_V4 = ipaddress.IPv4Network("0.0.0.0/8")
_ULA_NET_V6 = ipaddress.IPv6Network("fc00::/7")
_TRANSITION_NETS_V6: tuple[ipaddress.IPv6Network, ...] = (
    ipaddress.IPv6Network("64:ff9b::/96"),
    ipaddress.IPv6Network("64:ff9b:1::/48"),
    ipaddress.IPv6Network("::/96"),
    ipaddress.IPv6Network("::ffff:0:0:0/96"),
)
_METADATA_HOSTS: frozenset[str] = frozenset(
    {"metadata.google.internal", "metadata.goog", "metadata", "instance-data", "metadata.azure.internal"}
)


def _reject_json_constant(token: str) -> Any:
    """Reject non-RFC8259 JSON constants (NaN, Infinity, -Infinity)."""
    raise ValueError(f"non-standard JSON constant {token!r}")


def _parse_finite_float(token: str) -> float:
    """Parse a JSON float strictly, rejecting overflow to +/-Infinity."""
    val = float(token)
    if not math.isfinite(val):
        raise ValueError(f"non-finite JSON float {token!r}")
    return val


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Reject JSON objects containing exact or case-variant duplicate keys to block parser-differential smuggling."""
    obj: dict[str, Any] = {}
    seen_cf: set[str] = set()
    for k, v in pairs:
        cf = k.casefold()
        if k in obj or cf in seen_cf:
            raise ValueError(f"duplicate or case-colliding JSON key {k!r}")
        seen_cf.add(cf)
        obj[k] = v
    return obj


def _is_forbidden_upstream_ip(
    ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address,
    *,
    allow_loopback: bool = False,
    allow_private: bool = False,
) -> bool:
    """Return True when ip_obj is non-global (IMDS, link-local, CGNAT, loopback, RFC 1918/ULA, multicast, etc.)."""
    if isinstance(ip_obj, ipaddress.IPv6Address):
        if ip_obj.ipv4_mapped is not None:
            return _is_forbidden_upstream_ip(
                ip_obj.ipv4_mapped, allow_loopback=allow_loopback, allow_private=allow_private
            )
        if ip_obj.sixtofour is not None and _is_forbidden_upstream_ip(
            ip_obj.sixtofour, allow_loopback=allow_loopback, allow_private=allow_private
        ):
            return True
        if ip_obj.teredo is not None:
            server_ip, client_ip = ip_obj.teredo
            if _is_forbidden_upstream_ip(
                server_ip, allow_loopback=allow_loopback, allow_private=allow_private
            ) or _is_forbidden_upstream_ip(client_ip, allow_loopback=allow_loopback, allow_private=allow_private):
                return True
    is_aws_imds = isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.packed == _AWS_IPV6_IMDS.packed
    if ip_obj.is_link_local or ip_obj.is_unspecified or ip_obj.is_multicast or is_aws_imds:
        return True
    if isinstance(ip_obj, ipaddress.IPv4Address) and (ip_obj in _CGNAT_NET or ip_obj in _THIS_NET_V4):
        return True
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.is_site_local:
        return True
    if ip_obj.is_loopback:
        return not allow_loopback
    if isinstance(ip_obj, ipaddress.IPv6Address) and any(ip_obj in net for net in _TRANSITION_NETS_V6):
        return True
    if ip_obj.is_reserved:
        return True
    is_enterprise_private = (
        any(ip_obj in net for net in _RFC1918_NETS)
        if isinstance(ip_obj, ipaddress.IPv4Address)
        else (ip_obj in _ULA_NET_V6)
    )
    if is_enterprise_private:
        return not allow_private
    return not ip_obj.is_global


def _parse_ip_literal(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Parse canonical IPv4/IPv6 or alternate inet_aton IPv4 literals (decimal/hex/octal)."""
    try:
        return ipaddress.ip_address(host)
    except ValueError:
        pass
    try:
        packed = socket.inet_aton(host)
    except OSError:
        return None
    return ipaddress.IPv4Address(packed)


def _format_http_url(host: str, port: int) -> str:
    """Format an http:// base URL with brackets around raw IPv6 host addresses."""
    bracketed = f"[{host}]" if ":" in host and not host.startswith("[") else host
    return f"http://{bracketed}:{port}"


_FORBIDDEN_AUTH_HEADERS: frozenset[str] = frozenset(
    {
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "keep-alive",
        "proxy-connection",
        "te",
        "trailer",
        "upgrade",
        "content-type",
        "accept",
    }
)

PROVENANCE_HEADER_PARENT_RUN = "X-Mahacata-Parent-Run"
PROVENANCE_HEADER_EXPERIMENT_ID = "X-Mahacata-Experiment-Id"
PROVENANCE_HEADER_EXPERIMENT_PIN = "X-Mahacata-Experiment-Pin"
PROVENANCE_HEADER_APP_URI = "X-Mahacata-App-Uri"
PROVENANCE_HEADER_PROFILE_PIN = "X-Mahacata-Profile-Pin"
PROVENANCE_HEADER_GRANT_ID = "X-Mahacata-Grant-Id"
PROVENANCE_HEADER_EXP = "X-Mahacata-Provenance-Exp"
PROVENANCE_HEADER_JTI = "X-Mahacata-Provenance-Jti"
PROVENANCE_HEADER_SIG = "X-Mahacata-Provenance-Sig"

_SIGNED_PROVENANCE_FIELDS: tuple[str, ...] = (
    PROVENANCE_HEADER_PARENT_RUN,
    PROVENANCE_HEADER_EXPERIMENT_ID,
    PROVENANCE_HEADER_EXPERIMENT_PIN,
    PROVENANCE_HEADER_APP_URI,
    PROVENANCE_HEADER_PROFILE_PIN,
    PROVENANCE_HEADER_GRANT_ID,
    PROVENANCE_HEADER_EXP,
    PROVENANCE_HEADER_JTI,
    "traceparent",
    "tracestate",
)


class McpGatewayError(ProvrunError):
    """Raised when a Broker Gateway request is unauthorized, rate-limited, or fails upstream."""

    def __init__(
        self,
        message: str,  # Safe human-readable error message without secrets
        *,
        status_code: int = 400,  # HTTP status code corresponding to the failure
        rpc_code: int = -32000,  # JSON-RPC 2.0 error code corresponding to the failure
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.rpc_code = rpc_code


@dataclass(frozen=True)
class ProvenanceContext:
    """Caller run provenance metadata propagated to downstream MahaCata services."""

    parent_run: str  # Calling run ID recorded as parent_run by downstream services
    experiment_id: str = ""  # Optional owning experiment identifier
    experiment_pin: str = ""  # Optional pinned experiment:// URI
    app_uri: str = ""  # Optional calling app:// URI
    project_uri: str = ""  # Optional calling project:// URI (used for allowed_callers ACL checks)
    profile_pin: str = ""  # Optional pinned profile:// URI governing the caller
    traceparent: str = ""  # Optional W3C traceparent header value
    tracestate: str = ""  # Optional W3C tracestate header value


def _check_header_val(val: str, name: str) -> str:
    """Reject CR, LF, or NUL bytes in outbound HTTP header values."""
    if any(ch in val for ch in ("\r", "\n", "\x00")):
        raise McpGatewayError(f"provenance header {name} contains forbidden control characters")
    return val


def _canonical_provenance_payload(headers: Mapping[str, str]) -> bytes:
    """Serialize signed provenance header fields in canonical JSON order for HMAC signing."""
    lowered = {k.lower(): v for k, v in headers.items()}
    ordered = {name: lowered.get(name.lower(), "") for name in _SIGNED_PROVENANCE_FIELDS}
    return json.dumps(ordered, sort_keys=True, separators=(",", ":")).encode("utf-8")


def sign_provenance_headers(
    provenance: ProvenanceContext,  # Caller provenance metadata to sign
    *,
    grant_id: str,  # Authoritative Broker grant ID authorizing this call
    secret: bytes,  # Shared HMAC-SHA256 signing key (at least 16 bytes)
    ttl_seconds: int = 60,  # Signature lifetime in seconds
    now: float | None = None,  # Optional Unix timestamp override for deterministic tests
    jti: str | None = None,  # Optional anti-replay nonce override for deterministic tests
) -> dict[str, str]:  # Outbound HTTP headers including X-Mahacata-Provenance-Sig
    """Build signed MahaCata provenance and W3C trace headers for downstream services."""
    if not isinstance(secret, (bytes, bytearray)) or len(secret) < 16:
        raise McpGatewayError("provenance signing secret must be at least 16 bytes")
    if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, int) or ttl_seconds < 1:
        raise McpGatewayError("provenance ttl_seconds must be a positive integer")
    ts = time.time() if now is None else float(now)
    exp_str = str(int(ts) + ttl_seconds)
    nonce = jti if jti is not None else secrets.token_hex(16)
    headers: dict[str, str] = {
        PROVENANCE_HEADER_PARENT_RUN: _check_header_val(provenance.parent_run, PROVENANCE_HEADER_PARENT_RUN),
        PROVENANCE_HEADER_EXPERIMENT_ID: _check_header_val(provenance.experiment_id, PROVENANCE_HEADER_EXPERIMENT_ID),
        PROVENANCE_HEADER_EXPERIMENT_PIN: _check_header_val(
            provenance.experiment_pin, PROVENANCE_HEADER_EXPERIMENT_PIN
        ),
        PROVENANCE_HEADER_APP_URI: _check_header_val(provenance.app_uri, PROVENANCE_HEADER_APP_URI),
        PROVENANCE_HEADER_PROFILE_PIN: _check_header_val(provenance.profile_pin, PROVENANCE_HEADER_PROFILE_PIN),
        PROVENANCE_HEADER_GRANT_ID: _check_header_val(grant_id, PROVENANCE_HEADER_GRANT_ID),
        PROVENANCE_HEADER_EXP: _check_header_val(exp_str, PROVENANCE_HEADER_EXP),
        PROVENANCE_HEADER_JTI: _check_header_val(nonce, PROVENANCE_HEADER_JTI),
    }
    if provenance.traceparent:
        headers["traceparent"] = _check_header_val(provenance.traceparent, "traceparent")
    if provenance.tracestate:
        headers["tracestate"] = _check_header_val(provenance.tracestate, "tracestate")
    sig = hmac.new(bytes(secret), _canonical_provenance_payload(headers), hashlib.sha256).hexdigest()
    headers[PROVENANCE_HEADER_SIG] = f"v1={sig}"
    return headers


def verify_provenance_headers(
    headers: Mapping[str, str],  # Incoming HTTP headers from an upstream Broker Gateway
    secret: bytes,  # Shared HMAC-SHA256 verification key (at least 16 bytes)
    *,
    now: float | None = None,  # Optional Unix timestamp override for deterministic tests
    seen_jtis: set[str] | None = None,  # Optional mutable anti-replay nonce set
    max_seen_jtis: int = 10_000,  # Upper bound on retained anti-replay nonces before pruning
) -> dict[str, str]:  # Verified canonical provenance fields
    """Verify HMAC signature, expiry, and anti-replay nonce on incoming provenance headers."""
    if not isinstance(secret, (bytes, bytearray)) or len(secret) < 16:
        raise McpGatewayError("provenance verification secret must be at least 16 bytes", status_code=401)
    lowered = {k.lower(): str(v) for k, v in headers.items()}
    raw_sig = lowered.get(PROVENANCE_HEADER_SIG.lower(), "")
    if not raw_sig.startswith("v1="):
        raise McpGatewayError("missing or malformed X-Mahacata-Provenance-Sig header", status_code=401)
    expected_sig = hmac.new(bytes(secret), _canonical_provenance_payload(lowered), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(raw_sig[3:], expected_sig):
        raise McpGatewayError("invalid provenance HMAC signature", status_code=401)
    raw_exp = lowered.get(PROVENANCE_HEADER_EXP.lower(), "")
    try:
        exp_ts = int(raw_exp)
    except ValueError:
        raise McpGatewayError("invalid X-Mahacata-Provenance-Exp header", status_code=401) from None
    current = int(time.time() if now is None else now)
    if exp_ts <= current:
        raise McpGatewayError("provenance signature expired", status_code=401)
    jti = lowered.get(PROVENANCE_HEADER_JTI.lower(), "")
    if not jti:
        raise McpGatewayError("missing X-Mahacata-Provenance-Jti header", status_code=401)
    if seen_jtis is not None:
        if isinstance(max_seen_jtis, bool) or not isinstance(max_seen_jtis, int) or max_seen_jtis <= 0:
            raise McpGatewayError("max_seen_jtis must be a positive integer", status_code=500)
        with _JTI_LOCK:
            if jti in seen_jtis:
                raise McpGatewayError("replayed provenance nonce", status_code=401)
            set_key = id(seen_jtis)
            exp_map = _JTI_EXPIRIES.pop(set_key, None)
            if exp_map is None:
                if len(_JTI_EXPIRIES) >= _MAX_TRACKED_JTI_SETS:
                    # First purge tracked sets whose recorded nonces have all already expired.
                    expired_sets = [
                        sid
                        for sid, emap in list(_JTI_EXPIRIES.items())
                        if not emap or all(ts <= current for ts in emap.values())
                    ]
                    for sid in expired_sets:
                        _JTI_EXPIRIES.pop(sid, None)
                while len(_JTI_EXPIRIES) >= _MAX_TRACKED_JTI_SETS:
                    _JTI_EXPIRIES.pop(next(iter(_JTI_EXPIRIES)), None)
                exp_map = {}
            else:
                # Reconcile stale keys if a new set reused the id() of a garbage-collected set.
                stale = [k for k in exp_map if k not in seen_jtis]
                for k in stale:
                    exp_map.pop(k, None)
            _JTI_EXPIRIES[set_key] = exp_map
            if len(seen_jtis) >= max_seen_jtis:
                # Fail closed: only prune nonces with a known expiry <= current.
                expired = [k for k in list(seen_jtis) if (exp_val := exp_map.get(k)) is not None and exp_val <= current]
                for k in expired:
                    seen_jtis.discard(k)
                    exp_map.pop(k, None)
                if len(seen_jtis) >= max_seen_jtis:
                    raise McpGatewayError("provenance nonce store capacity exceeded", status_code=503)
            seen_jtis.add(jti)
            exp_map[jti] = exp_ts
    return {name: lowered.get(name.lower(), "") for name in _SIGNED_PROVENANCE_FIELDS}


class BuiltinMcpHandler(ABC):
    """Abstract interface for built-in host MCP services such as read-only ``provcat-ro``."""

    @abstractmethod
    def list_tools(
        self,
        session: BrokerGatewaySession,  # Active scoped run session
        manifest: McpManifest,  # Manifest for this built-in MCP server
    ) -> list[dict[str, Any]]:  # List of MCP tool descriptor dicts ({name, description, inputSchema})
        """Return the tool descriptors exposed by this built-in MCP handler."""

    @abstractmethod
    def call_tool(
        self,
        session: BrokerGatewaySession,  # Active scoped run session
        manifest: McpManifest,  # Manifest for this built-in MCP server
        tool_name: str,  # Authorized tool name to invoke
        arguments: Mapping[str, Any],  # Validated tool arguments mapping
    ) -> dict[str, Any]:  # MCP tools/call result dictionary
        """Execute one authorized tool call on this built-in MCP handler."""


def _caller_matches(allowed_callers: Sequence[str], provenance: ProvenanceContext | None) -> bool:
    """Return True when allowed_callers is empty or matches caller app_uri or project_uri."""
    if not allowed_callers:
        return True
    if provenance is None:
        return False
    candidates = [c for c in (provenance.app_uri, provenance.project_uri) if c]
    return any(fnmatch.fnmatchcase(cand, pat) for cand in candidates for pat in allowed_callers)


def _cap_value(val: Any, max_rows: int, depth: int) -> tuple[Any, bool]:
    """Recursively cap row lists across nested dicts, lists, and JSON text payloads."""
    if depth > 16:
        raise McpGatewayError(
            "MCP response exceeded maximum nesting depth for max_rows", status_code=502, rpc_code=-32002
        )
    if isinstance(val, list):
        new_list: list[Any] = []
        changed = False
        for elem in val:
            if isinstance(elem, (dict, list)):
                capped_elem, elem_changed = _cap_value(elem, max_rows, depth + 1)
                if elem_changed:
                    changed = True
                new_list.append(capped_elem)
            else:
                new_list.append(elem)
        return (new_list, True) if changed else (val, False)
    if not isinstance(val, dict):
        return val, False
    out = dict(val)
    changed = False
    for key in _CAP_LIST_KEYS:
        v = out.get(key)
        if isinstance(v, list):
            kept = v
            if len(v) > max_rows:
                out["total_rows"] = len(v)
                kept = v[:max_rows]
                out["truncated"] = True
                out["max_rows"] = max_rows
                changed = True
            capped_kept, sub_changed = _cap_value(kept, max_rows, depth + 1)
            out[key] = capped_kept
            if sub_changed:
                out["truncated"] = True
                out["max_rows"] = max_rows
                changed = True
    for key, v in list(out.items()):
        if key in (*_CAP_LIST_KEYS, "content"):
            continue
        if isinstance(v, (dict, list)):
            capped_sub, sub_changed = _cap_value(v, max_rows, depth + 1)
            if sub_changed:
                out[key] = capped_sub
                out["truncated"] = True
                out["max_rows"] = max_rows
                changed = True
    content = out.get("content")
    if isinstance(content, list):
        new_content: list[Any] = []
        content_changed = False
        for item in content:
            if isinstance(item, dict):
                cur_item = item
                item_changed = False
                if item.get("type") == "text" and isinstance(item.get("text"), str):
                    try:
                        parsed = json.loads(
                            item["text"], parse_constant=_reject_json_constant, parse_float=_parse_finite_float
                        )
                    except ValueError:
                        parsed = None
                    if isinstance(parsed, list):
                        if len(parsed) > max_rows:
                            kept_items, _ = _cap_value(parsed[:max_rows], max_rows, depth + 1)
                            capped_obj = {
                                "items": kept_items,
                                "total_rows": len(parsed),
                                "truncated": True,
                                "max_rows": max_rows,
                            }
                            cur_item = {**cur_item, "text": json.dumps(capped_obj, allow_nan=False)}
                            item_changed = True
                        else:
                            capped_items, inner_changed = _cap_value(parsed, max_rows, depth + 1)
                            if inner_changed:
                                cur_item = {**cur_item, "text": json.dumps(capped_items, allow_nan=False)}
                                item_changed = True
                    elif isinstance(parsed, dict):
                        capped_dict, inner_changed = _cap_value(parsed, max_rows, depth + 1)
                        if inner_changed:
                            cur_item = {**cur_item, "text": json.dumps(capped_dict, allow_nan=False)}
                            item_changed = True
                # Recurse into non-text content dicts and nested values without extra depth on flat dicts.
                if any(isinstance(v, (dict, list)) for v in cur_item.values()):
                    capped_extra, extra_changed = _cap_value(cur_item, max_rows, depth + 1)
                    if extra_changed:
                        cur_item = capped_extra
                        item_changed = True
                if item_changed:
                    content_changed = True
                new_content.append(cur_item)
            elif isinstance(item, list):
                capped_list, list_changed = _cap_value(item, max_rows, depth + 1)
                if list_changed:
                    content_changed = True
                new_content.append(capped_list)
            else:
                new_content.append(item)
        if content_changed:
            out["content"] = new_content
            out["truncated"] = True
            out["max_rows"] = max_rows
            changed = True
    return out, changed


def _apply_max_rows(result: Any, max_rows: int | None, *, _depth: int = 0) -> Any:
    """Cap row lists in structured MCP tool responses (including nested dicts/lists) when max_rows is configured."""
    if max_rows is None:
        return result
    capped, _ = _cap_value(result, max_rows, _depth)
    return capped


class _RejectRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Block upstream HTTP redirects so host-injected auth headers are never forwarded elsewhere."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001, ANN201
        """Reject any HTTP redirect from an upstream MCP server."""
        raise McpGatewayError(f"upstream MCP redirect ({code}) rejected", status_code=502, rpc_code=-32002)


class _PinnedHTTPConnection(http.client.HTTPConnection):
    """HTTPConnection that dials a pre-validated pinned IP to prevent DNS-rebinding TOCTOU."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        pinned_ips: tuple[str, ...],
        timeout: float,
    ) -> None:
        super().__init__(host, port=port, timeout=timeout)
        self._pinned_ips = pinned_ips

    def connect(self) -> None:
        """Connect TCP directly to one of the pre-validated IP addresses."""
        last_err: OSError | None = None
        for ip_str in self._pinned_ips:
            try:
                self.sock = socket.create_connection((ip_str, self.port), self.timeout)
                return
            except OSError as exc:
                last_err = exc
        raise last_err if last_err is not None else OSError("no validated upstream IP available")


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    """HTTPSConnection that dials a pre-validated pinned IP while preserving TLS SNI and cert hostname check."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        pinned_ips: tuple[str, ...],
        timeout: float,
        context: ssl.SSLContext | None = None,
    ) -> None:
        super().__init__(host, port=port, timeout=timeout, context=context or ssl.create_default_context())
        self._pinned_ips = pinned_ips

    def connect(self) -> None:
        """Connect TCP to a pre-validated IP and wrap TLS with server_hostname set to the logical host."""
        last_err: OSError | None = None
        raw_sock: socket.socket | None = None
        for ip_str in self._pinned_ips:
            try:
                raw_sock = socket.create_connection((ip_str, self.port), self.timeout)
                break
            except OSError as exc:
                last_err = exc
        if raw_sock is None:
            raise last_err if last_err is not None else OSError("no validated upstream IP available")
        try:
            self.sock = self._context.wrap_socket(raw_sock, server_hostname=self.host)
        except Exception:
            with contextlib.suppress(OSError):
                raw_sock.close()
            raise


def _effective_telemetry_level(ctx: RunContext) -> str:
    """Return the effective evidence visibility tier (names, usage, or bodies) for ``ctx``."""
    tel = getattr(ctx, "telemetry", None)
    pol = getattr(tel, "policy", None)
    if pol is None:
        return "usage"
    dests = getattr(pol, "destinations", None)
    if not isinstance(dests, Mapping) or not dests:
        return "names"
    all_levels = [d.receives for d in dests.values() if getattr(d, "receives", None) in _TELEMETRY_LEVELS]
    if all_levels:
        return max(all_levels, key=_TELEMETRY_LEVELS.index)
    return "names"


def _normalize_llm_upstream_url(base_url: str, upstream_path: str) -> str:
    """Join an upstream provider base URL and allowlisted ``/v1/...`` path without duplicating ``/v1``."""
    parsed = urllib.parse.urlsplit(base_url.strip())
    if parsed.query or parsed.fragment:
        raise McpGatewayError("upstream LLM base_url must not contain query or fragment", status_code=502)
    path = parsed.path.rstrip("/")
    if path.endswith("/v1") and upstream_path.startswith("/v1/"):
        path = path[:-3]
    joined_path = f"{path}{upstream_path}"
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, joined_path, "", ""))


def _int_or_none(val: Any) -> int | None:
    """Return a non-negative integer when ``val`` is an int (excluding bool), else None."""
    if isinstance(val, int) and not isinstance(val, bool) and val >= 0:
        return val
    return None


def _extract_json_llm_usage(
    provider: str, payload: Any
) -> tuple[int | None, int | None, int | None, str | None, list[str]]:
    """Extract (input_tokens, output_tokens, cached_tokens, finish_reason, tool_call_ids) from JSON LLM responses."""
    if not isinstance(payload, dict):
        return None, None, None, None, []
    in_tok: int | None = None
    out_tok: int | None = None
    cached_tok: int | None = None
    finish: str | None = None
    tool_ids: list[str] = []
    usage = payload.get("usage")
    if isinstance(usage, dict):
        if provider == "anthropic":
            in_tok = _int_or_none(usage.get("input_tokens"))
            c_create = _int_or_none(usage.get("cache_creation_input_tokens"))
            if c_create is not None and c_create > 0:
                in_tok = (in_tok or 0) + c_create
            out_tok = _int_or_none(usage.get("output_tokens"))
            c_read = _int_or_none(usage.get("cache_read_input_tokens"))
            if c_read is not None:
                cached_tok = c_read
        else:
            in_tok = _int_or_none(usage.get("prompt_tokens"))
            if in_tok is None:
                in_tok = _int_or_none(usage.get("input_tokens"))
            out_tok = _int_or_none(usage.get("completion_tokens"))
            if out_tok is None:
                out_tok = _int_or_none(usage.get("output_tokens"))
            for det_key in ("prompt_tokens_details", "input_tokens_details"):
                det = usage.get(det_key)
                if isinstance(det, dict):
                    ct = _int_or_none(det.get("cached_tokens"))
                    if ct is not None:
                        cached_tok = ct
                        break
    if provider == "anthropic":
        sr = payload.get("stop_reason")
        if isinstance(sr, str) and sr:
            finish = sr
        content = payload.get("content")
        if isinstance(content, list):
            for block in content:
                if isinstance(block, dict) and block.get("type") == "tool_use":
                    tid = block.get("id")
                    if isinstance(tid, str) and tid:
                        tool_ids.append(tid)
    else:
        choices = payload.get("choices")
        if isinstance(choices, list) and choices:
            first = choices[0]
            if isinstance(first, dict):
                fr = first.get("finish_reason")
                if isinstance(fr, str) and fr:
                    finish = fr
                msg = first.get("message")
                if isinstance(msg, dict) and isinstance(msg.get("tool_calls"), list):
                    for tc in msg["tool_calls"]:
                        if isinstance(tc, dict) and isinstance(tc.get("id"), str) and tc["id"]:
                            tool_ids.append(tc["id"])
        else:
            status = payload.get("status")
            if isinstance(status, str) and status:
                finish = status
            out_items = payload.get("output")
            if isinstance(out_items, list):
                for item in out_items:
                    if isinstance(item, dict) and item.get("type") == "function_call":
                        cid = item.get("call_id") or item.get("id")
                        if isinstance(cid, str) and cid:
                            tool_ids.append(cid)
    return in_tok, out_tok, cached_tok, finish, tool_ids


class _SseUsageAccumulator:
    """Incremental SSE parser capturing token usage, finish reason, and tool call IDs without full buffering."""

    def __init__(self, provider: str) -> None:
        self.provider = provider
        self.input_tokens: int | None = None
        self.output_tokens: int | None = None
        self.cached_tokens: int | None = None
        self.cache_creation_tokens: int | None = None
        self.finish_reason: str | None = None
        self.tool_call_ids: list[str] = []
        self._buf = bytearray()
        self._data_lines: list[str] = []
        self._discarding_line = False

    def feed(self, chunk: bytes) -> None:
        """Feed raw upstream SSE bytes and parse any complete SSE events."""
        self._buf.extend(chunk)
        while True:
            nl = self._buf.find(b"\n")
            if nl < 0:
                # Cap runaway single-line buffer at 1 MiB to keep streaming memory bounded.
                if len(self._buf) > 1024 * 1024:
                    self._buf.clear()
                    self._discarding_line = True
                break
            if self._discarding_line:
                del self._buf[: nl + 1]
                self._discarding_line = False
                continue
            raw_line = bytes(self._buf[:nl]).rstrip(b"\r")
            del self._buf[: nl + 1]
            line = raw_line.decode("utf-8", errors="replace")
            if not line:
                self._flush_event()
            elif line.startswith("data:"):
                self._data_lines.append(line[5:].lstrip(" "))

    def finish(self) -> None:
        """Flush any trailing buffered SSE event on stream EOF or disconnect."""
        if self._discarding_line:
            self._buf.clear()
            self._discarding_line = False
        elif self._buf:
            tail = bytes(self._buf).rstrip(b"\r").decode("utf-8", errors="replace")
            self._buf.clear()
            if tail.startswith("data:"):
                self._data_lines.append(tail[5:].lstrip(" "))
        self._flush_event()

    def _add_tool_id(self, tid: Any) -> None:
        """Append a unique non-empty tool-call identifier."""
        if isinstance(tid, str) and tid and tid not in self.tool_call_ids:
            self.tool_call_ids.append(tid)

    def _flush_event(self) -> None:
        """Parse one completed SSE ``data:`` payload and update usage counters."""
        if not self._data_lines:
            return
        data_text = "\n".join(self._data_lines).strip()
        self._data_lines.clear()
        if not data_text or data_text == "[DONE]":
            return
        try:
            ev = json.loads(data_text)
        except ValueError:
            return
        if not isinstance(ev, dict):
            return
        if self.provider == "anthropic":
            ev_type = ev.get("type")
            if ev_type == "message_start" and isinstance(ev.get("message"), dict):
                usage = ev["message"].get("usage")
                if isinstance(usage, dict):
                    it = _int_or_none(usage.get("input_tokens"))
                    if it is not None:
                        self.input_tokens = it
                    ot = _int_or_none(usage.get("output_tokens"))
                    if ot is not None:
                        self.output_tokens = ot
                    ct = _int_or_none(usage.get("cache_read_input_tokens"))
                    if ct is not None:
                        self.cached_tokens = ct
                    cc = _int_or_none(usage.get("cache_creation_input_tokens"))
                    if cc is not None:
                        self.cache_creation_tokens = cc
            elif ev_type == "message_delta":
                delta = ev.get("delta")
                if isinstance(delta, dict) and isinstance(delta.get("stop_reason"), str) and delta["stop_reason"]:
                    self.finish_reason = delta["stop_reason"]
                usage = ev.get("usage")
                if isinstance(usage, dict):
                    ot = _int_or_none(usage.get("output_tokens"))
                    if ot is not None:
                        self.output_tokens = ot
                    it = _int_or_none(usage.get("input_tokens"))
                    if it is not None:
                        self.input_tokens = it
                    ct = _int_or_none(usage.get("cache_read_input_tokens"))
                    if ct is not None:
                        self.cached_tokens = ct
                    cc = _int_or_none(usage.get("cache_creation_input_tokens"))
                    if cc is not None:
                        self.cache_creation_tokens = cc
            elif ev_type == "content_block_start" and isinstance(ev.get("content_block"), dict):
                cb = ev["content_block"]
                if cb.get("type") == "tool_use":
                    self._add_tool_id(cb.get("id"))
        else:
            ev_type = ev.get("type")
            if ev_type in ("response.completed", "response.incomplete") and isinstance(ev.get("response"), dict):
                in_t, out_t, c_t, fin, tids = _extract_json_llm_usage("openai", ev["response"])
                if in_t is not None:
                    self.input_tokens = in_t
                if out_t is not None:
                    self.output_tokens = out_t
                if c_t is not None:
                    self.cached_tokens = c_t
                if fin is not None:
                    self.finish_reason = fin
                for tid in tids:
                    self._add_tool_id(tid)
                return
            if ev_type == "response.output_item.added" and isinstance(ev.get("item"), dict):
                item = ev["item"]
                if item.get("type") == "function_call":
                    self._add_tool_id(item.get("call_id") or item.get("id"))
                return
            usage = ev.get("usage")
            if isinstance(usage, dict):
                in_t, out_t, c_t, _, _ = _extract_json_llm_usage("openai", {"usage": usage})
                if in_t is not None:
                    self.input_tokens = in_t
                if out_t is not None:
                    self.output_tokens = out_t
                if c_t is not None:
                    self.cached_tokens = c_t
            choices = ev.get("choices")
            if isinstance(choices, list) and choices:
                c0 = choices[0]
                if isinstance(c0, dict):
                    fr = c0.get("finish_reason")
                    if isinstance(fr, str) and fr:
                        self.finish_reason = fr
                    delta = c0.get("delta")
                    if isinstance(delta, dict) and isinstance(delta.get("tool_calls"), list):
                        for tc in delta["tool_calls"]:
                            if isinstance(tc, dict):
                                self._add_tool_id(tc.get("id"))


def _is_secret_attr_key(key: str) -> bool:
    """Return True when an attribute or header name looks like a credential or secret (preserving *_tokens usage)."""
    low = key.strip().lower().replace("-", "_")
    if any(phrase in low for phrase in _SECRET_ATTR_PHRASES):
        return True
    segments = [seg for seg in re.split(r"[^a-z0-9]+", low) if seg]
    return any(seg in _SECRET_ATTR_SEGMENTS for seg in segments)


def _decode_otlp_any_value(raw: Any, *, _depth: int = 0) -> Any:
    """Decode an OTLP JSON AnyValue object into plain JSON values while scrubbing secret keys."""
    if _depth > 12:
        return None
    if not isinstance(raw, dict):
        return raw
    if "stringValue" in raw:
        return str(raw["stringValue"])
    if "boolValue" in raw:
        return bool(raw["boolValue"])
    if "intValue" in raw:
        try:
            return int(raw["intValue"])
        except (TypeError, ValueError):
            return None
    if "doubleValue" in raw:
        try:
            fv = float(raw["doubleValue"])
            return fv if math.isfinite(fv) else None
        except (TypeError, ValueError):
            return None
    if "bytesValue" in raw:
        return str(raw["bytesValue"])
    if "arrayValue" in raw and isinstance(raw["arrayValue"], dict):
        vals = raw["arrayValue"].get("values")
        if isinstance(vals, list):
            return [_decode_otlp_any_value(v, _depth=_depth + 1) for v in vals]
        return []
    if "kvlistValue" in raw and isinstance(raw["kvlistValue"], dict):
        vals = raw["kvlistValue"].get("values")
        if isinstance(vals, list):
            return _decode_otlp_kv_list(vals, _depth=_depth + 1)
        return {}
    return None


def _decode_otlp_kv_list(items: Any, *, _depth: int = 0) -> dict[str, Any]:
    """Decode a list of OTLP KeyValue dicts, dropping any secret-like attribute keys."""
    if not isinstance(items, list) or _depth > 12:
        return {}
    out: dict[str, Any] = {}
    for entry in items:
        if not isinstance(entry, dict):
            continue
        k = entry.get("key")
        if not isinstance(k, str) or not k:
            continue
        if _is_secret_attr_key(k):
            continue
        out[k] = _decode_otlp_any_value(entry.get("value"), _depth=_depth + 1)
    return out


def _parse_int_ns(raw: Any) -> int | None:
    """Parse an OTLP nanosecond timestamp (int or decimal string) safely."""
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    if isinstance(raw, str) and raw.strip().isdigit():
        return int(raw.strip())
    return None


def _read_http_body(headers: Any, rfile: Any, *, max_bytes: int, timeout: float | None = None) -> bytes:
    """Read an HTTP request body supporting Content-Length or Transfer-Encoding: chunked with strict caps."""
    deadline = (time.monotonic() + float(timeout)) if timeout is not None else None

    def _check_deadline() -> None:
        """Raise HTTP 408 when reading the request body exceeds the configured timeout."""
        if deadline is not None and time.monotonic() > deadline:
            raise McpGatewayError("request body read timed out", status_code=408)

    te_headers = headers.get_all("Transfer-Encoding") or []
    cl_headers = headers.get_all("Content-Length") or []
    if te_headers and cl_headers:
        raise McpGatewayError("conflicting Transfer-Encoding and Content-Length headers", status_code=400)
    if te_headers:
        if len(te_headers) > 1:
            raise McpGatewayError("multiple Transfer-Encoding headers are not supported", status_code=400)
        te_val = te_headers[0].strip().lower()
        if te_val != "chunked":
            raise McpGatewayError("only Transfer-Encoding: chunked is supported", status_code=501)
        chunks: list[bytes] = []
        total = 0
        while True:
            _check_deadline()
            size_line = rfile.readline(65)
            if not size_line or not size_line.endswith(b"\r\n") or len(size_line) > 64:
                raise McpGatewayError("invalid chunked transfer encoding", status_code=400)
            size_hex = size_line[:-2].split(b";", 1)[0].strip()
            if not size_hex:
                raise McpGatewayError("missing chunk size in chunked body", status_code=400)
            if not _CHUNK_HEX_RE.fullmatch(size_hex):
                raise McpGatewayError("invalid chunk size in chunked body", status_code=400)
            chunk_len = int(size_hex, 16)
            if chunk_len == 0:
                trailer_count = 0
                while True:
                    _check_deadline()
                    tline = rfile.readline(4097)
                    if not tline or not tline.endswith(b"\r\n") or len(tline) > 4096:
                        raise McpGatewayError("invalid chunked trailer", status_code=400)
                    if tline == b"\r\n":
                        break
                    trailer_count += 1
                    if trailer_count > 64:
                        raise McpGatewayError("too many chunked trailers", status_code=400)
                break
            if total + chunk_len > max_bytes:
                raise McpGatewayError("request body exceeds gateway limit", status_code=413)
            remaining = chunk_len
            while remaining > 0:
                _check_deadline()
                piece = rfile.read(remaining)
                if not piece:
                    raise McpGatewayError("incomplete chunked request body", status_code=400)
                chunks.append(piece)
                remaining -= len(piece)
            total += chunk_len
            _check_deadline()
            crlf = rfile.read(2)
            if crlf != b"\r\n":
                raise McpGatewayError("missing CRLF after chunk payload", status_code=400)
        return b"".join(chunks)

    if len(cl_headers) > 1:
        raise McpGatewayError("duplicate Content-Length header", status_code=400)
    raw_cl = cl_headers[0] if cl_headers else None
    if raw_cl is None:
        return b""
    clean_cl = raw_cl.strip()
    if not clean_cl or not clean_cl.isascii() or not clean_cl.isdigit():
        raise McpGatewayError("invalid Content-Length", status_code=400)
    length = int(clean_cl)
    if length > max_bytes:
        raise McpGatewayError("request body exceeds gateway limit", status_code=413)
    buf: list[bytes] = []
    remaining = length
    while remaining > 0:
        _check_deadline()
        piece = rfile.read(remaining)
        if not piece:
            break
        buf.append(piece)
        remaining -= len(piece)
    raw = b"".join(buf)
    if length and len(raw) != length:
        raise McpGatewayError("incomplete request body", status_code=400)
    return raw


@dataclass
class BrokerGatewaySession:
    """Scoped per-run Broker Gateway session holding only authorized MCP servers."""

    execution_id: str  # Unique execution identifier bound to this session
    ctx: RunContext  # Host RunContext receiving authoritative observed evidence events
    broker: Broker  # Run Broker enforcing ProfilePolicy and recording access grants
    servers: Mapping[str, McpManifest]  # Allowed canonical mcp:// URI -> McpManifest mapping
    bearer_token: str = field(default_factory=lambda: secrets.token_urlsafe(32))  # Per-run sandbox bearer secret
    secrets_manager: SecretsManager | None = None  # Host SecretsManager for upstream credential injection
    provenance: ProvenanceContext | None = None  # Optional caller provenance metadata
    provenance_secret: bytes | None = None  # Optional HMAC key used when propagate_provenance is True
    server_auth_uris: Mapping[str, str] = field(default_factory=dict)  # Canonical URI -> original authorized URI
    allowed_model_manifests: Mapping[str, ModelManifest] = field(default_factory=dict)  # Pre-authorized LLM manifests
    llm_rate_limit_rpm: int = DEFAULT_LLM_RATE_LIMIT_RPM  # Rolling 60s LLM proxy request limit per session
    otlp_rate_limit_rpm: int = DEFAULT_OTLP_RATE_LIMIT_RPM  # Rolling 60s OTLP batch ingest limit per session
    _closed: bool = field(default=False, init=False, repr=False)
    _emit_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _rate_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _call_times: dict[str, deque[float]] = field(default_factory=dict, init=False, repr=False)

    @property
    def closed(self) -> bool:  # True once unregister_session has closed this session
        """Return True when this session has been unregistered and closed."""
        return self._closed

    def __post_init__(self) -> None:
        if (
            not isinstance(self.bearer_token, str)
            or len(self.bearer_token) < 16
            or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in self.bearer_token)
        ):
            raise McpGatewayError(
                "broker bearer_token must be at least 16 printable non-whitespace characters", status_code=500
            )
        self.allowed_model_manifests = MappingProxyType(dict(self.allowed_model_manifests))

    def __repr__(self) -> str:
        """Return a safe representation that never exposes bearer_token or provenance_secret."""
        return (
            f"BrokerGatewaySession(execution_id={self.execution_id!r}, "
            f"run_id={self.ctx.run_id!r}, servers={sorted(self.servers)!r}, "
            f"llm_models={sorted(self.allowed_model_manifests)!r})"
        )

    def emit_event(
        self,
        kind: str,  # Evidence event type to record
        source: str,  # Component name recorded on the event
        *,
        refs: list[str],  # Referenced catalog or run URIs
        data: dict[str, Any],  # Structured event metadata dictionary
        payload: dict[str, Any] | None = None,  # Optional content-addressed payload dictionary
        confidence: str = "observed",  # Provenance confidence level (observed or parsed)
    ) -> None:  # Records an event under the session lock
        """Emit a ``provevi`` event synchronized with ``unregister_session()``."""
        with self._emit_lock:
            if self._closed:
                raise McpGatewayError("broker session is closed", status_code=401, rpc_code=-32001)
            try:
                if payload is not None:
                    self.ctx.recorder.emit(kind, source, refs=refs, data=data, payload=payload, confidence=confidence)
                else:
                    self.ctx.recorder.emit(kind, source, refs=refs, data=data, confidence=confidence)
            except ProveviError:
                raise McpGatewayError("broker session recorder is closed", status_code=401, rpc_code=-32001) from None

    def emit_observed(
        self,
        kind: str,  # Evidence event type to record
        source: str,  # Component name recorded on the event
        *,
        refs: list[str],  # Referenced catalog or run URIs
        data: dict[str, Any],  # Structured event metadata dictionary
        payload: dict[str, Any] | None = None,  # Optional content-addressed payload dictionary
    ) -> None:  # Records an observed event under the session lock
        """Emit an observed ``provevi`` event synchronized with ``unregister_session()``."""
        self.emit_event(kind, source, refs=refs, data=data, payload=payload, confidence="observed")

    def emit_parsed(
        self,
        kind: str,  # Evidence event type to record
        source: str,  # Component name recorded on the event
        *,
        refs: list[str],  # Referenced catalog or run URIs
        data: dict[str, Any],  # Structured event metadata dictionary
        payload: dict[str, Any] | None = None,  # Optional content-addressed payload dictionary
    ) -> None:  # Records a parsed event under the session lock
        """Emit a parsed ``provevi`` event synchronized with ``unregister_session()``."""
        self.emit_event(kind, source, refs=refs, data=data, payload=payload, confidence="parsed")

    def request_access(
        self,
        uri: str,  # Catalog URI to authorize via the run Broker
        mode: str,  # Access mode such as pinned_read
        *,
        purpose: str,  # Purpose label recorded on access events
    ) -> Any:  # Granted Access Grant object; raises McpGatewayError on deny or closed session
        """Authorize a URI via the run Broker while holding the session emission lock."""
        from .access import AccessDenied

        with self._emit_lock:
            if self._closed:
                raise McpGatewayError("broker session is closed", status_code=401, rpc_code=-32001)
            try:
                return self.broker.request(self.ctx, uri, mode, purpose=purpose)
            except AccessDenied as exc:
                raise McpGatewayError(
                    f"access denied for {uri}: {exc.grant.reason}", status_code=403, rpc_code=-32001
                ) from None
            except ProveviError:
                raise McpGatewayError("broker session recorder is closed", status_code=401, rpc_code=-32001) from None

    def check_rate_limit(
        self,
        server_uri: str,  # Canonical mcp:// server URI to rate-limit
        rpm: int,  # Maximum calls permitted per rolling 60-second window
        *,
        now: float | None = None,  # Optional monotonic timestamp override for deterministic tests
    ) -> bool:  # True when call is permitted and recorded; False when rate limit is exceeded
        """Record a call timestamp when below rpm in the rolling 60-second window, else return False."""
        ts = time.monotonic() if now is None else float(now)
        cutoff = ts - 60.0
        with self._rate_lock:
            bucket = self._call_times.setdefault(server_uri, deque())
            while bucket and bucket[0] <= cutoff:
                bucket.popleft()
            if len(bucket) >= rpm:
                return False
            bucket.append(ts)
            return True


def _sha256_json(obj: Any) -> str:
    """Compute a deterministic SHA-256 digest of a JSON-serializable object."""
    try:
        raw = json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str, allow_nan=False).encode("utf-8")
    except (ValueError, TypeError) as exc:
        raise McpGatewayError(
            f"JSON payload contains non-standard float or unserializable value: {exc}", status_code=400
        ) from None
    return hashlib.sha256(raw).hexdigest()


class BrokerGateway:
    """Central host Broker Gateway mediating Streamable HTTP WebMCP calls for active runs."""

    def __init__(
        self,
        *,
        builtin_handlers: Mapping[str, BuiltinMcpHandler] | None = None,  # Built-in handler name -> implementation
        allow_http_loopback: bool = False,  # Permit http:// upstreams on loopback hosts for local testing
        upstream_caller: _UpstreamCaller | None = None,  # Optional custom upstream transport callable for unit tests
        max_llm_request_bytes: int = MAX_LLM_REQUEST_BYTES,  # Maximum bytes accepted for one LLM proxy POST body
        max_llm_response_bytes: int = MAX_LLM_RESPONSE_BYTES,  # Maximum bytes forwarded for one LLM proxy response
        max_otlp_request_bytes: int = MAX_OTLP_REQUEST_BYTES,  # Maximum bytes accepted for one OTLP JSON batch
        max_otlp_spans_per_batch: int = MAX_OTLP_SPANS_PER_BATCH,  # Maximum spans accepted in one OTLP batch
        llm_request_timeout: float = DEFAULT_LLM_REQUEST_TIMEOUT,  # Upstream timeout for LLM requests and streams
    ) -> None:
        self._sessions: dict[str, BrokerGatewaySession] = {}
        self._lock = threading.Lock()
        self._builtins: dict[str, BuiltinMcpHandler] = dict(builtin_handlers or {})
        self.allow_http_loopback = allow_http_loopback
        self._upstream_caller = upstream_caller
        self.max_llm_request_bytes = max_llm_request_bytes
        self.max_llm_response_bytes = max_llm_response_bytes
        self.max_otlp_request_bytes = max_otlp_request_bytes
        self.max_otlp_spans_per_batch = max_otlp_spans_per_batch
        self.llm_request_timeout = llm_request_timeout

    def register_builtin(
        self,
        name: str,  # Built-in handler identifier referenced by mcp.yaml builtin field
        handler: BuiltinMcpHandler,  # Handler implementing list_tools and call_tool
    ) -> None:  # Registers handler in the gateway
        """Register a built-in host MCP handler."""
        with self._lock:
            self._builtins[name] = handler

    def _get_builtin(self, name: str) -> BuiltinMcpHandler | None:
        """Look up a registered built-in handler under the gateway lock."""
        with self._lock:
            return self._builtins.get(name)

    def register_session(
        self,
        execution_id: str,  # Unique execution identifier for URL scoping
        ctx: RunContext,  # Host RunContext owning the evidence recorder
        broker: Broker,  # Run Broker enforcing ProfilePolicy and access grants
        servers: Mapping[str, McpManifest],  # Candidate canonical mcp:// URI -> McpManifest mapping
        *,
        secrets_manager: SecretsManager | None = None,  # Optional host SecretsManager (defaults to broker's)
        provenance: ProvenanceContext | None = None,  # Optional caller provenance metadata
        provenance_secret: bytes | None = None,  # Optional HMAC signing key for propagate_provenance servers
        bearer_token: str | None = None,  # Optional explicit bearer token; None generates a 256-bit secret
        # Authorized LLM model manifests for proxy requests
        allowed_model_manifests: Mapping[str, ModelManifest] | Sequence[ModelManifest] | None = None,
        llm_rate_limit_rpm: int = DEFAULT_LLM_RATE_LIMIT_RPM,  # Per-session LLM proxy RPM limit
        otlp_rate_limit_rpm: int = DEFAULT_OTLP_RATE_LIMIT_RPM,  # Per-session OTLP ingest RPM limit
    ) -> BrokerGatewaySession:  # Registered session containing only policy-permitted servers and LLM manifests
        """Register a run session whose namespace exposes only authorized MCP servers."""
        eff_prov = provenance or ProvenanceContext(parent_run=ctx.run_id)
        eff_secrets = secrets_manager if secrets_manager is not None else broker.secrets_manager
        allowed_servers: dict[str, McpManifest] = {}
        auth_uris: dict[str, str] = {}
        seen_clean: dict[str, str] = {}
        for uri, manifest in servers.items():
            clean_uri = uri.split("?", 1)[0].rstrip("/")
            if clean_uri in seen_clean and seen_clean[clean_uri] != uri:
                raise McpGatewayError(
                    f"conflicting MCP URIs registered for {clean_uri!r}: {seen_clean[clean_uri]!r} vs {uri!r}",
                    status_code=400,
                )
            seen_clean[clean_uri] = uri
            refs = [uri] + ([manifest.pinned_uri] if manifest.pinned_uri else [])
            mode = "retrieval" if manifest.policy.read_only else "api"
            if not _caller_matches(manifest.policy.allowed_callers, eff_prov):
                ctx.recorder.emit(
                    "access_denied",
                    f"mcp:{manifest.name}",
                    refs=refs,
                    data={"server_uri": uri, "mode": mode, "reason": "caller not in mcp.yaml allowed_callers"},
                    confidence="observed",
                )
                continue
            ctx.recorder.emit(
                "access_requested",
                f"mcp:{manifest.name}",
                refs=refs,
                data={"mode": mode, "purpose": "mcp_session_register"},
                confidence="observed",
            )
            grant = broker.authorize_mcp(ctx, uri, mode=mode, purpose="mcp_session_register")
            if grant.granted and mode == "api" and any(p.db_read_only for p in broker.effective_profiles()):
                ctx.recorder.emit(
                    "access_denied",
                    f"mcp:{manifest.name}",
                    refs=refs,
                    data={
                        "server_uri": uri,
                        "mode": mode,
                        "reason": "profile enforces db_read_only; mutating MCP mode 'api' is denied",
                    },
                    confidence="observed",
                )
                continue
            ctx.recorder.emit(
                "access_granted" if grant.granted else "access_denied",
                f"mcp:{manifest.name}",
                refs=refs,
                data=grant.as_dict(),
                confidence="observed",
            )
            if grant.granted:
                allowed_servers[clean_uri] = manifest
                auth_uris[clean_uri] = uri
        model_map: dict[str, ModelManifest] = {}
        if allowed_model_manifests is not None:
            raw_items: list[tuple[str | None, ModelManifest]] = (
                list(allowed_model_manifests.items())
                if isinstance(allowed_model_manifests, Mapping)
                else [(None, m) for m in allowed_model_manifests]
            )
            for key_opt, m_man in raw_items:
                if not isinstance(m_man, ModelManifest):
                    raise McpGatewayError(
                        "allowed_model_manifests values must be ModelManifest instances", status_code=400
                    )
                keys = [m_man.pinned_model_id]
                if m_man.uri:
                    keys.append(m_man.uri.split("?", 1)[0].rstrip("/"))
                if m_man.pinned_uri:
                    keys.append(m_man.pinned_uri.strip())
                if key_opt:
                    keys.append(key_opt.strip())
                for k in keys:
                    if not k:
                        continue
                    prev = model_map.get(k)
                    if prev is not None and prev != m_man:
                        raise McpGatewayError(f"conflicting ModelManifest registered for key {k!r}", status_code=400)
                    model_map[k] = m_man
        token = bearer_token if bearer_token is not None else secrets.token_urlsafe(32)
        session = BrokerGatewaySession(
            execution_id=execution_id,
            ctx=ctx,
            broker=broker,
            servers=allowed_servers,
            bearer_token=token,
            secrets_manager=eff_secrets,
            provenance=eff_prov,
            provenance_secret=provenance_secret,
            server_auth_uris=auth_uris,
            allowed_model_manifests=model_map,
            llm_rate_limit_rpm=llm_rate_limit_rpm,
            otlp_rate_limit_rpm=otlp_rate_limit_rpm,
        )
        with self._lock:
            self._sessions[execution_id] = session
        return session

    def unregister_session(
        self,
        execution_id: str,  # Execution identifier to remove when the run finishes
    ) -> None:  # Removes the session if registered
        """Remove a finished run's session and invalidate its bearer token."""
        with self._lock:
            session = self._sessions.pop(execution_id, None)
        if session is not None:
            with session._emit_lock:
                session._closed = True

    def _emit_observed(
        self,
        session: BrokerGatewaySession,
        kind: str,
        source: str,
        *,
        refs: list[str],
        data: dict[str, Any],
        payload: dict[str, Any] | None = None,
    ) -> None:
        """Emit an observed provevi event synchronized with unregister_session()."""
        session.emit_observed(kind, source, refs=refs, data=data, payload=payload)

    def authenticate(
        self,
        execution_id: str,  # Execution identifier from the request path
        authorization_header: str | None,  # Raw Authorization header value ("Bearer <token>")
    ) -> BrokerGatewaySession:  # Authenticated session; raises McpGatewayError(401) on failure
        """Validate the per-run bearer token for execution_id in constant time."""
        return self.authenticate_headers(
            execution_id,
            {"Authorization": authorization_header} if authorization_header is not None else {},
            allow_api_key=False,
        )

    def authenticate_headers(
        self,
        execution_id: str,  # Execution identifier from the request path
        headers: Any,  # Request headers mapping, HTTPMessage (with get_all), or (name, value) pairs
        *,
        allow_api_key: bool = False,  # Also accept x-api-key header for Anthropic SDK requests
    ) -> BrokerGatewaySession:  # Authenticated session; raises McpGatewayError(401) on failure
        """Validate the per-run session token from Authorization Bearer (or x-api-key) in constant time."""
        with self._lock:
            session = self._sessions.get(execution_id)
        if session is None or session.closed:
            raise McpGatewayError("unauthorized broker session", status_code=401, rpc_code=-32001)
        auth_vals: list[str] = []
        api_key_vals: list[str] = []
        if hasattr(headers, "get_all"):
            auth_vals = [v for v in (headers.get_all("Authorization") or []) if isinstance(v, str)]
            api_key_vals = [v for v in (headers.get_all("x-api-key") or []) if isinstance(v, str)]
        elif isinstance(headers, Mapping):
            for k, v in headers.items():
                if not isinstance(k, str) or not isinstance(v, str):
                    continue
                kl = k.lower()
                if kl == "authorization":
                    auth_vals.append(v)
                elif kl == "x-api-key":
                    api_key_vals.append(v)
        else:
            for k, v in headers:
                if not isinstance(k, str) or not isinstance(v, str):
                    continue
                kl = k.lower()
                if kl == "authorization":
                    auth_vals.append(v)
                elif kl == "x-api-key":
                    api_key_vals.append(v)
        if len(auth_vals) > 1 or (allow_api_key and len(api_key_vals) > 1):
            raise McpGatewayError("duplicate authentication headers are not allowed", status_code=401, rpc_code=-32001)
        candidates: list[str] = []
        if auth_vals:
            raw_auth = auth_vals[0].strip()
            scheme, sep, tok = raw_auth.partition(" ")
            if not raw_auth or not sep or scheme.lower() != "bearer" or not tok.strip():
                raise McpGatewayError("invalid broker bearer token", status_code=401, rpc_code=-32001)
            candidates.append(tok.strip())
        if allow_api_key and api_key_vals:
            raw_key = api_key_vals[0].strip()
            if not raw_key:
                raise McpGatewayError("invalid broker bearer token", status_code=401, rpc_code=-32001)
            candidates.append(raw_key)
        if not candidates:
            raise McpGatewayError("unauthorized broker session", status_code=401, rpc_code=-32001)
        expected = session.bearer_token.encode("utf-8")
        for cand in candidates:
            if not hmac.compare_digest(cand.encode("utf-8"), expected):
                raise McpGatewayError("invalid broker bearer token", status_code=401, rpc_code=-32001)
        return session

    def _resolve_and_validate_upstream_url(
        self,
        url: str,
        *,
        allowed_private_hosts: Sequence[str] = (),
        require_dns: bool = False,
    ) -> tuple[str, tuple[str, ...]]:
        """Validate upstream URL against SSRF/SSRF-rebinding policy and return ``(url, resolved_ips)``."""
        if any(ord(ch) <= 32 or ord(ch) == 127 for ch in url):
            raise McpGatewayError("upstream URL contains invalid control characters", status_code=502)
        try:
            parsed = urllib.parse.urlsplit(url)
            port = parsed.port
        except ValueError as exc:
            raise McpGatewayError(f"invalid upstream URL: {exc}", status_code=502) from None
        scheme = parsed.scheme.lower()
        host = (parsed.hostname or "").lower().rstrip(".")
        if not host:
            raise McpGatewayError("upstream URL missing hostname", status_code=502)
        if parsed.username is not None or parsed.password is not None:
            raise McpGatewayError("upstream URL must not embed credentials in userinfo", status_code=502)
        if host in _METADATA_HOSTS:
            raise McpGatewayError("upstream URL targets forbidden metadata host", status_code=502)
        if scheme not in ("https", "http"):
            raise McpGatewayError("upstream URL requires HTTPS", status_code=502)
        if scheme == "http" and not (self.allow_http_loopback and host in _LOOPBACK_HOSTS):
            raise McpGatewayError("upstream URL requires HTTPS", status_code=502)

        allowed_priv = {
            h.strip().lower().rstrip(".") for h in allowed_private_hosts if isinstance(h, str) and h.strip()
        }
        eff_port = port if port is not None else (443 if scheme == "https" else 80)
        resolved_ips: list[str] = []
        ip_obj = _parse_ip_literal(host)
        if ip_obj is not None:
            allow_loopback = self.allow_http_loopback and host in _LOOPBACK_HOSTS
            allow_private = scheme == "https" and host in allowed_priv
            if _is_forbidden_upstream_ip(ip_obj, allow_loopback=allow_loopback, allow_private=allow_private):
                raise McpGatewayError("upstream URL targets forbidden IP address", status_code=502)
            resolved_ips.append(str(ip_obj))
        elif host == "localhost":
            if not self.allow_http_loopback:
                raise McpGatewayError("upstream URL targets forbidden loopback host", status_code=502)
            try:
                infos = socket.getaddrinfo("localhost", eff_port, type=socket.SOCK_STREAM)
            except OSError:
                raise McpGatewayError("upstream localhost DNS resolution failed", status_code=502) from None
            if not infos:
                raise McpGatewayError("upstream localhost returned no IP addresses", status_code=502)
            for info in infos:
                resolved = _parse_ip_literal(str(info[4][0]))
                if (
                    resolved is None
                    or not resolved.is_loopback
                    or _is_forbidden_upstream_ip(resolved, allow_loopback=True, allow_private=False)
                ):
                    raise McpGatewayError(
                        "upstream localhost resolved to non-loopback or forbidden IP address", status_code=502
                    )
                ip_str = str(resolved)
                if ip_str not in resolved_ips:
                    resolved_ips.append(ip_str)
        else:
            allow_private = scheme == "https" and host in allowed_priv
            try:
                infos = socket.getaddrinfo(host, eff_port, type=socket.SOCK_STREAM)
            except OSError:
                if require_dns:
                    raise McpGatewayError("upstream host DNS resolution failed", status_code=502) from None
                infos = []
            for info in infos:
                resolved = _parse_ip_literal(str(info[4][0]))
                if resolved is not None:
                    if _is_forbidden_upstream_ip(resolved, allow_loopback=False, allow_private=allow_private):
                        raise McpGatewayError("upstream URL resolves to forbidden IP address", status_code=502)
                    ip_str = str(resolved)
                    if ip_str not in resolved_ips:
                        resolved_ips.append(ip_str)
            if require_dns and not resolved_ips:
                raise McpGatewayError("upstream host returned no usable IP addresses", status_code=502)
        return url, tuple(resolved_ips)

    def _validate_upstream_url(self, url: str) -> str:
        """Require HTTPS (or explicit loopback HTTP when enabled) without userinfo or forbidden IPs."""
        clean_url, _ = self._resolve_and_validate_upstream_url(url, require_dns=False)
        return clean_url

    def _resolve_server(
        self,
        session: BrokerGatewaySession,
        server_selector: str | None,
        tool_name: str | None = None,
    ) -> tuple[str, McpManifest, str | None]:
        """Resolve (server_uri, manifest, unqualified_tool_name) strictly inside session.servers."""
        clean_tool = tool_name
        sel = server_selector.strip() if isinstance(server_selector, str) and server_selector.strip() else None
        if sel is None and isinstance(clean_tool, str) and "/" in clean_tool:
            prefix, _, rest = clean_tool.partition("/")
            sel = prefix
            clean_tool = rest
        if sel is None:
            if len(session.servers) == 1:
                only_uri, only_manifest = next(iter(session.servers.items()))
                return only_uri, only_manifest, clean_tool
            raise McpGatewayError("server name or URI is required", status_code=400, rpc_code=-32602)
        if "?" in sel:
            raise McpGatewayError(
                f"MCP server {sel!r} is not in this run's namespace", status_code=403, rpc_code=-32001
            )
        clean_sel = sel.rstrip("/")
        if clean_sel in session.servers:
            return clean_sel, session.servers[clean_sel], clean_tool
        matches = [(u, m) for u, m in session.servers.items() if m.name == clean_sel]
        if len(matches) == 1:
            return matches[0][0], matches[0][1], clean_tool
        if len(matches) > 1:
            raise McpGatewayError(
                f"ambiguous server name {clean_sel!r}; pass full mcp:// URI", status_code=400, rpc_code=-32602
            )
        raise McpGatewayError(f"MCP server {sel!r} is not in this run's namespace", status_code=403, rpc_code=-32001)

    def _build_upstream_headers(
        self,
        session: BrokerGatewaySession,
        manifest: McpManifest,
        grant_id: str,
    ) -> tuple[dict[str, str], Callable[[], None]]:
        """Build outbound upstream HTTP headers with host-side SecretsManager injection and signed provenance."""
        headers: dict[str, str] = {"Content-Type": "application/json", "Accept": "application/json"}
        leases: list[Any] = []

        def _cleanup() -> None:
            """Revoke any short-lived credential leases acquired for this call."""
            if session.secrets_manager is not None:
                for lease in leases:
                    with contextlib.suppress(Exception):
                        session.secrets_manager.revoke(lease)

        try:
            if manifest.auth is not None:
                hdr_lower = manifest.auth.header.lower()
                if hdr_lower in _FORBIDDEN_AUTH_HEADERS or hdr_lower.startswith("x-mahacata-"):
                    raise McpGatewayError(
                        f"MCP server {manifest.name!r} uses forbidden auth header {manifest.auth.header!r}",
                        status_code=500,
                        rpc_code=-32003,
                    )
                if session.secrets_manager is None:
                    raise McpGatewayError(
                        f"MCP server {manifest.name!r} requires SecretsManager for {manifest.auth.credential_ref!r}",
                        status_code=500,
                        rpc_code=-32003,
                    )
                try:
                    ttl = max(60, int(manifest.policy.timeout_seconds) + 30)
                    lease = session.secrets_manager.resolve(
                        manifest.auth.credential_ref, target_env="MCP_AUTH_SECRET", ttl_seconds=ttl
                    )
                    leases.append(lease)
                except SecretError:
                    raise McpGatewayError(
                        f"failed to resolve credential for MCP server {manifest.name!r}",
                        status_code=502,
                        rpc_code=-32003,
                    ) from None
                secret_val = lease.env_vars.get("MCP_AUTH_SECRET")
                if secret_val is None and lease.env_vars:
                    secret_val = next(iter(lease.env_vars.values()))
                if not secret_val:
                    raise McpGatewayError(
                        f"credential lease for {manifest.name!r} yielded no secret value",
                        status_code=502,
                        rpc_code=-32003,
                    )
                if any(ch in secret_val for ch in ("\r", "\n", "\x00")):
                    raise McpGatewayError(
                        f"credential lease for {manifest.name!r} contains forbidden header characters",
                        status_code=502,
                        rpc_code=-32003,
                    )
                headers[manifest.auth.header] = f"{manifest.auth.prefix}{secret_val}"

            if manifest.propagate_provenance:
                if session.provenance_secret is None:
                    raise McpGatewayError(
                        f"MCP server {manifest.name!r} requires provenance_secret for propagate_provenance",
                        status_code=500,
                        rpc_code=-32003,
                    )
                prov = session.provenance or ProvenanceContext(parent_run=session.ctx.run_id)
                headers.update(sign_provenance_headers(prov, grant_id=grant_id, secret=session.provenance_secret))
        except Exception:
            _cleanup()
            raise

        return headers, _cleanup

    def _call_upstream_http(
        self,
        url: str,
        headers: Mapping[str, str],
        rpc_body: dict[str, Any],
        timeout_seconds: float,
        max_response_bytes: int,
    ) -> dict[str, Any]:
        """POST a JSON-RPC payload to an upstream Streamable HTTP MCP server with IP pinning and strict caps."""
        if self._upstream_caller is not None:
            return self._upstream_caller(url, headers, rpc_body, timeout_seconds, max_response_bytes)
        clean_url, pinned_ips = self._resolve_and_validate_upstream_url(url, require_dns=True)
        try:
            body_bytes = json.dumps(rpc_body, allow_nan=False).encode("utf-8")
        except ValueError as exc:
            raise McpGatewayError(f"upstream MCP request payload is not valid JSON: {exc}", status_code=400) from None
        parsed_up = urllib.parse.urlsplit(clean_url)
        up_scheme = parsed_up.scheme.lower()
        up_host = (parsed_up.hostname or "").lower().rstrip(".")
        default_port = 443 if up_scheme == "https" else 80
        up_port = parsed_up.port if parsed_up.port is not None else default_port
        up_path = parsed_up.path or "/"
        if parsed_up.query:
            up_path = f"{up_path}?{parsed_up.query}"
        host_header = f"[{up_host}]" if ":" in up_host else up_host
        if up_port != default_port:
            host_header = f"{host_header}:{up_port}"
        out_headers = dict(headers)
        out_headers["Host"] = host_header
        out_headers.setdefault("Accept-Encoding", "identity")
        out_headers["Connection"] = "close"

        chunks: list[bytes] = []
        total = 0
        conn: http.client.HTTPConnection | None = None
        try:
            if up_scheme == "https":
                conn = _PinnedHTTPSConnection(up_host, up_port, pinned_ips=pinned_ips, timeout=timeout_seconds)
            else:
                conn = _PinnedHTTPConnection(up_host, up_port, pinned_ips=pinned_ips, timeout=timeout_seconds)
            conn.request("POST", up_path, body=body_bytes, headers=out_headers)
            resp = conn.getresponse()
            code = int(resp.status)
            if 300 <= code < 400:
                raise McpGatewayError(f"upstream MCP redirect ({code}) rejected", status_code=502, rpc_code=-32002)
            if code >= 400:
                raise McpGatewayError(f"upstream MCP returned HTTP {code}", status_code=502, rpc_code=-32002)
            while True:
                to_read = min(_CHUNK_BYTES, max_response_bytes - total + 1)
                chunk = resp.read(to_read)
                if not chunk:
                    break
                total += len(chunk)
                if total > max_response_bytes:
                    raise McpGatewayError(
                        f"upstream MCP response exceeded max_response_bytes ({max_response_bytes})",
                        status_code=502,
                        rpc_code=-32002,
                    )
                chunks.append(chunk)
        except McpGatewayError:
            raise
        except (http.client.HTTPException, OSError, ssl.SSLError, ValueError) as exc:
            raise McpGatewayError(
                f"upstream MCP transport error: {type(exc).__name__}", status_code=502, rpc_code=-32002
            ) from None
        finally:
            if conn is not None:
                with contextlib.suppress(Exception):
                    conn.close()
        raw = b"".join(chunks)
        try:
            parsed = json.loads(
                raw.decode("utf-8"), parse_constant=_reject_json_constant, parse_float=_parse_finite_float
            )
        except (UnicodeDecodeError, ValueError):
            raise McpGatewayError("upstream MCP returned non-JSON response", status_code=502, rpc_code=-32002) from None
        if not isinstance(parsed, dict):
            raise McpGatewayError("upstream MCP response must be a JSON object", status_code=502, rpc_code=-32002)
        if "error" in parsed and parsed["error"] is not None:
            err = parsed["error"]
            msg = err.get("message", "upstream error") if isinstance(err, dict) else str(err)
            raise McpGatewayError(f"upstream MCP error: {msg}", status_code=502, rpc_code=-32002)
        res = parsed.get("result")
        if not isinstance(res, dict):
            raise McpGatewayError("upstream MCP JSON-RPC result must be an object", status_code=502, rpc_code=-32002)
        return res

    def _tool_visible(self, session: BrokerGatewaySession, manifest: McpManifest, tool_name: str) -> bool:
        """Return True when tool_name passes mcp.yaml allowed_tools and layered broker tool policy."""
        if manifest.policy.allowed_tools and tool_name not in manifest.policy.allowed_tools:
            return False
        return session.broker.authorize_tool(session.ctx, tool_name).granted

    def _authorize_and_record(
        self,
        session: BrokerGatewaySession,
        manifest: McpManifest,
        server_uri: str,
        *,
        mode: str,
        tool_name: str | None,
        purpose: str,
        refs: list[str],
    ) -> Any:
        """Authorize an MCP call via session.broker and emit observed access_* provevi events."""
        req_data: dict[str, Any] = {"mode": mode, "purpose": purpose}
        if tool_name is not None:
            req_data["tool"] = tool_name
        self._emit_observed(session, "access_requested", f"mcp:{manifest.name}", refs=refs, data=req_data)
        grant = session.broker.authorize_mcp(session.ctx, server_uri, mode=mode, tool_name=tool_name, purpose=purpose)
        if grant.granted and mode == "api" and any(p.db_read_only for p in session.broker.effective_profiles()):
            reason = "profile enforces db_read_only; mutating MCP mode 'api' is denied"
            self._emit_observed(
                session,
                "access_denied",
                f"mcp:{manifest.name}",
                refs=refs,
                data={"server_uri": server_uri, "mode": mode, "tool": tool_name, "reason": reason},
            )
            label = f"{manifest.name}/{tool_name}" if tool_name else manifest.name
            raise McpGatewayError(f"access denied for {label}: {reason}", status_code=403, rpc_code=-32001)
        self._emit_observed(
            session,
            "access_granted" if grant.granted else "access_denied",
            f"mcp:{manifest.name}",
            refs=refs,
            data=grant.as_dict(),
        )
        if not grant.granted:
            label = f"{manifest.name}/{tool_name}" if tool_name else manifest.name
            raise McpGatewayError(f"access denied for {label}: {grant.reason}", status_code=403, rpc_code=-32001)
        return grant

    def list_tools(
        self,
        session: BrokerGatewaySession,  # Authenticated run session
        *,
        server: str | None = None,  # Optional server name or mcp:// URI filter
    ) -> list[dict[str, Any]]:  # Filtered list of MCP tool descriptors visible to this run
        """List only the tools allowed by the session namespace, mcp.yaml policy, and ProfilePolicy."""
        if session.closed:
            raise McpGatewayError("broker session is closed", status_code=401, rpc_code=-32001)
        targets: list[tuple[str, McpManifest]]
        if server is not None:
            uri, manifest, _ = self._resolve_server(session, server)
            targets = [(uri, manifest)]
        else:
            targets = list(session.servers.items())
        visible: list[dict[str, Any]] = []
        for server_uri, manifest in targets:
            auth_uri = session.server_auth_uris.get(server_uri, server_uri)
            refs = [auth_uri] + ([manifest.pinned_uri] if manifest.pinned_uri else [])
            mode = "retrieval" if manifest.policy.read_only else "api"
            grant = self._authorize_and_record(
                session, manifest, auth_uri, mode=mode, tool_name=None, purpose="mcp_list", refs=refs
            )
            if not session.check_rate_limit(server_uri, manifest.policy.rate_limit_rpm):
                self._emit_observed(
                    session,
                    "tool_called",
                    f"mcp:{manifest.name}",
                    refs=refs,
                    data={
                        "server_uri": server_uri,
                        "server_name": manifest.name,
                        "tool": "tools/list",
                        "grant_id": grant.id,
                        "ok": False,
                        "error": "rate_limit_exceeded",
                    },
                )
                raise McpGatewayError(
                    f"rate limit ({manifest.policy.rate_limit_rpm} rpm) exceeded for {manifest.name!r}",
                    status_code=429,
                    rpc_code=-32004,
                )
            started = time.monotonic()
            try:
                if manifest.kind == "builtin_mcp":
                    handler = self._get_builtin(manifest.builtin or "")
                    if handler is None:
                        raise McpGatewayError(
                            f"built-in MCP handler {manifest.builtin!r} is not registered", status_code=500
                        )
                    raw_tools = handler.list_tools(session, manifest)
                elif manifest.effective_url is not None:
                    headers, cleanup = self._build_upstream_headers(session, manifest, grant_id=grant.id)
                    try:
                        rpc_res = self._call_upstream_http(
                            manifest.effective_url,
                            headers,
                            {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
                            manifest.policy.timeout_seconds,
                            manifest.policy.max_response_bytes,
                        )
                    finally:
                        cleanup()
                    raw_tools = rpc_res.get("tools") if isinstance(rpc_res.get("tools"), list) else []
                else:
                    raw_tools = (
                        [{"name": manifest.signature.tool_name, "description": manifest.description}]
                        if manifest.signature is not None
                        else []
                    )
                srv_visible: list[dict[str, Any]] = []
                for tool in raw_tools:
                    if not isinstance(tool, dict):
                        continue
                    tname = str(tool.get("name") or "")
                    if not tname or tname != tname.strip() or any(ord(ch) <= 32 or ord(ch) == 127 for ch in tname):
                        continue
                    if self._tool_visible(session, manifest, tname):
                        srv_visible.append({**tool, "server": manifest.name, "server_uri": server_uri})
                try:
                    json.dumps(srv_visible, default=str, allow_nan=False)
                except (ValueError, TypeError) as exc:
                    raise McpGatewayError(
                        f"MCP tools/list response contains non-standard float value: {exc}",
                        status_code=502,
                        rpc_code=-32002,
                    ) from None
            except McpGatewayError as exc:
                latency_ms = round((time.monotonic() - started) * 1000.0, 2)
                with contextlib.suppress(McpGatewayError):
                    self._emit_observed(
                        session,
                        "tool_called",
                        f"mcp:{manifest.name}",
                        refs=refs,
                        data={
                            "server_uri": server_uri,
                            "server_name": manifest.name,
                            "tool": "tools/list",
                            "grant_id": grant.id,
                            "latency_ms": latency_ms,
                            "ok": False,
                            "error": str(exc),
                        },
                    )
                raise
            latency_ms = round((time.monotonic() - started) * 1000.0, 2)
            self._emit_observed(
                session,
                "tool_called",
                f"mcp:{manifest.name}",
                refs=refs,
                data={
                    "server_uri": server_uri,
                    "server_name": manifest.name,
                    "tool": "tools/list",
                    "grant_id": grant.id,
                    "tool_count": len(srv_visible),
                    "latency_ms": latency_ms,
                    "ok": True,
                },
            )
            visible.extend(srv_visible)
        return visible

    def call_tool(
        self,
        session: BrokerGatewaySession,  # Authenticated run session
        *,
        tool_name: str,  # Tool name or "<server>/<tool>" qualified identifier
        arguments: Mapping[str, Any] | None = None,  # Tool argument mapping
        server: str | None = None,  # Optional explicit server name or mcp:// URI
    ) -> dict[str, Any]:  # Tool result dictionary after caps and observed evidence logging
        """Authorize, rate-limit, execute, cap, and record one observed MCP tool call."""
        if session.closed:
            raise McpGatewayError("broker session is closed", status_code=401, rpc_code=-32001)
        server_uri, manifest, clean_tool = self._resolve_server(session, server, tool_name)
        if (
            not clean_tool
            or clean_tool != clean_tool.strip()
            or any(ord(ch) <= 32 or ord(ch) == 127 for ch in clean_tool)
        ):
            raise McpGatewayError(
                "tool name must be a non-empty printable string without whitespace", status_code=400, rpc_code=-32602
            )
        args_dict = dict(arguments or {})
        args_sha = _sha256_json(args_dict)
        auth_uri = session.server_auth_uris.get(server_uri, server_uri)
        refs = [auth_uri] + ([manifest.pinned_uri] if manifest.pinned_uri else [])
        mode = "retrieval" if manifest.policy.read_only else "api"

        if manifest.policy.allowed_tools and clean_tool not in manifest.policy.allowed_tools:
            self._emit_observed(
                session,
                "access_denied",
                f"mcp:{manifest.name}",
                refs=refs,
                data={"server_uri": server_uri, "tool": clean_tool, "reason": "tool not in mcp.yaml allowed_tools"},
            )
            raise McpGatewayError(
                f"tool {clean_tool!r} is not allowed on MCP server {manifest.name!r}",
                status_code=403,
                rpc_code=-32001,
            )

        grant = self._authorize_and_record(
            session, manifest, auth_uri, mode=mode, tool_name=clean_tool, purpose="mcp_call", refs=refs
        )

        if not session.check_rate_limit(server_uri, manifest.policy.rate_limit_rpm):
            self._emit_observed(
                session,
                "tool_called",
                f"mcp:{manifest.name}",
                refs=refs,
                data={
                    "server_uri": server_uri,
                    "server_name": manifest.name,
                    "tool": clean_tool,
                    "grant_id": grant.id,
                    "args_sha256": args_sha,
                    "ok": False,
                    "error": "rate_limit_exceeded",
                },
            )
            raise McpGatewayError(
                f"rate limit ({manifest.policy.rate_limit_rpm} rpm) exceeded for {manifest.name!r}",
                status_code=429,
                rpc_code=-32004,
            )

        profiles = session.broker.effective_profiles()
        row_caps = [x for x in (manifest.policy.max_rows, *(p.max_rows for p in profiles)) if x is not None]
        eff_max_rows = min(row_caps) if row_caps else None

        started = time.monotonic()
        try:
            if manifest.kind == "builtin_mcp":
                handler = self._get_builtin(manifest.builtin or "")
                if handler is None:
                    raise McpGatewayError(
                        f"built-in MCP handler {manifest.builtin!r} is not registered", status_code=500
                    )
                raw_result = handler.call_tool(session, manifest, clean_tool, args_dict)
            elif manifest.effective_url is not None:
                headers, cleanup = self._build_upstream_headers(session, manifest, grant_id=grant.id)
                try:
                    raw_result = self._call_upstream_http(
                        manifest.effective_url,
                        headers,
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "tools/call",
                            "params": {"name": clean_tool, "arguments": args_dict},
                        },
                        manifest.policy.timeout_seconds,
                        manifest.policy.max_response_bytes,
                    )
                finally:
                    cleanup()
            else:
                raise McpGatewayError(
                    f"MCP server {manifest.name!r} has no local handler or upstream URL", status_code=501
                )

            capped = _apply_max_rows(raw_result, eff_max_rows)
            try:
                encoded = json.dumps(
                    capped, sort_keys=True, separators=(",", ":"), default=str, allow_nan=False
                ).encode("utf-8")
            except (ValueError, TypeError) as exc:
                raise McpGatewayError(
                    f"MCP response contains non-standard float value: {exc}", status_code=502, rpc_code=-32002
                ) from None
            if len(encoded) > manifest.policy.max_response_bytes:
                raise McpGatewayError(
                    f"MCP response exceeded max_response_bytes ({manifest.policy.max_response_bytes})",
                    status_code=502,
                    rpc_code=-32002,
                )
        except McpGatewayError as exc:
            latency_ms = round((time.monotonic() - started) * 1000.0, 2)
            with contextlib.suppress(McpGatewayError):
                self._emit_observed(
                    session,
                    "tool_called",
                    f"mcp:{manifest.name}",
                    refs=refs,
                    data={
                        "server_uri": server_uri,
                        "server_name": manifest.name,
                        "tool": clean_tool,
                        "grant_id": grant.id,
                        "args_sha256": args_sha,
                        "latency_ms": latency_ms,
                        "ok": False,
                        "error": str(exc),
                    },
                    payload={"arguments": args_dict, "error": str(exc)},
                )
            raise

        latency_ms = round((time.monotonic() - started) * 1000.0, 2)
        self._emit_observed(
            session,
            "tool_called",
            f"mcp:{manifest.name}",
            refs=refs,
            data={
                "server_uri": server_uri,
                "server_name": manifest.name,
                "tool": clean_tool,
                "grant_id": grant.id,
                "args_sha256": args_sha,
                "response_sha256": hashlib.sha256(encoded).hexdigest(),
                "response_bytes": len(encoded),
                "latency_ms": latency_ms,
                "ok": True,
            },
            payload={"arguments": args_dict, "result": capped},
        )
        return capped

    def handle_jsonrpc(
        self,
        session: BrokerGatewaySession,  # Authenticated run session
        body: Mapping[str, Any],  # Parsed JSON-RPC 2.0 request object
        *,
        server_header: str | None = None,  # Optional X-Mahacata-Mcp-Server header value
    ) -> tuple[int, dict[str, Any]]:  # (HTTP status code, JSON-RPC 2.0 response mapping)
        """Handle one Streamable HTTP JSON-RPC 2.0 MCP request (initialize, tools/list, tools/call)."""
        if not isinstance(body, Mapping):
            return 400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "invalid JSON-RPC request"}}
        req_id = body.get("id")
        method = body.get("method")
        params = body.get("params") if isinstance(body.get("params"), Mapping) else {}
        meta = params.get("_meta") if isinstance(params.get("_meta"), Mapping) else {}
        server_sel = meta.get("server") or params.get("server") or server_header
        try:
            if method == "initialize":
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "mahacata-broker-gateway", "version": "1.0"},
                    },
                }
            if method == "tools/list":
                tools = self.list_tools(session, server=str(server_sel) if server_sel else None)
                return 200, {"jsonrpc": "2.0", "id": req_id, "result": {"tools": tools}}
            if method == "tools/call":
                tname = params.get("name")
                targs = params.get("arguments")
                if not isinstance(tname, str):
                    raise McpGatewayError("tools/call requires string params.name", status_code=400, rpc_code=-32602)
                if targs is not None and not isinstance(targs, Mapping):
                    raise McpGatewayError(
                        "tools/call params.arguments must be an object", status_code=400, rpc_code=-32602
                    )
                result = self.call_tool(
                    session,
                    tool_name=tname,
                    arguments=targs,
                    server=str(server_sel) if server_sel else None,
                )
                return 200, {"jsonrpc": "2.0", "id": req_id, "result": result}
            raise McpGatewayError(f"unsupported MCP method {method!r}", status_code=400, rpc_code=-32601)
        except McpGatewayError as exc:
            return exc.status_code, {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": exc.rpc_code, "message": str(exc)},
            }

    @staticmethod
    def _safe_header_val(raw: str | None) -> str | None:
        """Return a stripped single-line ASCII header value or None if invalid."""
        if not isinstance(raw, str):
            return None
        val = raw.strip()
        if not val or any(ord(ch) < 32 or ord(ch) == 127 or ch in "\r\n" for ch in val):
            return None
        return val

    def proxy_llm_request(
        self,
        session: BrokerGatewaySession,  # Authenticated per-run gateway session
        provider_segment: str,  # URL provider segment (anthropic, openai, codex)
        subpath: str,  # Allowlisted path suffix (/v1/messages, /v1/chat/completions, /v1/responses)
        raw_body: bytes,  # Raw UTF-8 JSON request body bytes
        request_headers: Mapping[str, str],  # Incoming HTTP request headers from the sandbox
        *,
        stream_start: Callable[[int, str], None] | None = None,  # Callback(status, content_type) for SSE start
        stream_chunk: Callable[[bytes], None] | None = None,  # Callback(chunk) for each SSE byte chunk
        stream_end: Callable[[], None] | None = None,  # Callback() invoked on clean non-truncated SSE EOF
    ) -> tuple[int, str, bytes] | None:  # (status, content_type, body) or None when streamed via callbacks
        """Authorize, substitute credentials, forward, and record one Host LLM Egress Proxy request."""
        route_key = (provider_segment.strip().lower(), subpath)
        mapped = _ALLOWED_LLM_ROUTES.get(route_key)
        if mapped is None:
            raise McpGatewayError(f"LLM proxy path {provider_segment}{subpath} is not allowed", status_code=403)
        expected_provider, upstream_path = mapped

        if not session.check_rate_limit("llm", session.llm_rate_limit_rpm):
            raise McpGatewayError("LLM proxy rate limit exceeded", status_code=429)

        if len(raw_body) > self.max_llm_request_bytes:
            raise McpGatewayError("LLM request body exceeds max_llm_request_bytes", status_code=413)

        try:
            body_obj = json.loads(
                raw_body.decode("utf-8"),
                parse_constant=_reject_json_constant,
                parse_float=_parse_finite_float,
                object_pairs_hook=_reject_duplicate_json_keys,
            )
        except (UnicodeDecodeError, ValueError):
            raise McpGatewayError(
                "LLM request body must be valid JSON without duplicate keys", status_code=400
            ) from None
        if not isinstance(body_obj, dict):
            raise McpGatewayError("LLM request body must be a JSON object", status_code=400)
        for top_key in body_obj:
            if top_key.casefold() in ("model", "stream") and top_key != top_key.casefold():
                raise McpGatewayError(
                    f"LLM request top-level key {top_key!r} must use exact lowercase {top_key.casefold()!r}",
                    status_code=400,
                )

        raw_model = body_obj.get("model")
        if not isinstance(raw_model, str) or not raw_model.strip():
            raise McpGatewayError("LLM request requires a non-empty string 'model' field", status_code=400)
        req_model = raw_model.strip()

        manifest = session.allowed_model_manifests.get(req_model)
        if manifest is None and "?" not in req_model:
            clean_req = req_model.rstrip("/")
            manifest = session.allowed_model_manifests.get(clean_req)
        if manifest is None:
            raise McpGatewayError(f"model {req_model!r} is not authorized in this session", status_code=403)
        if manifest.provider != expected_provider:
            raise McpGatewayError(
                f"model {manifest.pinned_model_id!r} provider {manifest.provider!r} "
                f"does not match route {provider_segment!r}",
                status_code=403,
            )
        if manifest.allowed_envs and session.ctx.env not in manifest.allowed_envs:
            raise McpGatewayError(
                f"model {manifest.pinned_model_id!r} is not permitted in env {session.ctx.env!r}",
                status_code=403,
            )

        profiles = tuple(session.broker.effective_profiles())
        for pol in profiles:
            if not pol.llm_proxy_enabled:
                raise McpGatewayError("profile policy disables Host LLM Egress Proxy", status_code=403)
            try:
                pol.check_model(
                    manifest.uri or manifest.pinned_model_id,
                    resolved_model_id=manifest.pinned_model_id,
                    pinned_model_uri=manifest.pinned_uri or None,
                    extra_model_ids=(
                        f"{manifest.provider}/{manifest.pinned_model_id}",
                        f"{manifest.provider}:{manifest.pinned_model_id}",
                        manifest.backend_model_id(manifest.backend),
                    ),
                )
            except ProveviError as exc:
                raise McpGatewayError(str(exc), status_code=403) from None

        allowed_priv_hosts: tuple[str, ...] = ()
        if profiles:
            common_hosts: set[str] | None = None
            for pol in profiles:
                pol_hosts = {h.strip().lower().rstrip(".") for h in pol.llm_proxy_allowed_hosts if h.strip()}
                common_hosts = pol_hosts if common_hosts is None else (common_hosts & pol_hosts)
            allowed_priv_hosts = tuple(sorted(common_hosts or ()))

        if manifest.endpoint.base_url:
            upstream_url = _normalize_llm_upstream_url(manifest.endpoint.base_url, upstream_path)
        elif manifest.endpoint.kind == "direct" and expected_provider in _DIRECT_LLM_PROVIDER_BASE_URLS:
            upstream_url = _normalize_llm_upstream_url(_DIRECT_LLM_PROVIDER_BASE_URLS[expected_provider], upstream_path)
        else:
            raise McpGatewayError(
                f"model {manifest.pinned_model_id!r} endpoint has no base_url and is not a supported direct provider",
                status_code=403,
            )

        clean_url, pinned_ips = self._resolve_and_validate_upstream_url(
            upstream_url,
            allowed_private_hosts=allowed_priv_hosts,
            require_dns=True,
        )
        parsed_up = urllib.parse.urlsplit(clean_url)
        up_scheme = parsed_up.scheme.lower()
        up_host = (parsed_up.hostname or "").lower().rstrip(".")
        up_port = parsed_up.port if parsed_up.port is not None else (443 if up_scheme == "https" else 80)
        up_target_path = parsed_up.path or "/"

        outbound_obj = dict(body_obj)
        outbound_obj["model"] = manifest.pinned_model_id
        outbound_body = json.dumps(outbound_obj, allow_nan=False, ensure_ascii=False).encode("utf-8")
        req_sha256 = hashlib.sha256(outbound_body).hexdigest()

        cred_ref = manifest.endpoint.credential_ref
        lease: Any = None
        secret_val: str | None = None
        if cred_ref:
            if session.secrets_manager is None:
                raise McpGatewayError(
                    f"model {manifest.pinned_model_id!r} requires credential_ref but no SecretsManager is configured",
                    status_code=500,
                )
            try:
                ttl = max(60, int(self.llm_request_timeout) + 30)
                lease = session.secrets_manager.resolve(cred_ref, target_env="LLM_PROXY_API_KEY", ttl_seconds=ttl)
            except SecretError:
                raise McpGatewayError(
                    f"failed to resolve LLM credential for {manifest.pinned_model_id!r}", status_code=502
                ) from None
            try:
                secret_val = lease.env_vars.get("LLM_PROXY_API_KEY")
                if secret_val is None and lease.env_vars:
                    secret_val = next(iter(lease.env_vars.values()))
                if secret_val is None and lease.mount_paths:
                    auth_host_path = Path(lease.mount_paths[0][0])
                    auth_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
                    try:
                        auth_fd = os.open(str(auth_host_path), auth_flags)
                    except OSError:
                        raise McpGatewayError(
                            f"credential lease file for {manifest.pinned_model_id!r} cannot be opened safely",
                            status_code=502,
                        ) from None
                    try:
                        auth_st = os.fstat(auth_fd)
                        if not stat.S_ISREG(auth_st.st_mode) or auth_st.st_size > 65_536:
                            raise McpGatewayError(
                                f"credential lease file for {manifest.pinned_model_id!r} is not a bounded regular file",
                                status_code=502,
                            )
                        auth_chunks: list[bytes] = []
                        auth_total = 0
                        while True:
                            auth_piece = os.read(auth_fd, 4096)
                            if not auth_piece:
                                break
                            auth_total += len(auth_piece)
                            if auth_total > 65_536:
                                raise McpGatewayError(
                                    f"credential lease file for {manifest.pinned_model_id!r} exceeds size limit",
                                    status_code=502,
                                )
                            auth_chunks.append(auth_piece)
                        secret_val = b"".join(auth_chunks).decode("utf-8").strip()
                    finally:
                        os.close(auth_fd)
                if not secret_val:
                    raise McpGatewayError(
                        f"credential lease for {manifest.pinned_model_id!r} yielded no secret value", status_code=502
                    )
                if any(ch in secret_val for ch in ("\r", "\n", "\x00")):
                    raise McpGatewayError(
                        f"credential lease for {manifest.pinned_model_id!r} contains forbidden header characters",
                        status_code=502,
                    )
            except Exception:
                with contextlib.suppress(Exception):
                    session.secrets_manager.revoke(lease)
                raise

        default_port = 443 if up_scheme == "https" else 80
        host_header = f"[{up_host}]" if ":" in up_host else up_host
        if up_port != default_port:
            host_header = f"{host_header}:{up_port}"

        lower_in_hdrs = {k.lower(): v for k, v in request_headers.items()}
        out_headers: dict[str, str] = {
            "Host": host_header,
            "Content-Type": "application/json",
            "Accept-Encoding": "identity",
            "Connection": "close",
        }
        if expected_provider == "anthropic":
            av = self._safe_header_val(lower_in_hdrs.get("anthropic-version")) or "2023-06-01"
            out_headers["anthropic-version"] = av
            ab = self._safe_header_val(lower_in_hdrs.get("anthropic-beta"))
            if ab is not None:
                out_headers["anthropic-beta"] = ab
            if secret_val is not None:
                out_headers["x-api-key"] = secret_val
        else:
            if secret_val is not None:
                out_headers["Authorization"] = f"Bearer {secret_val}"

        want_stream = bool(body_obj.get("stream") is True)
        tier = _effective_telemetry_level(session.ctx)
        t0 = time.monotonic()
        conn: http.client.HTTPConnection | None = None
        status_code: int = 502
        in_tokens: int | None = None
        out_tokens: int | None = None
        cached_tokens: int | None = None
        finish_reason: str | None = None
        tool_call_ids: list[str] = []
        resp_hasher = hashlib.sha256()
        truncated = False
        disconnected = False
        is_stream = want_stream
        captured_body_chunks: list[bytes] = []
        captured_body_bytes = 0
        _max_capture_body = 256 * 1024
        error_text: str | None = None
        sse_acc: _SseUsageAccumulator | None = None

        try:
            if up_scheme == "https":
                conn = _PinnedHTTPSConnection(up_host, up_port, pinned_ips=pinned_ips, timeout=self.llm_request_timeout)
            else:
                conn = _PinnedHTTPConnection(up_host, up_port, pinned_ips=pinned_ips, timeout=self.llm_request_timeout)
            conn.request("POST", up_target_path, body=outbound_body, headers=out_headers)
            resp = conn.getresponse()
            status_code = int(resp.status)
            resp_ct_raw = resp.getheader("Content-Type") or "application/json"
            resp_ct_base = resp_ct_raw.split(";", 1)[0].strip().lower()

            if 300 <= status_code < 400:
                status_code = 502
                error_text = "upstream LLM redirect rejected"
                raise McpGatewayError(error_text, status_code=502)

            if status_code >= 400:
                err_chunks: list[bytes] = []
                err_read = 0
                while err_read < 65_536:
                    piece = resp.read(min(_SSE_READ_BYTES, 65_536 - err_read))
                    if not piece:
                        break
                    resp_hasher.update(piece)
                    err_chunks.append(piece)
                    err_read += len(piece)
                if tier == "bodies":
                    captured_body_chunks.extend(err_chunks)
                error_text = f"upstream LLM provider returned HTTP {status_code}"
                sanitized = json.dumps({"error": error_text}).encode("utf-8")
                return status_code, "application/json", sanitized

            is_stream = want_stream or resp_ct_base == "text/event-stream"
            if is_stream:
                sse_acc = _SseUsageAccumulator(expected_provider)
                out_ct = "text/event-stream; charset=utf-8" if resp_ct_base == "text/event-stream" else resp_ct_raw
                if stream_start is not None:
                    try:
                        stream_start(status_code, out_ct)
                    except OSError:
                        disconnected = True
                        return None
                total_read = 0
                read_fn = getattr(resp, "read1", resp.read)
                while True:
                    chunk = read_fn(_SSE_READ_BYTES)
                    if not chunk:
                        break
                    if total_read + len(chunk) > self.max_llm_response_bytes:
                        remain = self.max_llm_response_bytes - total_read
                        if remain > 0:
                            piece = chunk[:remain]
                            total_read += len(piece)
                            resp_hasher.update(piece)
                            sse_acc.feed(piece)
                            if tier == "bodies" and captured_body_bytes < _max_capture_body:
                                take = min(len(piece), _max_capture_body - captured_body_bytes)
                                captured_body_chunks.append(piece[:take])
                                captured_body_bytes += take
                            if stream_chunk is not None:
                                try:
                                    stream_chunk(piece)
                                except OSError:
                                    disconnected = True
                                    break
                        truncated = True
                        break
                    total_read += len(chunk)
                    resp_hasher.update(chunk)
                    sse_acc.feed(chunk)
                    if tier == "bodies" and captured_body_bytes < _max_capture_body:
                        take = min(len(chunk), _max_capture_body - captured_body_bytes)
                        captured_body_chunks.append(chunk[:take])
                        captured_body_bytes += take
                    if stream_chunk is not None:
                        try:
                            stream_chunk(chunk)
                        except OSError:
                            disconnected = True
                            break
                if not disconnected and not truncated and stream_end is not None:
                    with contextlib.suppress(OSError):
                        stream_end()
                if stream_start is not None:
                    return None
                return status_code, out_ct, b"".join(captured_body_chunks)

            # Non-streaming JSON response
            json_chunks: list[bytes] = []
            total_read = 0
            while True:
                to_read = min(_CHUNK_BYTES, self.max_llm_response_bytes - total_read + 1)
                chunk = resp.read(to_read)
                if not chunk:
                    break
                total_read += len(chunk)
                if total_read > self.max_llm_response_bytes:
                    overshoot = total_read - self.max_llm_response_bytes
                    keep = chunk[: len(chunk) - overshoot]
                    if keep:
                        resp_hasher.update(keep)
                        json_chunks.append(keep)
                    truncated = True
                    status_code = 502
                    error_text = "upstream LLM response exceeded max_llm_response_bytes"
                    raise McpGatewayError(error_text, status_code=502)
                resp_hasher.update(chunk)
                json_chunks.append(chunk)
            raw_resp = b"".join(json_chunks)
            if tier == "bodies":
                captured_body_chunks.append(raw_resp[:_max_capture_body])
            try:
                parsed_resp = json.loads(raw_resp.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                parsed_resp = None
            in_tokens, out_tokens, cached_tokens, finish_reason, tool_call_ids = _extract_json_llm_usage(
                expected_provider, parsed_resp
            )
            return status_code, "application/json", raw_resp
        except McpGatewayError:
            raise
        except (http.client.HTTPException, OSError, ssl.SSLError, ValueError) as exc:
            status_code = 502
            error_text = f"upstream LLM transport error: {type(exc).__name__}"
            raise McpGatewayError(error_text, status_code=502) from None
        finally:
            if conn is not None:
                with contextlib.suppress(Exception):
                    conn.close()
            if lease is not None and session.secrets_manager is not None:
                with contextlib.suppress(Exception):
                    session.secrets_manager.revoke(lease)
            if sse_acc is not None:
                sse_acc.finish()
                in_tokens = sse_acc.input_tokens
                if (
                    expected_provider == "anthropic"
                    and sse_acc.cache_creation_tokens is not None
                    and sse_acc.cache_creation_tokens > 0
                ):
                    in_tokens = (in_tokens or 0) + sse_acc.cache_creation_tokens
                out_tokens = sse_acc.output_tokens
                cached_tokens = sse_acc.cached_tokens
                finish_reason = sse_acc.finish_reason
                tool_call_ids = sse_acc.tool_call_ids
            # Anthropic usage.input_tokens excludes cache_read_input_tokens; normalize to total input_tokens
            # so estimate_call_cost() and SqliteStore.model_usage() stay consistent with OpenAI/LiteLLM.
            if expected_provider == "anthropic" and cached_tokens is not None and cached_tokens > 0:
                in_tokens = (in_tokens or 0) + cached_tokens
            latency_ms = round((time.monotonic() - t0) * 1000.0, 3)
            cost_usd: float | None = None
            saved_cache_cost_usd: float | None = None
            if in_tokens is not None or out_tokens is not None:
                custom_prices = manifest.custom_price_table(manifest.backend)
                est = estimate_call_cost(
                    manifest.pinned_model_id,
                    input_tokens=in_tokens or 0,
                    output_tokens=out_tokens or 0,
                    cached_tokens=cached_tokens or 0,
                    custom_prices=custom_prices or None,
                )
                if isinstance(est, Mapping):
                    raw_cost = est.get("cost_usd")
                    if (
                        isinstance(raw_cost, (int, float))
                        and not isinstance(raw_cost, bool)
                        and math.isfinite(raw_cost)
                    ):
                        cost_usd = float(raw_cost)
                    raw_saved = est.get("saved_cache_cost_usd")
                    if (
                        isinstance(raw_saved, (int, float))
                        and not isinstance(raw_saved, bool)
                        and math.isfinite(raw_saved)
                    ):
                        saved_cache_cost_usd = float(raw_saved)
            ev_data: dict[str, Any] = {
                "provider": manifest.provider,
                "model": manifest.pinned_model_id,
                "source": "llm_proxy",
                "status_code": status_code,
                "latency_ms": latency_ms,
                "request_sha256": req_sha256,
                "response_sha256": resp_hasher.hexdigest(),
                "stream": is_stream,
                "truncated": truncated,
                "disconnected": disconnected,
            }
            if manifest.pinned_uri or manifest.uri:
                ev_data["model_uri"] = manifest.pinned_uri or manifest.uri
            if in_tokens is not None:
                ev_data["input_tokens"] = in_tokens
            if out_tokens is not None:
                ev_data["output_tokens"] = out_tokens
            if cached_tokens is not None:
                ev_data["cached_tokens"] = cached_tokens
            if cost_usd is not None:
                ev_data["cost_usd"] = cost_usd
            if saved_cache_cost_usd is not None:
                ev_data["saved_cache_cost_usd"] = saved_cache_cost_usd
            if finish_reason is not None:
                ev_data["finish_reason"] = finish_reason
            if tool_call_ids:
                ev_data["tool_call_ids"] = tool_call_ids
            if error_text is not None:
                ev_data["error"] = error_text
            ev_payload: dict[str, Any] | None = None
            if tier == "bodies":
                ev_payload = {
                    "request": outbound_body[:_max_capture_body].decode("utf-8", errors="replace"),
                    "response": b"".join(captured_body_chunks)[:_max_capture_body].decode("utf-8", errors="replace"),
                }
            refs = [r for r in (manifest.uri, manifest.pinned_uri) if r]
            with contextlib.suppress(McpGatewayError):
                session.emit_observed("model_called", "llm_proxy", refs=refs, data=ev_data, payload=ev_payload)

    def ingest_otlp_traces(
        self,
        session: BrokerGatewaySession,  # Authenticated per-run gateway session
        raw_body: bytes,  # Raw OTLP/HTTP JSON request body
        *,
        content_type: str | None = None,  # Incoming Content-Type header
        content_encoding: str | None = None,  # Incoming Content-Encoding header
    ) -> tuple[int, dict[str, Any]]:  # (status_code, OTLP JSON response body)
        """Validate, scrub, and record OTLP/HTTP JSON trace spans into ``provevi`` with ``confidence='parsed'``."""
        ce_val = (content_encoding or "").strip().lower()
        if ce_val and ce_val != "identity":
            raise McpGatewayError(
                f"unsupported OTLP Content-Encoding {ce_val!r}; uncompressed application/json is required",
                status_code=415,
            )
        ct_base = (content_type or "").split(";", 1)[0].strip().lower()
        if ct_base and ct_base != "application/json":
            raise McpGatewayError(
                f"unsupported OTLP Content-Type {ct_base!r}; only application/json is supported", status_code=415
            )
        if not session.check_rate_limit("otel", session.otlp_rate_limit_rpm):
            raise McpGatewayError("OTLP ingest rate limit exceeded", status_code=429)
        if len(raw_body) > self.max_otlp_request_bytes:
            raise McpGatewayError("OTLP request body exceeds max_otlp_request_bytes", status_code=413)
        try:
            doc = json.loads(
                raw_body.decode("utf-8"), parse_constant=_reject_json_constant, parse_float=_parse_finite_float
            )
        except (UnicodeDecodeError, ValueError):
            raise McpGatewayError("OTLP request body must be valid JSON", status_code=400) from None
        if not isinstance(doc, dict):
            raise McpGatewayError("OTLP request body must be a JSON object", status_code=400)

        resource_spans = doc.get("resourceSpans")
        if resource_spans is None:
            resource_spans = []
        if not isinstance(resource_spans, list):
            raise McpGatewayError("OTLP resourceSpans must be a list", status_code=400)

        flat_spans: list[tuple[dict[str, Any], str, dict[str, Any], dict[str, Any]]] = []
        for rs in resource_spans:
            if not isinstance(rs, dict):
                continue
            res_obj = rs.get("resource") if isinstance(rs.get("resource"), dict) else {}
            res_attrs = _decode_otlp_kv_list(res_obj.get("attributes"))
            scope_spans = rs.get("scopeSpans")
            if not isinstance(scope_spans, list):
                continue
            for ss in scope_spans:
                if not isinstance(ss, dict):
                    continue
                scope_obj = ss.get("scope") if isinstance(ss.get("scope"), dict) else {}
                lib_name = str(scope_obj.get("name") or "otlp")
                scope_attrs = _decode_otlp_kv_list(scope_obj.get("attributes"))
                spans = ss.get("spans")
                if not isinstance(spans, list):
                    continue
                for sp in spans:
                    if not isinstance(sp, dict):
                        continue
                    flat_spans.append((res_attrs, lib_name, scope_attrs, sp))
                    if len(flat_spans) > self.max_otlp_spans_per_batch:
                        raise McpGatewayError(
                            f"OTLP batch exceeds max_otlp_spans_per_batch ({self.max_otlp_spans_per_batch})",
                            status_code=413,
                        )

        tier = _effective_telemetry_level(session.ctx)
        accepted = 0
        for res_attrs, lib_name, scope_attrs, sp in flat_spans:
            span_attrs = _decode_otlp_kv_list(sp.get("attributes"))
            merged_attrs = {**res_attrs, **scope_attrs, **span_attrs}
            visible_attrs = _telemetry_attributes_for(merged_attrs, tier)
            status_obj = sp.get("status") if isinstance(sp.get("status"), dict) else {}
            status_code = status_obj.get("code")
            status_str = (
                str(status_code)
                if isinstance(status_code, (str, int)) and not isinstance(status_code, bool)
                else "UNSET"
            )
            raw_parent_span_id = sp.get("parentSpanId")
            span_data: dict[str, Any] = {
                "name": sp["name"] if isinstance(sp.get("name"), str) else "",
                "library": lib_name,
                "trace_id": sp["traceId"] if isinstance(sp.get("traceId"), str) else "",
                "span_id": sp["spanId"] if isinstance(sp.get("spanId"), str) else "",
                "parent_span_id": raw_parent_span_id
                if isinstance(raw_parent_span_id, str) and raw_parent_span_id
                else None,
                "start_time": _parse_int_ns(sp.get("startTimeUnixNano")),
                "end_time": _parse_int_ns(sp.get("endTimeUnixNano")),
                "status": status_str,
                "attributes": visible_attrs,
            }
            payload: dict[str, Any] | None = None
            if tier == "bodies":
                body_attrs = {k: v for k, v in merged_attrs.items() if k not in visible_attrs}
                ev_list: list[dict[str, Any]] = []
                if isinstance(sp.get("events"), list):
                    for ev in sp["events"]:
                        if isinstance(ev, dict):
                            ev_list.append(
                                {
                                    "name": ev["name"] if isinstance(ev.get("name"), str) else "",
                                    "time": _parse_int_ns(ev.get("timeUnixNano")),
                                    "attributes": _decode_otlp_kv_list(ev.get("attributes")),
                                }
                            )
                link_list: list[dict[str, Any]] = []
                if isinstance(sp.get("links"), list):
                    for ln in sp["links"]:
                        if isinstance(ln, dict):
                            link_list.append(
                                {
                                    "trace_id": ln["traceId"] if isinstance(ln.get("traceId"), str) else "",
                                    "span_id": ln["spanId"] if isinstance(ln.get("spanId"), str) else "",
                                    "attributes": _decode_otlp_kv_list(ln.get("attributes")),
                                }
                            )
                if body_attrs or ev_list or link_list:
                    payload = {"attributes": body_attrs, "events": ev_list, "links": link_list}
            session.emit_parsed(
                "span_recorded",
                "otlp_ingest",
                refs=[],
                data=span_data,
                payload=payload,
            )
            accepted += 1
        return 200, {"partialSuccess": {}, "accepted_spans": accepted}


def _make_gateway_handler(
    gateway: BrokerGateway,
    *,
    request_timeout: float = 30.0,
    llm_request_timeout: float | None = None,
) -> type[http.server.BaseHTTPRequestHandler]:
    """Build an HTTP request handler class bound to one BrokerGateway instance."""
    eff_llm_timeout = gateway.llm_request_timeout if llm_request_timeout is None else llm_request_timeout

    class _Handler(http.server.BaseHTTPRequestHandler):
        """HTTP handler exposing /api/v1/broker/{execution_id}/tools, /mcp, /llm/*, and /otel/v1/traces."""

        protocol_version = "HTTP/1.1"

        def setup(self) -> None:
            """Apply a bounded socket timeout before reading any HTTP request bytes."""
            self.request.settimeout(request_timeout)
            super().setup()

        def _send_bytes(self, status: int, content_type: str, raw: bytes) -> None:
            """Write a complete HTTP response with explicit Content-Length."""
            self.close_connection = True
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(raw)

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            """Write a JSON response with explicit Content-Length."""
            try:
                raw = json.dumps(payload, default=str, allow_nan=False).encode("utf-8")
            except (TypeError, ValueError):
                status = 500
                raw = b'{"error": "internal gateway error"}'
            self._send_bytes(status, "application/json", raw)

        def _parse_route(self) -> tuple[str, str, Any, dict[str, list[str]]] | None:
            """Parse /api/v1/broker/{exec_id}/{tools|mcp|llm/...|otel/...} with strict traversal checks."""
            if "#" in self.path:
                return None
            try:
                parsed = urllib.parse.urlsplit(self.path)
            except ValueError:
                return None
            if (
                not parsed.path.startswith("/")
                or "//" in parsed.path
                or (len(parsed.path) > 1 and parsed.path.endswith("/"))
            ):
                return None
            raw_segments = [p for p in parsed.path.split("/") if p]
            if (
                len(raw_segments) < 5
                or raw_segments[0] != "api"
                or raw_segments[1] != "v1"
                or raw_segments[2] != "broker"
            ):
                return None
            exec_id = urllib.parse.unquote(raw_segments[3])
            if not exec_id or any(ord(ch) < 32 or ord(ch) == 127 for ch in exec_id):
                return None
            tail_raw = raw_segments[4:]
            qs = urllib.parse.parse_qs(parsed.query)
            endpoint = tail_raw[0]
            if endpoint in ("tools", "mcp"):
                if len(tail_raw) != 1:
                    return None
                return endpoint, exec_id, "", qs
            if endpoint in ("llm", "otel"):
                if parsed.query or "?" in self.path:
                    return "forbidden", exec_id, "query parameters are forbidden on LLM and OTLP proxy routes", qs
                for seg in tail_raw:
                    low_seg = seg.lower()
                    if "%2f" in low_seg or "%5c" in low_seg or "\\" in seg:
                        return "forbidden", exec_id, "encoded path separators are forbidden", qs
                    dec = urllib.parse.unquote(seg)
                    if (
                        dec in (".", "..")
                        or "/" in dec
                        or "\\" in dec
                        or any(ord(ch) < 32 or ord(ch) == 127 for ch in dec)
                    ):
                        return "forbidden", exec_id, "path traversal segment is forbidden", qs
                if endpoint == "llm":
                    if len(tail_raw) < 3:
                        return "forbidden", exec_id, "LLM proxy path is not allowed", qs
                    provider_seg = tail_raw[1]
                    subpath = "/" + "/".join(tail_raw[2:])
                    return "llm", exec_id, (provider_seg, subpath), qs
                subpath = "/" + "/".join(tail_raw[1:]) if len(tail_raw) > 1 else "/"
                return "otel", exec_id, subpath, qs
            return None

        def do_GET(self) -> None:  # noqa: N802
            """Serve GET /api/v1/broker/{execution_id}/tools."""
            route = self._parse_route()
            if route is None:
                self._send_json(404, {"error": "not found"})
                return
            kind, exec_id, _, qs = route
            if kind == "forbidden":
                self._send_json(403, {"error": "forbidden"})
                return
            if kind != "tools":
                self._send_json(404, {"error": "not found"})
                return
            try:
                session = gateway.authenticate_headers(exec_id, self.headers, allow_api_key=False)
                server_q = qs.get("server", [None])[0]
                tools = gateway.list_tools(session, server=server_q)
            except McpGatewayError as exc:
                self._send_json(exc.status_code, {"error": str(exc)})
                return
            except Exception:
                self._send_json(500, {"error": "internal gateway error"})
                return
            self._send_json(200, {"tools": tools, "servers": sorted(session.servers)})

        def do_POST(self) -> None:  # noqa: N802
            """Serve POST /mcp, /llm/{anthropic,openai,codex}/v1/..., and /otel/v1/traces."""
            route = self._parse_route()
            if route is None:
                self._send_json(404, {"error": "not found"})
                return
            kind, exec_id, target, qs = route
            if kind == "forbidden":
                self._send_json(403, {"error": str(target)})
                return
            if kind == "mcp":
                try:
                    session = gateway.authenticate_headers(exec_id, self.headers, allow_api_key=False)
                except McpGatewayError as exc:
                    self._send_json(exc.status_code, {"error": str(exc)})
                    return
                if self.headers.get("Transfer-Encoding") is not None:
                    self._send_json(501, {"error": "Transfer-Encoding is not supported"})
                    return
                try:
                    raw = _read_http_body(
                        self.headers, self.rfile, max_bytes=MAX_GATEWAY_REQUEST_BYTES, timeout=request_timeout
                    )
                except McpGatewayError as exc:
                    self._send_json(exc.status_code, {"error": str(exc)})
                    return
                except (TimeoutError, OSError):
                    self.close_connection = True
                    return
                if not raw:
                    raw = b"{}"
                try:
                    body = json.loads(
                        raw.decode("utf-8"), parse_constant=_reject_json_constant, parse_float=_parse_finite_float
                    )
                except (UnicodeDecodeError, ValueError):
                    self._send_json(400, {"error": "request body must be valid JSON"})
                    return
                server_hdr = self.headers.get("X-Mahacata-Mcp-Server") or qs.get("server", [None])[0]
                try:
                    status, response = gateway.handle_jsonrpc(session, body, server_header=server_hdr)
                except Exception:
                    self._send_json(500, {"error": "internal gateway error"})
                    return
                self._send_json(status, response)
                return

            if kind == "llm":
                provider_seg, subpath = target
                try:
                    session = gateway.authenticate_headers(
                        exec_id,
                        self.headers,
                        allow_api_key=(provider_seg.strip().lower() == "anthropic"),
                    )
                except McpGatewayError as exc:
                    self._send_json(exc.status_code, {"error": str(exc)})
                    return
                if (provider_seg.strip().lower(), subpath) not in _ALLOWED_LLM_ROUTES:
                    self._send_json(403, {"error": f"LLM proxy path {provider_seg}{subpath} is not allowed"})
                    return
                try:
                    raw = _read_http_body(
                        self.headers, self.rfile, max_bytes=gateway.max_llm_request_bytes, timeout=request_timeout
                    )
                except McpGatewayError as exc:
                    self._send_json(exc.status_code, {"error": str(exc)})
                    return
                except (TimeoutError, OSError):
                    self.close_connection = True
                    return
                self.request.settimeout(eff_llm_timeout)

                stream_started = False

                def _stream_start(status: int, content_type: str) -> None:
                    """Send HTTP/1.1 chunked response headers for a streaming SSE response."""
                    nonlocal stream_started
                    stream_started = True
                    self.close_connection = True
                    self.send_response(status)
                    self.send_header("Content-Type", content_type)
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Transfer-Encoding", "chunked")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.flush()

                def _stream_chunk(data: bytes) -> None:
                    """Write one HTTP/1.1 chunked frame immediately to the worker."""
                    if not data:
                        return
                    self.wfile.write(f"{len(data):x}\r\n".encode("ascii") + data + b"\r\n")
                    self.wfile.flush()

                def _stream_end() -> None:
                    """Write the terminating zero-length HTTP/1.1 chunk."""
                    self.wfile.write(b"0\r\n\r\n")
                    self.wfile.flush()

                try:
                    result = gateway.proxy_llm_request(
                        session,
                        provider_seg,
                        subpath,
                        raw,
                        dict(self.headers.items()),
                        stream_start=_stream_start,
                        stream_chunk=_stream_chunk,
                        stream_end=_stream_end,
                    )
                except McpGatewayError as exc:
                    if not stream_started:
                        self._send_json(exc.status_code, {"error": str(exc)})
                    return
                except Exception:
                    if not stream_started:
                        self._send_json(500, {"error": "internal gateway error"})
                    return
                if result is not None and not stream_started:
                    r_status, r_ct, r_bytes = result
                    self._send_bytes(r_status, r_ct, r_bytes)
                return

            if kind == "otel":
                try:
                    session = gateway.authenticate_headers(exec_id, self.headers, allow_api_key=False)
                except McpGatewayError as exc:
                    self._send_json(exc.status_code, {"error": str(exc)})
                    return
                if target != "/v1/traces":
                    self._send_json(403, {"error": f"OTLP path {target} is not allowed"})
                    return
                try:
                    raw = _read_http_body(
                        self.headers, self.rfile, max_bytes=gateway.max_otlp_request_bytes, timeout=request_timeout
                    )
                except McpGatewayError as exc:
                    self._send_json(exc.status_code, {"error": str(exc)})
                    return
                except (TimeoutError, OSError):
                    self.close_connection = True
                    return
                try:
                    status, resp_obj = gateway.ingest_otlp_traces(
                        session,
                        raw,
                        content_type=self.headers.get("Content-Type"),
                        content_encoding=self.headers.get("Content-Encoding"),
                    )
                except McpGatewayError as exc:
                    self._send_json(exc.status_code, {"error": str(exc)})
                    return
                except Exception:
                    self._send_json(500, {"error": "internal gateway error"})
                    return
                self._send_json(status, resp_obj)
                return

            self._send_json(404, {"error": "not found"})

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            """Silence default stderr access logs so credentials never leak to stderr."""

    return _Handler


class _ThreadingUnixHTTPServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    """Multi-threaded Unix domain socket HTTP server with atomic 0o600 socket creation."""

    daemon_threads = True
    allow_reuse_address = True

    def server_bind(self) -> None:
        """Bind the Unix domain socket under umask 0o177 so it is never world-accessible."""
        with _UMASK_LOCK:
            old_umask = os.umask(0o177)
            try:
                super().server_bind()
            finally:
                os.umask(old_umask)

    def handle_error(self, request: Any, client_address: Any) -> None:
        """Suppress noisy stderr tracebacks on client disconnects or socket timeouts."""


class _QuietThreadingHTTPServer(http.server.ThreadingHTTPServer):
    """ThreadingHTTPServer that suppresses stderr tracebacks on client timeouts."""

    def handle_error(self, request: Any, client_address: Any) -> None:
        """Suppress noisy stderr tracebacks on client disconnects or socket timeouts."""


class BrokerGatewayServer:
    """Lifecycle wrapper serving ``BrokerGateway`` on a Unix domain socket or loopback TCP port."""

    def __init__(
        self,
        gateway: BrokerGateway,  # BrokerGateway instance handling requests
        *,
        unix_socket: Path | None = None,  # Optional Unix domain socket path for sandbox bind-mounting
        tcp_host: str = "127.0.0.1",  # Loopback host used when unix_socket is None
        tcp_port: int = 0,  # TCP port (0 selects an ephemeral loopback port)
        socket_mode: int = 0o600,  # POSIX permissions applied to unix_socket after bind
        request_timeout: float = 30.0,  # Per-request socket timeout in seconds
        llm_request_timeout: float | None = None,  # LLM stream timeout (defaults to gateway)
    ) -> None:
        self.gateway = gateway
        self.unix_socket = Path(unix_socket) if unix_socket is not None else None
        self.tcp_host = tcp_host
        self.tcp_port = tcp_port
        self.socket_mode = socket_mode
        self.request_timeout = request_timeout
        self.llm_request_timeout = llm_request_timeout
        self._server: Any = None
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str | None:  # Base HTTP URL when serving on TCP, or None for Unix socket mode
        """Return the base HTTP URL when listening on TCP."""
        if self._server is None or self.unix_socket is not None:
            return None
        host, port = self._server.server_address[:2]
        return _format_http_url(str(host), int(port))

    def start(self) -> BrokerGatewayServer:  # Started server instance
        """Bind the listener and start serving Broker Gateway requests in a background thread."""
        if self._server is not None:
            raise McpGatewayError("BrokerGatewayServer is already started", status_code=500)
        handler_cls = _make_gateway_handler(
            self.gateway,
            request_timeout=self.request_timeout,
            llm_request_timeout=self.llm_request_timeout,
        )
        if self.unix_socket is not None:
            if self.unix_socket.is_symlink():
                raise McpGatewayError(f"unix_socket must not be a symlink: {self.unix_socket}", status_code=500)
            if self.unix_socket.parent.is_symlink():
                raise McpGatewayError(
                    f"unix_socket parent must not be a symlink: {self.unix_socket.parent}", status_code=500
                )
            sock_str = str(self.unix_socket)
            if len(sock_str.encode("utf-8")) > _MAX_UNIX_SOCKET_BYTES:
                raise McpGatewayError(
                    f"unix_socket path exceeds AF_UNIX limit ({_MAX_UNIX_SOCKET_BYTES} bytes): {sock_str}",
                    status_code=500,
                )
            if not self.unix_socket.parent.exists():
                self.unix_socket.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                os.chmod(self.unix_socket.parent, 0o700)
            self.unix_socket.unlink(missing_ok=True)
            srv: Any = _ThreadingUnixHTTPServer(str(self.unix_socket), handler_cls)
            try:
                os.chmod(self.unix_socket, self.socket_mode)
            except Exception:
                srv.server_close()
                self.unix_socket.unlink(missing_ok=True)
                raise
            self._server = srv
        else:
            self._server = _QuietThreadingHTTPServer((self.tcp_host, self.tcp_port), handler_cls)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def close(self) -> None:  # Stops listener and removes Unix socket file when present
        """Shut down the background server thread and unlink the Unix socket file."""
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None
        if self.unix_socket is not None and not self.unix_socket.is_symlink():
            self.unix_socket.unlink(missing_ok=True)

    def __enter__(self) -> BrokerGatewayServer:
        """Start the server when entering a context block."""
        return self.start()

    def __exit__(self, *_exc: object) -> None:
        """Stop the server when leaving a context block."""
        self.close()


class TcpToUdsRelay:
    """Loopback TCP-to-Unix-socket byte forwarder for ``bwrap --unshare-net`` and Docker sidecars."""

    def __init__(
        self,
        unix_socket: Path,  # Target Unix domain socket (for example /run/mahacata/broker.sock)
        *,
        host: str = "127.0.0.1",  # Loopback bind host inside the sandbox or sidecar
        port: int = 0,  # Loopback TCP port (0 selects an ephemeral port)
        idle_timeout: float = 30.0,  # Maximum idle seconds before closing a stalled relay connection
    ) -> None:
        self.unix_socket = Path(unix_socket)
        self.host = host
        self.port = port
        self.idle_timeout = idle_timeout
        self._server: socketserver.ThreadingTCPServer | None = None
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    @property
    def url(self) -> str:  # Base loopback HTTP URL bound by this relay
        """Return the base HTTP URL exposed by the started loopback relay."""
        if self._server is None:
            raise McpGatewayError("relay has not been started")
        host, port = self._server.server_address[:2]
        return _format_http_url(str(host), int(port))

    @property
    def bound_port(self) -> int:  # Ephemeral or configured TCP port bound by this relay
        """Return the bound TCP port exposed by the started relay."""
        if self._server is None:
            raise McpGatewayError("relay has not been started")
        return int(self._server.server_address[1])

    def start(self) -> TcpToUdsRelay:  # Started relay instance
        """Start forwarding TCP connections from ``127.0.0.1:<port>`` to ``unix_socket``."""
        if self._server is not None:
            raise McpGatewayError("relay is already started", status_code=500)
        if self.unix_socket.is_symlink():
            raise McpGatewayError(f"relay unix_socket must not be a symlink: {self.unix_socket}", status_code=500)
        sock_path = self.unix_socket
        idle_timeout = self.idle_timeout
        stop_ev = self._stop
        stop_ev.clear()

        class _BridgeHandler(socketserver.BaseRequestHandler):
            """Bi-directional TCP to Unix domain socket stream bridge with bounded idle timeout."""

            def handle(self) -> None:
                """Forward bytes between accepted TCP client and Unix domain socket."""
                if sock_path.is_symlink():
                    return
                upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                upstream.settimeout(min(5.0, idle_timeout))
                try:
                    upstream.connect(str(sock_path))
                except OSError:
                    upstream.close()
                    return
                client = self.request
                client.setblocking(False)
                upstream.setblocking(False)
                sel = selectors.DefaultSelector()
                sel.register(client, selectors.EVENT_READ, data="client")
                sel.register(upstream, selectors.EVENT_READ, data="upstream")
                last_activity = time.monotonic()
                try:
                    while not stop_ev.is_set():
                        remaining = idle_timeout - (time.monotonic() - last_activity)
                        if remaining <= 0:
                            break
                        events = sel.select(timeout=min(0.2, remaining))
                        if not events:
                            continue
                        done = False
                        for key, _ in events:
                            src: socket.socket = key.fileobj  # type: ignore[assignment]
                            dst = upstream if key.data == "client" else client
                            try:
                                data = src.recv(65_536)
                            except (BlockingIOError, InterruptedError):  # pragma: no cover - spurious readiness
                                continue
                            except OSError:  # pragma: no cover - peer reset mid-read
                                done = True
                                break
                            if not data:
                                with contextlib.suppress(OSError):
                                    dst.shutdown(socket.SHUT_WR)
                                sel.unregister(src)
                                if key.data == "upstream" or not sel.get_map():
                                    done = True
                                    break
                                continue
                            last_activity = time.monotonic()
                            try:
                                dst.setblocking(True)
                                dst.settimeout(min(5.0, idle_timeout))
                                dst.sendall(data)
                                dst.setblocking(False)
                            except OSError:  # pragma: no cover - peer closed mid-write
                                done = True
                                break
                        if done:
                            break
                finally:
                    sel.close()
                    upstream.close()

        class _RelayServer(socketserver.ThreadingTCPServer):
            """Daemon-threaded TCP server for loopback relay."""

            allow_reuse_address = True
            daemon_threads = True

            def handle_error(self, request: Any, client_address: Any) -> None:
                """Suppress noisy stderr tracebacks on relay client disconnects."""

        self._server = _RelayServer((self.host, self.port), _BridgeHandler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def close(self) -> None:  # Stops the relay server thread
        """Shut down the loopback TCP-to-Unix relay."""
        self._stop.set()
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    def __enter__(self) -> TcpToUdsRelay:
        """Start the relay when entering a context block."""
        return self.start()

    def __exit__(self, *_exc: object) -> None:
        """Stop the relay when leaving a context block."""
        self.close()


def collect_mcp_credential_refs(
    catalog: Any,  # Open provcat Catalog resolving mcp:// manifests
    mcp_uris: Sequence[str],  # Logical or pinned mcp:// URIs referenced by a run
    *,
    strict: bool = False,  # When True, require commit/version-pinned mcp.yaml manifests
) -> list[str]:  # Deduplicated ordered list of credential_ref strings for SecretsManager leasing
    """Return all ``auth.credential_ref`` references declared by ``mcp_uris``."""
    from provcat import read_mcp

    refs: list[str] = []
    seen: set[str] = set()
    for uri in mcp_uris:
        if not isinstance(uri, str) or not uri.startswith("mcp://"):
            continue
        manifest = read_mcp(catalog, uri, strict=strict)
        ref = manifest.auth.credential_ref if manifest.auth is not None else None
        if isinstance(ref, str) and ref.strip() and ref not in seen:
            seen.add(ref)
            refs.append(ref)
    return refs


def validate_mcp_and_paged_preflight(
    catalog: Any,  # Open provcat Catalog resolving mcp:// manifests
    *,
    mcp_servers: Sequence[str],  # Requested mcp:// URIs from AgentSpec.mcp_servers
    provcat_ro_prefixes: Sequence[str],  # Requested provcat-ro read-only URI prefixes
    org: str,  # Run org segment
    domain: str,  # Run domain segment
    env: str,  # Run env segment
    strict: bool = False,  # When True, require pinned commit/version on each mcp.yaml
    profile: Any = None,  # Optional compiled ProfilePolicy enforced before reading manifests
    project_uri: str = "",  # Caller project:// URI for allowed_callers ACL checks
    app_uri: str = "",  # Caller app:// URI for allowed_callers ACL checks
    profile_pin: str = "",  # Caller profile:// pin for allowed_callers ACL checks
    allow: Sequence[str] = (),  # Optional explicit run.allow entries permitting moving selectors
) -> list[str]:  # Deduplicated auth.credential_ref list for validated MCP manifests
    """Validate ``mcp_servers`` and ``provcat_ro_prefixes`` against policy before leasing credentials."""
    from provcat import parse as parse_uri
    from provcat import read_mcp, validate_mcp_uri
    from provevi import ProveviError

    from .provcat_mcp import PROVCAT_RO_BUILTIN_NAME

    has_paged = bool(provcat_ro_prefixes)
    if has_paged and profile is not None:
        ro_uri = f"mcp://{org}/{domain}/{env}/{PROVCAT_RO_BUILTIN_NAME}"
        profile.check_uri_scheme("mcp", mcp_server=PROVCAT_RO_BUILTIN_NAME, mcp_uri=ro_uri)
        for pref in provcat_ro_prefixes:
            parsed_pref = parse_uri(pref)
            profile.check_uri_scheme(parsed_pref.scheme)

    prov_ctx = ProvenanceContext(
        parent_run="preflight",
        project_uri=project_uri,
        app_uri=app_uri,
        profile_pin=profile_pin,
    )
    allow_set = set(allow)
    commit_re = re.compile(r"^[0-9a-f]{7,64}\Z")
    seen_canon: set[str] = set()
    cred_refs: list[str] = []
    seen_refs: set[str] = set()
    for raw_uri in mcp_servers:
        parsed_raw = parse_uri(raw_uri)
        if parsed_raw.scheme != "mcp" or not parsed_raw.authority or len(parsed_raw.segments) != 3:
            raise ProveviError(f"MCP URI {raw_uri!r} must use exact 4-segment mcp://org/domain/env/name shape")
        sel = parsed_raw.selector
        if sel is not None and raw_uri not in allow_set:
            valid_pin = (sel.kind == "commit" and bool(commit_re.fullmatch(sel.value))) or (
                sel.kind == "version" and bool(sel.value)
            )
            if not valid_pin:
                raise ProveviError(
                    f"MCP URI {raw_uri!r} carries a moving selector (?at={sel.kind}:{sel.value}); "
                    "pin by commit/version or list it explicitly in run.allow"
                )
        canon_folder, _ = validate_mcp_uri(raw_uri)
        parsed = parse_uri(canon_folder)
        uri_org = parsed.authority
        uri_env = parsed.segments[1]
        srv_name = parsed.segments[2]
        if uri_org != org:
            raise ProveviError(f"MCP URI {raw_uri!r} does not match run scope org={org!r} env={env!r}")
        if uri_env != env:
            if profile is None or not profile.allows_cross_env_mcp(canon_folder):
                raise ProveviError(f"MCP URI {raw_uri!r} does not match run scope org={org!r} env={env!r}")
        if has_paged and srv_name == PROVCAT_RO_BUILTIN_NAME:
            raise ProveviError(
                f"mcp_servers cannot declare {PROVCAT_RO_BUILTIN_NAME!r} when provcat_ro_prefixes is set"
            )
        if canon_folder in seen_canon:
            raise ProveviError(f"duplicate MCP server URI {canon_folder!r} in agent.mcp_servers")
        seen_canon.add(canon_folder)
        if profile is not None:
            profile.check_uri_scheme("mcp", mcp_server=srv_name, mcp_uri=canon_folder)
        manifest = read_mcp(catalog, raw_uri, strict=strict)
        if has_paged and (manifest.name == PROVCAT_RO_BUILTIN_NAME or manifest.builtin == PROVCAT_RO_BUILTIN_NAME):
            raise ProveviError(
                f"MCP manifest {raw_uri!r} cannot claim built-in {PROVCAT_RO_BUILTIN_NAME!r} "
                "when provcat_ro_prefixes is set"
            )
        if profile is not None and profile.db_read_only and not manifest.policy.read_only:
            raise ProveviError(f"profile policy requires read-only MCP services; {manifest.name!r} has read_only=false")
        if manifest.policy.allowed_callers and not _caller_matches(manifest.policy.allowed_callers, prov_ctx):
            raise ProveviError(f"caller is not permitted by allowed_callers on MCP server {manifest.name!r}")
        ref = manifest.auth.credential_ref if manifest.auth is not None else None
        if isinstance(ref, str) and ref.strip() and ref not in seen_refs:
            seen_refs.add(ref)
            cred_refs.append(ref)
    return cred_refs
