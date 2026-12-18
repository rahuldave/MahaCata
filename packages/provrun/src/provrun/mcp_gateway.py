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
from typing import TYPE_CHECKING, Any

from provcat.mcp import McpManifest
from provevi import ProveviError

from .errors import ProvrunError
from .secrets import SecretError, SecretsManager

if TYPE_CHECKING:
    from .access import Broker
    from .context import RunContext

__all__ = [
    "MAX_GATEWAY_REQUEST_BYTES",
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
_MAX_UNIX_SOCKET_BYTES = 103
_CHUNK_BYTES = 65_536
_LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "localhost", "::1"})
_UpstreamCaller = Callable[[str, Mapping[str, str], dict[str, Any], float, int], dict[str, Any]]
_UMASK_LOCK = threading.Lock()
_JTI_LOCK = threading.Lock()
_JTI_EXPIRIES: dict[int, dict[str, int]] = {}
_MAX_TRACKED_JTI_SETS = 256
_CAP_LIST_KEYS: tuple[str, ...] = ("rows", "items", "records", "entries", "matches")
_AWS_IPV6_IMDS = ipaddress.IPv6Address("fd00:ec2::254")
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


def _is_forbidden_upstream_ip(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Return True when ip_obj is link-local, unspecified, multicast, or cloud IMDS."""
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        return _is_forbidden_upstream_ip(ip_obj.ipv4_mapped)
    is_aws_imds = isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.packed == _AWS_IPV6_IMDS.packed
    return ip_obj.is_link_local or ip_obj.is_unspecified or ip_obj.is_multicast or is_aws_imds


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

    def __repr__(self) -> str:
        """Return a safe representation that never exposes bearer_token or provenance_secret."""
        return (
            f"BrokerGatewaySession(execution_id={self.execution_id!r}, "
            f"run_id={self.ctx.run_id!r}, servers={sorted(self.servers)!r})"
        )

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
        with self._emit_lock:
            if self._closed:
                raise McpGatewayError("broker session is closed", status_code=401, rpc_code=-32001)
            try:
                if payload is not None:
                    self.ctx.recorder.emit(kind, source, refs=refs, data=data, payload=payload, confidence="observed")
                else:
                    self.ctx.recorder.emit(kind, source, refs=refs, data=data, confidence="observed")
            except ProveviError:
                raise McpGatewayError("broker session recorder is closed", status_code=401, rpc_code=-32001) from None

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
    ) -> None:
        self._sessions: dict[str, BrokerGatewaySession] = {}
        self._lock = threading.Lock()
        self._builtins: dict[str, BuiltinMcpHandler] = dict(builtin_handlers or {})
        self.allow_http_loopback = allow_http_loopback
        self._upstream_caller = upstream_caller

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
    ) -> BrokerGatewaySession:  # Registered session containing only policy-permitted servers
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
        with self._lock:
            session = self._sessions.get(execution_id)
        if session is None or session.closed or not isinstance(authorization_header, str):
            raise McpGatewayError("unauthorized broker session", status_code=401, rpc_code=-32001)
        scheme, sep, token = authorization_header.strip().partition(" ")
        if (
            not sep
            or scheme.lower() != "bearer"
            or not hmac.compare_digest(token.strip().encode("utf-8"), session.bearer_token.encode("utf-8"))
        ):
            raise McpGatewayError("invalid broker bearer token", status_code=401, rpc_code=-32001)
        return session

    def _validate_upstream_url(self, url: str) -> str:
        """Require HTTPS (or loopback HTTP only when enabled) without userinfo or link-local/IMDS IPs."""
        if any(ord(ch) <= 32 or ord(ch) == 127 for ch in url):
            raise McpGatewayError("upstream MCP URL contains invalid control characters", status_code=502)
        try:
            parsed = urllib.parse.urlsplit(url)
            _ = parsed.port
        except ValueError as exc:
            raise McpGatewayError(f"invalid upstream MCP URL: {exc}", status_code=502) from None
        scheme = parsed.scheme.lower()
        host = (parsed.hostname or "").lower().rstrip(".")
        if not host:
            raise McpGatewayError("upstream MCP URL missing hostname", status_code=502)
        if parsed.username is not None or parsed.password is not None:
            raise McpGatewayError("upstream MCP URL must not embed credentials in userinfo", status_code=502)
        if host in _METADATA_HOSTS:
            raise McpGatewayError("upstream MCP URL targets forbidden metadata host", status_code=502)
        ip_obj = _parse_ip_literal(host)
        if ip_obj is not None:
            if _is_forbidden_upstream_ip(ip_obj):
                raise McpGatewayError("upstream MCP URL targets forbidden link-local or metadata IP", status_code=502)
        elif host not in _LOOPBACK_HOSTS:
            try:
                infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
            except OSError:
                infos = []
            for info in infos:
                resolved = _parse_ip_literal(str(info[4][0]))
                if resolved is not None and _is_forbidden_upstream_ip(resolved):
                    raise McpGatewayError(
                        "upstream MCP URL resolves to forbidden link-local or metadata IP", status_code=502
                    )
        if scheme == "https":
            return url
        if scheme == "http" and self.allow_http_loopback and host in _LOOPBACK_HOSTS:
            return url
        raise McpGatewayError("upstream MCP URL requires HTTPS", status_code=502)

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
                except SecretError as exc:
                    raise McpGatewayError(
                        f"failed to resolve credential for MCP server {manifest.name!r}: {exc}",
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
        """POST a JSON-RPC payload to an upstream Streamable HTTP MCP server with strict caps."""
        if self._upstream_caller is not None:
            return self._upstream_caller(url, headers, rpc_body, timeout_seconds, max_response_bytes)
        clean_url = self._validate_upstream_url(url)
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _RejectRedirectHandler())
        try:
            body_bytes = json.dumps(rpc_body, allow_nan=False).encode("utf-8")
        except ValueError as exc:
            raise McpGatewayError(f"upstream MCP request payload is not valid JSON: {exc}", status_code=400) from None
        req = urllib.request.Request(clean_url, data=body_bytes, headers=dict(headers), method="POST")
        chunks: list[bytes] = []
        total = 0
        try:
            with opener.open(req, timeout=timeout_seconds) as resp:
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
        except urllib.error.HTTPError as exc:
            code = exc.code
            with contextlib.suppress(Exception):
                exc.close()
            raise McpGatewayError(f"upstream MCP returned HTTP {code}", status_code=502, rpc_code=-32002) from None
        except (urllib.error.URLError, http.client.HTTPException, OSError, ValueError) as exc:
            raise McpGatewayError(
                f"upstream MCP transport error: {type(exc).__name__}", status_code=502, rpc_code=-32002
            ) from None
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


def _make_gateway_handler(
    gateway: BrokerGateway, *, request_timeout: float = 30.0
) -> type[http.server.BaseHTTPRequestHandler]:
    """Build an HTTP request handler class bound to one BrokerGateway instance."""

    class _Handler(http.server.BaseHTTPRequestHandler):
        """HTTP handler exposing /api/v1/broker/{execution_id}/tools and /mcp."""

        protocol_version = "HTTP/1.1"

        def setup(self) -> None:
            """Apply a bounded socket timeout before reading any HTTP request bytes."""
            self.request.settimeout(request_timeout)
            super().setup()

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            """Write a JSON response with explicit Content-Length."""
            try:
                raw = json.dumps(payload, default=str, allow_nan=False).encode("utf-8")
            except (TypeError, ValueError):
                status = 500
                raw = b'{"error": "internal gateway error"}'
            self.close_connection = True
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(raw)

        def _parse_route(self) -> tuple[str, str, dict[str, list[str]]] | None:
            """Extract (execution_id, endpoint, query) from /api/v1/broker/{exec_id}/{endpoint}."""
            try:
                parsed = urllib.parse.urlsplit(self.path)
            except ValueError:
                return None
            parts = [p for p in parsed.path.split("/") if p]
            if len(parts) == 5 and parts[0] == "api" and parts[1] == "v1" and parts[2] == "broker":
                exec_id = urllib.parse.unquote(parts[3])
                if not exec_id or any(ord(ch) < 32 or ord(ch) == 127 for ch in exec_id):
                    return None
                return exec_id, parts[4], urllib.parse.parse_qs(parsed.query)
            return None

        def do_GET(self) -> None:  # noqa: N802
            """Serve GET /api/v1/broker/{execution_id}/tools."""
            route = self._parse_route()
            if route is None or route[1] != "tools":
                self._send_json(404, {"error": "not found"})
                return
            exec_id, _, qs = route
            try:
                session = gateway.authenticate(exec_id, self.headers.get("Authorization"))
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
            """Serve POST /api/v1/broker/{execution_id}/mcp."""
            route = self._parse_route()
            if route is None or route[1] != "mcp":
                self._send_json(404, {"error": "not found"})
                return
            exec_id, _, qs = route
            try:
                session = gateway.authenticate(exec_id, self.headers.get("Authorization"))
            except McpGatewayError as exc:
                self._send_json(exc.status_code, {"error": str(exc)})
                return
            if self.headers.get("Transfer-Encoding") is not None:
                self._send_json(501, {"error": "Transfer-Encoding is not supported"})
                return
            cl_headers = self.headers.get_all("Content-Length") or []
            if len(cl_headers) > 1:
                self._send_json(400, {"error": "duplicate Content-Length header"})
                return
            raw_cl = cl_headers[0] if cl_headers else None
            if raw_cl is None:
                length = 0
            else:
                clean_cl = raw_cl.strip()
                if not clean_cl or not clean_cl.isascii() or not clean_cl.isdigit():
                    self._send_json(400, {"error": "invalid Content-Length"})
                    return
                length = int(clean_cl)
            if length > MAX_GATEWAY_REQUEST_BYTES:
                self._send_json(413, {"error": "request body exceeds gateway limit"})
                return
            chunks: list[bytes] = []
            remaining = length
            try:
                while remaining > 0:
                    piece = self.rfile.read(remaining)
                    if not piece:
                        break
                    chunks.append(piece)
                    remaining -= len(piece)
            except (TimeoutError, OSError):
                self.close_connection = True
                return
            raw = b"".join(chunks) if length else b"{}"
            if length and len(raw) != length:
                self._send_json(400, {"error": "incomplete request body"})
                return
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
    ) -> None:
        self.gateway = gateway
        self.unix_socket = Path(unix_socket) if unix_socket is not None else None
        self.tcp_host = tcp_host
        self.tcp_port = tcp_port
        self.socket_mode = socket_mode
        self.request_timeout = request_timeout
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
        handler_cls = _make_gateway_handler(self.gateway, request_timeout=self.request_timeout)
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
