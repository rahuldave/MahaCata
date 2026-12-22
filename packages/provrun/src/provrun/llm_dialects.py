"""Host-registered LLM provider dialect hierarchy for ``BrokerGateway``.

Defines ``LlmProviderDialect`` and four built-in derived dialects
(``OpenAICompatibleDialect``, ``OpenAIDialect``, ``AnthropicDialect``, and
``GeminiDialect``). Operators can register additional OpenAI-compatible or
custom providers per ``BrokerGateway`` instance without modifying core proxy
security enforcement (token auth, SSRF IP pinning, disabled redirects, atomic
RLM budgets, and ``observed`` evidence logging).
"""

from __future__ import annotations

import json
import re
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from provcat.shared import FORBIDDEN_AUTH_HEADERS

from .errors import ProvrunError

__all__ = [
    "BUILTIN_LLM_ROUTE_SLUGS",
    "VALID_AUTH_SCHEMES",
    "AnthropicDialect",
    "GeminiDialect",
    "LlmProviderDialect",
    "LlmUsage",
    "OpenAICompatibleDialect",
    "OpenAIDialect",
    "SseUsageAccumulator",
    "default_llm_provider_dialects",
]

#: Reserved built-in route slugs that cannot be overridden at runtime.
BUILTIN_LLM_ROUTE_SLUGS: frozenset[str] = frozenset({"anthropic", "openai", "codex", "gemini", "openrouter"})

#: Supported outbound/inbound authentication header schemes for provider dialects.
VALID_AUTH_SCHEMES: frozenset[str] = frozenset({"bearer", "x-api-key", "x-goog-api-key", "none"})

_VALID_ENDPOINT_KINDS: frozenset[str] = frozenset({"direct", "azure_foundry", "bedrock", "vertex", "openai_compatible"})
_ROUTE_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}\Z")
_TEMPLATE_MODEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@-]{0,199}\Z")
_EXTRA_HEADER_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}\Z")
_FORBIDDEN_INBOUND_HEADERS: frozenset[str] = FORBIDDEN_AUTH_HEADERS | frozenset(
    {"authorization", "proxy-authorization", "x-api-key", "x-goog-api-key", "cookie", "accept-encoding"}
)
_OPENAI_REASONING_MODEL_RE = re.compile(r"^(?:openai[/:])?o[134](?:$|[-._])")


def _int_or_none(val: Any) -> int | None:
    """Return a non-negative integer when ``val`` is an int (excluding bool), else None."""
    if isinstance(val, int) and not isinstance(val, bool) and val >= 0:
        return val
    return None


def _require_positive_int(val: Any, *, field_name: str, error_cls: type[Exception]) -> int:
    """Validate that ``val`` is a strictly positive integer (rejecting booleans and floats)."""
    if isinstance(val, bool) or not isinstance(val, int) or val <= 0:
        raise error_cls(f"LLM request field {field_name!r} must be a positive integer")
    return val


def _validate_path_template(raw: str) -> tuple[str, str, re.Pattern[str] | None]:
    """Validate an allowlisted dialect path template and compile optional ``{model}`` regex."""
    if not isinstance(raw, str) or not raw.startswith("/"):
        raise ValueError(f"allowed_paths entry must start with '/', got {raw!r}")
    if any(ord(ch) <= 32 or ord(ch) == 127 for ch in raw):
        raise ValueError(f"allowed_paths entry contains invalid whitespace or control characters: {raw!r}")
    if "#" in raw or "*" in raw:
        raise ValueError(f"allowed_paths entry must not contain wildcards or fragments: {raw!r}")
    path_part, sep, query_part = raw.partition("?")
    if sep and not query_part:
        raise ValueError(f"allowed_paths entry must not have an empty query string: {raw!r}")
    if "//" in path_part or path_part.endswith("/"):
        raise ValueError(f"allowed_paths entry must be a normalized path without '//' or trailing '/': {raw!r}")
    segments = [seg for seg in path_part.split("/") if seg]
    placeholder_count = 0
    for seg in segments:
        if seg in (".", "..") or "%2f" in seg.lower() or "%5c" in seg.lower() or "\\" in seg:
            raise ValueError(f"allowed_paths entry contains forbidden segment {seg!r}")
        if "{" in seg or "}" in seg:
            if seg.count("{model}") != 1 or seg.count("{") != 1 or seg.count("}") != 1:
                raise ValueError(f"allowed_paths entry only supports single '{{model}}' placeholder, got {raw!r}")
            placeholder_count += 1
    if placeholder_count > 1:
        raise ValueError(f"allowed_paths entry supports at most one '{{model}}' placeholder: {raw!r}")
    if placeholder_count == 0:
        return path_part, query_part, None
    # Compile an anchored regex capturing the {model} token within its single segment.
    before, after = path_part.split("{model}", 1)
    pat = re.compile(rf"^{re.escape(before)}(?P<model>[^/]+){re.escape(after)}\Z")
    return path_part, query_part, pat


def _validate_https_default_base_url(url: str | None) -> str | None:
    """Validate that a dialect's optional ``default_base_url`` is HTTPS without userinfo, query, or fragment."""
    if url is None:
        return None
    if not isinstance(url, str) or not url:
        raise ValueError("default_base_url must be None or a non-empty HTTPS URL")
    if any(ord(ch) <= 32 or ord(ch) == 127 for ch in url):
        raise ValueError("default_base_url must not contain whitespace or control characters")
    if any(ord(ch) > 127 for ch in url):
        raise ValueError("default_base_url must contain only ASCII characters")
    clean = url.rstrip("/")
    parsed = urllib.parse.urlsplit(clean)
    if parsed.scheme.lower() != "https" or not parsed.hostname:
        raise ValueError(f"default_base_url must use https:// with a hostname, got {url!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError(f"default_base_url must not contain embedded userinfo: {url!r}")
    if parsed.query or parsed.fragment or "?" in clean or "#" in clean:
        raise ValueError(f"default_base_url must not contain a query string or fragment: {url!r}")
    return clean


@dataclass
class LlmUsage:
    """Normalized token usage and completion metadata extracted from a provider response."""

    input_tokens: int | None = None  # Total input/prompt tokens (excluding unnormalized cache additions)
    output_tokens: int | None = None  # Total output/completion tokens (including reasoning tokens when billed)
    cached_tokens: int | None = None  # Input tokens served from prompt cache
    reasoning_tokens: int | None = None  # Reasoning/thinking tokens billed on reasoning models
    cache_creation_tokens: int | None = None  # Anthropic cache_creation_input_tokens when reported
    finish_reason: str | None = None  # Provider finish/stop reason string
    tool_call_ids: list[str] = field(default_factory=list)  # Extracted tool call identifiers


class SseUsageAccumulator:
    """Incremental SSE parser capturing token usage, finish reason, and tool call IDs without full buffering."""

    def __init__(
        self,
        dialect: LlmProviderDialect,  # Owning provider dialect decoding each parsed SSE JSON event
    ) -> None:
        self.dialect = dialect
        self.input_tokens: int | None = None
        self.output_tokens: int | None = None
        self.cached_tokens: int | None = None
        self.reasoning_tokens: int | None = None
        self.cache_creation_tokens: int | None = None
        self.finish_reason: str | None = None
        self.tool_call_ids: list[str] = []
        self._buf = bytearray()
        self._data_lines: list[str] = []
        self._discarding_line = False

    def feed(
        self,
        chunk: bytes,  # Raw upstream SSE byte chunk
    ) -> None:  # Updates internal usage counters for any completed SSE events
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

    def finish(self) -> None:  # Flushes trailing buffered SSE data on stream EOF or disconnect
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

    def add_tool_id(
        self,
        tid: Any,  # Candidate tool call ID string
    ) -> None:  # Appends unique non-empty tool IDs
        """Append a unique non-empty tool-call identifier."""
        if isinstance(tid, str) and tid and tid not in self.tool_call_ids:
            self.tool_call_ids.append(tid)

    def _flush_event(self) -> None:
        """Decode one completed SSE ``data:`` payload and delegate to the dialect's event handler."""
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
        if isinstance(ev, dict):
            self.dialect.consume_sse_event(self, ev)

    def to_usage(self) -> LlmUsage:  # Snapshot of accumulated normalized usage
        """Build a normalized ``LlmUsage`` snapshot from all SSE events processed so far."""
        return LlmUsage(
            input_tokens=self.input_tokens,
            output_tokens=self.output_tokens,
            cached_tokens=self.cached_tokens,
            reasoning_tokens=self.reasoning_tokens,
            cache_creation_tokens=self.cache_creation_tokens,
            finish_reason=self.finish_reason,
            tool_call_ids=list(self.tool_call_ids),
        )


class LlmProviderDialect:
    """Base class defining wire-format translation and cap rules for one Host LLM Egress Proxy route."""

    def __init__(
        self,
        *,
        route_slug: str,  # Lowercase URL slug under /llm/<route_slug>/... (e.g. "openai", "deepseek")
        provider_names: tuple[str, ...],  # Permitted ModelManifest.provider values routed through this dialect
        endpoint_kinds: tuple[str, ...] = ("direct", "openai_compatible"),  # Permitted ModelEndpoint.kind values
        allowed_paths: tuple[str, ...],  # Allowlisted exact or {model}-templated paths (with optional exact query)
        auth_scheme: str = "bearer",  # Outbound/inbound auth scheme: bearer | x-api-key | x-goog-api-key | none
        default_base_url: str | None = None,  # Optional HTTPS direct base URL when manifest omits endpoint.base_url
        extra_inbound_headers: tuple[str, ...] = (),  # Safe lowercased inbound headers forwarded to upstream
        supports_json_schema: bool = False,  # Whether build_complete_request supports json_schema structured output
    ) -> None:
        if not isinstance(route_slug, str) or not route_slug:
            raise ValueError("route_slug must be a non-empty string")
        if any(ord(ch) <= 32 or ord(ch) == 127 for ch in route_slug):
            raise ValueError(f"route_slug {route_slug!r} must not contain whitespace or control characters")
        clean_slug = route_slug.lower()
        if clean_slug == "complete":
            raise ValueError("route_slug 'complete' is reserved for /llm/complete")
        if not _ROUTE_SLUG_RE.fullmatch(clean_slug):
            raise ValueError(f"route_slug {route_slug!r} must match ^[a-z0-9][a-z0-9_-]{{0,31}}$")
        if (
            not isinstance(provider_names, tuple)
            or not provider_names
            or not all(isinstance(p, str) and p.strip() for p in provider_names)
        ):
            raise ValueError("provider_names must be a non-empty tuple of provider name strings")
        if (
            not isinstance(endpoint_kinds, tuple)
            or not endpoint_kinds
            or not all(isinstance(k, str) and k in _VALID_ENDPOINT_KINDS for k in endpoint_kinds)
        ):
            raise ValueError(f"endpoint_kinds must be a non-empty tuple from {sorted(_VALID_ENDPOINT_KINDS)}")
        if not isinstance(allowed_paths, tuple) or not allowed_paths:
            raise ValueError("allowed_paths must be a non-empty tuple of path templates")
        compiled_paths = tuple(_validate_path_template(p) for p in allowed_paths)
        clean_auth = auth_scheme.strip().lower() if isinstance(auth_scheme, str) else ""
        if clean_auth not in VALID_AUTH_SCHEMES:
            raise ValueError(f"auth_scheme must be one of {sorted(VALID_AUTH_SCHEMES)}, got {auth_scheme!r}")
        clean_base = _validate_https_default_base_url(default_base_url)

        clean_extra_hdrs: list[str] = []
        for raw_hdr in extra_inbound_headers:
            if not isinstance(raw_hdr, str) or any(ord(ch) <= 32 or ord(ch) == 127 for ch in raw_hdr):
                raise ValueError(f"extra_inbound_headers entry {raw_hdr!r} must be a valid header name")
            hdr_low = raw_hdr.lower()
            if not _EXTRA_HEADER_NAME_RE.fullmatch(hdr_low):
                raise ValueError(f"extra_inbound_headers entry {raw_hdr!r} is not a valid HTTP header token")
            if hdr_low in _FORBIDDEN_INBOUND_HEADERS or hdr_low.startswith("x-mahacata-"):
                raise ValueError(f"extra_inbound_headers forbids reserved/auth/hop-by-hop header {raw_hdr!r}")
            clean_extra_hdrs.append(hdr_low)

        self.route_slug: str = clean_slug
        self.provider_names: tuple[str, ...] = tuple(p.strip().lower() for p in provider_names)
        self.endpoint_kinds: tuple[str, ...] = endpoint_kinds
        self.allowed_paths: tuple[str, ...] = allowed_paths
        self._compiled_paths: tuple[tuple[str, str, re.Pattern[str] | None], ...] = compiled_paths
        self.auth_scheme: str = clean_auth
        self.default_base_url: str | None = clean_base
        self.extra_inbound_headers: tuple[str, ...] = tuple(dict.fromkeys(clean_extra_hdrs))
        self.supports_json_schema: bool = supports_json_schema

    def match_path(
        self,
        subpath: str,  # Normalized request subpath beginning with '/'
        query: str = "",  # Raw query string without leading '?'
    ) -> tuple[str, dict[str, str]] | None:  # (matched_template, captured_path_params) or None
        """Match an incoming subpath and query string against ``allowed_paths``."""
        for path_tpl, req_query, regex in self._compiled_paths:
            if query != req_query:
                continue
            if regex is None:
                if subpath == path_tpl:
                    full_tpl = f"{path_tpl}?{req_query}" if req_query else path_tpl
                    return full_tpl, {}
            else:
                m = regex.fullmatch(subpath)
                if m is not None:
                    model_val = m.group("model")
                    if not _TEMPLATE_MODEL_RE.fullmatch(model_val):
                        return None
                    full_tpl = f"{path_tpl}?{req_query}" if req_query else path_tpl
                    return full_tpl, {"model": model_val}
        return None

    def exact_case_keys(self) -> Mapping[str, str]:  # Map of casefolded key -> required exact top-level JSON key
        """Return top-level JSON keys that must match exact casing to block case-insensitive differentials."""
        return {
            "model": "model",
            "stream": "stream",
            "max_tokens": "max_tokens",
            "max_completion_tokens": "max_completion_tokens",
            "max_output_tokens": "max_output_tokens",
            "n": "n",
            "thinking": "thinking",
        }

    def extract_model(
        self,
        path: str,  # Matched path template
        body: Mapping[str, Any],  # Parsed JSON request body object
        path_params: Mapping[str, str] = (),  # type: ignore[assignment]  # Captured URL path parameters
    ) -> str:  # Requested model identifier or model:// URI
        """Extract the requested model identifier from the request body (or URL path for path-bound dialects)."""
        del path, path_params
        raw_model = body.get("model")
        if not isinstance(raw_model, str) or not raw_model.strip():
            raise ProvrunError("LLM request requires a non-empty string 'model' field")
        return raw_model.strip()

    def prepare_outbound_body(
        self,
        path: str,  # Matched path template
        body: Mapping[str, Any],  # Validated request JSON object
        pinned_model_id: str,  # Authorized pinned_model_id from ModelManifest
    ) -> dict[str, Any]:  # Outbound JSON payload with model pinned to manifest.pinned_model_id
        """Return the outbound JSON payload with ``model`` rewritten to ``pinned_model_id``."""
        del path
        out = dict(body)
        out["model"] = pinned_model_id
        return out

    def prepare_outbound_path(
        self,
        matched_path: str,  # Matched path template (with optional exact query suffix)
        pinned_model_id: str,  # Authorized pinned_model_id from ModelManifest
    ) -> str:  # Concrete upstream path (and query) ready for URL joining
        """Return the concrete upstream path for dispatch, binding any ``{model}`` template token."""
        if "{model}" in matched_path:
            safe_model = urllib.parse.quote(pinned_model_id, safe="._-:")
            return matched_path.replace("{model}", safe_model, 1)
        return matched_path

    def is_stream_request(
        self,
        path: str,  # Matched path template
        body: Mapping[str, Any],  # Validated request JSON object
    ) -> bool:  # True when this request asks the upstream provider for streaming SSE
        """Return True when the request asks for a streaming SSE response."""
        del path
        return bool(body.get("stream") is True)

    def build_outbound_headers(
        self,
        *,
        secret_val: str | None,  # Leased provider API key from SecretsManager, or None
        lower_in_headers: Mapping[str, str],  # Lowercased incoming HTTP headers from sandbox
        safe_header_fn: Any,  # Callable sanitizing single-line ASCII header values
    ) -> dict[str, str]:  # Provider-specific auth and protocol headers to attach upstream
        """Build provider-specific outbound authentication and version headers."""
        headers: dict[str, str] = {}
        for hdr in self.extra_inbound_headers:
            val = safe_header_fn(lower_in_headers.get(hdr))
            if val is not None:
                headers[hdr] = val
        if secret_val is not None:
            if self.auth_scheme == "bearer":
                headers["Authorization"] = f"Bearer {secret_val}"
            elif self.auth_scheme == "x-api-key":
                headers["x-api-key"] = secret_val
            elif self.auth_scheme == "x-goog-api-key":
                headers["x-goog-api-key"] = secret_val
        return headers

    def inspect_and_clamp_limits(
        self,
        path: str,  # Matched path template
        body: dict[str, Any],  # Mutable outbound JSON body (may receive injected default cap)
        *,
        default_cap: int,  # Default output token cap injected when omitted under budget enforcement
        manifest_max_output: int | None,  # Optional ModelManifest.limits.max_output_tokens (0 treated as unset)
    ) -> int:  # Worst-case reserved output token count for budget accounting
        """Validate native cap/candidate fields, inject default cap if omitted, and return worst-case output tokens."""
        del path
        eff_max = manifest_max_output if (manifest_max_output is not None and manifest_max_output > 0) else None
        eff_default = min(default_cap, eff_max) if eff_max is not None else default_cap
        if "max_tokens" in body:
            cap = _require_positive_int(body["max_tokens"], field_name="max_tokens", error_cls=ProvrunError)
            if eff_max is not None and cap > eff_max:
                raise ProvrunError(f"LLM request max_tokens ({cap}) exceeds manifest max_output_tokens ({eff_max})")
            return cap
        body["max_tokens"] = eff_default
        return eff_default

    def parse_json_usage(
        self,
        payload: Any,  # Decoded non-streaming JSON response object
    ) -> LlmUsage:  # Normalized token usage and finish metadata
        """Extract normalized token usage, finish reason, and tool call IDs from a JSON response."""
        del payload
        return LlmUsage()

    def make_sse_accumulator(self) -> SseUsageAccumulator:  # Incremental SSE usage accumulator bound to this dialect
        """Create an incremental ``SseUsageAccumulator`` configured for this dialect."""
        return SseUsageAccumulator(self)

    def consume_sse_event(
        self,
        acc: SseUsageAccumulator,  # Accumulator updated in place
        ev: dict[str, Any],  # Decoded JSON object from one SSE data event
    ) -> None:  # Updates acc in place
        """Consume one decoded SSE JSON event and update ``acc`` in place."""
        del acc, ev

    def normalize_usage_totals(
        self,
        usage: LlmUsage,  # Raw extracted usage from JSON or SSE
    ) -> LlmUsage:  # Usage normalized for consistent cost estimation and evidence logging
        """Normalize provider-specific token semantics (for example Anthropic input + cache totals)."""
        return usage

    def build_complete_request(
        self,
        *,
        pinned_model_id: str,  # Authorized pinned_model_id from ModelManifest
        messages: list[dict[str, str]],  # Validated normalized [{role, content}, ...] message list
        system: str | None,  # Optional system instruction string
        max_tokens: int | None,  # Optional positive output token cap
        temperature: float | None,  # Optional sampling temperature in [0.0, 2.0]
        json_schema: Mapping[str, Any] | None,  # Optional structured-output JSON schema
    ) -> tuple[str, dict[str, Any], dict[str, str]]:  # (upstream_path, json_body, extra_headers)
        """Translate a normalized ``/llm/complete`` request into this dialect's native wire format."""
        del pinned_model_id, messages, system, max_tokens, temperature, json_schema
        raise ProvrunError(f"provider dialect {self.route_slug!r} does not implement /llm/complete")

    def parse_complete_response(
        self,
        payload: Any,  # Decoded JSON response returned by upstream
        *,
        expect_json_schema: bool = False,  # True when the request asked for structured json_schema output
    ) -> tuple[str, Any, LlmUsage]:  # (text, parsed_json_or_None, normalized_usage)
        """Extract ``(text, parsed, usage)`` from a native provider response for ``/llm/complete``."""
        del payload, expect_json_schema
        raise ProvrunError(f"provider dialect {self.route_slug!r} does not implement /llm/complete")


class OpenAICompatibleDialect(LlmProviderDialect):
    """Dialect for OpenAI-compatible ``/v1/chat/completions`` servers (OpenRouter, DeepSeek, vLLM, Ollama)."""

    def __init__(
        self,
        *,
        route_slug: str,  # Lowercase URL route slug (for example "openrouter" or "deepseek")
        provider_names: tuple[str, ...],  # Matching ModelManifest.provider names
        endpoint_kinds: tuple[str, ...] = ("direct", "openai_compatible"),  # Permitted endpoint.kind values
        allowed_paths: tuple[str, ...] = ("/v1/chat/completions",),  # Allowlisted paths
        auth_scheme: str = "bearer",  # Authentication header scheme ("bearer" or "none")
        default_base_url: str | None = None,  # Optional HTTPS direct base URL
        extra_inbound_headers: tuple[str, ...] = (),  # Optional extra inbound headers to forward
        supports_json_schema: bool = True,  # Whether response_format json_schema is supported
    ) -> None:
        super().__init__(
            route_slug=route_slug,
            provider_names=provider_names,
            endpoint_kinds=endpoint_kinds,
            allowed_paths=allowed_paths,
            auth_scheme=auth_scheme,
            default_base_url=default_base_url,
            extra_inbound_headers=extra_inbound_headers,
            supports_json_schema=supports_json_schema,
        )

    def inspect_and_clamp_limits(
        self,
        path: str,  # Matched path template
        body: dict[str, Any],  # Mutable outbound JSON body
        *,
        default_cap: int,  # Default output cap injected when omitted
        manifest_max_output: int | None,  # Optional manifest max_output_tokens
    ) -> int:  # Worst-case reserved output tokens
        """Validate ``max_tokens``/``max_completion_tokens`` and ``n`` on ``/v1/chat/completions``."""
        del path
        eff_max = manifest_max_output if (manifest_max_output is not None and manifest_max_output > 0) else None
        eff_default = min(default_cap, eff_max) if eff_max is not None else default_cap
        if "max_output_tokens" in body:
            raise ProvrunError("LLM request field 'max_output_tokens' is not allowed on /v1/chat/completions")
        has_mt = "max_tokens" in body
        has_mct = "max_completion_tokens" in body
        if has_mt and has_mct:
            raise ProvrunError("LLM request cannot specify both 'max_tokens' and 'max_completion_tokens'")
        if "n" in body:
            n_val = _require_positive_int(body["n"], field_name="n", error_cls=ProvrunError)
            if n_val > 1:
                raise ProvrunError("LLM request field 'n' > 1 is forbidden under budget enforcement")
        if has_mt:
            cap = _require_positive_int(body["max_tokens"], field_name="max_tokens", error_cls=ProvrunError)
            if eff_max is not None and cap > eff_max:
                raise ProvrunError(f"LLM request max_tokens ({cap}) exceeds manifest max_output_tokens ({eff_max})")
            return cap
        if has_mct:
            cap = _require_positive_int(
                body["max_completion_tokens"], field_name="max_completion_tokens", error_cls=ProvrunError
            )
            if eff_max is not None and cap > eff_max:
                raise ProvrunError(
                    f"LLM request max_completion_tokens ({cap}) exceeds manifest max_output_tokens ({eff_max})"
                )
            return cap
        body["max_tokens"] = eff_default
        return eff_default

    def parse_json_usage(
        self,
        payload: Any,  # Decoded OpenAI-compatible JSON response object
    ) -> LlmUsage:  # Normalized token usage and finish metadata
        """Extract usage, reasoning tokens, finish reason, and tool call IDs from OpenAI-style JSON."""
        if not isinstance(payload, dict):
            return LlmUsage()
        in_tok: int | None = None
        out_tok: int | None = None
        cached_tok: int | None = None
        reasoning_tok: int | None = None
        finish: str | None = None
        tool_ids: list[str] = []
        usage = payload.get("usage")
        if isinstance(usage, dict):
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
            for det_key in ("completion_tokens_details", "output_tokens_details"):
                det = usage.get(det_key)
                if isinstance(det, dict):
                    rt = _int_or_none(det.get("reasoning_tokens"))
                    if rt is not None:
                        reasoning_tok = rt
                        break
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
        return LlmUsage(
            input_tokens=in_tok,
            output_tokens=out_tok,
            cached_tokens=cached_tok,
            reasoning_tokens=reasoning_tok,
            finish_reason=finish,
            tool_call_ids=tool_ids,
        )

    def consume_sse_event(
        self,
        acc: SseUsageAccumulator,  # Accumulator updated in place
        ev: dict[str, Any],  # Decoded SSE JSON chunk
    ) -> None:  # Updates acc in place
        """Consume an OpenAI chat-completions or Responses API SSE JSON event."""
        ev_type = ev.get("type")
        if ev_type in ("response.completed", "response.incomplete") and isinstance(ev.get("response"), dict):
            parsed = self.parse_json_usage(ev["response"])
            if parsed.input_tokens is not None:
                acc.input_tokens = parsed.input_tokens
            if parsed.output_tokens is not None:
                acc.output_tokens = parsed.output_tokens
            if parsed.cached_tokens is not None:
                acc.cached_tokens = parsed.cached_tokens
            if parsed.reasoning_tokens is not None:
                acc.reasoning_tokens = parsed.reasoning_tokens
            if parsed.finish_reason is not None:
                acc.finish_reason = parsed.finish_reason
            for tid in parsed.tool_call_ids:
                acc.add_tool_id(tid)
            return
        if ev_type == "response.output_item.added" and isinstance(ev.get("item"), dict):
            item = ev["item"]
            if item.get("type") == "function_call":
                acc.add_tool_id(item.get("call_id") or item.get("id"))
            return
        usage = ev.get("usage")
        if isinstance(usage, dict):
            parsed = self.parse_json_usage({"usage": usage})
            if parsed.input_tokens is not None:
                acc.input_tokens = parsed.input_tokens
            if parsed.output_tokens is not None:
                acc.output_tokens = parsed.output_tokens
            if parsed.cached_tokens is not None:
                acc.cached_tokens = parsed.cached_tokens
            if parsed.reasoning_tokens is not None:
                acc.reasoning_tokens = parsed.reasoning_tokens
        choices = ev.get("choices")
        if isinstance(choices, list) and choices:
            c0 = choices[0]
            if isinstance(c0, dict):
                fr = c0.get("finish_reason")
                if isinstance(fr, str) and fr:
                    acc.finish_reason = fr
                delta = c0.get("delta")
                if isinstance(delta, dict) and isinstance(delta.get("tool_calls"), list):
                    for tc in delta["tool_calls"]:
                        if isinstance(tc, dict):
                            acc.add_tool_id(tc.get("id"))

    def build_complete_request(
        self,
        *,
        pinned_model_id: str,  # Authorized pinned_model_id
        messages: list[dict[str, str]],  # Validated message list
        system: str | None,  # Optional system prompt
        max_tokens: int | None,  # Optional output token cap
        temperature: float | None,  # Optional sampling temperature
        json_schema: Mapping[str, Any] | None,  # Optional JSON schema for structured output
    ) -> tuple[str, dict[str, Any], dict[str, str]]:  # (upstream_path, json_body, extra_headers)
        """Build an OpenAI ``/v1/chat/completions`` request payload for ``/llm/complete``."""
        out_msgs: list[dict[str, str]] = []
        if system is not None:
            out_msgs.append({"role": "system", "content": system})
        out_msgs.extend(messages)
        body: dict[str, Any] = {
            "model": pinned_model_id,
            "messages": out_msgs,
            "stream": False,
        }
        if max_tokens is not None:
            if _OPENAI_REASONING_MODEL_RE.match(pinned_model_id.lower()):
                body["max_completion_tokens"] = max_tokens
            else:
                body["max_tokens"] = max_tokens
        if temperature is not None:
            body["temperature"] = temperature
        if json_schema is not None:
            if not self.supports_json_schema:
                raise ProvrunError(f"provider dialect {self.route_slug!r} does not support json_schema")
            body["response_format"] = {
                "type": "json_schema",
                "json_schema": {
                    "name": "structured_response",
                    "strict": True,
                    "schema": dict(json_schema),
                },
            }
        return "/v1/chat/completions", body, {}

    def parse_complete_response(
        self,
        payload: Any,  # Decoded OpenAI chat completions JSON response
        *,
        expect_json_schema: bool = False,  # Parse output text as JSON when True
    ) -> tuple[str, Any, LlmUsage]:  # (text, parsed_or_None, normalized_usage)
        """Extract assistant text, optional parsed JSON, and usage from OpenAI chat completions JSON."""
        if not isinstance(payload, dict):
            raise ProvrunError("upstream LLM returned non-object JSON response")
        usage = self.parse_json_usage(payload)
        text = ""
        choices = payload.get("choices")
        if isinstance(choices, list) and choices and isinstance(choices[0], dict):
            msg = choices[0].get("message")
            if isinstance(msg, dict):
                content = msg.get("content")
                if isinstance(content, str):
                    text = content
                elif isinstance(content, list):
                    parts = [
                        str(item.get("text", ""))
                        for item in content
                        if isinstance(item, dict) and item.get("type") == "text"
                    ]
                    text = "".join(parts)
        parsed_val: Any = None
        if expect_json_schema:
            try:
                parsed_val = json.loads(text)
            except ValueError as exc:
                raise ProvrunError(f"upstream structured output was not valid JSON: {exc}") from None
        return text, parsed_val, usage


class OpenAIDialect(OpenAICompatibleDialect):
    """Dialect for OpenAI ``/v1/chat/completions`` and ``/v1/responses`` (and the ``codex`` route alias)."""

    def __init__(
        self,
        *,
        route_slug: str = "openai",  # Route slug ("openai" or "codex")
        provider_names: tuple[str, ...] = ("openai",),  # Matching ModelManifest.provider names
        endpoint_kinds: tuple[str, ...] = ("direct", "openai_compatible", "azure_foundry"),  # Permitted kinds
        allowed_paths: tuple[str, ...] = ("/v1/chat/completions", "/v1/responses"),  # Allowlisted paths
        auth_scheme: str = "bearer",  # Authentication header scheme
        default_base_url: str | None = "https://api.openai.com",  # Direct OpenAI HTTPS base URL
    ) -> None:
        super().__init__(
            route_slug=route_slug,
            provider_names=provider_names,
            endpoint_kinds=endpoint_kinds,
            allowed_paths=allowed_paths,
            auth_scheme=auth_scheme,
            default_base_url=default_base_url,
            supports_json_schema=True,
        )

    def inspect_and_clamp_limits(
        self,
        path: str,  # Matched path template
        body: dict[str, Any],  # Mutable outbound JSON body
        *,
        default_cap: int,  # Default output cap injected when omitted
        manifest_max_output: int | None,  # Optional manifest max_output_tokens
    ) -> int:  # Worst-case reserved output tokens
        """Enforce ``max_output_tokens`` on ``/v1/responses`` and delegate chat completions to super()."""
        if path == "/v1/responses":
            eff_max = manifest_max_output if (manifest_max_output is not None and manifest_max_output > 0) else None
            eff_default = min(default_cap, eff_max) if eff_max is not None else default_cap
            for disallowed in ("max_tokens", "max_completion_tokens", "n"):
                if disallowed in body:
                    raise ProvrunError(f"LLM request field {disallowed!r} is not allowed on /v1/responses")
            if "max_output_tokens" in body:
                cap = _require_positive_int(
                    body["max_output_tokens"], field_name="max_output_tokens", error_cls=ProvrunError
                )
                if eff_max is not None and cap > eff_max:
                    raise ProvrunError(
                        f"LLM request max_output_tokens ({cap}) exceeds manifest max_output_tokens ({eff_max})"
                    )
                return cap
            body["max_output_tokens"] = eff_default
            return eff_default
        return super().inspect_and_clamp_limits(
            path, body, default_cap=default_cap, manifest_max_output=manifest_max_output
        )


class AnthropicDialect(LlmProviderDialect):
    """Dialect for Anthropic Messages API (``/v1/messages``) with ``x-api-key`` and prompt-cache tracking."""

    def __init__(
        self,
        *,
        route_slug: str = "anthropic",  # Route slug under /llm/<route_slug>/...
        provider_names: tuple[str, ...] = ("anthropic",),  # Matching ModelManifest.provider names
        endpoint_kinds: tuple[str, ...] = ("direct",),  # Permitted endpoint.kind values
        allowed_paths: tuple[str, ...] = ("/v1/messages",),  # Allowlisted Anthropic paths
        auth_scheme: str = "x-api-key",  # Anthropic API key header
        default_base_url: str | None = "https://api.anthropic.com",  # Direct Anthropic HTTPS base URL
    ) -> None:
        super().__init__(
            route_slug=route_slug,
            provider_names=provider_names,
            endpoint_kinds=endpoint_kinds,
            allowed_paths=allowed_paths,
            auth_scheme=auth_scheme,
            default_base_url=default_base_url,
            extra_inbound_headers=("anthropic-version", "anthropic-beta"),
            supports_json_schema=True,
        )

    def build_outbound_headers(
        self,
        *,
        secret_val: str | None,  # Leased Anthropic API key
        lower_in_headers: Mapping[str, str],  # Lowercased incoming headers
        safe_header_fn: Any,  # Header sanitizer callable
    ) -> dict[str, str]:  # Anthropic version, optional beta, and x-api-key headers
        """Attach ``anthropic-version`` (defaulting to ``2023-06-01``), optional ``anthropic-beta``, and key."""
        headers = super().build_outbound_headers(
            secret_val=secret_val, lower_in_headers=lower_in_headers, safe_header_fn=safe_header_fn
        )
        headers.setdefault("anthropic-version", "2023-06-01")
        return headers

    def inspect_and_clamp_limits(
        self,
        path: str,  # Matched path template
        body: dict[str, Any],  # Mutable outbound JSON body
        *,
        default_cap: int,  # Default output cap injected when omitted
        manifest_max_output: int | None,  # Optional manifest max_output_tokens
    ) -> int:  # Worst-case reserved output tokens
        """Validate ``max_tokens`` and ``thinking.budget_tokens`` on ``/v1/messages``."""
        del path
        eff_max = manifest_max_output if (manifest_max_output is not None and manifest_max_output > 0) else None
        eff_default = min(default_cap, eff_max) if eff_max is not None else default_cap
        for disallowed in ("max_completion_tokens", "max_output_tokens", "n"):
            if disallowed in body:
                raise ProvrunError(f"LLM request field {disallowed!r} is not allowed on /v1/messages")
        if "max_tokens" in body:
            cap = _require_positive_int(body["max_tokens"], field_name="max_tokens", error_cls=ProvrunError)
            if eff_max is not None and cap > eff_max:
                raise ProvrunError(f"LLM request max_tokens ({cap}) exceeds manifest max_output_tokens ({eff_max})")
        else:
            cap = eff_default
            body["max_tokens"] = cap
        if "thinking" in body and body["thinking"] is not None:
            thinking = body["thinking"]
            if not isinstance(thinking, dict):
                raise ProvrunError("LLM request field 'thinking' must be a JSON object")
            if "budget_tokens" in thinking or thinking.get("type") == "enabled":
                budget = _require_positive_int(
                    thinking.get("budget_tokens"), field_name="thinking.budget_tokens", error_cls=ProvrunError
                )
                if budget >= cap:
                    raise ProvrunError(
                        f"LLM request thinking.budget_tokens ({budget}) must be less than max_tokens ({cap})"
                    )
        return cap

    def parse_json_usage(
        self,
        payload: Any,  # Decoded Anthropic JSON response
    ) -> LlmUsage:  # Normalized usage with cache_creation_tokens preserved
        """Extract Anthropic token counts, cache creation/read counts, stop reason, and tool_use IDs."""
        if not isinstance(payload, dict):
            return LlmUsage()
        in_tok: int | None = None
        out_tok: int | None = None
        cached_tok: int | None = None
        cache_create: int | None = None
        finish: str | None = None
        tool_ids: list[str] = []
        usage = payload.get("usage")
        if isinstance(usage, dict):
            in_tok = _int_or_none(usage.get("input_tokens"))
            out_tok = _int_or_none(usage.get("output_tokens"))
            cached_tok = _int_or_none(usage.get("cache_read_input_tokens"))
            cache_create = _int_or_none(usage.get("cache_creation_input_tokens"))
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
        return LlmUsage(
            input_tokens=in_tok,
            output_tokens=out_tok,
            cached_tokens=cached_tok,
            cache_creation_tokens=cache_create,
            finish_reason=finish,
            tool_call_ids=tool_ids,
        )

    def consume_sse_event(
        self,
        acc: SseUsageAccumulator,  # Accumulator updated in place
        ev: dict[str, Any],  # Decoded Anthropic SSE event JSON
    ) -> None:  # Updates acc in place
        """Consume Anthropic ``message_start``, ``message_delta``, and ``content_block_start`` SSE events."""
        ev_type = ev.get("type")
        if ev_type == "message_start" and isinstance(ev.get("message"), dict):
            usage = ev["message"].get("usage")
            if isinstance(usage, dict):
                it = _int_or_none(usage.get("input_tokens"))
                if it is not None:
                    acc.input_tokens = it
                ot = _int_or_none(usage.get("output_tokens"))
                if ot is not None:
                    acc.output_tokens = ot
                ct = _int_or_none(usage.get("cache_read_input_tokens"))
                if ct is not None:
                    acc.cached_tokens = ct
                cc = _int_or_none(usage.get("cache_creation_input_tokens"))
                if cc is not None:
                    acc.cache_creation_tokens = cc
        elif ev_type == "message_delta":
            delta = ev.get("delta")
            if isinstance(delta, dict) and isinstance(delta.get("stop_reason"), str) and delta["stop_reason"]:
                acc.finish_reason = delta["stop_reason"]
            usage = ev.get("usage")
            if isinstance(usage, dict):
                ot = _int_or_none(usage.get("output_tokens"))
                if ot is not None:
                    acc.output_tokens = ot
                it = _int_or_none(usage.get("input_tokens"))
                if it is not None:
                    acc.input_tokens = it
                ct = _int_or_none(usage.get("cache_read_input_tokens"))
                if ct is not None:
                    acc.cached_tokens = ct
                cc = _int_or_none(usage.get("cache_creation_input_tokens"))
                if cc is not None:
                    acc.cache_creation_tokens = cc
        elif ev_type == "content_block_start" and isinstance(ev.get("content_block"), dict):
            cb = ev["content_block"]
            if cb.get("type") == "tool_use":
                acc.add_tool_id(cb.get("id"))

    def normalize_usage_totals(
        self,
        usage: LlmUsage,  # Raw Anthropic usage
    ) -> LlmUsage:  # Normalized usage with total input_tokens = input + cache_creation + cache_read
        """Normalize Anthropic ``input_tokens`` to include cache-read and cache-creation tokens."""
        total_in = usage.input_tokens
        if usage.cache_creation_tokens is not None and usage.cache_creation_tokens > 0:
            total_in = (total_in or 0) + usage.cache_creation_tokens
        if usage.cached_tokens is not None and usage.cached_tokens > 0:
            total_in = (total_in or 0) + usage.cached_tokens
        return LlmUsage(
            input_tokens=total_in,
            output_tokens=usage.output_tokens,
            cached_tokens=usage.cached_tokens,
            reasoning_tokens=usage.reasoning_tokens,
            cache_creation_tokens=usage.cache_creation_tokens,
            finish_reason=usage.finish_reason,
            tool_call_ids=list(usage.tool_call_ids),
        )

    def build_complete_request(
        self,
        *,
        pinned_model_id: str,  # Authorized Anthropic pinned_model_id
        messages: list[dict[str, str]],  # Validated normalized messages
        system: str | None,  # Optional system instruction
        max_tokens: int | None,  # Optional output token cap
        temperature: float | None,  # Optional sampling temperature
        json_schema: Mapping[str, Any] | None,  # Optional JSON schema enforced via forced tool_use
    ) -> tuple[str, dict[str, Any], dict[str, str]]:  # ("/v1/messages", body, extra_headers)
        """Build an Anthropic ``/v1/messages`` request payload for ``/llm/complete``."""
        sys_parts: list[str] = []
        if system is not None:
            sys_parts.append(system)
        conv_msgs: list[dict[str, str]] = []
        for msg in messages:
            if msg["role"] == "system":
                sys_parts.append(msg["content"])
            else:
                conv_msgs.append({"role": msg["role"], "content": msg["content"]})
        if not conv_msgs:
            raise ProvrunError("Anthropic /llm/complete requires at least one non-system message")
        body: dict[str, Any] = {
            "model": pinned_model_id,
            "messages": conv_msgs,
            "max_tokens": max_tokens if max_tokens is not None else 4096,
            "stream": False,
        }
        if sys_parts:
            body["system"] = "\n\n".join(sys_parts)
        if temperature is not None:
            body["temperature"] = temperature
        if json_schema is not None:
            body["tools"] = [
                {
                    "name": "structured_response",
                    "description": "Return the structured JSON output matching the schema.",
                    "input_schema": dict(json_schema),
                }
            ]
            body["tool_choice"] = {"type": "tool", "name": "structured_response"}
        return "/v1/messages", body, {"anthropic-version": "2023-06-01"}

    def parse_complete_response(
        self,
        payload: Any,  # Decoded Anthropic JSON response
        *,
        expect_json_schema: bool = False,  # Read forced tool_use input as structured JSON when True
    ) -> tuple[str, Any, LlmUsage]:  # (text, parsed_or_None, parsed_usage)
        """Extract text, optional structured JSON, and usage from Anthropic ``/v1/messages`` JSON."""
        if not isinstance(payload, dict):
            raise ProvrunError("upstream Anthropic returned non-object JSON response")
        usage = self.parse_json_usage(payload)
        content = payload.get("content")
        text_parts: list[str] = []
        parsed_val: Any = None
        if isinstance(content, list):
            for block in content:
                if not isinstance(block, dict):
                    continue
                if block.get("type") == "text" and isinstance(block.get("text"), str):
                    text_parts.append(block["text"])
                elif (
                    expect_json_schema
                    and block.get("type") == "tool_use"
                    and block.get("name") == "structured_response"
                ):
                    parsed_val = block.get("input")
        text = "".join(text_parts)
        if expect_json_schema:
            if parsed_val is not None:
                if not text:
                    text = json.dumps(parsed_val, ensure_ascii=False)
            else:
                try:
                    parsed_val = json.loads(text)
                except ValueError as exc:
                    raise ProvrunError(f"upstream structured output was not valid JSON: {exc}") from None
        return text, parsed_val, usage


_GEMINI_ALLOWED_PATHS: tuple[str, ...] = (
    "/v1beta/models/{model}:generateContent",
    "/v1beta/models/{model}:streamGenerateContent?alt=sse",
)


class GeminiDialect(LlmProviderDialect):
    """Dialect for Google Gemini Generative Language API (``provider='google'``) with path-bound models."""

    def __init__(
        self,
        *,
        route_slug: str = "gemini",  # Route slug under /llm/<route_slug>/...
        provider_names: tuple[str, ...] = ("google",),  # Matching ModelManifest.provider names
        endpoint_kinds: tuple[str, ...] = ("direct",),  # Permitted endpoint.kind values
        allowed_paths: tuple[str, ...] = _GEMINI_ALLOWED_PATHS,  # Exact Gemini generate/stream routes
        auth_scheme: str = "x-goog-api-key",  # Google API key header
        default_base_url: str | None = "https://generativelanguage.googleapis.com",  # Direct Gemini HTTPS base URL
    ) -> None:
        super().__init__(
            route_slug=route_slug,
            provider_names=provider_names,
            endpoint_kinds=endpoint_kinds,
            allowed_paths=allowed_paths,
            auth_scheme=auth_scheme,
            default_base_url=default_base_url,
            supports_json_schema=True,
        )

    def exact_case_keys(self) -> Mapping[str, str]:  # Canonical top-level key casing for Gemini routes
        """Require exact casing for Gemini ``generationConfig`` and disallow case-variant smuggling."""
        return {
            "generationconfig": "generationConfig",
            "generation_config": "generation_config",
            "max_output_tokens": "max_output_tokens",
            "candidate_count": "candidate_count",
            "model": "model",
            "stream": "stream",
        }

    def extract_model(
        self,
        path: str,  # Matched Gemini path template
        body: Mapping[str, Any],  # Parsed JSON request body (not read for model)
        path_params: Mapping[str, str] = (),  # type: ignore[assignment]  # Captured {model} segment from URL path
    ) -> str:  # Requested model identifier captured from the URL path
        """Extract the requested Gemini model strictly from ``{model}`` in the URL path."""
        del path, body
        raw_model = path_params.get("model") if isinstance(path_params, Mapping) else None
        if not isinstance(raw_model, str) or not raw_model.strip():
            raise ProvrunError("Gemini request requires a non-empty {model} path segment")
        return raw_model.strip()

    def prepare_outbound_body(
        self,
        path: str,  # Matched Gemini path template
        body: Mapping[str, Any],  # Validated request JSON object
        pinned_model_id: str,  # Authorized pinned_model_id (bound in path, not body)
    ) -> dict[str, Any]:  # Outbound Gemini body without injecting a JSON "model" field
        """Return a copy of the Gemini JSON body without injecting a JSON ``model`` field."""
        del path, pinned_model_id
        return dict(body)

    def is_stream_request(
        self,
        path: str,  # Matched Gemini path template
        body: Mapping[str, Any],  # Validated request JSON object
    ) -> bool:  # True when routing to :streamGenerateContent
        """Return True for Gemini ``:streamGenerateContent`` requests."""
        del body
        return ":streamGenerateContent" in path

    def inspect_and_clamp_limits(
        self,
        path: str,  # Matched Gemini path template
        body: dict[str, Any],  # Mutable outbound Gemini JSON body
        *,
        default_cap: int,  # Default maxOutputTokens injected when omitted
        manifest_max_output: int | None,  # Optional manifest max_output_tokens
    ) -> int:  # Worst-case reserved output tokens
        """Validate ``generationConfig.maxOutputTokens``/``candidateCount`` and reject ``snake_case`` aliases."""
        del path
        eff_max = manifest_max_output if (manifest_max_output is not None and manifest_max_output > 0) else None
        eff_default = min(default_cap, eff_max) if eff_max is not None else default_cap
        for alias in ("generation_config", "candidate_count", "max_output_tokens"):
            if alias in body:
                raise ProvrunError(f"Gemini request forbids snake_case alias {alias!r}")
        raw_gc = body.get("generationConfig")
        if raw_gc is None:
            gc: dict[str, Any] = {}
        elif not isinstance(raw_gc, dict):
            raise ProvrunError("Gemini request field 'generationConfig' must be a JSON object")
        else:
            gc = dict(raw_gc)
        for k in gc:
            cf = k.casefold()
            if cf in ("max_output_tokens", "candidate_count"):
                raise ProvrunError(f"Gemini generationConfig forbids snake_case alias {k!r}")
            if cf == "maxoutputtokens" and k != "maxOutputTokens":
                raise ProvrunError(f"Gemini generationConfig key {k!r} must use exact 'maxOutputTokens'")
            if cf == "candidatecount" and k != "candidateCount":
                raise ProvrunError(f"Gemini generationConfig key {k!r} must use exact 'candidateCount'")
        if "candidateCount" in gc:
            cc = _require_positive_int(
                gc["candidateCount"], field_name="generationConfig.candidateCount", error_cls=ProvrunError
            )
            if cc > 1:
                raise ProvrunError("Gemini generationConfig.candidateCount > 1 is forbidden under budget enforcement")
        if "maxOutputTokens" in gc:
            cap = _require_positive_int(
                gc["maxOutputTokens"], field_name="generationConfig.maxOutputTokens", error_cls=ProvrunError
            )
            if eff_max is not None and cap > eff_max:
                raise ProvrunError(
                    f"Gemini generationConfig.maxOutputTokens ({cap}) exceeds manifest max_output_tokens ({eff_max})"
                )
        else:
            cap = eff_default
            gc["maxOutputTokens"] = cap
        body["generationConfig"] = gc
        return cap

    def parse_json_usage(
        self,
        payload: Any,  # Decoded Gemini JSON response object
    ) -> LlmUsage:  # Normalized usage with candidatesTokenCount + thoughtsTokenCount output totals
        """Extract Gemini ``usageMetadata`` (summing ``candidatesTokenCount`` and ``thoughtsTokenCount``)."""
        if not isinstance(payload, dict):
            return LlmUsage()
        in_tok: int | None = None
        out_tok: int | None = None
        cached_tok: int | None = None
        reasoning_tok: int | None = None
        finish: str | None = None
        tool_ids: list[str] = []
        um = payload.get("usageMetadata")
        if isinstance(um, dict):
            in_tok = _int_or_none(um.get("promptTokenCount"))
            cached_tok = _int_or_none(um.get("cachedContentTokenCount"))
            cand_tok = _int_or_none(um.get("candidatesTokenCount"))
            thoughts_tok = _int_or_none(um.get("thoughtsTokenCount"))
            reasoning_tok = thoughts_tok
            if cand_tok is not None or thoughts_tok is not None:
                out_tok = (cand_tok or 0) + (thoughts_tok or 0)
        candidates = payload.get("candidates")
        if isinstance(candidates, list) and candidates and isinstance(candidates[0], dict):
            c0 = candidates[0]
            fr = c0.get("finishReason")
            if isinstance(fr, str) and fr:
                finish = fr
            content = c0.get("content")
            if isinstance(content, dict) and isinstance(content.get("parts"), list):
                for part in content["parts"]:
                    if isinstance(part, dict) and isinstance(part.get("functionCall"), dict):
                        fc_id = part["functionCall"].get("id")
                        if isinstance(fc_id, str) and fc_id:
                            tool_ids.append(fc_id)
        return LlmUsage(
            input_tokens=in_tok,
            output_tokens=out_tok,
            cached_tokens=cached_tok,
            reasoning_tokens=reasoning_tok,
            finish_reason=finish,
            tool_call_ids=tool_ids,
        )

    def consume_sse_event(
        self,
        acc: SseUsageAccumulator,  # Accumulator updated in place
        ev: dict[str, Any],  # Decoded Gemini SSE JSON payload
    ) -> None:  # Updates acc in place
        """Consume a Gemini ``?alt=sse`` chunk and record cumulative ``usageMetadata`` and finish reason."""
        parsed = self.parse_json_usage(ev)
        if parsed.input_tokens is not None:
            acc.input_tokens = parsed.input_tokens
        if parsed.output_tokens is not None:
            acc.output_tokens = parsed.output_tokens
        if parsed.cached_tokens is not None:
            acc.cached_tokens = parsed.cached_tokens
        if parsed.reasoning_tokens is not None:
            acc.reasoning_tokens = parsed.reasoning_tokens
        if parsed.finish_reason is not None:
            acc.finish_reason = parsed.finish_reason
        for tid in parsed.tool_call_ids:
            acc.add_tool_id(tid)

    def build_complete_request(
        self,
        *,
        pinned_model_id: str,  # Authorized Gemini pinned_model_id
        messages: list[dict[str, str]],  # Validated normalized messages
        system: str | None,  # Optional system instruction
        max_tokens: int | None,  # Optional output token cap
        temperature: float | None,  # Optional sampling temperature
        json_schema: Mapping[str, Any] | None,  # Optional structured-output JSON schema
    ) -> tuple[str, dict[str, Any], dict[str, str]]:  # (upstream_path, json_body, extra_headers)
        """Build a Gemini ``:generateContent`` request payload for ``/llm/complete``."""
        sys_parts: list[str] = []
        if system is not None:
            sys_parts.append(system)
        contents: list[dict[str, Any]] = []
        for msg in messages:
            if msg["role"] == "system":
                sys_parts.append(msg["content"])
            else:
                role = "model" if msg["role"] == "assistant" else "user"
                contents.append({"role": role, "parts": [{"text": msg["content"]}]})
        if not contents:
            raise ProvrunError("Gemini /llm/complete requires at least one non-system message")
        body: dict[str, Any] = {"contents": contents}
        if sys_parts:
            body["systemInstruction"] = {"parts": [{"text": "\n\n".join(sys_parts)}]}
        gc: dict[str, Any] = {}
        if max_tokens is not None:
            gc["maxOutputTokens"] = max_tokens
        if temperature is not None:
            gc["temperature"] = temperature
        if json_schema is not None:
            gc["responseMimeType"] = "application/json"
            gc["responseSchema"] = dict(json_schema)
        if gc:
            body["generationConfig"] = gc
        safe_model = urllib.parse.quote(pinned_model_id, safe="._-:")
        return f"/v1beta/models/{safe_model}:generateContent", body, {}

    def parse_complete_response(
        self,
        payload: Any,  # Decoded Gemini JSON response
        *,
        expect_json_schema: bool = False,  # Parse output text as JSON when True
    ) -> tuple[str, Any, LlmUsage]:  # (text, parsed_or_None, normalized_usage)
        """Extract text, optional structured JSON, and usage from a Gemini ``:generateContent`` response."""
        if not isinstance(payload, dict):
            raise ProvrunError("upstream Gemini returned non-object JSON response")
        usage = self.parse_json_usage(payload)
        text_parts: list[str] = []
        candidates = payload.get("candidates")
        if isinstance(candidates, list) and candidates and isinstance(candidates[0], dict):
            content = candidates[0].get("content")
            if isinstance(content, dict) and isinstance(content.get("parts"), list):
                for part in content["parts"]:
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        text_parts.append(part["text"])
        text = "".join(text_parts)
        parsed_val: Any = None
        if expect_json_schema:
            try:
                parsed_val = json.loads(text)
            except ValueError as exc:
                raise ProvrunError(f"upstream structured output was not valid JSON: {exc}") from None
        return text, parsed_val, usage


def default_llm_provider_dialects() -> dict[str, LlmProviderDialect]:  # Fresh copy of immutable built-in dialects
    """Return a fresh per-gateway mapping of built-in ``LlmProviderDialect`` instances."""
    builtins: tuple[LlmProviderDialect, ...] = (
        AnthropicDialect(),
        OpenAIDialect(),
        OpenAIDialect(
            route_slug="codex",
            provider_names=("openai",),
            endpoint_kinds=("direct", "openai_compatible"),
            allowed_paths=("/v1/responses",),
            auth_scheme="bearer",
            default_base_url="https://api.openai.com",
        ),
        GeminiDialect(),
        OpenAICompatibleDialect(
            route_slug="openrouter",
            provider_names=("openrouter",),
            endpoint_kinds=("direct", "openai_compatible"),
            allowed_paths=("/v1/chat/completions",),
            auth_scheme="bearer",
            default_base_url="https://openrouter.ai/api/v1",
        ),
    )
    return {d.route_slug: d for d in builtins}
