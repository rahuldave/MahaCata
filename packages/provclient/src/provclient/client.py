"""Synchronous and asynchronous ``httpx`` clients for a MahaCata ``provui`` server."""

from __future__ import annotations

import inspect
import json
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from typing import Any
from urllib.parse import quote

import httpx

from .errors import AuthError, ExecutionError, NotFoundError, PolicyDeniedError, ProvclientError
from .types import AppSummary, ExecutionSubmission, RunCompletion, StreamEvent, VerificationResult

__all__ = ["AsyncPlatformClient", "PlatformClient"]

_VALID_LEVELS: frozenset[str] = frozenset({"names", "usage", "bodies"})
_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")


def _validate_segment(value: str, label: str) -> str:
    """Ensure an identifier path segment is non-empty and free of traversal or URL metacharacters."""
    if not isinstance(value, str) or not _SAFE_SEGMENT_RE.fullmatch(value) or ".." in value:
        raise ValueError(f"invalid {label}: {value!r}")
    return value


def _validate_artifact_path(artifact_path: str) -> str:
    """Validate and URL-encode a relative output artifact path."""
    if not isinstance(artifact_path, str) or not artifact_path.strip():
        raise ValueError("artifact_path must be a non-empty relative path")
    clean = artifact_path.strip()
    if clean.startswith("/") or "\\" in clean or "?" in clean or "#" in clean or _CONTROL_CHAR_RE.search(clean):
        raise ValueError(f"invalid artifact_path: {artifact_path!r}")
    parts = clean.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError(f"artifact_path contains disallowed segment: {artifact_path!r}")
    return "/".join(quote(part, safe="") for part in parts)


def _validate_level(level: str) -> str:
    """Ensure the SSE visibility level is one of names, usage or bodies."""
    if level not in _VALID_LEVELS:
        raise ValueError(f"level must be one of {sorted(_VALID_LEVELS)}, got {level!r}")
    return level


def _extract_detail(response: httpx.Response) -> tuple[str, object]:
    """Read a concise error message and structured detail from an HTTP error response."""
    detail: object = None
    try:
        payload = response.json()
    except ValueError:
        text = response.text.strip()
        return text or f"HTTP {response.status_code}", text or None
    if isinstance(payload, dict):
        detail = payload.get("detail", payload)
        if isinstance(detail, str) and detail.strip():
            return detail.strip(), detail
        if isinstance(detail, dict) and isinstance(detail.get("message"), str):
            return str(detail["message"]), detail
        return json.dumps(detail, ensure_ascii=False), detail
    return str(payload), payload


def _raise_for_response(response: httpx.Response) -> None:
    """Map non-2xx provui responses to typed provclient exceptions without leaking credentials."""
    if 200 <= response.status_code < 300:
        return
    msg, detail = _extract_detail(response)
    code = response.status_code
    if code == 401:
        raise AuthError(msg, status_code=code, detail=detail)
    if code == 403:
        raise PolicyDeniedError(msg, status_code=code, detail=detail)
    if code == 404:
        raise NotFoundError(msg, status_code=code, detail=detail)
    raise ProvclientError(f"HTTP {code}: {msg}", status_code=code, detail=detail)


class _SSEParser:
    """Incremental Server-Sent Events line parser supporting multi-line data and event IDs."""

    def __init__(self) -> None:
        self._data_lines: list[str] = []
        self._event_id: int | None = None

    def _dispatch(self) -> StreamEvent | None:
        """Emit one StreamEvent from accumulated frame fields and reset parser state."""
        if not self._data_lines:
            self._event_id = None
            return None
        raw = "\n".join(self._data_lines)
        ev_id = self._event_id
        self._data_lines.clear()
        self._event_id = None
        try:
            decoded = json.loads(raw)
        except ValueError:
            decoded = {"type": "raw", "text": raw}
        if not isinstance(decoded, dict):
            decoded = {"type": "raw", "value": decoded}
        if ev_id is None and type(decoded.get("n")) is int:
            ev_id = decoded["n"]
        kind = str(decoded.get("type") or "event")
        raw_rid = decoded.get("run_id")
        run_id = raw_rid if isinstance(raw_rid, str) and raw_rid else None
        return StreamEvent(type=kind, data=decoded, event_id=ev_id, run_id=run_id)

    def feed(self, raw_line: str) -> StreamEvent | None:
        """Process one decoded line from an SSE response stream and emit a frame on blank lines."""
        line = raw_line.rstrip("\r\n")
        if line == "":
            return self._dispatch()
        if line.startswith(":"):
            return None
        field_name, sep, value = line.partition(":")
        if sep and value.startswith(" "):
            value = value[1:]
        if field_name == "data":
            self._data_lines.append(value)
        elif field_name == "id":
            try:
                self._event_id = int(value.strip())
            except ValueError:
                self._event_id = None
        return None

    def flush(self) -> StreamEvent | None:
        """Flush any trailing buffered SSE frame when the stream closes."""
        return self._dispatch()


def _parse_app_summary(payload: dict[str, Any]) -> AppSummary:
    """Build an AppSummary dataclass from GET /api/v1/projects/apps/show JSON."""
    app_doc = payload.get("app") if isinstance(payload.get("app"), dict) else payload
    raw_surfaces = app_doc.get("surfaces") or ()
    surfaces = tuple(str(s) for s in raw_surfaces if isinstance(s, str))
    return AppSummary(
        uri=str(app_doc.get("uri") or ""),
        name=str(app_doc.get("name") or ""),
        status=str(app_doc.get("status") or ""),
        profile_uri=app_doc.get("profile_uri") if isinstance(app_doc.get("profile_uri"), str) else None,
        default_experiment=(
            app_doc.get("default_experiment") if isinstance(app_doc.get("default_experiment"), str) else None
        ),
        surfaces=surfaces,
        raw=dict(payload),
    )


def _parse_submission(payload: dict[str, Any]) -> ExecutionSubmission:
    """Build an ExecutionSubmission from POST /api/v1/runs HTTP 202 JSON."""
    return ExecutionSubmission(
        execution_id=str(payload.get("execution_id") or ""),
        status=str(payload.get("status") or ""),
        grant_id=payload.get("grant_id") if isinstance(payload.get("grant_id"), str) else None,
        execution=dict(payload.get("execution") or {}) if isinstance(payload.get("execution"), dict) else {},
    )


def _parse_verification(payload: dict[str, Any]) -> VerificationResult:
    """Build a VerificationResult from POST /api/v1/evidence/runs/{run_id}/verify JSON."""
    raw_probs = payload.get("problems") or ()
    problems = tuple(str(p) for p in raw_probs)
    return VerificationResult(
        run_id=str(payload.get("run_id") or ""),
        ok=bool(payload.get("ok", False)),
        problems=problems,
        pinned=payload.get("pinned") if isinstance(payload.get("pinned"), str) else None,
        bundle=payload.get("bundle") if isinstance(payload.get("bundle"), str) else None,
        require_bundle=bool(payload.get("require_bundle", False)),
        raw=dict(payload),
    )


def _completion_from_events(
    execution_id: str,
    events: list[StreamEvent],
) -> tuple[str | None, tuple[str, ...]]:
    """Validate the terminal done frame from events and return (run_id, artifacts)."""
    done_ev: StreamEvent | None = None
    last_run_id: str | None = None
    for ev in events:
        if ev.run_id:
            last_run_id = ev.run_id
        if ev.type == "done":
            done_ev = ev
    if done_ev is None:
        raise ExecutionError(
            f"execution {execution_id} stream closed without a terminal done frame",
            execution_id=execution_id,
            run_id=last_run_id,
            status="incomplete",
        )
    status = str(done_ev.data.get("status") or "")
    rid = done_ev.run_id or last_run_id
    if status != "completed":
        raise ExecutionError(
            f"execution {execution_id} ended with status {status!r}",
            execution_id=execution_id,
            run_id=rid,
            status=status,
        )
    raw_arts = done_ev.data.get("artifacts")
    artifacts = tuple(str(a) for a in raw_arts if isinstance(a, str) and a) if isinstance(raw_arts, list) else ()
    return rid, artifacts


class PlatformClient:
    """Synchronous ``httpx`` client for calling a MahaCata ``provui`` HTTP and SSE server."""

    def __init__(
        self,
        base_url: str,  # Base URL of the provui server such as http://127.0.0.1:8765
        *,
        token: str | None = None,  # Optional pre-issued bearer token from POST /auth/token
        timeout: float = 60.0,  # Default request timeout in seconds
        transport: httpx.BaseTransport | None = None,  # Optional custom httpx transport for testing
    ) -> None:
        self.base_url: str = base_url.rstrip("/")  # Normalized provui server base URL
        self._token: str | None = token
        self._client = httpx.Client(base_url=self.base_url, timeout=timeout, transport=transport)

    def __repr__(self) -> str:
        """Return a safe representation without exposing bearer credentials."""
        return f"PlatformClient(base_url={self.base_url!r}, authenticated={self._token is not None})"

    def __enter__(self) -> PlatformClient:  # This client instance
        """Enter the synchronous context manager."""
        return self

    def __exit__(self, *_exc: object) -> None:  # Nothing
        """Close the underlying httpx client on context exit."""
        self.close()

    def close(self) -> None:  # Nothing
        """Close the underlying ``httpx.Client`` connection pool."""
        self._client.close()

    def _auth_headers(self, extra: Mapping[str, str] | None = None) -> dict[str, str]:
        """Build request headers including the Bearer token when authenticated."""
        headers: dict[str, str] = {}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        if extra:
            headers.update(extra)
        return headers

    def login(
        self,
        username: str,  # Account username in provui users.yaml
        password: str,  # Account password
    ) -> dict[str, Any]:  # Principal and expiry metadata returned by /auth/token
        """Sign in against ``POST /auth/token`` and store the issued bearer token."""
        resp = self._client.post("/auth/token", json={"username": username, "password": password})
        _raise_for_response(resp)
        data = resp.json()
        token = data.get("access_token") if isinstance(data, dict) else None
        if not isinstance(token, str) or not token:
            raise AuthError("server response did not include an access_token", status_code=resp.status_code)
        self._token = token
        return {
            "token_type": data.get("token_type", "bearer"),
            "expires_in": data.get("expires_in"),
            "principal": data.get("principal"),
        }

    def get_app(
        self,
        app_uri: str,  # Five-segment app:// URI registered in provcat
    ) -> AppSummary:  # Parsed application metadata
        """Inspect one registered application via ``GET /api/v1/projects/apps/show``."""
        resp = self._client.get(
            "/api/v1/projects/apps/show",
            params={"uri": app_uri},
            headers=self._auth_headers(),
        )
        _raise_for_response(resp)
        return _parse_app_summary(resp.json())

    def preflight_run(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
    ) -> dict[str, Any]:  # Server preflight response including grants and effective profile_pin
        """Validate a run request and inspect preflight broker grants with ``dry_run=True``."""
        body = {**dict(payload), "dry_run": True}
        resp = self._client.post("/api/v1/runs", json=body, headers=self._auth_headers())
        _raise_for_response(resp)
        return dict(resp.json())

    def submit_run(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
    ) -> ExecutionSubmission:  # Accepted execution ID and initial status
        """Submit a run to ``POST /api/v1/runs`` with ``dry_run=False``."""
        body = {**dict(payload), "dry_run": False}
        resp = self._client.post("/api/v1/runs", json=body, headers=self._auth_headers())
        _raise_for_response(resp)
        return _parse_submission(resp.json())

    def get_execution(
        self,
        execution_id: str,  # Execution identifier (exec-...)
    ) -> dict[str, Any]:  # Public execution summary and redacted log tail
        """Inspect one execution handle via ``GET /api/v1/executions/{execution_id}``."""
        eid = _validate_segment(execution_id, "execution_id")
        resp = self._client.get(f"/api/v1/executions/{eid}", headers=self._auth_headers())
        _raise_for_response(resp)
        return dict(resp.json())

    def stream_events(
        self,
        execution_id: str,  # Execution identifier (exec-...)
        *,
        level: str = "bodies",  # Visibility level ("names", "usage" or "bodies")
        after: int = 0,  # Skip events with sequence number <= after
        last_event_id: int | None = None,  # Optional Last-Event-ID header value for reconnect resume
    ) -> Iterator[StreamEvent]:  # Parsed SSE events ending with type="done"
        """Stream live or completed execution SSE events."""
        eid = _validate_segment(execution_id, "execution_id")
        safe_level = _validate_level(level)
        extra = {"Accept": "text/event-stream"}
        if last_event_id is not None:
            extra["Last-Event-ID"] = str(int(last_event_id))
        parser = _SSEParser()
        with self._client.stream(
            "GET",
            f"/api/v1/executions/{eid}/events",
            params={"level": safe_level, "after": max(0, int(after))},
            headers=self._auth_headers(extra),
        ) as resp:
            if not (200 <= resp.status_code < 300):
                resp.read()
                _raise_for_response(resp)
            for line in resp.iter_lines():
                ev = parser.feed(line)
                if ev is not None:
                    yield ev
            tail = parser.flush()
            if tail is not None:
                yield tail

    def get_output(
        self,
        run_id: str,  # Provrun run identifier
        artifact_path: str,  # Relative output path such as "response.json"
        *,
        max_bytes: int = 131072,  # Maximum preview bytes requested from provui
    ) -> dict[str, Any]:  # Artifact metadata and preview text dictionary
        """Fetch preview metadata and text for one recorded run output artifact."""
        rid = _validate_segment(run_id, "run_id")
        rel = _validate_artifact_path(artifact_path)
        resp = self._client.get(
            f"/api/v1/evidence/runs/{rid}/outputs/{rel}",
            params={"max_bytes": max_bytes},
            headers=self._auth_headers(),
        )
        _raise_for_response(resp)
        return dict(resp.json())

    def get_output_bytes(
        self,
        run_id: str,  # Provrun run identifier
        artifact_path: str,  # Relative output path such as "response.json"
    ) -> bytes:  # Raw artifact bytes downloaded with download=true
        """Download full untruncated bytes for one recorded run output artifact."""
        rid = _validate_segment(run_id, "run_id")
        rel = _validate_artifact_path(artifact_path)
        resp = self._client.get(
            f"/api/v1/evidence/runs/{rid}/outputs/{rel}",
            params={"download": "true"},
            headers=self._auth_headers(),
        )
        _raise_for_response(resp)
        return bytes(resp.content)

    def get_output_json(
        self,
        run_id: str,  # Provrun run identifier
        artifact_path: str = "response.json",  # Relative JSON output path
    ) -> Any:  # Decoded JSON payload
        """Download and decode a JSON output artifact from a completed run."""
        raw = self.get_output_bytes(run_id, artifact_path)
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise ProvclientError(f"output {artifact_path!r} is not valid UTF-8 JSON: {exc}") from exc

    def verify_run(
        self,
        run_id: str,  # Provrun run identifier
        *,
        require_bundle: bool = False,  # Require verified catalog bundle integrity
        bundle: str | None = None,  # Optional explicit bundle URI to verify
    ) -> VerificationResult:  # Structured verification outcome
        """Verify evidence and bundle integrity via ``POST /api/v1/evidence/runs/{run_id}/verify``."""
        rid = _validate_segment(run_id, "run_id")
        body: dict[str, Any] = {"require_bundle": bool(require_bundle)}
        if bundle is not None:
            body["bundle"] = bundle
        resp = self._client.post(
            f"/api/v1/evidence/runs/{rid}/verify",
            json=body,
            headers=self._auth_headers(),
        )
        _raise_for_response(resp)
        return _parse_verification(resp.json())

    def list_session_runs(
        self,
        session_id: str,  # Multi-turn session identifier
        *,
        limit: int = 100,  # Maximum number of runs to return
    ) -> list[dict[str, Any]]:  # Chronological run summary records
        """List authorized runs belonging to ``session_id`` in chronological order."""
        sid = _validate_segment(session_id, "session_id")
        resp = self._client.get(
            f"/api/v1/sessions/{sid}/runs",
            params={"limit": limit},
            headers=self._auth_headers(),
        )
        _raise_for_response(resp)
        data = resp.json()
        runs = data.get("runs") if isinstance(data, dict) else []
        return [dict(r) for r in runs if isinstance(r, dict)]

    def cancel_execution(
        self,
        execution_id: str,  # Active execution identifier (exec-...)
    ) -> dict[str, Any]:  # Cancellation confirmation and updated execution handle
        """Cancel an active execution via ``DELETE /api/v1/executions/{execution_id}``."""
        eid = _validate_segment(execution_id, "execution_id")
        resp = self._client.delete(f"/api/v1/executions/{eid}", headers=self._auth_headers())
        _raise_for_response(resp)
        return dict(resp.json())

    def submit_and_wait(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
        *,
        level: str = "bodies",  # Visibility level requested on the SSE stream
        on_event: Callable[[StreamEvent], Any] | None = None,  # Optional callback invoked for each SSE frame
        fetch_artifact: str | None = None,  # Optional relative output path fetched once the run completes
    ) -> RunCompletion:  # Completed run summary, events and optional fetched artifact
        """Submit a run, stream events until ``done``, raise on failure and optionally fetch one output."""
        sub = self.submit_run(payload)
        events: list[StreamEvent] = []
        for ev in self.stream_events(sub.execution_id, level=level):
            events.append(ev)
            if on_event is not None:
                on_event(ev)
        run_id, artifacts = _completion_from_events(sub.execution_id, events)
        fetched: Any = None
        if fetch_artifact is not None and run_id is not None:
            if fetch_artifact.lower().endswith(".json"):
                fetched = self.get_output_json(run_id, fetch_artifact)
            else:
                fetched = self.get_output_bytes(run_id, fetch_artifact).decode("utf-8", errors="replace")
        return RunCompletion(
            execution_id=sub.execution_id,
            run_id=run_id,
            status="completed",
            artifacts=artifacts,
            events=tuple(events),
            output=fetched,
        )


class AsyncPlatformClient:
    """Asynchronous ``httpx`` client for calling a MahaCata ``provui`` HTTP and SSE server."""

    def __init__(
        self,
        base_url: str,  # Base URL of the provui server such as http://127.0.0.1:8765
        *,
        token: str | None = None,  # Optional pre-issued bearer token from POST /auth/token
        timeout: float = 60.0,  # Default request timeout in seconds
        transport: httpx.AsyncBaseTransport | None = None,  # Optional custom async httpx transport for testing
    ) -> None:
        self.base_url: str = base_url.rstrip("/")  # Normalized provui server base URL
        self._token: str | None = token
        self._client = httpx.AsyncClient(base_url=self.base_url, timeout=timeout, transport=transport)

    def __repr__(self) -> str:
        """Return a safe representation without exposing bearer credentials."""
        return f"AsyncPlatformClient(base_url={self.base_url!r}, authenticated={self._token is not None})"

    async def __aenter__(self) -> AsyncPlatformClient:  # This async client instance
        """Enter the asynchronous context manager."""
        return self

    async def __aexit__(self, *_exc: object) -> None:  # Nothing
        """Close the underlying async httpx client on context exit."""
        await self.aclose()

    async def aclose(self) -> None:  # Nothing
        """Close the underlying ``httpx.AsyncClient`` connection pool."""
        await self._client.aclose()

    def _auth_headers(self, extra: Mapping[str, str] | None = None) -> dict[str, str]:
        """Build request headers including the Bearer token when authenticated."""
        headers: dict[str, str] = {}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        if extra:
            headers.update(extra)
        return headers

    async def login(
        self,
        username: str,  # Account username in provui users.yaml
        password: str,  # Account password
    ) -> dict[str, Any]:  # Principal and expiry metadata returned by /auth/token
        """Sign in against ``POST /auth/token`` and store the issued bearer token."""
        resp = await self._client.post("/auth/token", json={"username": username, "password": password})
        _raise_for_response(resp)
        data = resp.json()
        token = data.get("access_token") if isinstance(data, dict) else None
        if not isinstance(token, str) or not token:
            raise AuthError("server response did not include an access_token", status_code=resp.status_code)
        self._token = token
        return {
            "token_type": data.get("token_type", "bearer"),
            "expires_in": data.get("expires_in"),
            "principal": data.get("principal"),
        }

    async def get_app(
        self,
        app_uri: str,  # Five-segment app:// URI registered in provcat
    ) -> AppSummary:  # Parsed application metadata
        """Inspect one registered application via ``GET /api/v1/projects/apps/show``."""
        resp = await self._client.get(
            "/api/v1/projects/apps/show",
            params={"uri": app_uri},
            headers=self._auth_headers(),
        )
        _raise_for_response(resp)
        return _parse_app_summary(resp.json())

    async def preflight_run(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
    ) -> dict[str, Any]:  # Server preflight response including grants and effective profile_pin
        """Validate a run request and inspect preflight broker grants with ``dry_run=True``."""
        body = {**dict(payload), "dry_run": True}
        resp = await self._client.post("/api/v1/runs", json=body, headers=self._auth_headers())
        _raise_for_response(resp)
        return dict(resp.json())

    async def submit_run(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
    ) -> ExecutionSubmission:  # Accepted execution ID and initial status
        """Submit a run to ``POST /api/v1/runs`` with ``dry_run=False``."""
        body = {**dict(payload), "dry_run": False}
        resp = await self._client.post("/api/v1/runs", json=body, headers=self._auth_headers())
        _raise_for_response(resp)
        return _parse_submission(resp.json())

    async def get_execution(
        self,
        execution_id: str,  # Execution identifier (exec-...)
    ) -> dict[str, Any]:  # Public execution summary and redacted log tail
        """Inspect one execution handle via ``GET /api/v1/executions/{execution_id}``."""
        eid = _validate_segment(execution_id, "execution_id")
        resp = await self._client.get(f"/api/v1/executions/{eid}", headers=self._auth_headers())
        _raise_for_response(resp)
        return dict(resp.json())

    async def stream_events(
        self,
        execution_id: str,  # Execution identifier (exec-...)
        *,
        level: str = "bodies",  # Visibility level ("names", "usage" or "bodies")
        after: int = 0,  # Skip events with sequence number <= after
        last_event_id: int | None = None,  # Optional Last-Event-ID header value for reconnect resume
    ) -> AsyncIterator[StreamEvent]:  # Parsed SSE events ending with type="done"
        """Stream live or completed execution SSE events asynchronously."""
        eid = _validate_segment(execution_id, "execution_id")
        safe_level = _validate_level(level)
        extra = {"Accept": "text/event-stream"}
        if last_event_id is not None:
            extra["Last-Event-ID"] = str(int(last_event_id))
        parser = _SSEParser()
        async with self._client.stream(
            "GET",
            f"/api/v1/executions/{eid}/events",
            params={"level": safe_level, "after": max(0, int(after))},
            headers=self._auth_headers(extra),
        ) as resp:
            if not (200 <= resp.status_code < 300):
                await resp.aread()
                _raise_for_response(resp)
            async for line in resp.aiter_lines():
                ev = parser.feed(line)
                if ev is not None:
                    yield ev
            tail = parser.flush()
            if tail is not None:
                yield tail

    async def get_output(
        self,
        run_id: str,  # Provrun run identifier
        artifact_path: str,  # Relative output path such as "response.json"
        *,
        max_bytes: int = 131072,  # Maximum preview bytes requested from provui
    ) -> dict[str, Any]:  # Artifact metadata and preview text dictionary
        """Fetch preview metadata and text for one recorded run output artifact."""
        rid = _validate_segment(run_id, "run_id")
        rel = _validate_artifact_path(artifact_path)
        resp = await self._client.get(
            f"/api/v1/evidence/runs/{rid}/outputs/{rel}",
            params={"max_bytes": max_bytes},
            headers=self._auth_headers(),
        )
        _raise_for_response(resp)
        return dict(resp.json())

    async def get_output_bytes(
        self,
        run_id: str,  # Provrun run identifier
        artifact_path: str,  # Relative output path such as "response.json"
    ) -> bytes:  # Raw artifact bytes downloaded with download=true
        """Download full untruncated bytes for one recorded run output artifact."""
        rid = _validate_segment(run_id, "run_id")
        rel = _validate_artifact_path(artifact_path)
        resp = await self._client.get(
            f"/api/v1/evidence/runs/{rid}/outputs/{rel}",
            params={"download": "true"},
            headers=self._auth_headers(),
        )
        _raise_for_response(resp)
        return bytes(resp.content)

    async def get_output_json(
        self,
        run_id: str,  # Provrun run identifier
        artifact_path: str = "response.json",  # Relative JSON output path
    ) -> Any:  # Decoded JSON payload
        """Download and decode a JSON output artifact from a completed run."""
        raw = await self.get_output_bytes(run_id, artifact_path)
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise ProvclientError(f"output {artifact_path!r} is not valid UTF-8 JSON: {exc}") from exc

    async def verify_run(
        self,
        run_id: str,  # Provrun run identifier
        *,
        require_bundle: bool = False,  # Require verified catalog bundle integrity
        bundle: str | None = None,  # Optional explicit bundle URI to verify
    ) -> VerificationResult:  # Structured verification outcome
        """Verify evidence and bundle integrity via ``POST /api/v1/evidence/runs/{run_id}/verify``."""
        rid = _validate_segment(run_id, "run_id")
        body: dict[str, Any] = {"require_bundle": bool(require_bundle)}
        if bundle is not None:
            body["bundle"] = bundle
        resp = await self._client.post(
            f"/api/v1/evidence/runs/{rid}/verify",
            json=body,
            headers=self._auth_headers(),
        )
        _raise_for_response(resp)
        return _parse_verification(resp.json())

    async def list_session_runs(
        self,
        session_id: str,  # Multi-turn session identifier
        *,
        limit: int = 100,  # Maximum number of runs to return
    ) -> list[dict[str, Any]]:  # Chronological run summary records
        """List authorized runs belonging to ``session_id`` in chronological order."""
        sid = _validate_segment(session_id, "session_id")
        resp = await self._client.get(
            f"/api/v1/sessions/{sid}/runs",
            params={"limit": limit},
            headers=self._auth_headers(),
        )
        _raise_for_response(resp)
        data = resp.json()
        runs = data.get("runs") if isinstance(data, dict) else []
        return [dict(r) for r in runs if isinstance(r, dict)]

    async def cancel_execution(
        self,
        execution_id: str,  # Active execution identifier (exec-...)
    ) -> dict[str, Any]:  # Cancellation confirmation and updated execution handle
        """Cancel an active execution via ``DELETE /api/v1/executions/{execution_id}``."""
        eid = _validate_segment(execution_id, "execution_id")
        resp = await self._client.delete(f"/api/v1/executions/{eid}", headers=self._auth_headers())
        _raise_for_response(resp)
        return dict(resp.json())

    async def submit_and_wait(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
        *,
        level: str = "bodies",  # Visibility level requested on the SSE stream
        on_event: Callable[[StreamEvent], Any | Awaitable[Any]] | None = None,  # Optional sync or async event hook
        fetch_artifact: str | None = None,  # Optional relative output path fetched once the run completes
    ) -> RunCompletion:  # Completed run summary, events and optional fetched artifact
        """Submit a run, stream events until ``done``, raise on failure and optionally fetch one output."""
        sub = await self.submit_run(payload)
        events: list[StreamEvent] = []
        async for ev in self.stream_events(sub.execution_id, level=level):
            events.append(ev)
            if on_event is not None:
                maybe_awaitable = on_event(ev)
                if inspect.isawaitable(maybe_awaitable):
                    await maybe_awaitable
        run_id, artifacts = _completion_from_events(sub.execution_id, events)
        fetched: Any = None
        if fetch_artifact is not None and run_id is not None:
            if fetch_artifact.lower().endswith(".json"):
                fetched = await self.get_output_json(run_id, fetch_artifact)
            else:
                fetched = (await self.get_output_bytes(run_id, fetch_artifact)).decode("utf-8", errors="replace")
        return RunCompletion(
            execution_id=sub.execution_id,
            run_id=run_id,
            status="completed",
            artifacts=artifacts,
            events=tuple(events),
            output=fetched,
        )
