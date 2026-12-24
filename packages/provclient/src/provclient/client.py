"""Synchronous and asynchronous ``httpx`` clients for a MahaCata ``provui`` server."""

from __future__ import annotations

import inspect
import json
import math
import re
import time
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


def _validate_int_bounds(value: int, label: str, lo: int, hi: int) -> int:
    """Ensure an integer parameter lies within [lo, hi] and is not a bool."""
    if isinstance(value, bool) or not isinstance(value, int) or value < lo or value > hi:
        raise ValueError(f"{label} must be an integer between {lo} and {hi}, got {value!r}")
    return value


def _validate_timeout_opt(timeout_s: float | None) -> float | None:
    """Validate an optional positive finite wall-clock timeout in seconds."""
    if timeout_s is None:
        return None
    if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)):
        raise ValueError(f"timeout_s must be a positive finite number, got {timeout_s!r}")
    val = float(timeout_s)
    if not math.isfinite(val) or val <= 0:
        raise ValueError(f"timeout_s must be a positive finite number, got {timeout_s!r}")
    return val


def _sse_timeout(base_timeout: float, timeout_s: float | None) -> httpx.Timeout:
    """Build an httpx.Timeout for SSE streaming without premature short read timeouts."""
    read_t = timeout_s if timeout_s is not None else None
    return httpx.Timeout(connect=base_timeout, read=read_t, write=base_timeout, pool=base_timeout)


def _decode_json_object(response: httpx.Response) -> dict[str, Any]:
    """Decode a JSON object response body, wrapping invalid or non-object JSON in ProvclientError."""
    try:
        payload = response.json()
    except ValueError as exc:
        raise ProvclientError(f"invalid JSON response from server: {exc}", status_code=response.status_code) from exc
    if not isinstance(payload, dict):
        raise ProvclientError(
            f"expected JSON object from server, got {type(payload).__name__}",
            status_code=response.status_code,
        )
    return dict(payload)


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
        profile_pin=app_doc.get("profile_pin") if isinstance(app_doc.get("profile_pin"), str) else None,
        default_experiment=(
            app_doc.get("default_experiment") if isinstance(app_doc.get("default_experiment"), str) else None
        ),
        surfaces=surfaces,
        raw=dict(payload),
    )


def _merge_run_options(
    payload: Mapping[str, Any],
    *,
    dry_run: bool,
    runtime: str | None = None,
    mode: str | None = None,
) -> dict[str, Any]:
    """Build a POST /api/v1/runs body with dry_run and optional runtime/mode overrides."""
    body = {**dict(payload), "dry_run": dry_run}
    if runtime is not None:
        body["runtime"] = runtime
    if mode is not None:
        body["mode"] = mode
    return body


def _build_runs_query_params(
    *,
    project: str | None = None,
    app: str | None = None,
    experiment: str | None = None,
    agent: str | None = None,
    session_id: str | None = None,
    surface: str | None = None,
    status: str | None = None,
    include_internal: bool = False,
    limit: int = 100,
) -> dict[str, Any]:
    """Build query parameters for GET /api/v1/runs."""
    params: dict[str, Any] = {"limit": _validate_int_bounds(limit, "limit", 1, 500)}
    if project is not None:
        params["project"] = project
    if app is not None:
        params["app"] = app
    if experiment is not None:
        params["experiment"] = experiment
    if agent is not None:
        params["agent"] = agent
    if session_id is not None:
        params["session_id"] = session_id
    if surface is not None:
        params["surface"] = surface
    if status is not None:
        params["status"] = status
    params["include_internal"] = "true" if include_internal else "false"
    return params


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
        self._timeout: float = timeout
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

    def _request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        """Send an HTTP request, wrap transport errors as ProvclientError, and raise for non-2xx responses."""
        try:
            resp = self._client.request(method, url, **kwargs)
        except httpx.HTTPError as exc:
            raise ProvclientError(f"HTTP request failed: {exc}") from exc
        _raise_for_response(resp)
        return resp

    def login(
        self,
        username: str,  # Account username in provui users.yaml
        password: str,  # Account password
    ) -> dict[str, Any]:  # Principal and expiry metadata returned by /auth/token
        """Sign in against ``POST /auth/token`` and store the issued bearer token."""
        resp = self._request("POST", "/auth/token", json={"username": username, "password": password})
        data = _decode_json_object(resp)
        token = data.get("access_token")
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
        resp = self._request(
            "GET",
            "/api/v1/projects/apps/show",
            params={"uri": app_uri},
            headers=self._auth_headers(),
        )
        return _parse_app_summary(_decode_json_object(resp))

    def preflight_run(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
        *,
        runtime: str | None = None,  # Optional runtime override (bwrap, sandbox_exec, single_container, none)
        mode: str | None = None,  # Optional evidence mode override ("lenient" or "strict")
    ) -> dict[str, Any]:  # Server preflight response including grants and effective profile_pin
        """Validate a run request and inspect preflight broker grants with ``dry_run=True``."""
        body = _merge_run_options(payload, dry_run=True, runtime=runtime, mode=mode)
        resp = self._request("POST", "/api/v1/runs", json=body, headers=self._auth_headers())
        return _decode_json_object(resp)

    def submit_run(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
        *,
        runtime: str | None = None,  # Optional runtime override (bwrap, sandbox_exec, single_container, none)
        mode: str | None = None,  # Optional evidence mode override ("lenient" or "strict")
    ) -> ExecutionSubmission:  # Accepted execution ID and initial status
        """Submit a run to ``POST /api/v1/runs`` with ``dry_run=False``."""
        body = _merge_run_options(payload, dry_run=False, runtime=runtime, mode=mode)
        resp = self._request("POST", "/api/v1/runs", json=body, headers=self._auth_headers())
        return _parse_submission(_decode_json_object(resp))

    def get_execution(
        self,
        execution_id: str,  # Execution identifier (exec-...)
    ) -> dict[str, Any]:  # Public execution summary and redacted log tail
        """Inspect one execution handle via ``GET /api/v1/executions/{execution_id}``."""
        eid = _validate_segment(execution_id, "execution_id")
        resp = self._request("GET", f"/api/v1/executions/{eid}", headers=self._auth_headers())
        return _decode_json_object(resp)

    def stream_events(
        self,
        execution_id: str,  # Execution identifier (exec-...)
        *,
        level: str = "bodies",  # Visibility level ("names", "usage" or "bodies")
        after: int = 0,  # Skip events with sequence number <= after
        last_event_id: int | None = None,  # Optional Last-Event-ID header value for reconnect resume
        timeout_s: float | None = None,  # Optional overall wall-clock timeout in seconds for the SSE stream
    ) -> Iterator[StreamEvent]:  # Parsed SSE events ending with type="done"
        """Stream live or completed execution SSE events."""
        eid = _validate_segment(execution_id, "execution_id")
        safe_level = _validate_level(level)
        eff_timeout = _validate_timeout_opt(timeout_s)
        safe_after = max(0, int(after))
        extra = {"Accept": "text/event-stream"}
        if last_event_id is not None:
            extra["Last-Event-ID"] = str(int(last_event_id))

        def _iter() -> Iterator[StreamEvent]:
            """Iterate SSE frames from the validated execution stream."""
            deadline = (time.monotonic() + eff_timeout) if eff_timeout is not None else None
            parser = _SSEParser()
            try:
                with self._client.stream(
                    "GET",
                    f"/api/v1/executions/{eid}/events",
                    params={"level": safe_level, "after": safe_after},
                    headers=self._auth_headers(extra),
                    timeout=_sse_timeout(self._timeout, eff_timeout),
                ) as resp:
                    if not (200 <= resp.status_code < 300):
                        resp.read()
                        _raise_for_response(resp)
                    for line in resp.iter_lines():
                        if deadline is not None and time.monotonic() > deadline:
                            raise ProvclientError(f"SSE stream for {eid} exceeded timeout_s={eff_timeout}")
                        ev = parser.feed(line)
                        if ev is not None:
                            yield ev
                    tail = parser.flush()
                    if tail is not None:
                        yield tail
            except httpx.HTTPError as exc:
                raise ProvclientError(f"SSE stream request failed: {exc}") from exc

        return _iter()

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
        safe_max = _validate_int_bounds(max_bytes, "max_bytes", 64, 1_048_576)
        resp = self._request(
            "GET",
            f"/api/v1/evidence/runs/{rid}/outputs/{rel}",
            params={"max_bytes": safe_max},
            headers=self._auth_headers(),
        )
        return _decode_json_object(resp)

    def get_output_bytes(
        self,
        run_id: str,  # Provrun run identifier
        artifact_path: str,  # Relative output path such as "response.json"
    ) -> bytes:  # Raw artifact bytes downloaded with download=true
        """Download full untruncated bytes for one recorded run output artifact."""
        rid = _validate_segment(run_id, "run_id")
        rel = _validate_artifact_path(artifact_path)
        resp = self._request(
            "GET",
            f"/api/v1/evidence/runs/{rid}/outputs/{rel}",
            params={"download": "true"},
            headers=self._auth_headers(),
        )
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
        resp = self._request(
            "POST",
            f"/api/v1/evidence/runs/{rid}/verify",
            json=body,
            headers=self._auth_headers(),
        )
        return _parse_verification(_decode_json_object(resp))

    def list_runs(
        self,
        *,
        project: str | None = None,  # Optional project:// URI filter
        app: str | None = None,  # Optional app:// URI filter
        experiment: str | None = None,  # Optional experiment:// URI filter
        agent: str | None = None,  # Optional agent name filter
        session_id: str | None = None,  # Optional session identifier filter
        surface: str | None = None,  # Optional surface identifier filter (e.g. react_app, cli)
        status: str | None = None,  # Optional run status filter (e.g. completed, failed)
        include_internal: bool = False,  # Include DAG coordinator and judge runs when True
        limit: int = 100,  # Maximum number of runs to return
    ) -> list[dict[str, Any]]:  # Authorized run summary records
        """List authorized runs via ``GET /api/v1/runs`` with optional filters."""
        params = _build_runs_query_params(
            project=project,
            app=app,
            experiment=experiment,
            agent=agent,
            session_id=session_id,
            surface=surface,
            status=status,
            include_internal=include_internal,
            limit=limit,
        )
        resp = self._request("GET", "/api/v1/runs", params=params, headers=self._auth_headers())
        data = _decode_json_object(resp)
        raw_runs = data.get("runs")
        runs = raw_runs if isinstance(raw_runs, list) else []
        return [dict(r) for r in runs if isinstance(r, dict)]

    def list_session_runs(
        self,
        session_id: str,  # Multi-turn session identifier
        *,
        limit: int = 100,  # Maximum number of runs to return
    ) -> list[dict[str, Any]]:  # Chronological run summary records
        """List authorized runs belonging to ``session_id`` in chronological order."""
        sid = _validate_segment(session_id, "session_id")
        safe_limit = _validate_int_bounds(limit, "limit", 1, 500)
        resp = self._request(
            "GET",
            f"/api/v1/sessions/{sid}/runs",
            params={"limit": safe_limit},
            headers=self._auth_headers(),
        )
        data = _decode_json_object(resp)
        raw_runs = data.get("runs")
        runs = raw_runs if isinstance(raw_runs, list) else []
        return [dict(r) for r in runs if isinstance(r, dict)]

    def cancel_execution(
        self,
        execution_id: str,  # Active execution identifier (exec-...)
    ) -> dict[str, Any]:  # Cancellation confirmation and updated execution handle
        """Cancel an active execution via ``DELETE /api/v1/executions/{execution_id}``."""
        eid = _validate_segment(execution_id, "execution_id")
        resp = self._request("DELETE", f"/api/v1/executions/{eid}", headers=self._auth_headers())
        return _decode_json_object(resp)

    def cancel_run(
        self,
        run_id: str,  # Active provrun run identifier
    ) -> dict[str, Any]:  # Cancellation confirmation and updated execution handle
        """Cancel an active run via ``DELETE /api/v1/runs/{run_id}``."""
        rid = _validate_segment(run_id, "run_id")
        resp = self._request("DELETE", f"/api/v1/runs/{rid}", headers=self._auth_headers())
        return _decode_json_object(resp)

    def reconcile_executions(self) -> dict[str, Any]:  # Reconciled execution records and count
        """Reconcile stale running executions via ``POST /api/v1/executions/reconcile``."""
        resp = self._request("POST", "/api/v1/executions/reconcile", headers=self._auth_headers())
        return _decode_json_object(resp)

    def get_rerun_spec(
        self,
        run_id: str,  # Recorded provrun run identifier
    ) -> dict[str, Any]:  # Pinned rerun YAML spec and metadata returned by provui
        """Fetch the pinned rerun specification via ``GET /api/v1/runs/{run_id}/rerun-spec``."""
        rid = _validate_segment(run_id, "run_id")
        resp = self._request("GET", f"/api/v1/runs/{rid}/rerun-spec", headers=self._auth_headers())
        return _decode_json_object(resp)

    def lint_sweep(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/evals/lint request payload
    ) -> dict[str, Any]:  # Lint issues and DAG preview returned by provui
        """Validate a sweep specification via ``POST /api/v1/evals/lint``."""
        resp = self._request("POST", "/api/v1/evals/lint", json=dict(payload), headers=self._auth_headers())
        return _decode_json_object(resp)

    def enqueue_sweep(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/evals/sweeps request payload
    ) -> dict[str, Any]:  # Queued execution handle returned by provui
        """Submit a DAG sweep via ``POST /api/v1/evals/sweeps``."""
        resp = self._request("POST", "/api/v1/evals/sweeps", json=dict(payload), headers=self._auth_headers())
        return _decode_json_object(resp)

    def enqueue_judge(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/evals/judges request payload
    ) -> dict[str, Any]:  # Queued judge execution handle returned by provui
        """Submit a judge evaluation pass via ``POST /api/v1/evals/judges``."""
        resp = self._request("POST", "/api/v1/evals/judges", json=dict(payload), headers=self._auth_headers())
        return _decode_json_object(resp)

    def submit_and_wait(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
        *,
        runtime: str | None = None,  # Optional runtime override (bwrap, sandbox_exec, single_container, none)
        mode: str | None = None,  # Optional evidence mode override ("lenient" or "strict")
        level: str = "bodies",  # Visibility level requested on the SSE stream
        on_event: Callable[[StreamEvent], Any] | None = None,  # Optional callback invoked for each SSE frame
        fetch_artifact: str | None = None,  # Optional relative output path fetched once the run completes
        timeout_s: float | None = None,  # Optional overall wall-clock timeout in seconds for event streaming
    ) -> RunCompletion:  # Completed run summary, events and optional fetched artifact
        """Submit a run, stream events until ``done``, raise on failure and optionally fetch one output."""
        safe_level = _validate_level(level)
        eff_timeout = _validate_timeout_opt(timeout_s)
        if fetch_artifact is not None:
            _validate_artifact_path(fetch_artifact)
        sub = self.submit_run(payload, runtime=runtime, mode=mode)
        events: list[StreamEvent] = []
        for ev in self.stream_events(sub.execution_id, level=safe_level, timeout_s=eff_timeout):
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
        self._timeout: float = timeout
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

    async def _request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        """Send an async HTTP request, wrap transport errors as ProvclientError, and raise for non-2xx responses."""
        try:
            resp = await self._client.request(method, url, **kwargs)
        except httpx.HTTPError as exc:
            raise ProvclientError(f"HTTP request failed: {exc}") from exc
        _raise_for_response(resp)
        return resp

    async def login(
        self,
        username: str,  # Account username in provui users.yaml
        password: str,  # Account password
    ) -> dict[str, Any]:  # Principal and expiry metadata returned by /auth/token
        """Sign in against ``POST /auth/token`` and store the issued bearer token."""
        resp = await self._request("POST", "/auth/token", json={"username": username, "password": password})
        data = _decode_json_object(resp)
        token = data.get("access_token")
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
        resp = await self._request(
            "GET",
            "/api/v1/projects/apps/show",
            params={"uri": app_uri},
            headers=self._auth_headers(),
        )
        return _parse_app_summary(_decode_json_object(resp))

    async def preflight_run(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
        *,
        runtime: str | None = None,  # Optional runtime override (bwrap, sandbox_exec, single_container, none)
        mode: str | None = None,  # Optional evidence mode override ("lenient" or "strict")
    ) -> dict[str, Any]:  # Server preflight response including grants and effective profile_pin
        """Validate a run request and inspect preflight broker grants with ``dry_run=True``."""
        body = _merge_run_options(payload, dry_run=True, runtime=runtime, mode=mode)
        resp = await self._request("POST", "/api/v1/runs", json=body, headers=self._auth_headers())
        return _decode_json_object(resp)

    async def submit_run(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
        *,
        runtime: str | None = None,  # Optional runtime override (bwrap, sandbox_exec, single_container, none)
        mode: str | None = None,  # Optional evidence mode override ("lenient" or "strict")
    ) -> ExecutionSubmission:  # Accepted execution ID and initial status
        """Submit a run to ``POST /api/v1/runs`` with ``dry_run=False``."""
        body = _merge_run_options(payload, dry_run=False, runtime=runtime, mode=mode)
        resp = await self._request("POST", "/api/v1/runs", json=body, headers=self._auth_headers())
        return _parse_submission(_decode_json_object(resp))

    async def get_execution(
        self,
        execution_id: str,  # Execution identifier (exec-...)
    ) -> dict[str, Any]:  # Public execution summary and redacted log tail
        """Inspect one execution handle via ``GET /api/v1/executions/{execution_id}``."""
        eid = _validate_segment(execution_id, "execution_id")
        resp = await self._request("GET", f"/api/v1/executions/{eid}", headers=self._auth_headers())
        return _decode_json_object(resp)

    def stream_events(
        self,
        execution_id: str,  # Execution identifier (exec-...)
        *,
        level: str = "bodies",  # Visibility level ("names", "usage" or "bodies")
        after: int = 0,  # Skip events with sequence number <= after
        last_event_id: int | None = None,  # Optional Last-Event-ID header value for reconnect resume
        timeout_s: float | None = None,  # Optional overall wall-clock timeout in seconds for the SSE stream
    ) -> AsyncIterator[StreamEvent]:  # Parsed SSE events ending with type="done"
        """Stream live or completed execution SSE events asynchronously."""
        eid = _validate_segment(execution_id, "execution_id")
        safe_level = _validate_level(level)
        eff_timeout = _validate_timeout_opt(timeout_s)
        safe_after = max(0, int(after))
        extra = {"Accept": "text/event-stream"}
        if last_event_id is not None:
            extra["Last-Event-ID"] = str(int(last_event_id))

        async def _aiter() -> AsyncIterator[StreamEvent]:
            """Asynchronously iterate SSE frames from the validated execution stream."""
            deadline = (time.monotonic() + eff_timeout) if eff_timeout is not None else None
            parser = _SSEParser()
            try:
                async with self._client.stream(
                    "GET",
                    f"/api/v1/executions/{eid}/events",
                    params={"level": safe_level, "after": safe_after},
                    headers=self._auth_headers(extra),
                    timeout=_sse_timeout(self._timeout, eff_timeout),
                ) as resp:
                    if not (200 <= resp.status_code < 300):
                        await resp.aread()
                        _raise_for_response(resp)
                    async for line in resp.aiter_lines():
                        if deadline is not None and time.monotonic() > deadline:
                            raise ProvclientError(f"SSE stream for {eid} exceeded timeout_s={eff_timeout}")
                        ev = parser.feed(line)
                        if ev is not None:
                            yield ev
                    tail = parser.flush()
                    if tail is not None:
                        yield tail
            except httpx.HTTPError as exc:
                raise ProvclientError(f"SSE stream request failed: {exc}") from exc

        return _aiter()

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
        safe_max = _validate_int_bounds(max_bytes, "max_bytes", 64, 1_048_576)
        resp = await self._request(
            "GET",
            f"/api/v1/evidence/runs/{rid}/outputs/{rel}",
            params={"max_bytes": safe_max},
            headers=self._auth_headers(),
        )
        return _decode_json_object(resp)

    async def get_output_bytes(
        self,
        run_id: str,  # Provrun run identifier
        artifact_path: str,  # Relative output path such as "response.json"
    ) -> bytes:  # Raw artifact bytes downloaded with download=true
        """Download full untruncated bytes for one recorded run output artifact."""
        rid = _validate_segment(run_id, "run_id")
        rel = _validate_artifact_path(artifact_path)
        resp = await self._request(
            "GET",
            f"/api/v1/evidence/runs/{rid}/outputs/{rel}",
            params={"download": "true"},
            headers=self._auth_headers(),
        )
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
        resp = await self._request(
            "POST",
            f"/api/v1/evidence/runs/{rid}/verify",
            json=body,
            headers=self._auth_headers(),
        )
        return _parse_verification(_decode_json_object(resp))

    async def list_runs(
        self,
        *,
        project: str | None = None,  # Optional project:// URI filter
        app: str | None = None,  # Optional app:// URI filter
        experiment: str | None = None,  # Optional experiment:// URI filter
        agent: str | None = None,  # Optional agent name filter
        session_id: str | None = None,  # Optional session identifier filter
        surface: str | None = None,  # Optional surface identifier filter (e.g. react_app, cli)
        status: str | None = None,  # Optional run status filter (e.g. completed, failed)
        include_internal: bool = False,  # Include DAG coordinator and judge runs when True
        limit: int = 100,  # Maximum number of runs to return
    ) -> list[dict[str, Any]]:  # Authorized run summary records
        """List authorized runs via ``GET /api/v1/runs`` with optional filters."""
        params = _build_runs_query_params(
            project=project,
            app=app,
            experiment=experiment,
            agent=agent,
            session_id=session_id,
            surface=surface,
            status=status,
            include_internal=include_internal,
            limit=limit,
        )
        resp = await self._request("GET", "/api/v1/runs", params=params, headers=self._auth_headers())
        data = _decode_json_object(resp)
        raw_runs = data.get("runs")
        runs = raw_runs if isinstance(raw_runs, list) else []
        return [dict(r) for r in runs if isinstance(r, dict)]

    async def list_session_runs(
        self,
        session_id: str,  # Multi-turn session identifier
        *,
        limit: int = 100,  # Maximum number of runs to return
    ) -> list[dict[str, Any]]:  # Chronological run summary records
        """List authorized runs belonging to ``session_id`` in chronological order."""
        sid = _validate_segment(session_id, "session_id")
        safe_limit = _validate_int_bounds(limit, "limit", 1, 500)
        resp = await self._request(
            "GET",
            f"/api/v1/sessions/{sid}/runs",
            params={"limit": safe_limit},
            headers=self._auth_headers(),
        )
        data = _decode_json_object(resp)
        raw_runs = data.get("runs")
        runs = raw_runs if isinstance(raw_runs, list) else []
        return [dict(r) for r in runs if isinstance(r, dict)]

    async def cancel_execution(
        self,
        execution_id: str,  # Active execution identifier (exec-...)
    ) -> dict[str, Any]:  # Cancellation confirmation and updated execution handle
        """Cancel an active execution via ``DELETE /api/v1/executions/{execution_id}``."""
        eid = _validate_segment(execution_id, "execution_id")
        resp = await self._request("DELETE", f"/api/v1/executions/{eid}", headers=self._auth_headers())
        return _decode_json_object(resp)

    async def cancel_run(
        self,
        run_id: str,  # Active provrun run identifier
    ) -> dict[str, Any]:  # Cancellation confirmation and updated execution handle
        """Cancel an active run via ``DELETE /api/v1/runs/{run_id}``."""
        rid = _validate_segment(run_id, "run_id")
        resp = await self._request("DELETE", f"/api/v1/runs/{rid}", headers=self._auth_headers())
        return _decode_json_object(resp)

    async def reconcile_executions(self) -> dict[str, Any]:  # Reconciled execution records and count
        """Reconcile stale running executions via ``POST /api/v1/executions/reconcile``."""
        resp = await self._request("POST", "/api/v1/executions/reconcile", headers=self._auth_headers())
        return _decode_json_object(resp)

    async def get_rerun_spec(
        self,
        run_id: str,  # Recorded provrun run identifier
    ) -> dict[str, Any]:  # Pinned rerun YAML spec and metadata returned by provui
        """Fetch the pinned rerun specification via ``GET /api/v1/runs/{run_id}/rerun-spec``."""
        rid = _validate_segment(run_id, "run_id")
        resp = await self._request("GET", f"/api/v1/runs/{rid}/rerun-spec", headers=self._auth_headers())
        return _decode_json_object(resp)

    async def lint_sweep(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/evals/lint request payload
    ) -> dict[str, Any]:  # Lint issues and DAG preview returned by provui
        """Validate a sweep specification via ``POST /api/v1/evals/lint``."""
        resp = await self._request("POST", "/api/v1/evals/lint", json=dict(payload), headers=self._auth_headers())
        return _decode_json_object(resp)

    async def enqueue_sweep(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/evals/sweeps request payload
    ) -> dict[str, Any]:  # Queued execution handle returned by provui
        """Submit a DAG sweep via ``POST /api/v1/evals/sweeps``."""
        resp = await self._request("POST", "/api/v1/evals/sweeps", json=dict(payload), headers=self._auth_headers())
        return _decode_json_object(resp)

    async def enqueue_judge(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/evals/judges request payload
    ) -> dict[str, Any]:  # Queued judge execution handle returned by provui
        """Submit a judge evaluation pass via ``POST /api/v1/evals/judges``."""
        resp = await self._request("POST", "/api/v1/evals/judges", json=dict(payload), headers=self._auth_headers())
        return _decode_json_object(resp)

    async def submit_and_wait(
        self,
        payload: Mapping[str, Any],  # POST /api/v1/runs request payload
        *,
        runtime: str | None = None,  # Optional runtime override (bwrap, sandbox_exec, single_container, none)
        mode: str | None = None,  # Optional evidence mode override ("lenient" or "strict")
        level: str = "bodies",  # Visibility level requested on the SSE stream
        on_event: Callable[[StreamEvent], Any | Awaitable[Any]] | None = None,  # Optional sync or async event hook
        fetch_artifact: str | None = None,  # Optional relative output path fetched once the run completes
        timeout_s: float | None = None,  # Optional overall wall-clock timeout in seconds for event streaming
    ) -> RunCompletion:  # Completed run summary, events and optional fetched artifact
        """Submit a run, stream events until ``done``, raise on failure and optionally fetch one output."""
        safe_level = _validate_level(level)
        eff_timeout = _validate_timeout_opt(timeout_s)
        if fetch_artifact is not None:
            _validate_artifact_path(fetch_artifact)
        sub = await self.submit_run(payload, runtime=runtime, mode=mode)
        events: list[StreamEvent] = []
        async for ev in self.stream_events(sub.execution_id, level=safe_level, timeout_s=eff_timeout):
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
