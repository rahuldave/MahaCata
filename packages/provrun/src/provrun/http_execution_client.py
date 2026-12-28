"""Narrow execution reporting client for trusted host and remote shims.

Trusted execution shims report heartbeats, progress events, attached run IDs,
and terminal status through ``ExecutionReporter`` without opening the control
plane's SQLite database directly. ``HttpExecutionClient`` calls the guarded
``/api/v1/internal/executions/*`` HTTP routes with a per-execution bearer token.
``SqliteExecutionReporter`` wraps ``SqliteExecutionStore`` when the control
plane runs without a listening TCP port, such as standalone CLI or in-process
tests.
"""

from __future__ import annotations

import json
import os
import random
import stat
import threading
import time
import urllib.parse
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from .errors import ExecutionFencedError, ProvrunError, RunSettingError
from .orchestrator import (
    _UNSET,
    ExecutionHandle,
    SqliteExecutionStore,
)

__all__ = [
    "CONTROL_TOKEN_FILE_ENV",
    "CONTROL_URL_ENV",
    "ExecutionReporter",
    "ExecutionStatusSnapshot",
    "HttpExecutionClient",
    "SqliteExecutionReporter",
    "bound_result_payload",
    "build_execution_reporter",
    "read_control_token_file",
]

CONTROL_URL_ENV = "PROVRUN_CONTROL_URL"
CONTROL_TOKEN_FILE_ENV = "PROVRUN_CONTROL_TOKEN_FILE"
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})
_RETRYABLE_STATUS_CODES = frozenset({502, 503, 504})
_MAX_TOKEN_FILE_BYTES = 4096
_DEFAULT_BOUNDED_RESULT_BYTES = 1_500_000
_MAX_ARTIFACT_PATH_LEN = 512
_MAX_ARTIFACTS_LIST = 256


def _is_safe_artifact_rel_path(raw: Any) -> bool:
    """Return True only for a bounded, relative, POSIX-style artifact path without traversal or control chars."""
    if not isinstance(raw, str) or not (0 < len(raw) <= _MAX_ARTIFACT_PATH_LEN):
        return False
    if raw.startswith("/") or "\\" in raw:
        return False
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw):
        return False
    return all(seg not in ("", ".", "..") for seg in raw.split("/"))


def bound_result_payload(
    result: Any,  # Optional JSON-serializable execution result payload
    *,
    max_bytes: int = _DEFAULT_BOUNDED_RESULT_BYTES,  # Maximum UTF-8 JSON bytes sent over HTTP
) -> Any:  # Original result when within max_bytes, else a compact truncated summary dictionary
    """Keep optional result_payload within the control-plane HTTP byte cap so sealed runs never fail with 413."""
    if result is None:
        return None
    if max_bytes < 20:
        return {"truncated": True}
    try:
        encoded = json.dumps(result, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError):
        non_ser = {"truncated": True, "reason": "non_json_serializable"}
        if len(json.dumps(non_ser, allow_nan=False).encode("utf-8")) > max_bytes:
            return {"truncated": True}
        return non_ser
    if len(encoded) <= max_bytes:
        return result
    summary: dict[str, Any] = {
        "truncated": True,
        "original_bytes": len(encoded),
    }
    if len(json.dumps(summary, allow_nan=False).encode("utf-8")) > max_bytes:
        return {"truncated": True}
    if isinstance(result, Mapping):
        for key in ("run_id", "dag_run_id", "status", "bundle", "pinned", "completed", "failed", "total"):
            val = result.get(key)
            if isinstance(val, str):
                val = val[:1024]
            elif not (isinstance(val, (int, float, bool)) or val is None):
                continue
            candidate = {**summary, key: val}
            if len(json.dumps(candidate, allow_nan=False).encode("utf-8")) <= max_bytes:
                summary = candidate
    return summary


@dataclass(frozen=True)
class ExecutionStatusSnapshot:
    """Narrow view of one execution returned by the control-plane reporter."""

    execution_id: str  # Stable orchestration execution ID
    status: str  # queued | running | waiting_human | paused | completed | failed | cancelled
    cancel_requested: bool = False  # True when an operator requested cancellation
    fencing_epoch: int = 0  # Lease fencing epoch (0 when no worker lease exists)
    run_ids: tuple[str, ...] = ()  # Attached provevi run IDs owned by this execution
    heartbeat_at: str | None = None  # ISO-8601 UTC timestamp of latest heartbeat

    @classmethod
    def from_handle(
        cls,
        handle: ExecutionHandle,  # ExecutionHandle read from ExecutionStore
    ) -> ExecutionStatusSnapshot:  # Snapshot projecting only the shim-visible fields
        """Build a snapshot from an ExecutionHandle."""
        meta = handle.metadata if isinstance(handle.metadata, Mapping) else {}
        raw_epoch = meta.get("fencing_epoch", 0)
        epoch = raw_epoch if isinstance(raw_epoch, int) and not isinstance(raw_epoch, bool) else 0
        return cls(
            execution_id=handle.execution_id,
            status=handle.status,
            cancel_requested=bool(meta.get("cancel_requested")),
            fencing_epoch=epoch,
            run_ids=tuple(handle.run_ids),
            heartbeat_at=handle.heartbeat_at,
        )

    @classmethod
    def from_dict(
        cls,
        data: Mapping[str, Any],  # JSON response mapping from the internal control-plane API
    ) -> ExecutionStatusSnapshot:  # Parsed ExecutionStatusSnapshot
        """Parse a snapshot dictionary returned by the control-plane HTTP API."""
        raw_rids = data.get("run_ids") or ()
        rids = tuple(str(r) for r in raw_rids if isinstance(r, str))
        raw_epoch = data.get("fencing_epoch", 0)
        epoch = int(raw_epoch) if isinstance(raw_epoch, int) and not isinstance(raw_epoch, bool) else 0
        hb = data.get("heartbeat_at")
        return cls(
            execution_id=str(data.get("execution_id") or ""),
            status=str(data.get("status") or ""),
            cancel_requested=bool(data.get("cancel_requested", False)),
            fencing_epoch=epoch,
            run_ids=rids,
            heartbeat_at=str(hb) if isinstance(hb, str) and hb else None,
        )


class ExecutionReporter(ABC):
    """Five-method per-execution reporting contract for trusted execution shims."""

    @abstractmethod
    def get(
        self,
        execution_id: str,  # Execution ID to inspect
    ) -> ExecutionStatusSnapshot | None:  # Current status snapshot or None if missing
        """Return the current execution status, cancel_requested flag, and fencing epoch."""

    @abstractmethod
    def heartbeat(
        self,
        execution_id: str,  # Execution ID to refresh
        *,
        external_ref: str | None = None,  # Optional PID or remote job reference
    ) -> ExecutionStatusSnapshot:  # Updated snapshot; raises ExecutionFencedError if rejected
        """Refresh shim liveness and raise ExecutionFencedError if cancelled, terminal, parked, or fenced."""

    @abstractmethod
    def append_events(
        self,
        execution_id: str,  # Execution ID owning the event stream
        events: Sequence[Mapping[str, Any]],  # Bounded sequence of progress event dicts
    ) -> int:  # Number of newly accepted events (excluding deduplicated retries)
        """Append one or more progress events with idempotent sequence deduplication."""

    @abstractmethod
    def attach_run_id(
        self,
        execution_id: str,  # Execution ID claiming the child run_id
        run_id: str,  # Validated provevi run_id minted by this shim
    ) -> ExecutionStatusSnapshot:  # Updated snapshot including run_id
        """Attach a minted provevi run_id to this execution."""

    @abstractmethod
    def transition_status(
        self,
        execution_id: str,  # Execution ID transitioning to a terminal state
        status: str,  # Terminal status ("completed", "failed", or "cancelled")
        *,
        exit_code: int | None = None,  # Optional worker process exit code
        run_ids: Sequence[str] | None = None,  # Optional child run IDs to record atomically
        result: Any = None,  # Optional structured JSON-serializable result summary
        error_summary: str | None = None,  # Optional failure or cancellation summary
        metadata: Mapping[str, Any] | None = None,  # Optional non-secret metadata to merge
        artifacts: Sequence[str] | None = None,  # Optional relative output artifact paths for done frame
    ) -> ExecutionStatusSnapshot:  # Final terminal snapshot
        """Report terminal execution status after host output checks and evidence sealing finish."""


def read_control_token_file(
    path: str | Path,  # Host-only 0o600 file containing the per-execution shim bearer token
) -> str:  # Trimmed non-empty bearer token string
    """Read a host-only control-plane token file without following symlinks."""
    p = Path(path).expanduser()
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(p), flags)
    except OSError as exc:
        raise ProvrunError(f"cannot open control token file {p}: {exc}") from None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ProvrunError(f"control token file {p} must be a regular file")
        if os.name == "posix" and (stat.S_IMODE(st.st_mode) & 0o077):
            raise ProvrunError(f"control token file {p} must not be group- or world-accessible (expected 0o600)")
        if st.st_size > _MAX_TOKEN_FILE_BYTES:
            raise ProvrunError(f"control token file {p} exceeds maximum size")
        with os.fdopen(fd, "r", encoding="utf-8") as fh:
            fd = -1
            raw = fh.read().strip()
    finally:
        if fd >= 0:
            os.close(fd)
    if not raw or any(ord(ch) <= 32 or ord(ch) == 127 for ch in raw):
        raise ProvrunError(f"control token file {p} does not contain a valid token")
    return raw


def _validate_control_base_url(base_url: str, *, allow_insecure_http: bool = False) -> str:
    """Validate control-plane base URL scheme, host, and absence of credentials or control chars."""
    if not isinstance(base_url, str) or not base_url.strip():
        raise RunSettingError("control_plane base_url must be a non-empty URL string")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in base_url):
        raise RunSettingError("control_plane base_url contains control characters")
    raw = base_url.strip().rstrip("/")
    if any(ord(ch) <= 32 or ord(ch) == 127 for ch in raw):
        raise RunSettingError("control_plane base_url contains whitespace or control characters")
    parsed = urllib.parse.urlsplit(raw)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower().rstrip(".")
    if scheme not in ("http", "https") or not host:
        raise RunSettingError(f"control_plane base_url must be http:// or https:// with a host, got {base_url!r}")
    if parsed.username is not None or parsed.password is not None:
        raise RunSettingError("control_plane base_url must not contain embedded credentials")
    if parsed.query or parsed.fragment:
        raise RunSettingError("control_plane base_url must not contain query or fragment")
    try:
        port = parsed.port
    except ValueError:
        raise RunSettingError(f"control_plane base_url has invalid port in {base_url!r}") from None
    if port is not None and port == 0:
        raise RunSettingError(f"control_plane base_url must not use port 0 in {base_url!r}")
    if parsed.path:
        raw_segs = parsed.path.split("/")
        if "//" in parsed.path or any(seg in (".", "..") for seg in raw_segs):
            raise RunSettingError(f"control_plane base_url path contains disallowed segments: {base_url!r}")
        for seg in raw_segs:
            decoded_seg = urllib.parse.unquote(seg)
            if (
                decoded_seg in (".", "..")
                or "/" in decoded_seg
                or "\\" in decoded_seg
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in decoded_seg)
            ):
                raise RunSettingError(f"control_plane base_url path contains disallowed encoded segments: {base_url!r}")
    if scheme == "http" and not allow_insecure_http and host not in _LOOPBACK_HOSTS:
        raise RunSettingError(f"control_plane base_url requires https:// for non-loopback host {host!r}")
    return raw


_MAX_STREAM_SEQ = (1 << 63) - 1


class SqliteExecutionReporter(ExecutionReporter):
    """Local ExecutionReporter wrapping SqliteExecutionStore when no HTTP server is listening."""

    def __init__(
        self,
        store: SqliteExecutionStore,  # Local SqliteExecutionStore backing executions.db
        *,
        event_log_path: str | Path | None = None,  # Optional fallback NDJSON path override
    ) -> None:
        self.store = store
        self.event_log_path = Path(event_log_path) if event_log_path is not None else None
        self._seq_lock = threading.Lock()
        self._next_seq = 1

    def get(
        self,
        execution_id: str,  # Execution ID to inspect
    ) -> ExecutionStatusSnapshot | None:  # Snapshot or None when absent
        """Return the latest persisted status snapshot from SQLite."""
        handle = self.store.get(execution_id)
        return ExecutionStatusSnapshot.from_handle(handle) if handle is not None else None

    def heartbeat(
        self,
        execution_id: str,  # Execution ID to refresh
        *,
        external_ref: str | None = None,  # Optional PID or remote job reference
    ) -> ExecutionStatusSnapshot:  # Updated snapshot
        """Refresh heartbeat_at in SQLite and raise ExecutionFencedError if cancelled, terminal, parked, or fenced."""
        handle, ok, reason = self.store.heartbeat(execution_id, external_ref=external_ref)
        if handle is None:
            raise ProvrunError(f"execution {execution_id!r} not found")
        if not ok:
            raise ExecutionFencedError(f"execution {execution_id!r} heartbeat rejected: {reason}")
        return ExecutionStatusSnapshot.from_handle(handle)

    def append_events(
        self,
        execution_id: str,  # Execution ID owning the event stream
        events: Sequence[Mapping[str, Any]],  # Progress event dictionaries to append
    ) -> int:  # Count of accepted non-duplicate events
        """Deduplicate by (execution_id, fencing_epoch, seq) and append progress events to stream.jsonl."""
        if not events:
            return 0
        normalized: list[dict[str, Any]] = []
        with self._seq_lock:
            next_seq = self._next_seq
            for ev in events:
                item = dict(ev)
                if item.get("stream_seq") is not None:
                    s_val = item["stream_seq"]
                    if isinstance(s_val, int) and not isinstance(s_val, bool):
                        if s_val < 0 or s_val > _MAX_STREAM_SEQ:
                            raise RunSettingError(f"stream_seq out of supported int64 range: {s_val!r}")
                        if s_val >= next_seq:
                            next_seq = s_val + 1
                elif item.get("seq") is not None and item.get("type") != "event":
                    seq_val = item["seq"]
                    if isinstance(seq_val, int) and not isinstance(seq_val, bool):
                        if seq_val < 0 or seq_val > _MAX_STREAM_SEQ:
                            raise RunSettingError(f"seq out of supported int64 range: {seq_val!r}")
                        if seq_val >= next_seq:
                            next_seq = seq_val + 1
                else:
                    if next_seq > _MAX_STREAM_SEQ:
                        raise RunSettingError("stream_seq exceeded supported int64 range")
                    item["stream_seq"] = next_seq
                    next_seq += 1
                normalized.append(item)
            self._next_seq = next_seq
        accepted, _, reason = self.store.append_events_batch(
            execution_id,
            normalized,
            event_log_path=self.event_log_path,
        )
        if reason == "not_found":
            raise ProvrunError(f"execution {execution_id!r} not found")
        if reason == "terminal":
            raise ExecutionFencedError(f"execution {execution_id!r} is already terminal")
        if reason != "ok":
            raise ExecutionFencedError(f"cannot append events for {execution_id!r}: {reason}")
        return accepted

    def attach_run_id(
        self,
        execution_id: str,  # Execution ID claiming run_id
        run_id: str,  # Validated provevi run_id minted by this shim
    ) -> ExecutionStatusSnapshot:  # Updated snapshot including run_id
        """Attach run_id atomically and raise ExecutionFencedError if terminal, parked, fenced, or owned elsewhere."""
        handle, ok, reason = self.store.attach_run_id_checked(execution_id, run_id)
        if handle is None:
            raise ProvrunError(f"execution {execution_id!r} not found")
        if not ok:
            raise ExecutionFencedError(f"cannot attach run_id {run_id!r} to {execution_id!r}: {reason}")
        return ExecutionStatusSnapshot.from_handle(handle)

    def transition_status(
        self,
        execution_id: str,  # Execution ID transitioning to a terminal state
        status: str,  # Terminal status ("completed", "failed", or "cancelled")
        *,
        exit_code: int | None = None,  # Optional worker process exit code
        run_ids: Sequence[str] | None = None,  # Optional child run IDs validated for ownership
        result: Any = _UNSET,  # Optional JSON-serializable result summary
        error_summary: str | None = None,  # Optional failure or cancellation summary
        metadata: Mapping[str, Any] | None = None,  # Optional non-secret metadata to merge
        artifacts: Sequence[str] | None = None,  # Optional relative output artifact paths for done frame
    ) -> ExecutionStatusSnapshot:  # Final terminal snapshot
        """Atomically report terminal execution status into SQLite."""
        del artifacts
        handle, ok, reason = self.store.report_terminal_status(
            execution_id,
            status,
            exit_code=exit_code,
            run_ids=run_ids,
            result=result,
            error=error_summary,
            metadata=metadata,
        )
        if handle is None:
            raise ProvrunError(f"execution {execution_id!r} not found")
        if not ok:
            raise ExecutionFencedError(f"cannot transition {execution_id!r} to {status!r}: {reason}")
        return ExecutionStatusSnapshot.from_handle(handle)

    def close(self) -> None:
        """Close any client resources (no-op for SQLite reporter)."""


class HttpExecutionClient(ExecutionReporter):
    """HTTP ExecutionReporter calling ``/api/v1/internal/executions/*`` with bounded retry."""

    def __init__(
        self,
        base_url: str,  # Control plane base URL (https://... or loopback http://127.0.0.1:<port>)
        token: str,  # Per-execution bearer token minted for this shim
        *,
        timeout: float = 15.0,  # Per-request HTTP timeout in seconds
        max_retries: int = 3,  # Maximum retries on 502/503/504 or transient transport errors
        backoff_base_seconds: float = 0.2,  # Base exponential backoff delay in seconds
        backoff_max_seconds: float = 3.0,  # Cap on backoff delay in seconds
        allow_insecure_http: bool = False,  # Allow non-loopback http:// only when explicitly requested
        transport: httpx.BaseTransport | None = None,  # Optional custom httpx transport for testing
    ) -> None:
        if not isinstance(token, str) or not token.strip() or any(ord(ch) <= 32 or ord(ch) == 127 for ch in token):
            raise RunSettingError("control_plane token must be a non-empty printable string")
        if max_retries < 0:
            raise RunSettingError("max_retries must be >= 0")
        self.base_url = _validate_control_base_url(base_url, allow_insecure_http=allow_insecure_http)
        self._token = token.strip()
        self.timeout = float(timeout)
        self.max_retries = int(max_retries)
        self.backoff_base_seconds = float(backoff_base_seconds)
        self.backoff_max_seconds = float(backoff_max_seconds)
        self._client = httpx.Client(
            base_url=self.base_url,
            timeout=self.timeout,
            follow_redirects=False,
            trust_env=False,
            transport=transport,
            headers={
                "Authorization": f"Bearer {self._token}",
                "Accept": "application/json",
            },
        )
        self._seq_lock = threading.Lock()
        self._next_seq = 1

    @classmethod
    def from_env(
        cls,
        *,
        environ: Mapping[str, str] | None = None,  # Optional environment mapping override
        timeout: float = 15.0,  # Per-request HTTP timeout in seconds
        max_retries: int = 3,  # Maximum retries on transient 502/503/504 errors
        transport: httpx.BaseTransport | None = None,  # Optional custom httpx transport
    ) -> HttpExecutionClient:  # Configured HttpExecutionClient reading PROVRUN_CONTROL_* env vars
        """Build an HttpExecutionClient from PROVRUN_CONTROL_URL and PROVRUN_CONTROL_TOKEN_FILE."""
        env = os.environ if environ is None else environ
        url = (env.get(CONTROL_URL_ENV) or "").strip()
        tok_file = (env.get(CONTROL_TOKEN_FILE_ENV) or "").strip()
        if not url:
            raise RunSettingError(f"{CONTROL_URL_ENV} is not set")
        if not tok_file:
            raise RunSettingError(f"{CONTROL_TOKEN_FILE_ENV} is not set")
        token = read_control_token_file(tok_file)
        return cls(url, token, timeout=timeout, max_retries=max_retries, transport=transport)

    def close(self) -> None:
        """Close the underlying httpx Client connection pool."""
        self._client.close()

    def __enter__(self) -> HttpExecutionClient:
        """Enter context manager."""
        return self

    def __exit__(self, *args: object) -> None:
        """Exit context manager and close underlying HTTP connections."""
        self.close()

    def _sleep_backoff(self, attempt: int) -> None:
        """Sleep for a jittered exponential backoff interval before retrying."""
        base = min(self.backoff_max_seconds, self.backoff_base_seconds * (2**attempt))
        delay = base * random.uniform(0.5, 1.5)
        if delay > 0:
            time.sleep(delay)

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        json_body: Mapping[str, Any] | None = None,
        allow_404: bool = False,
        on_retry_conflict: Callable[[], dict[str, Any] | None] | None = None,
    ) -> dict[str, Any] | None:
        """Send one authenticated JSON request with bounded jittered retries on 502/503/504."""
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                resp = self._client.request(method, path, json=json_body)
            except httpx.TransportError as exc:
                last_exc = exc
                if attempt < self.max_retries:
                    self._sleep_backoff(attempt)
                    continue
                raise ProvrunError(f"control-plane HTTP request failed: {type(exc).__name__}") from None

            if resp.status_code in _RETRYABLE_STATUS_CODES and attempt < self.max_retries:
                self._sleep_backoff(attempt)
                continue

            if allow_404 and resp.status_code == 404:
                return None

            detail = ""
            try:
                parsed = resp.json()
                if isinstance(parsed, Mapping):
                    raw_d = parsed.get("detail") or parsed.get("error") or ""
                    detail = str(raw_d) if raw_d else ""
                else:
                    parsed = None
            except ValueError:
                parsed = None

            if resp.status_code == 409:
                if attempt > 0 and on_retry_conflict is not None:
                    recovered = on_retry_conflict()
                    if recovered is not None:
                        return recovered
                raise ExecutionFencedError(detail or "execution is cancelled, terminal, or fenced")
            if resp.status_code >= 400:
                msg = detail or f"HTTP {resp.status_code}"
                raise ProvrunError(f"control-plane HTTP error ({resp.status_code}): {msg}")
            if not isinstance(parsed, Mapping):
                raise ProvrunError("control-plane returned non-JSON object response")
            return dict(parsed)

        raise ProvrunError(f"control-plane HTTP request failed: {type(last_exc).__name__ if last_exc else 'unknown'}")

    def _exec_path(self, execution_id: str, suffix: str = "") -> str:
        """Build a URL-quoted /api/v1/internal/executions/{execution_id}{suffix} path."""
        clean_eid = execution_id.strip()
        if (
            not clean_eid
            or clean_eid in (".", "..")
            or "/" in clean_eid
            or "\\" in clean_eid
            or any(ord(ch) <= 32 or ord(ch) == 127 for ch in clean_eid)
        ):
            raise RunSettingError(f"invalid execution_id {execution_id!r}")
        quoted = urllib.parse.quote(clean_eid, safe="")
        return f"/api/v1/internal/executions/{quoted}{suffix}"

    def get(
        self,
        execution_id: str,  # Execution ID to inspect
    ) -> ExecutionStatusSnapshot | None:  # Current snapshot or None on HTTP 404
        """Fetch execution status, cancel_requested flag, and fencing epoch."""
        doc = self._request_json("GET", self._exec_path(execution_id), allow_404=True)
        return ExecutionStatusSnapshot.from_dict(doc) if doc is not None else None

    def heartbeat(
        self,
        execution_id: str,  # Execution ID to refresh
        *,
        external_ref: str | None = None,  # Optional PID or remote job reference
    ) -> ExecutionStatusSnapshot:  # Updated snapshot
        """Send a liveness heartbeat; raises ExecutionFencedError on HTTP 409."""
        payload: dict[str, Any] = {}
        if external_ref is not None:
            payload["external_ref"] = external_ref
        doc = self._request_json("POST", self._exec_path(execution_id, "/heartbeat"), json_body=payload)
        assert doc is not None
        return ExecutionStatusSnapshot.from_dict(doc)

    def append_events(
        self,
        execution_id: str,  # Execution ID owning the event stream
        events: Sequence[Mapping[str, Any]],  # Progress events to append idempotently
    ) -> int:  # Count of accepted events reported by the control plane
        """Send one or more progress events with monotonic sequence numbers for retry deduplication."""
        if not events:
            return 0
        batch: list[dict[str, Any]] = []
        with self._seq_lock:
            next_seq = self._next_seq
            for ev in events:
                item = dict(ev)
                if item.get("stream_seq") is not None:
                    s_val = item["stream_seq"]
                    if isinstance(s_val, int) and not isinstance(s_val, bool):
                        if s_val < 0 or s_val > _MAX_STREAM_SEQ:
                            raise RunSettingError(f"stream_seq out of supported int64 range: {s_val!r}")
                        if s_val >= next_seq:
                            next_seq = s_val + 1
                elif item.get("seq") is not None and item.get("type") != "event":
                    seq_val = item["seq"]
                    if isinstance(seq_val, int) and not isinstance(seq_val, bool):
                        if seq_val < 0 or seq_val > _MAX_STREAM_SEQ:
                            raise RunSettingError(f"seq out of supported int64 range: {seq_val!r}")
                        if seq_val >= next_seq:
                            next_seq = seq_val + 1
                else:
                    if next_seq > _MAX_STREAM_SEQ:
                        raise RunSettingError("stream_seq exceeded supported int64 range")
                    item["stream_seq"] = next_seq
                    next_seq += 1
                batch.append(item)
            self._next_seq = next_seq
        doc = self._request_json("POST", self._exec_path(execution_id, "/events"), json_body={"events": batch})
        assert doc is not None
        return int(doc.get("accepted", 0))

    def attach_run_id(
        self,
        execution_id: str,  # Execution ID claiming run_id
        run_id: str,  # Validated provevi run_id minted by this shim
    ) -> ExecutionStatusSnapshot:  # Updated snapshot including run_id
        """Register a child provevi run_id on this execution."""
        doc = self._request_json("POST", self._exec_path(execution_id, "/runs"), json_body={"run_id": run_id})
        assert doc is not None
        return ExecutionStatusSnapshot.from_dict(doc)

    def transition_status(
        self,
        execution_id: str,  # Execution ID transitioning to a terminal state
        status: str,  # Terminal status ("completed", "failed", or "cancelled")
        *,
        exit_code: int | None = None,  # Optional worker process exit code
        run_ids: Sequence[str] | None = None,  # Optional child run IDs to record atomically
        result: Any = _UNSET,  # Optional structured result payload
        error_summary: str | None = None,  # Optional error summary string
        metadata: Mapping[str, Any] | None = None,  # Optional non-secret metadata to merge
        artifacts: Sequence[str] | None = None,  # Optional relative output artifact paths for done frame
    ) -> ExecutionStatusSnapshot:  # Final terminal snapshot
        """Report terminal execution status after host output checks and evidence sealing finish."""
        payload: dict[str, Any] = {"status": status}
        if exit_code is not None:
            payload["exit_code"] = exit_code
        if run_ids is not None:
            payload["run_ids"] = list(run_ids)
        if result is not _UNSET:
            payload["result_payload"] = bound_result_payload(result)
        if error_summary is not None:
            payload["error_summary"] = error_summary
        if metadata is not None:
            payload["metadata"] = dict(metadata)
        if artifacts is not None:
            payload["artifacts"] = [a for a in artifacts if _is_safe_artifact_rel_path(a)][:_MAX_ARTIFACTS_LIST]

        def _recover_committed_status() -> dict[str, Any] | None:
            """If a retried POST /status gets 409 after the first attempt already committed, return that snapshot."""
            try:
                cur = self._request_json("GET", self._exec_path(execution_id), allow_404=True)
            except Exception:
                return None
            if cur is not None and cur.get("status") == status:
                return cur
            return None

        doc = self._request_json(
            "POST",
            self._exec_path(execution_id, "/status"),
            json_body=payload,
            on_retry_conflict=_recover_committed_status,
        )
        assert doc is not None
        return ExecutionStatusSnapshot.from_dict(doc)


def build_execution_reporter(
    *,
    executions_db: str | Path | None = None,  # Local SQLite executions.db path for fallback reporting
    event_log_path: str | Path | None = None,  # Optional local NDJSON event log path for SQLite fallback
    environ: Mapping[str, str] | None = None,  # Optional environment mapping override
    transport: httpx.BaseTransport | None = None,  # Optional custom httpx transport for tests
) -> ExecutionReporter:  # HttpExecutionClient when PROVRUN_CONTROL_* is set, else SqliteExecutionReporter
    """Select HttpExecutionClient when control-plane env vars are set, else SqliteExecutionReporter."""
    env = os.environ if environ is None else environ
    url = (env.get(CONTROL_URL_ENV) or "").strip()
    tok_file = (env.get(CONTROL_TOKEN_FILE_ENV) or "").strip()
    if url and tok_file:
        return HttpExecutionClient.from_env(environ=env, transport=transport)
    if executions_db is not None:
        return SqliteExecutionReporter(
            SqliteExecutionStore(Path(executions_db)),
            event_log_path=event_log_path,
        )
    raise RunSettingError(f"either ({CONTROL_URL_ENV} and {CONTROL_TOKEN_FILE_ENV}) or executions_db is required")
