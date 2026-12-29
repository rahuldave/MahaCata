"""Internal control-plane HTTP routes for trusted host and VM execution shims.

Every route sits under ``/api/v1/internal/executions/{execution_id}`` and uses
``@require_worker_token`` on ``WorkerTokenAPIRoute``. Each route rejects browser
``Origin``, ``Sec-Fetch-*``, and ``Cookie`` headers, and rejects invalid
``execution_id`` values (including ``..``). Each route authenticates with a
per-execution bearer token hashed in ``SqliteExecutionStore``, and enforces
streaming body byte caps and finite JSON.

The eight routes cover status lookup, heartbeats, events, run attachment, and
terminal or parked status reports. They also cover epoch-fenced
``/checkpoints``, ``/effects``, and ``/waits`` writes. Checkpoints and waits
support exact-replay retry recovery while the lease is active and not
mid-recovery. When ``job_supervisor`` is attached, ``POST /status`` confines
both terminal ``done`` frames and parked event frames inside
``job_supervisor.allowed_log_roots()``.

When provided, ``fencing_epoch`` must be in ``1`` to ``2**63 - 1``, and
``step_seq`` and ``journal_seq`` must be in ``0`` to ``2**63 - 1``, or routes
return ``400 Bad Request``. Routes return ``409 Conflict`` if an execution is
cancelled, terminal, parked, or fenced by epoch. They also return
``409 Conflict`` for active waits, blocking effects, unfinished recovery, or
foreign ``run_id`` collisions. When the store raises ``NotImplementedError`` on
``/checkpoints``, ``/effects``, or ``/waits``, those routes return
``501 Not Implemented``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request

from provrun.errors import ProvrunError, RunSettingError
from provrun.http_execution_client import _is_safe_artifact_rel_path
from provrun.orchestrator import (
    _UNSET,
    PARKED_EXECUTION_STATUSES,
    TERMINAL_EXECUTION_STATUSES,
    CheckpointRecord,
    EffectRecord,
    ExecutionHandle,
    SqliteExecutionStore,
    WaitRecord,
)

from .guard import current_worker_execution_id, internal_worker_router, require_worker_token
from .jobs import _append_done_if_missing, _append_parked_event_if_missing, _safe_execution_log_path

__all__ = [
    "ALLOWED_SHIM_METADATA_KEYS",
    "MAX_INTERNAL_EVENTS_BATCH",
    "MAX_INTERNAL_EVENTS_BYTES",
    "MAX_INTERNAL_METADATA_BYTES",
    "MAX_INTERNAL_RESULT_BYTES",
    "internal_executions_api_router",
]

MAX_INTERNAL_EVENTS_BATCH = 256
MAX_INTERNAL_EVENTS_BYTES = 1024 * 1024
MAX_INTERNAL_RESULT_BYTES = 2 * 1024 * 1024
MAX_INTERNAL_METADATA_BYTES = 64 * 1024
_MAX_CONTROL_SMALL_BODY_BYTES = 64 * 1024
_MAX_STATUS_BODY_BYTES = MAX_INTERNAL_RESULT_BYTES + MAX_INTERNAL_METADATA_BYTES + 16 * 1024
_TERMINAL_EVENT_TYPES: frozenset[str] = frozenset(
    {"done", "execution_completed", "execution_failed", "execution_cancelled"}
)
_MAX_ARTIFACTS_LIST = 256
_MAX_STATUS_RUN_IDS = 1024
_MAX_ERROR_SUMMARY_CHARS = 16_384
_MAX_SQLITE_INT = (1 << 63) - 1
ALLOWED_SHIM_METADATA_KEYS: frozenset[str] = frozenset(
    {"exit_code", "error_type", "result_truncated", "shim_version", "pause_reason"}
)


def _parse_optional_fencing_epoch(doc: Mapping[str, Any], *, required: bool = False) -> int | None:
    """Validate optional or required positive 64-bit signed integer `fencing_epoch` (`1` to `2**63 - 1`)."""
    if "fencing_epoch" not in doc or doc["fencing_epoch"] is None:
        if required:
            raise HTTPException(status_code=400, detail="fencing_epoch is required")
        return None
    raw = doc["fencing_epoch"]
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 1 or raw > _MAX_SQLITE_INT:
        raise HTTPException(status_code=400, detail="fencing_epoch must be a positive 64-bit integer")
    return raw


def _parse_optional_str(doc: Mapping[str, Any], key: str) -> str | None:
    """Validate that an optional field is absent, `None`, or a string."""
    val = doc.get(key)
    if val is None:
        return None
    if not isinstance(val, str):
        raise HTTPException(status_code=400, detail=f"{key} must be a string or null")
    return val


def _parse_json_str(
    doc: Mapping[str, Any],
    key: str,
    *,
    required: bool,
    default: str | None = None,
    expect_type: type | tuple[type, ...] | None = None,
) -> str | None:
    """Validate that `key` is a finite JSON string matching `expect_type`, never coercing non-strings."""
    raw = doc.get(key)
    if raw is None:
        if required:
            raise HTTPException(status_code=400, detail=f"{key} must be a JSON string")
        return default
    if not isinstance(raw, str) or not raw.strip():
        raise HTTPException(status_code=400, detail=f"{key} must be a non-empty JSON string")
    try:
        parsed = json.loads(raw, parse_constant=_reject_json_constant)
    except ValueError:
        raise HTTPException(status_code=400, detail=f"{key} must contain valid finite JSON") from None
    if expect_type is not None and not isinstance(parsed, expect_type):
        raise HTTPException(status_code=400, detail=f"{key} has invalid JSON root type")
    return raw


def _reject_json_constant(token: str) -> Any:
    """Reject non-standard JSON constants (NaN, Infinity, -Infinity)."""
    raise ValueError(f"non-finite JSON constant {token!r} is not allowed")


async def _read_bounded_json_object(
    request: Request,
    *,
    max_bytes: int,
    allow_empty: bool = False,
) -> dict[str, Any]:
    """Stream request bytes up to max_bytes (returning 413 immediately on overflow) and parse finite JSON."""
    raw_cl = request.headers.get("content-length")
    if raw_cl is not None:
        clean_cl = raw_cl.strip()
        if clean_cl.isdigit() and int(clean_cl) > max_bytes:
            raise HTTPException(status_code=413, detail="request payload exceeds maximum size")
    buf = bytearray()
    async for chunk in request.stream():
        if not chunk:
            continue
        if len(buf) + len(chunk) > max_bytes:
            raise HTTPException(status_code=413, detail="request payload exceeds maximum size")
        buf.extend(chunk)
    if not buf:
        if allow_empty:
            return {}
        raise HTTPException(status_code=400, detail="request body must be a JSON object")
    try:
        doc = json.loads(buf.decode("utf-8"), parse_constant=_reject_json_constant)
    except (UnicodeDecodeError, ValueError):
        raise HTTPException(status_code=400, detail="request payload must be valid finite JSON") from None
    if not isinstance(doc, dict):
        raise HTTPException(status_code=400, detail="request payload must be a JSON object")
    return doc


def _snapshot_dict(handle: ExecutionHandle, *, store: SqliteExecutionStore | None = None) -> dict[str, Any]:
    """Project an ExecutionHandle to the narrow control-plane status snapshot.

    Overlays authoritative lease `fencing_epoch` and `active_wait_id` when `store` supports them.
    """
    meta = handle.metadata if isinstance(handle.metadata, Mapping) else {}
    raw_epoch = meta.get("fencing_epoch", 0)
    epoch = raw_epoch if isinstance(raw_epoch, int) and not isinstance(raw_epoch, bool) else 0
    active_wait_id: str | None = None
    if store is not None:
        get_lease = getattr(store, "get_lease", None)
        if callable(get_lease):
            try:
                lease = get_lease(handle.execution_id)
            except NotImplementedError:
                lease = None
            if lease is not None:
                epoch = lease.fencing_epoch
        get_wait = getattr(store, "get_active_wait", None)
        if callable(get_wait):
            try:
                active_wait = get_wait(handle.execution_id)
            except NotImplementedError:
                active_wait = None
            if active_wait is not None:
                active_wait_id = active_wait.wait_id
    return {
        "execution_id": handle.execution_id,
        "status": handle.status,
        "cancel_requested": bool(meta.get("cancel_requested")),
        "fencing_epoch": epoch,
        "run_ids": list(handle.run_ids),
        "heartbeat_at": handle.heartbeat_at,
        "active_wait_id": active_wait_id,
    }


def _require_execution_store(request: Request) -> SqliteExecutionStore:
    """Return the configured SqliteExecutionStore or raise HTTP 503."""
    sup = getattr(request.app.state, "job_supervisor", None)
    store = sup.execution_store if sup is not None else getattr(request.app.state, "execution_store", None)
    if store is None:
        raise HTTPException(status_code=503, detail="execution store is not configured")
    return store


def _active_lease_matches(store: SqliteExecutionStore, execution_id: str, fencing_epoch: int) -> bool:
    """Return True only when `execution_id` is active and its non-recovering lease matches `fencing_epoch`."""
    handle = store.get(execution_id)
    if handle is None or handle.status in TERMINAL_EXECUTION_STATUSES or handle.status in PARKED_EXECUTION_STATUSES:
        return False
    lease = store.get_lease(execution_id)
    return lease is not None and lease.fencing_epoch == fencing_epoch and lease.recovered_from_epoch == fencing_epoch


def _find_matching_checkpoint_replay(store: SqliteExecutionStore, cp: CheckpointRecord) -> CheckpointRecord | None:
    """Return an existing identical checkpoint for exact-replay retry recovery, or `None` on conflict."""
    if not _active_lease_matches(store, cp.execution_id, cp.fencing_epoch):
        return None
    want = {k: v for k, v in cp.__dict__.items() if k != "created_at"}
    existing = next(
        (
            row
            for row in store.list_checkpoints(cp.execution_id)
            if row.attempt_id == cp.attempt_id and row.step_seq == cp.step_seq
        ),
        None,
    )
    if existing is not None and {k: v for k, v in existing.__dict__.items() if k != "created_at"} == want:
        return existing
    return None


def _find_matching_wait_replay(
    store: SqliteExecutionStore,
    wait: WaitRecord,
    *,
    page_size: int = 500,
) -> tuple[WaitRecord, int] | None:
    """Return an existing identical active wait and its `wait_opened` seq for exact-replay retry recovery."""
    if not _active_lease_matches(store, wait.execution_id, wait.fencing_epoch):
        return None
    existing = store.get_wait(wait.wait_id)
    if existing is None or existing.status != "active":
        return None
    want = {k: v for k, v in wait.__dict__.items() if k != "created_at"}
    got = {k: v for k, v in existing.__dict__.items() if k != "created_at"}
    if got != want:
        return None
    after = 0
    while True:
        batch = store.list_wait_events(after_seq=after, limit=page_size)
        if not batch:
            return None
        for ev in batch:
            if ev.wait_id == wait.wait_id and ev.event_type == "wait_opened":
                return existing, ev.seq
        after = batch[-1].seq


def internal_executions_api_router() -> APIRouter:  # Configured internal worker APIRouter
    """Build the ``/api/v1/internal/executions`` router guarded by ``@require_worker_token``."""
    router = internal_worker_router(prefix="/api/v1/internal/executions", tags=["internal-executions"])

    @router.get("/{execution_id}")
    @require_worker_token
    async def get_internal_execution(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Return current execution status, cancel_requested flag, fencing epoch, and active_wait_id."""
        store = _require_execution_store(request)
        handle = await asyncio.to_thread(store.get, execution_id)
        if handle is None:
            raise HTTPException(status_code=404, detail=f"execution {execution_id!r} not found")
        return await asyncio.to_thread(_snapshot_dict, handle, store=store)

    @router.post("/{execution_id}/heartbeat")
    @require_worker_token
    async def heartbeat_internal_execution(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Update heartbeat_at and optionally renew the lease TTL when `fencing_epoch` is provided.

        Returns HTTP 400 on invalid `external_ref` or out-of-range 64-bit signed `fencing_epoch`
        (`1` to `2**63 - 1`), and HTTP 409 if cancelled, terminal, parked, or fenced.
        """
        doc = await _read_bounded_json_object(request, max_bytes=_MAX_CONTROL_SMALL_BODY_BYTES, allow_empty=True)
        ext_ref = doc.get("external_ref")
        if ext_ref is not None:
            if not isinstance(ext_ref, str) or len(ext_ref) > 256:
                raise HTTPException(status_code=400, detail="external_ref must be a string up to 256 characters")
        fencing_epoch = _parse_optional_fencing_epoch(doc)
        store = _require_execution_store(request)
        hb_kwargs: dict[str, Any] = {"external_ref": ext_ref}
        if fencing_epoch is not None:
            hb_kwargs["fencing_epoch"] = fencing_epoch
        handle, ok, reason = await asyncio.to_thread(store.heartbeat, execution_id, **hb_kwargs)
        if handle is None or reason == "not_found":
            raise HTTPException(status_code=404, detail=f"execution {execution_id!r} not found")
        if not ok:
            raise HTTPException(status_code=409, detail=f"execution heartbeat rejected: {reason}")
        return await asyncio.to_thread(_snapshot_dict, handle, store=store)

    @router.post("/{execution_id}/events")
    @require_worker_token
    async def append_internal_events(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Append one or a bounded batch of NDJSON progress events, checking optional `fencing_epoch`.

        Deduplicates events by (execution_id, fencing_epoch, seq). Returns HTTP 400 on invalid
        fields or out-of-range 64-bit signed `fencing_epoch` (`1` to `2**63 - 1`), and HTTP 409
        if terminal, parked, or fenced.
        """
        doc = await _read_bounded_json_object(request, max_bytes=MAX_INTERNAL_EVENTS_BYTES, allow_empty=False)
        fencing_epoch = _parse_optional_fencing_epoch(doc)
        if "events" in doc:
            raw_events = doc["events"]
            if not isinstance(raw_events, list):
                raise HTTPException(status_code=400, detail="events field must be a list")
        else:
            raw_events = [doc]
        if len(raw_events) > MAX_INTERNAL_EVENTS_BATCH:
            raise HTTPException(
                status_code=400,
                detail=f"events batch exceeds maximum length ({MAX_INTERNAL_EVENTS_BATCH})",
            )
        events: list[dict[str, Any]] = []
        for item in raw_events:
            if not isinstance(item, dict):
                raise HTTPException(status_code=400, detail="each event must be a JSON object")
            ev_type = item.get("type")
            if not isinstance(ev_type, str) or not ev_type.strip():
                raise HTTPException(status_code=400, detail="each event requires a non-empty string 'type'")
            if ev_type.strip() in _TERMINAL_EVENT_TYPES:
                raise HTTPException(status_code=400, detail="terminal events are recorded by POST /status")
            events.append(item)
        store = _require_execution_store(request)
        try:
            ev_kwargs: dict[str, Any] = {}
            if fencing_epoch is not None:
                ev_kwargs["fencing_epoch"] = fencing_epoch
            accepted, deduped, reason = await asyncio.to_thread(
                store.append_events_batch,
                execution_id,
                events,
                **ev_kwargs,
            )
        except RunSettingError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        if reason == "not_found":
            raise HTTPException(status_code=404, detail=f"execution {execution_id!r} not found")
        if reason == "terminal":
            raise HTTPException(status_code=409, detail="execution is already terminal")
        if reason != "ok":
            raise HTTPException(status_code=409, detail=f"cannot append events: {reason}")
        return {"execution_id": execution_id, "accepted": accepted, "deduped": deduped}

    @router.post("/{execution_id}/runs")
    @require_worker_token
    async def attach_internal_run(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Attach a child provevi run_id minted by this trusted shim, checking optional `fencing_epoch`.

        Returns HTTP 400 on invalid `run_id` or out-of-range 64-bit signed `fencing_epoch`
        (`1` to `2**63 - 1`), and HTTP 409 Conflict on terminal, parked, fenced, or foreign rows.
        """
        doc = await _read_bounded_json_object(request, max_bytes=_MAX_CONTROL_SMALL_BODY_BYTES, allow_empty=False)
        run_id = doc.get("run_id")
        if not isinstance(run_id, str) or not run_id:
            raise HTTPException(status_code=400, detail="run_id must be a non-empty string")
        fencing_epoch = _parse_optional_fencing_epoch(doc)
        store = _require_execution_store(request)
        try:
            run_kwargs: dict[str, Any] = {}
            if fencing_epoch is not None:
                run_kwargs["fencing_epoch"] = fencing_epoch
            handle, ok, reason = await asyncio.to_thread(
                store.attach_run_id_checked,
                execution_id,
                run_id,
                **run_kwargs,
            )
        except RunSettingError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        if handle is None or reason == "not_found":
            raise HTTPException(status_code=404, detail=f"execution {execution_id!r} not found")
        if not ok:
            raise HTTPException(status_code=409, detail=f"cannot attach run_id: {reason}")
        return await asyncio.to_thread(_snapshot_dict, handle, store=store)

    @router.post("/{execution_id}/status")
    @require_worker_token
    async def report_internal_status(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Report terminal or parked status after host output checks and evidence sealing finish.

        Accepts optional positive 64-bit signed `fencing_epoch` (`1` to `2**63 - 1`), allows
        `pause_reason` in metadata, and confines both terminal `done` frames and parked event
        frames inside `job_supervisor.allowed_log_roots()` when a supervisor is attached.
        """
        doc = await _read_bounded_json_object(request, max_bytes=_MAX_STATUS_BODY_BYTES, allow_empty=False)
        status = doc.get("status")
        allowed_statuses = TERMINAL_EXECUTION_STATUSES | PARKED_EXECUTION_STATUSES
        if not isinstance(status, str) or status not in allowed_statuses:
            raise HTTPException(
                status_code=400,
                detail=f"status must be a terminal or parked state ({', '.join(sorted(allowed_statuses))})",
            )
        fencing_epoch = _parse_optional_fencing_epoch(doc)
        exit_code = doc.get("exit_code")
        if exit_code is not None and (isinstance(exit_code, bool) or not isinstance(exit_code, int)):
            raise HTTPException(status_code=400, detail="exit_code must be an integer")
        run_ids = doc.get("run_ids")
        if run_ids is not None:
            if (
                not isinstance(run_ids, list)
                or len(run_ids) > _MAX_STATUS_RUN_IDS
                or not all(isinstance(r, str) for r in run_ids)
            ):
                raise HTTPException(
                    status_code=400, detail=f"run_ids must be a list of up to {_MAX_STATUS_RUN_IDS} strings"
                )
        error_summary = doc.get("error_summary")
        if error_summary is not None:
            if not isinstance(error_summary, str) or len(error_summary) > _MAX_ERROR_SUMMARY_CHARS:
                raise HTTPException(
                    status_code=400,
                    detail=f"error_summary must be a string up to {_MAX_ERROR_SUMMARY_CHARS} characters",
                )
        raw_artifacts = doc.get("artifacts")
        clean_artifacts: list[str] | None = None
        if raw_artifacts is not None:
            if (
                not isinstance(raw_artifacts, list)
                or len(raw_artifacts) > _MAX_ARTIFACTS_LIST
                or not all(_is_safe_artifact_rel_path(a) for a in raw_artifacts)
            ):
                raise HTTPException(status_code=400, detail="artifacts must be a bounded list of relative paths")
            clean_artifacts = list(raw_artifacts)

        has_result = "result_payload" in doc
        result_payload = doc.get("result_payload")
        if has_result and result_payload is not None:
            try:
                encoded_res = json.dumps(result_payload, allow_nan=False).encode("utf-8")
            except (TypeError, ValueError):
                raise HTTPException(status_code=400, detail="result_payload must be finite JSON") from None
            if len(encoded_res) > MAX_INTERNAL_RESULT_BYTES:
                raise HTTPException(status_code=413, detail="result_payload exceeds maximum size")

        raw_meta = doc.get("metadata")
        clean_meta: dict[str, Any] | None = None
        if raw_meta is not None:
            if not isinstance(raw_meta, dict):
                raise HTTPException(status_code=400, detail="metadata must be a JSON object")
            try:
                encoded_meta = json.dumps(raw_meta, allow_nan=False).encode("utf-8")
            except (TypeError, ValueError):
                raise HTTPException(status_code=400, detail="metadata must be finite JSON") from None
            if len(encoded_meta) > MAX_INTERNAL_METADATA_BYTES:
                raise HTTPException(status_code=413, detail="metadata exceeds maximum size")
            clean_meta = {
                str(k): v
                for k, v in raw_meta.items()
                if str(k) in ALLOWED_SHIM_METADATA_KEYS and (isinstance(v, (str, int, float, bool)) or v is None)
            }

        store = _require_execution_store(request)
        report_fn = getattr(store, "report_execution_status", store.report_terminal_status)
        status_kwargs: dict[str, Any] = {
            "exit_code": exit_code,
            "run_ids": run_ids,
            "result": result_payload if has_result else _UNSET,
            "error": error_summary,
            "metadata": clean_meta,
        }
        if fencing_epoch is not None:
            status_kwargs["fencing_epoch"] = fencing_epoch
        try:
            handle, ok, reason = await asyncio.to_thread(report_fn, execution_id, status, **status_kwargs)
        except RunSettingError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        if handle is None or reason == "not_found":
            raise HTTPException(status_code=404, detail=f"execution {execution_id!r} not found")
        if not ok:
            raise HTTPException(status_code=409, detail=f"cannot transition status: {reason}")
        if handle.event_log_path:
            sup = getattr(request.app.state, "job_supervisor", None)
            if handle.status in TERMINAL_EXECUTION_STATUSES:
                done_rid = None if handle.kind == "judge_pass" else (handle.run_ids[0] if handle.run_ids else None)
                done_target: Path | None = (
                    _safe_execution_log_path(handle.event_log_path, sup.allowed_log_roots(), allow_missing=True)
                    if sup is not None
                    else Path(handle.event_log_path)
                )
                if done_target is not None:
                    await asyncio.to_thread(
                        _append_done_if_missing,
                        done_target,
                        status=handle.status,
                        run_id=done_rid,
                        exit_code=handle.exit_code,
                        artifacts=clean_artifacts,
                    )
            else:
                meta_h = handle.metadata if isinstance(handle.metadata, Mapping) else {}
                park_wait = meta_h.get("active_wait_id") if handle.status == "waiting_human" else None
                raw_meta_ep = meta_h.get("fencing_epoch")
                park_epoch: int | None = (
                    raw_meta_ep
                    if isinstance(raw_meta_ep, int) and not isinstance(raw_meta_ep, bool) and raw_meta_ep >= 1
                    else fencing_epoch
                )
                park_key = (
                    f"park-{execution_id}-epoch-{park_epoch}-wait-{park_wait or 'pause'}"
                    if park_epoch is not None
                    else f"park-{execution_id}-wait-{park_wait or 'pause'}"
                )
                park_target: Path | None = (
                    _safe_execution_log_path(handle.event_log_path, sup.allowed_log_roots(), allow_missing=True)
                    if sup is not None
                    else Path(handle.event_log_path)
                )
                if park_target is not None:
                    await asyncio.to_thread(
                        _append_parked_event_if_missing,
                        park_target,
                        status=handle.status,
                        execution_id=execution_id,
                        wait_id=str(park_wait) if isinstance(park_wait, str) and park_wait else None,
                        park_key=park_key,
                    )
        return await asyncio.to_thread(_snapshot_dict, handle, store=store)

    @router.post("/{execution_id}/checkpoints")
    @require_worker_token
    async def record_internal_checkpoint(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Commit a thin checkpoint pointer with a required `fencing_epoch` into `provrun_checkpoints`.

        Requires `fencing_epoch` in `1` to `2**63 - 1`, and `step_seq` and `journal_seq` in `0`
        to `2**63 - 1`. Returns HTTP 400 on invalid or out-of-range fields, HTTP 501 when the
        store raises `NotImplementedError`, and HTTP 409 on conflict or fencing. On exact replay
        while the lease is active and not mid-recovery, returns the existing row.
        """
        doc = await _read_bounded_json_object(request, max_bytes=_MAX_CONTROL_SMALL_BODY_BYTES, allow_empty=False)
        fencing_epoch = _parse_optional_fencing_epoch(doc, required=True)
        assert fencing_epoch is not None
        attempt_id = doc.get("attempt_id")
        run_id = doc.get("run_id")
        backend_kind = doc.get("backend_kind")
        step_seq = doc.get("step_seq")
        journal_seq = doc.get("journal_seq", 0)
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise HTTPException(status_code=400, detail="attempt_id must be a non-empty string")
        if not isinstance(run_id, str) or not run_id.strip():
            raise HTTPException(status_code=400, detail="run_id must be a non-empty string")
        if not isinstance(backend_kind, str) or not backend_kind.strip():
            raise HTTPException(status_code=400, detail="backend_kind must be a non-empty string")
        if isinstance(step_seq, bool) or not isinstance(step_seq, int) or step_seq < 0 or step_seq > _MAX_SQLITE_INT:
            raise HTTPException(status_code=400, detail="step_seq must be a non-negative 64-bit integer")
        if (
            isinstance(journal_seq, bool)
            or not isinstance(journal_seq, int)
            or journal_seq < 0
            or journal_seq > _MAX_SQLITE_INT
        ):
            raise HTTPException(status_code=400, detail="journal_seq must be a non-negative 64-bit integer")
        store = _require_execution_store(request)
        try:
            cp = CheckpointRecord(
                execution_id=execution_id,
                attempt_id=attempt_id.strip(),
                step_seq=step_seq,
                fencing_epoch=fencing_epoch,
                run_id=run_id.strip(),
                backend_kind=backend_kind.strip(),
                messages_sha256=_parse_optional_str(doc, "messages_sha256"),
                messages_uri=_parse_optional_str(doc, "messages_uri"),
                context_view_sha256=_parse_optional_str(doc, "context_view_sha256"),
                external_session_id=_parse_optional_str(doc, "external_session_id"),
                scratch_snapshot_uri=_parse_optional_str(doc, "scratch_snapshot_uri"),
                workspace_snapshot_uri=_parse_optional_str(doc, "workspace_snapshot_uri"),
                journal_seq=journal_seq,
            )
            saved = await asyncio.to_thread(store.record_checkpoint, cp)
        except NotImplementedError as exc:
            raise HTTPException(status_code=501, detail=str(exc) or "checkpoints not supported by store") from None
        except RunSettingError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        except ProvrunError as exc:
            replay = await asyncio.to_thread(_find_matching_checkpoint_replay, store, cp)
            if replay is not None:
                return replay.to_dict()
            raise HTTPException(status_code=409, detail=str(exc)) from None
        return saved.to_dict()

    @router.post("/{execution_id}/effects")
    @require_worker_token
    async def upsert_internal_effect(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Insert or update an effect barrier with a required `fencing_epoch` in `provrun_effects`.

        Requires `fencing_epoch` in `1` to `2**63 - 1`. Returns HTTP 400 on invalid or
        out-of-range fields, HTTP 501 when the store raises `NotImplementedError`, and
        HTTP 409 on conflict or fencing.
        """
        doc = await _read_bounded_json_object(request, max_bytes=_MAX_CONTROL_SMALL_BODY_BYTES, allow_empty=False)
        fencing_epoch = _parse_optional_fencing_epoch(doc, required=True)
        assert fencing_epoch is not None
        for req_key in ("effect_key", "attempt_id", "server_uri", "tool_name", "semantics", "status", "request_sha256"):
            val = doc.get(req_key)
            if not isinstance(val, str) or not val.strip():
                raise HTTPException(status_code=400, detail=f"{req_key} must be a non-empty string")
        raw_grant_consumed = doc.get("grant_consumed", False)
        if not isinstance(raw_grant_consumed, bool):
            raise HTTPException(status_code=400, detail="grant_consumed must be a boolean")
        store = _require_execution_store(request)
        try:
            eff = EffectRecord(
                effect_key=str(doc["effect_key"]).strip(),
                execution_id=execution_id,
                attempt_id=str(doc["attempt_id"]).strip(),
                fencing_epoch=fencing_epoch,
                server_uri=str(doc["server_uri"]).strip(),
                tool_name=str(doc["tool_name"]).strip(),
                semantics=str(doc["semantics"]).strip(),
                status=str(doc["status"]).strip(),
                request_sha256=str(doc["request_sha256"]).strip(),
                response_sha256=_parse_optional_str(doc, "response_sha256"),
                response_uri=_parse_optional_str(doc, "response_uri"),
                grant_id=_parse_optional_str(doc, "grant_id"),
                grant_consumed=raw_grant_consumed,
            )
            saved = await asyncio.to_thread(store.upsert_effect, eff)
        except NotImplementedError as exc:
            raise HTTPException(status_code=501, detail=str(exc) or "effects not supported by store") from None
        except RunSettingError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        except ProvrunError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from None
        return saved.to_dict()

    @router.post("/{execution_id}/waits")
    @require_worker_token
    async def open_internal_wait(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Open a durable wait with a required `fencing_epoch` in `provrun_waits` and append `wait_opened`.

        Requires `fencing_epoch` in `1` to `2**63 - 1` and `step_seq` in `0` to `2**63 - 1`.
        Returns HTTP 400 on invalid or out-of-range fields, HTTP 501 when the store raises
        `NotImplementedError`, and HTTP 409 on conflict or fencing. On exact replay while the
        lease is active and not mid-recovery, returns the existing wait and `event_seq`.
        """
        doc = await _read_bounded_json_object(request, max_bytes=MAX_INTERNAL_METADATA_BYTES, allow_empty=False)
        fencing_epoch = _parse_optional_fencing_epoch(doc, required=True)
        assert fencing_epoch is not None
        for req_key in (
            "wait_id",
            "attempt_id",
            "run_id",
            "kind",
            "prompt_text",
            "requested_by_principal_id",
            "requested_by_actor",
        ):
            val = doc.get(req_key)
            if not isinstance(val, str) or not val.strip():
                raise HTTPException(status_code=400, detail=f"{req_key} must be a non-empty string")
        step_seq = doc.get("step_seq", 0)
        if isinstance(step_seq, bool) or not isinstance(step_seq, int) or step_seq < 0 or step_seq > _MAX_SQLITE_INT:
            raise HTTPException(status_code=400, detail="step_seq must be a non-negative 64-bit integer")
        raw_forbid_self = doc.get("forbid_self_approval", False)
        if not isinstance(raw_forbid_self, bool):
            raise HTTPException(status_code=400, detail="forbid_self_approval must be a boolean")
        raw_quorum = _parse_optional_str(doc, "quorum_policy")
        quorum_policy = "first" if raw_quorum is None else raw_quorum
        context_json = _parse_json_str(doc, "context_json", required=False, default="{}", expect_type=dict)
        response_schema_json = _parse_json_str(doc, "response_schema_json", required=True, expect_type=dict)
        ui_doc_ast_json = _parse_json_str(doc, "ui_doc_ast_json", required=False, default=None, expect_type=dict)
        ui_hints_json = _parse_json_str(doc, "ui_hints_json", required=False, default="{}", expect_type=dict)
        required_roles_json = _parse_json_str(
            doc, "required_roles_json", required=False, default="[]", expect_type=list
        )
        assert context_json is not None and response_schema_json is not None
        assert ui_hints_json is not None and required_roles_json is not None
        if not all(isinstance(r, str) for r in json.loads(required_roles_json)):
            raise HTTPException(status_code=400, detail="required_roles_json must be a JSON array of strings")
        store = _require_execution_store(request)
        try:
            wait = WaitRecord(
                wait_id=str(doc["wait_id"]).strip(),
                execution_id=execution_id,
                attempt_id=str(doc["attempt_id"]).strip(),
                fencing_epoch=fencing_epoch,
                run_id=str(doc["run_id"]).strip(),
                step_seq=step_seq,
                wait_key=_parse_optional_str(doc, "wait_key"),
                kind=str(doc["kind"]).strip(),
                prompt_text=str(doc["prompt_text"]),
                context_json=context_json,
                response_schema_json=response_schema_json,
                ui_doc_text=_parse_optional_str(doc, "ui_doc_text"),
                ui_doc_ast_json=ui_doc_ast_json,
                ui_hints_json=ui_hints_json,
                policy_rule=_parse_optional_str(doc, "policy_rule"),
                required_roles_json=required_roles_json,
                quorum_policy=quorum_policy,
                forbid_self_approval=raw_forbid_self,
                requested_by_principal_id=str(doc["requested_by_principal_id"]).strip(),
                requested_by_actor=str(doc["requested_by_actor"]).strip(),
                status="active",
                deadline_at=_parse_optional_str(doc, "deadline_at"),
            )
            saved, seq = await asyncio.to_thread(store.open_wait, wait)
        except NotImplementedError as exc:
            raise HTTPException(status_code=501, detail=str(exc) or "waits not supported by store") from None
        except RunSettingError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        except ProvrunError as exc:
            replay_wait = await asyncio.to_thread(_find_matching_wait_replay, store, wait)
            if replay_wait is not None:
                saved_w, seq_w = replay_wait
                return {"wait": saved_w.to_dict(), "event_seq": seq_w}
            raise HTTPException(status_code=409, detail=str(exc)) from None
        return {"wait": saved.to_dict(), "event_seq": seq}

    return router
