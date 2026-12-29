"""Internal control-plane HTTP routes for trusted host and VM execution shims.

Every route sits under ``/api/v1/internal/executions/{execution_id}`` and uses
``@require_worker_token`` on ``WorkerTokenAPIRoute``. Each route rejects browser
``Origin`` and ``Cookie`` headers, authenticates with a per-execution bearer
token hashed in ``SqliteExecutionStore``, and enforces streaming body byte caps
and finite JSON. Routes return ``409 Conflict`` if an execution is cancelled,
terminal, parked, or fenced by epoch. They also return ``409 Conflict`` for
active waits, blocking effects, unfinished recovery, or foreign ``run_id``
collisions.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request

from provrun.errors import RunSettingError
from provrun.http_execution_client import _is_safe_artifact_rel_path
from provrun.orchestrator import (
    _UNSET,
    TERMINAL_EXECUTION_STATUSES,
    ExecutionHandle,
    SqliteExecutionStore,
)

from .guard import current_worker_execution_id, internal_worker_router, require_worker_token
from .jobs import _append_done_if_missing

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
ALLOWED_SHIM_METADATA_KEYS: frozenset[str] = frozenset({"exit_code", "error_type", "result_truncated", "shim_version"})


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


def _snapshot_dict(handle: ExecutionHandle) -> dict[str, Any]:
    """Project an ExecutionHandle to the narrow control-plane status snapshot."""
    meta = handle.metadata if isinstance(handle.metadata, Mapping) else {}
    raw_epoch = meta.get("fencing_epoch", 0)
    epoch = raw_epoch if isinstance(raw_epoch, int) and not isinstance(raw_epoch, bool) else 0
    return {
        "execution_id": handle.execution_id,
        "status": handle.status,
        "cancel_requested": bool(meta.get("cancel_requested")),
        "fencing_epoch": epoch,
        "run_ids": list(handle.run_ids),
        "heartbeat_at": handle.heartbeat_at,
    }


def _require_execution_store(request: Request) -> SqliteExecutionStore:
    """Return the configured SqliteExecutionStore or raise HTTP 503."""
    sup = getattr(request.app.state, "job_supervisor", None)
    store = sup.execution_store if sup is not None else getattr(request.app.state, "execution_store", None)
    if store is None:
        raise HTTPException(status_code=503, detail="execution store is not configured")
    return store


def internal_executions_api_router() -> APIRouter:  # Configured internal worker APIRouter
    """Build the ``/api/v1/internal/executions`` router guarded by ``@require_worker_token``."""
    router = internal_worker_router(prefix="/api/v1/internal/executions", tags=["internal-executions"])

    @router.get("/{execution_id}")
    @require_worker_token
    async def get_internal_execution(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Return current execution status, cancel_requested flag, and fencing epoch."""
        store = _require_execution_store(request)
        handle = await asyncio.to_thread(store.get, execution_id)
        if handle is None:
            raise HTTPException(status_code=404, detail=f"execution {execution_id!r} not found")
        return _snapshot_dict(handle)

    @router.post("/{execution_id}/heartbeat")
    @require_worker_token
    async def heartbeat_internal_execution(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Update shim heartbeat_at and return 409 Conflict if cancelled, terminal, parked, or fenced."""
        doc = await _read_bounded_json_object(request, max_bytes=_MAX_CONTROL_SMALL_BODY_BYTES, allow_empty=True)
        ext_ref = doc.get("external_ref")
        if ext_ref is not None:
            if not isinstance(ext_ref, str) or len(ext_ref) > 256:
                raise HTTPException(status_code=400, detail="external_ref must be a string up to 256 characters")
        store = _require_execution_store(request)
        handle, ok, reason = await asyncio.to_thread(store.heartbeat, execution_id, external_ref=ext_ref)
        if handle is None or reason == "not_found":
            raise HTTPException(status_code=404, detail=f"execution {execution_id!r} not found")
        if not ok:
            raise HTTPException(status_code=409, detail=f"execution heartbeat rejected: {reason}")
        return _snapshot_dict(handle)

    @router.post("/{execution_id}/events")
    @require_worker_token
    async def append_internal_events(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Append one or a bounded batch of NDJSON progress events.

        Deduplicates events by (execution_id, fencing_epoch, seq).
        """
        doc = await _read_bounded_json_object(request, max_bytes=MAX_INTERNAL_EVENTS_BYTES, allow_empty=False)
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
            accepted, deduped, reason = await asyncio.to_thread(store.append_events_batch, execution_id, events)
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
        """Attach a child provevi run_id minted by this trusted shim.

        Returns 409 Conflict on terminal, parked, fenced, or foreign rows.
        """
        doc = await _read_bounded_json_object(request, max_bytes=_MAX_CONTROL_SMALL_BODY_BYTES, allow_empty=False)
        run_id = doc.get("run_id")
        if not isinstance(run_id, str) or not run_id:
            raise HTTPException(status_code=400, detail="run_id must be a non-empty string")
        store = _require_execution_store(request)
        try:
            handle, ok, reason = await asyncio.to_thread(store.attach_run_id_checked, execution_id, run_id)
        except RunSettingError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        if handle is None or reason == "not_found":
            raise HTTPException(status_code=404, detail=f"execution {execution_id!r} not found")
        if not ok:
            raise HTTPException(status_code=409, detail=f"cannot attach run_id: {reason}")
        return _snapshot_dict(handle)

    @router.post("/{execution_id}/status")
    @require_worker_token
    async def report_internal_status(
        request: Request,
        execution_id: str = Depends(current_worker_execution_id),
    ) -> dict[str, Any]:
        """Report terminal execution status after host output checks and evidence sealing finish."""
        doc = await _read_bounded_json_object(request, max_bytes=_MAX_STATUS_BODY_BYTES, allow_empty=False)
        status = doc.get("status")
        if not isinstance(status, str) or status not in TERMINAL_EXECUTION_STATUSES:
            raise HTTPException(
                status_code=400,
                detail=f"status must be a terminal state ({', '.join(sorted(TERMINAL_EXECUTION_STATUSES))})",
            )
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
        try:
            handle, ok, reason = await asyncio.to_thread(
                store.report_terminal_status,
                execution_id,
                status,
                exit_code=exit_code,
                run_ids=run_ids,
                result=result_payload if has_result else _UNSET,
                error=error_summary,
                metadata=clean_meta,
            )
        except RunSettingError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        if handle is None or reason == "not_found":
            raise HTTPException(status_code=404, detail=f"execution {execution_id!r} not found")
        if not ok:
            raise HTTPException(status_code=409, detail=f"cannot transition status: {reason}")
        if handle.event_log_path:
            done_rid = None if handle.kind == "judge_pass" else (handle.run_ids[0] if handle.run_ids else None)
            await asyncio.to_thread(
                _append_done_if_missing,
                Path(handle.event_log_path),
                status=handle.status,
                run_id=done_rid,
                exit_code=handle.exit_code,
                artifacts=clean_artifacts,
            )
        return _snapshot_dict(handle)

    return router
