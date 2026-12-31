"""Guarded Stage 2C API routes for HITL waits, numbered wait SSE, steering, and execution resume."""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import re
import stat
import threading
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator, Mapping
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from provevi import QueryableEvidenceStore, sha256_bytes
from provrun import (
    PARKED_EXECUTION_STATUSES,
    TERMINAL_EXECUTION_STATUSES,
    WAIT_KINDS,
    WAIT_STATUSES,
    ExecutionFencedError,
    ExecutionHandle,
    ProvrunError,
    RunSettingError,
    SteerMessage,
    WaitRecord,
)
from provrun.access import Grant
from provrun.hitl import validate_wait_response, validate_wait_schema
from provrun.ui_doc import compile_ui_doc

from .broker import PermissionBroker
from .errors import AccessForbiddenError
from .guard import api_router, current_grant, current_principal, from_path, require
from .identity import Principal
from .jobs import JobSupervisor, _redact_value, _safe_execution_log_path, execution_to_public_dict
from .jobs_api import (
    _check_handle_access,
    _parse_last_event_id,
    _require_supervisor,
    _validate_execution_id,
)
from .noun_api import _validate_session_id

__all__ = [
    "MAX_STEER_BODY_BYTES",
    "STEER_RATE_LIMIT_MAX",
    "STEER_RATE_LIMIT_WINDOW_S",
    "waits_api_router",
]

#: Maximum UTF-8 byte length accepted for a steering message body_text (16 KiB).
MAX_STEER_BODY_BYTES: int = 16 * 1024
#: Default per-execution steering rate limit count within STEER_RATE_LIMIT_WINDOW_S.
STEER_RATE_LIMIT_MAX: int = 20
#: Default sliding window length in seconds for per-execution steering rate limiting.
STEER_RATE_LIMIT_WINDOW_S: float = 60.0

_WAIT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_STEER_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_SSE_KEEPALIVE_INTERVAL_S = 15.0
_SAFE_WAIT_EVENT_KEYS: frozenset[str] = frozenset(
    {
        "wait_id",
        "execution_id",
        "kind",
        "status",
        "decision",
        "required_roles",
        "wait_key",
        "deadline_at",
        "created_at",
        "resolved_at",
    }
)


class ResolveWaitPayload(BaseModel):
    """Request body for POST /api/v1/waits/{wait_id}/resolve."""

    model_config = ConfigDict(extra="forbid")

    decision: str | None = None
    response: Any = None
    resume: bool = True


class SteerExecutionPayload(BaseModel):
    """Request body for POST /api/v1/executions/{execution_id}/steer."""

    model_config = ConfigDict(extra="forbid")

    body_text: str = Field(..., min_length=1)
    client_steer_id: str | None = None


def _validate_wait_id(wait_id: str) -> str:
    """Validate wait_id path parameters against control chars and path traversal."""
    if not isinstance(wait_id, str) or not _WAIT_ID_RE.fullmatch(wait_id) or ".." in wait_id:
        raise HTTPException(status_code=400, detail=f"invalid wait_id: {wait_id!r}")
    return wait_id


def _validate_steer_id(steer_id: str, *, label: str) -> str:
    """Validate an optional client-supplied steer idempotency identifier."""
    clean = steer_id.strip()
    if not _STEER_ID_RE.fullmatch(clean) or ".." in clean:
        raise HTTPException(status_code=400, detail=f"invalid {label}: {steer_id!r}")
    return clean


def _parse_json_str(raw: str | None) -> Any:
    """Parse a JSON string from ExecutionStore or return None when absent or malformed."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        return json.loads(raw)
    except ValueError:  # pragma: no cover - defensive guard for custom stores
        return None


def _parse_required_roles(wait: WaitRecord) -> list[str]:
    """Return the parsed list of required role names declared on a WaitRecord."""
    parsed = _parse_json_str(wait.required_roles_json)
    if not isinstance(parsed, list):  # pragma: no cover - WaitRecord validates list
        return []
    return [str(r).strip() for r in parsed if isinstance(r, str) and r.strip()]


def _handle_session_id(handle: ExecutionHandle) -> str | None:
    """Return the session_id linked to an ExecutionHandle from top-level field or metadata."""
    sid = getattr(handle, "session_id", None)
    if isinstance(sid, str) and sid.strip():  # pragma: no cover - optional custom ExecutionHandle attr
        return sid.strip()
    meta = handle.metadata if isinstance(handle.metadata, Mapping) else {}
    for src in (meta, meta.get("params") if isinstance(meta.get("params"), Mapping) else {}):
        raw = src.get("session_id")
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    return None


def _handle_meta_str(handle: ExecutionHandle, key: str) -> str | None:
    """Extract an optional non-empty string field from ExecutionHandle metadata or params."""
    meta = handle.metadata if isinstance(handle.metadata, Mapping) else {}
    for src in (meta, meta.get("params") if isinstance(meta.get("params"), Mapping) else {}):
        raw = src.get(key)
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    return None


def _serialize_wait(
    wait: WaitRecord,
    handle: ExecutionHandle,
    *,
    can_bodies: bool,
    redact_roots: tuple[str, ...],
    include_ui_doc_ast: bool = False,
) -> dict[str, Any]:
    """Serialize one WaitRecord, gating body fields strictly behind evidence.bodies."""
    req_roles = _parse_required_roles(wait)
    schema_sha256 = sha256_bytes(wait.response_schema_json.encode("utf-8")) if wait.response_schema_json else None
    resp_sha256 = sha256_bytes(wait.response_json.encode("utf-8")) if wait.response_json else None
    out: dict[str, Any] = {
        "wait_id": wait.wait_id,
        "execution_id": wait.execution_id,
        "attempt_id": wait.attempt_id,
        "fencing_epoch": wait.fencing_epoch,
        "run_id": wait.run_id,
        "step_seq": wait.step_seq,
        "wait_key": wait.wait_key,
        "kind": wait.kind,
        "status": wait.status,
        "decision": wait.decision,
        "grant_id": wait.grant_id,
        "required_roles": req_roles,
        "quorum_policy": wait.quorum_policy,
        "forbid_self_approval": bool(wait.forbid_self_approval),
        "deadline_at": wait.deadline_at,
        "created_at": wait.created_at,
        "resolved_at": wait.resolved_at,
        "session_id": _handle_session_id(handle),
        "app_uri": _handle_meta_str(handle, "app_uri"),
        "project_uri": _handle_meta_str(handle, "project_uri"),
        "surface": _handle_meta_str(handle, "surface"),
        "response_schema_sha256": schema_sha256,
        "response_sha256": resp_sha256,
        "bodies_redacted": not can_bodies,
    }
    if not can_bodies:
        return out

    schema_obj = _parse_json_str(wait.response_schema_json)
    ctx_obj = _parse_json_str(wait.context_json)
    resp_obj = _parse_json_str(wait.response_json)
    out["prompt_text"] = _redact_value(wait.prompt_text, redact_roots)
    out["response_schema"] = _redact_value(schema_obj, redact_roots)
    out["context"] = _redact_value(ctx_obj, redact_roots)
    out["ui_doc"] = _redact_value(wait.ui_doc_text, redact_roots) if wait.ui_doc_text is not None else None
    out["response"] = _redact_value(resp_obj, redact_roots)
    out["requested_by_principal_id"] = wait.requested_by_principal_id
    out["requested_by_actor"] = wait.requested_by_actor
    out["resolved_by_principal_id"] = wait.resolved_by_principal_id
    out["resolved_by_actor"] = wait.resolved_by_actor
    if include_ui_doc_ast:
        ui_doc_ast: dict[str, Any] | None = None
        stored_ast = _parse_json_str(wait.ui_doc_ast_json)
        if isinstance(stored_ast, Mapping):  # pragma: no cover - optional precompiled AST column
            ui_doc_ast = _redact_value(dict(stored_ast), redact_roots)
        elif wait.ui_doc_text is not None or isinstance(schema_obj, Mapping):
            try:
                ast_obj = compile_ui_doc(
                    wait.ui_doc_text,
                    schema=schema_obj if isinstance(schema_obj, Mapping) else None,
                )
                ui_doc_ast = _redact_value(ast_obj, redact_roots)
            except RunSettingError:  # pragma: no cover - invalid ui_doc rejected on open_wait
                ui_doc_ast = None
        out["ui_doc_ast"] = ui_doc_ast
    return out


def _serialize_steer(
    msg: SteerMessage,
    *,
    can_bodies: bool,
    redact_roots: tuple[str, ...],
) -> dict[str, Any]:
    """Serialize one SteerMessage, gating body_text and author identity behind evidence.bodies."""
    out: dict[str, Any] = {
        "steer_id": msg.steer_id,
        "execution_id": msg.execution_id,
        "seq": msg.seq,
        "created_at": msg.created_at,
        "consumed_at": msg.consumed_at,
        "consumed_attempt_id": msg.consumed_attempt_id,
        "bodies_redacted": not can_bodies,
    }
    if can_bodies:
        out["body_text"] = _redact_value(msg.body_text, redact_roots)
        out["author_principal_id"] = msg.author_principal_id
        out["author_actor"] = msg.author_actor
    return out


def _safe_wait_sse_payload(raw_payload: Any, *, wait_id: str, execution_id: str) -> dict[str, Any]:
    """Return a strictly allowlisted non-body wait event payload for /api/v1/waits/events."""
    parsed = raw_payload if isinstance(raw_payload, Mapping) else _parse_json_str(raw_payload)
    out: dict[str, Any] = {"wait_id": wait_id, "execution_id": execution_id}
    if isinstance(parsed, Mapping):
        for key in _SAFE_WAIT_EVENT_KEYS:
            if key in parsed:
                out[key] = parsed[key]
    return out


def _wait_conflict_detail(
    wait: WaitRecord,
    *,
    can_bodies: bool,
    message: str,
) -> dict[str, Any]:
    """Build a structured 409 Conflict detail payload showing current wait resolution state."""
    detail: dict[str, Any] = {
        "message": message,
        "wait_id": wait.wait_id,
        "status": wait.status,
        "decision": wait.decision,
        "resolved_at": wait.resolved_at,
    }
    if can_bodies and wait.resolved_by_actor:
        detail["resolved_by_actor"] = wait.resolved_by_actor
    return detail


def _check_steer_rate_limit(request: Request, execution_id: str) -> None:
    """Enforce a per-execution sliding-window rate limit on POST /executions/{id}/steer."""
    max_calls = int(getattr(request.app.state, "steer_rate_limit_max", STEER_RATE_LIMIT_MAX))
    window_s = float(getattr(request.app.state, "steer_rate_limit_window_s", STEER_RATE_LIMIT_WINDOW_S))
    lock: threading.Lock | None = getattr(request.app.state, "steer_rate_lock", None)
    buckets: dict[str, deque[float]] | None = getattr(request.app.state, "steer_rate_buckets", None)
    if lock is None or buckets is None:
        lock = threading.Lock()
        buckets = {}
        request.app.state.steer_rate_lock = lock
        request.app.state.steer_rate_buckets = buckets
    now = time.monotonic()
    with lock:
        q = buckets.setdefault(execution_id, deque())
        cutoff = now - window_s
        while q and q[0] <= cutoff:
            q.popleft()
        if len(q) >= max_calls:
            retry_after = max(1, int(window_s - (now - q[0])) + 1)
            raise HTTPException(
                status_code=429,
                detail=f"steering rate limit exceeded for {execution_id} ({max_calls} per {int(window_s)}s)",
                headers={"Retry-After": str(retry_after)},
            )
        q.append(now)


def _canonical_json_bytes(value: Any) -> str:
    """Serialize a validated finite JSON value into canonical compact JSON text."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _append_wait_resolved_stream_event(
    sup: JobSupervisor,
    handle: ExecutionHandle,
    wait: WaitRecord,
) -> None:
    """Append a non-body wait_resolved marker to a confined regular event_log_path without following symlinks."""
    safe_path = _safe_execution_log_path(handle.event_log_path, sup.allowed_log_roots(), allow_missing=True)
    if safe_path is None:
        return
    payload: dict[str, Any] = {
        "type": "wait_resolved",
        "execution_id": wait.execution_id,
        "wait_id": wait.wait_id,
        "wait_key": wait.wait_key,
        "kind": wait.kind,
        "status": wait.status,
        "decision": wait.decision,
        "ts": wait.resolved_at,
    }
    if wait.grant_id:
        payload["grant_id"] = wait.grant_id
    try:
        safe_path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_CREAT | os.O_WRONLY | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(str(safe_path), flags, 0o600)
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:  # pragma: no cover - non-regular/hardlink guard
                os.close(fd)
                return
        except OSError:  # pragma: no cover - defensive fstat cleanup
            os.close(fd)
            return
        with os.fdopen(fd, "a", encoding="utf-8") as fh:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            try:
                fh.write(_canonical_json_bytes(payload) + "\n")
                fh.flush()
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    except OSError:  # pragma: no cover - best-effort live log append
        return


def waits_api_router() -> APIRouter:  # Guarded /api/v1 router for HITL waits, numbered wait SSE, steering, and resume
    """Return the guarded /api/v1 router for HITL waits, numbered wait SSE, steering, and resume."""
    router = api_router(tags=["waits"])

    @router.get("/waits")
    @require("run.read", resource="*")
    async def list_waits_endpoint(
        request: Request,
        status: str | None = Query(default=None),
        execution_id: str | None = Query(default=None),
        session_id: str | None = Query(default=None),
        kind: str | None = Query(default=None),
        required_role: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List authorized waits filtered by status, execution_id, session_id, kind, and required_role."""
        if status is not None and status not in WAIT_STATUSES:
            raise HTTPException(
                status_code=400, detail=f"status must be one of {', '.join(sorted(WAIT_STATUSES))}, got {status!r}"
            )
        if kind is not None and kind not in WAIT_KINDS:
            raise HTTPException(
                status_code=400, detail=f"kind must be one of {', '.join(sorted(WAIT_KINDS))}, got {kind!r}"
            )
        safe_exec_id = _validate_execution_id(execution_id) if execution_id is not None else None
        safe_session = _validate_session_id(session_id) if session_id is not None else None
        clean_role = required_role.strip() if isinstance(required_role, str) and required_role.strip() else None
        if required_role is not None and clean_role is None:
            raise HTTPException(status_code=400, detail="required_role must be non-empty when provided")

        sup = _require_supervisor(request)
        await asyncio.to_thread(sup.expire_overdue_waits, execution_id=safe_exec_id)
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        roots = sup.redact_roots()

        # Fetch a generous window so post-filtering by RBAC, session_id, or required_role does not starve results.
        fetch_limit = min(5000, max(limit * 5, 500))
        raw_waits = await asyncio.to_thread(
            sup.execution_store.list_waits,
            status=status,
            execution_id=safe_exec_id,
            kind=kind,
            limit=fetch_limit,
        )
        handle_cache: dict[str, ExecutionHandle | None] = {}
        access_cache: dict[tuple[str, str], bool] = {}
        items: list[dict[str, Any]] = []
        for wait in raw_waits:
            if wait.execution_id not in handle_cache:
                handle_cache[wait.execution_id] = sup.get_execution(wait.execution_id)
            handle = handle_cache[wait.execution_id]
            if handle is None:  # pragma: no cover - FK guarantees owning execution exists
                continue
            read_key = (wait.execution_id, "run.read")
            if read_key not in access_cache:
                access_cache[read_key] = (
                    _check_handle_access(broker, principal, ev_store, handle, action="run.read") is None
                )
            if not access_cache[read_key]:
                continue
            if safe_session is not None and _handle_session_id(handle) != safe_session:
                continue
            if clean_role is not None and clean_role not in _parse_required_roles(wait):
                continue
            bodies_key = (wait.execution_id, "evidence.bodies")
            if bodies_key not in access_cache:
                access_cache[bodies_key] = (
                    _check_handle_access(broker, principal, ev_store, handle, action="evidence.bodies") is None
                )
            items.append(
                _serialize_wait(
                    wait,
                    handle,
                    can_bodies=access_cache[bodies_key],
                    redact_roots=roots,
                    include_ui_doc_ast=False,
                )
            )
            if len(items) >= limit:
                break
        return {"waits": items, "grant_id": grant.id}

    # IMPORTANT: /waits/events MUST be registered BEFORE /waits/{wait_id} so FastAPI never matches "events" as wait_id.
    @router.get("/waits/events")
    @require("run.read", resource="*")
    async def stream_wait_events(
        request: Request,
        after: int = Query(default=0, ge=0),
        execution_id: str | None = Query(default=None),
        once: bool = Query(default=False),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
        principal: Principal = Depends(current_principal),
    ) -> StreamingResponse:
        """Stream numbered wait lifecycle events (id: <seq>) with Last-Event-ID replay and RBAC filtering."""
        safe_exec_id = _validate_execution_id(execution_id) if execution_id is not None else None
        start_after = _parse_last_event_id(last_event_id, after)
        sup = _require_supervisor(request)
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)

        async def _iter_events() -> AsyncIterator[str]:
            """Poll provrun_wait_events, expiring overdue waits and emitting authorized non-body SSE frames."""
            cursor = start_after
            last_emit = time.monotonic()
            keepalive_s = float(getattr(request.app.state, "wait_sse_keepalive_s", _SSE_KEEPALIVE_INTERVAL_S))
            poll_s = float(getattr(request.app.state, "wait_sse_poll_s", 0.1))

            while True:
                if await request.is_disconnected():  # pragma: no cover - client disconnect guard
                    return
                await asyncio.to_thread(sup.expire_overdue_waits, execution_id=safe_exec_id)
                emitted_any = False
                while True:
                    batch = await asyncio.to_thread(sup.execution_store.list_wait_events, after_seq=cursor, limit=200)
                    if not batch:
                        break
                    for ev in batch:
                        cursor = ev.seq
                        if safe_exec_id is not None and ev.execution_id != safe_exec_id:
                            continue
                        handle = sup.get_execution(ev.execution_id)
                        if handle is None:  # pragma: no cover - FK guarantees owning execution exists
                            continue
                        if _check_handle_access(broker, principal, ev_store, handle, action="run.read") is not None:
                            continue
                        safe_payload = _safe_wait_sse_payload(
                            ev.payload, wait_id=ev.wait_id, execution_id=ev.execution_id
                        )
                        frame_data = {
                            "seq": ev.seq,
                            "event_type": ev.event_type,
                            "wait_id": ev.wait_id,
                            "execution_id": ev.execution_id,
                            "created_at": ev.created_at,
                            "payload": safe_payload,
                        }
                        last_emit = time.monotonic()
                        emitted_any = True
                        yield f"id: {ev.seq}\nevent: {ev.event_type}\ndata: {json.dumps(frame_data)}\n\n"
                    if len(batch) < 200:
                        break
                if once:
                    return
                if not emitted_any:  # pragma: no cover - live polling/keepalive loop
                    now = time.monotonic()
                    if now - last_emit >= keepalive_s:
                        last_emit = now
                        yield ": keepalive\n\n"
                    await asyncio.sleep(poll_s)

        return StreamingResponse(
            _iter_events(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @router.get("/waits/{wait_id}")
    @require("run.read", resource=from_path("wait_id"))
    async def get_wait_detail(
        wait_id: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one wait, gating body fields on evidence.bodies while returning redacted execution metadata."""
        safe_wid = _validate_wait_id(wait_id)
        sup = _require_supervisor(request)
        wait = await asyncio.to_thread(sup.execution_store.get_wait, safe_wid)
        if wait is None:
            raise HTTPException(status_code=404, detail=f"no wait {safe_wid}")
        handle = sup.get_execution(wait.execution_id)
        if handle is None:  # pragma: no cover - FK guarantees owning execution exists
            raise HTTPException(status_code=404, detail=f"no wait {safe_wid}")
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        denied = _check_handle_access(broker, principal, ev_store, handle, action="run.read")
        if denied is not None:
            raise AccessForbiddenError(denied)

        await asyncio.to_thread(sup.expire_overdue_waits, execution_id=wait.execution_id)
        wait = await asyncio.to_thread(sup.execution_store.get_wait, safe_wid) or wait
        can_bodies = _check_handle_access(broker, principal, ev_store, handle, action="evidence.bodies") is None
        roots = sup.redact_roots()
        return {
            "wait": _serialize_wait(
                wait,
                handle,
                can_bodies=can_bodies,
                redact_roots=roots,
                include_ui_doc_ast=True,
            ),
            "execution": execution_to_public_dict(handle, redact_roots=roots),
            "grant_id": grant.id,
        }

    @router.post("/waits/{wait_id}/resolve")
    @require("run.approve", resource=from_path("wait_id"))
    async def resolve_wait_endpoint(
        wait_id: str,
        payload: ResolveWaitPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Atomically resolve an active wait after RBAC, role, self-approval, and schema checks, then resume."""
        safe_wid = _validate_wait_id(wait_id)
        sup = _require_supervisor(request)
        wait = await asyncio.to_thread(sup.execution_store.get_wait, safe_wid)
        if wait is None:
            raise HTTPException(status_code=404, detail=f"no wait {safe_wid}")
        handle = sup.get_execution(wait.execution_id)
        if handle is None:  # pragma: no cover - FK guarantees owning execution exists
            raise HTTPException(status_code=404, detail=f"no wait {safe_wid}")
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        denied = _check_handle_access(broker, principal, ev_store, handle, action="run.approve")
        if denied is not None:
            raise AccessForbiddenError(denied)

        # Expire overdue waits before checking status so timed-out waits report timed_out cleanly.
        await asyncio.to_thread(sup.expire_overdue_waits, execution_id=wait.execution_id)
        wait = await asyncio.to_thread(sup.execution_store.get_wait, safe_wid) or wait
        can_bodies = _check_handle_access(broker, principal, ev_store, handle, action="evidence.bodies") is None
        if wait.status != "active":
            raise HTTPException(
                status_code=409,
                detail=_wait_conflict_detail(
                    wait,
                    can_bodies=can_bodies,
                    message=f"wait {safe_wid!r} is no longer active (status={wait.status!r})",
                ),
            )

        required_roles = _parse_required_roles(wait)
        if required_roles and not (set(principal.roles) & set(required_roles)):
            raise HTTPException(
                status_code=403,
                detail=(
                    f"wait {safe_wid!r} requires one of roles {required_roles}; principal has {list(principal.roles)}"
                ),
            )

        raw_decision = (
            payload.decision.strip().lower() if isinstance(payload.decision, str) and payload.decision.strip() else None
        )
        if raw_decision is not None and raw_decision not in ("approved", "rejected", "answered", "cancelled"):
            raise HTTPException(
                status_code=400,
                detail=f"decision must be one of approved, rejected, answered, cancelled; got {payload.decision!r}",
            )

        if wait.forbid_self_approval and raw_decision != "cancelled":
            req_pid = (wait.requested_by_principal_id or "").strip()
            req_actor = (wait.requested_by_actor or "").strip()
            if not req_pid or not req_actor:
                raise HTTPException(
                    status_code=403,
                    detail=f"wait {safe_wid!r} enforces forbid_self_approval but requester identity is missing",
                )
            if (
                principal.id.strip().casefold() == req_pid.casefold()
                or principal.actor.strip().casefold() == req_actor.casefold()
            ):
                raise HTTPException(
                    status_code=403,
                    detail=f"self-approval is forbidden on wait {safe_wid!r}",
                )

        if raw_decision == "cancelled":
            target_status = "cancelled"
            target_decision = "cancelled"
            if payload.response is None:
                validated_cancel: Any = {"cancelled": True}
            else:
                try:
                    validated_cancel, _ = validate_wait_response({"type": "object"}, payload.response)
                except RunSettingError as exc:
                    raise HTTPException(status_code=400, detail=f"invalid cancel response: {exc}") from None
            response_json_str = _canonical_json_bytes(validated_cancel)
        else:
            schema_obj = _parse_json_str(wait.response_schema_json)
            if not isinstance(schema_obj, Mapping):
                raise HTTPException(status_code=500, detail=f"wait {safe_wid!r} has malformed response_schema_json")
            try:
                clean_schema, _ = validate_wait_schema(schema_obj)
                validated_resp, _ = validate_wait_response(clean_schema, payload.response)
            except RunSettingError as exc:
                raise HTTPException(status_code=400, detail=f"invalid wait response: {exc}") from None
            if wait.kind == "approval":
                if not isinstance(validated_resp, Mapping) or not isinstance(validated_resp.get("approved"), bool):
                    raise HTTPException(
                        status_code=400,
                        detail="approval wait response must be a JSON object with boolean 'approved'",
                    )
                is_approved = validated_resp["approved"]
                inferred = "approved" if is_approved else "rejected"
                if raw_decision is not None and raw_decision != inferred:
                    raise HTTPException(
                        status_code=400,
                        detail=f"decision {raw_decision!r} contradicts response.approved={is_approved!r}",
                    )
                target_status = inferred
                target_decision = inferred
            else:
                if raw_decision in ("approved", "rejected"):
                    raise HTTPException(
                        status_code=400,
                        detail=f"wait {safe_wid!r} has kind {wait.kind!r}; decision must be 'answered' or 'cancelled'",
                    )
                target_status = "answered"
                target_decision = raw_decision or "answered"
            response_json_str = _canonical_json_bytes(validated_resp)

        try:
            updated_wait, won, event_seq = await asyncio.to_thread(
                sup.execution_store.resolve_wait,
                safe_wid,
                status=target_status,
                decision=target_decision,
                response_json=response_json_str,
                resolved_by_principal_id=principal.id,
                resolved_by_actor=principal.actor,
                grant_id=grant.id,
            )
        except ExecutionFencedError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from None

        if updated_wait is None:  # pragma: no cover - wait existed immediately above
            raise HTTPException(status_code=404, detail=f"no wait {safe_wid}")
        if not won:
            # Deadline may have passed concurrently; run lazy expiry so status is accurate before reporting 409.
            await asyncio.to_thread(sup.expire_overdue_waits, execution_id=wait.execution_id)
            refreshed = await asyncio.to_thread(sup.execution_store.get_wait, safe_wid) or updated_wait
            raise HTTPException(
                status_code=409,
                detail=_wait_conflict_detail(
                    refreshed,
                    can_bodies=can_bodies,
                    message=f"wait {safe_wid!r} could not be resolved (status={refreshed.status!r})",
                ),
            )

        _append_wait_resolved_stream_event(sup, handle, updated_wait)

        resumed = False
        resume_error: str | None = None
        latest_handle = sup.get_execution(wait.execution_id) or handle
        if payload.resume and target_status != "cancelled" and latest_handle.status in PARKED_EXECUTION_STATUSES:
            try:
                latest_handle = await sup.resume_execution(wait.execution_id)
                resumed = True
            except (ExecutionFencedError, ProvrunError) as exc:
                resume_error = str(exc)

        roots = sup.redact_roots()
        out: dict[str, Any] = {
            "resolved": True,
            "wait": _serialize_wait(
                updated_wait,
                latest_handle,
                can_bodies=can_bodies,
                redact_roots=roots,
                include_ui_doc_ast=False,
            ),
            "event_seq": event_seq,
            "resumed": resumed,
            "execution": execution_to_public_dict(latest_handle, redact_roots=roots),
            "grant_id": grant.id,
        }
        if resume_error is not None:
            out["resume_error"] = resume_error
        return out

    @router.get("/executions/{execution_id}/steer")
    @require("run.read", resource=from_path("execution_id"))
    async def list_execution_steer(
        execution_id: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List unconsumed queued steering messages for an execution, gating bodies on evidence.bodies."""
        safe_id = _validate_execution_id(execution_id)
        sup = _require_supervisor(request)
        handle = sup.get_execution(safe_id)
        if handle is None:
            raise HTTPException(status_code=404, detail=f"no execution {safe_id}")
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        denied = _check_handle_access(broker, principal, ev_store, handle, action="run.read")
        if denied is not None:
            raise AccessForbiddenError(denied)
        can_bodies = _check_handle_access(broker, principal, ev_store, handle, action="evidence.bodies") is None
        roots = sup.redact_roots()
        list_fn = getattr(sup.execution_store, "list_unconsumed_steer", None)
        rows = await asyncio.to_thread(list_fn, safe_id) if callable(list_fn) else []
        return {
            "execution_id": safe_id,
            "messages": [_serialize_steer(m, can_bodies=can_bodies, redact_roots=roots) for m in rows],
            "grant_id": grant.id,
        }

    @router.post("/executions/{execution_id}/steer")
    @require("run.steer", resource=from_path("execution_id"))
    async def steer_execution(
        execution_id: str,
        payload: SteerExecutionPayload,
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> JSONResponse:
        """Enqueue a durable steering message into provrun_steer_inbox with size cap, rate limit, and idempotency."""
        safe_id = _validate_execution_id(execution_id)
        if "\x00" in payload.body_text:
            raise HTTPException(status_code=400, detail="body_text must not contain NUL bytes")
        clean_body = payload.body_text.strip()
        if not clean_body:
            raise HTTPException(status_code=400, detail="body_text must not be empty")
        if len(clean_body.encode("utf-8")) > MAX_STEER_BODY_BYTES:
            raise HTTPException(
                status_code=413,
                detail=f"body_text exceeds maximum size of {MAX_STEER_BODY_BYTES} bytes",
            )

        raw_client_id = idempotency_key if (idempotency_key and idempotency_key.strip()) else payload.client_steer_id
        clean_client_key = (
            _validate_steer_id(raw_client_id, label="Idempotency-Key") if raw_client_id is not None else None
        )
        # Scope client idempotency keys per (execution_id, author_principal_id) to prevent cross-execution leaks.
        steer_id = (
            f"idem-{sha256_bytes(f'{safe_id}\x00{principal.id}\x00{clean_client_key}'.encode('utf-8'))[:32]}"
            if clean_client_key is not None
            else f"steer-{uuid.uuid4().hex[:16]}"
        )

        sup = _require_supervisor(request)
        handle = sup.get_execution(safe_id)
        if handle is None:
            raise HTTPException(status_code=404, detail=f"no execution {safe_id}")
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        denied = _check_handle_access(broker, principal, ev_store, handle, action="run.steer")
        if denied is not None:
            raise AccessForbiddenError(denied)

        if handle.status in TERMINAL_EXECUTION_STATUSES:
            raise HTTPException(
                status_code=409, detail=f"cannot steer terminal execution {safe_id!r} (status={handle.status!r})"
            )

        get_steer_fn = getattr(sup.execution_store, "get_steer_message", None)

        def _replay_or_conflict(existing_msg: SteerMessage) -> JSONResponse:
            """Return 200 idempotent replay on matching execution/author/body, else raise 409."""
            if (
                existing_msg.execution_id == safe_id
                and existing_msg.author_principal_id == principal.id
                and existing_msg.body_text == clean_body
            ):
                return JSONResponse(
                    status_code=200,
                    content={
                        "steer": _serialize_steer(existing_msg, can_bodies=True, redact_roots=sup.redact_roots()),
                        "idempotent_replay": True,
                        "grant_id": grant.id,
                    },
                )
            raise HTTPException(
                status_code=409,
                detail=f"Idempotency-Key {clean_client_key!r} was already used with a different steering message",
            )

        # Idempotent retry check when caller supplies Idempotency-Key / client_steer_id.
        if clean_client_key is not None and callable(get_steer_fn):
            existing = await asyncio.to_thread(get_steer_fn, steer_id)
            if existing is not None:
                return _replay_or_conflict(existing)

        _check_steer_rate_limit(request, safe_id)

        try:
            msg = await asyncio.to_thread(
                sup.execution_store.enqueue_steer,
                safe_id,
                steer_id=steer_id,
                author_principal_id=principal.id,
                author_actor=principal.actor,
                body_text=clean_body,
            )
        except ExecutionFencedError as exc:
            # Handle concurrent duplicate Idempotency-Key race: re-read winning row and replay if identical.
            if clean_client_key is not None and callable(get_steer_fn):
                raced = await asyncio.to_thread(get_steer_fn, steer_id)
                if raced is not None:
                    return _replay_or_conflict(raced)
            raise HTTPException(status_code=409, detail=str(exc)) from None
        except ProvrunError as exc:  # pragma: no cover - execution verified present above
            raise HTTPException(status_code=404, detail=str(exc)) from None

        return JSONResponse(
            status_code=201,
            content={
                "steer": _serialize_steer(msg, can_bodies=True, redact_roots=sup.redact_roots()),
                "idempotent_replay": False,
                "grant_id": grant.id,
            },
        )

    @router.post("/executions/{execution_id}/resume")
    @require("run.resume", resource=from_path("execution_id"))
    async def resume_execution_endpoint(
        execution_id: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> JSONResponse:
        """Resume a paused or crash-recovered execution after authorization and active-wait checks."""
        safe_id = _validate_execution_id(execution_id)
        sup = _require_supervisor(request)
        handle = sup.get_execution(safe_id)
        if handle is None:
            raise HTTPException(status_code=404, detail=f"no execution {safe_id}")
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        denied = _check_handle_access(broker, principal, ev_store, handle, action="run.resume")
        if denied is not None:
            raise AccessForbiddenError(denied)

        await asyncio.to_thread(sup.expire_overdue_waits, execution_id=safe_id)
        active_wait = await asyncio.to_thread(sup.execution_store.get_active_wait, safe_id)
        if active_wait is not None:
            raise HTTPException(
                status_code=409,
                detail=f"execution {safe_id!r} has active wait {active_wait.wait_id!r}; resolve it before resuming",
            )
        try:
            updated = await sup.resume_execution(safe_id)
        except (ExecutionFencedError, ProvrunError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from None

        return JSONResponse(
            status_code=202,
            content={
                "execution_id": updated.execution_id,
                "status": updated.status,
                "execution": execution_to_public_dict(updated, redact_roots=sup.redact_roots()),
                "grant_id": grant.id,
            },
        )

    return router
