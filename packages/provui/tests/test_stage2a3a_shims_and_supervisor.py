"""Stage 2 PR 2A-3a tests: HTTP durability shims, fencing propagation, orchestrator_worker, and JobSupervisor."""

from __future__ import annotations

import asyncio
import json
import os
import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from provrun import (
    CONTROL_TOKEN_FILE_ENV,
    CONTROL_URL_ENV,
    FENCING_EPOCH_ENV,
    ExecutionFencedError,
    ExecutionHandle,
    ExecutionStatusSnapshot,
    HttpExecutionClient,
    LocalProcessOrchestrator,
    ProvrunError,
    RunSettingError,
    RuntimeConfig,
    SqliteExecutionReporter,
    SqliteExecutionStore,
    WaitRecord,
    build_execution_reporter,
    build_worker_env,
    new_execution_id,
)
from provrun.orchestrator import _NEVER_FORWARD_ENV_KEYS, _is_current_attempt_epoch
from provrun.orchestrator_worker import run_worker_payload
from provrun.sandbox_uv import _BLOCKED_EXTRA_ENV
from provui.errors import ProvuiError
from provui.internal_executions_api import (
    ALLOWED_SHIM_METADATA_KEYS,
    _find_matching_wait_replay,
    internal_executions_api_router,
)
from provui.jobs import JobSupervisor, _append_parked_event_if_missing
from provui.jobs_api import _validate_execution_id


def _seed(
    store: SqliteExecutionStore,
    *,
    status: str = "running",
    kind: str = "single_run",
    orchestrator_name: str = "local_process",
    topology: str = "subprocess",
    metadata: Mapping[str, Any] | None = None,
    event_log_path: str | None = None,
    execution_id: str | None = None,
) -> str:
    """Persist a test `ExecutionHandle` and return its `execution_id`."""
    eid = execution_id or new_execution_id()
    store.upsert(
        ExecutionHandle(
            execution_id=eid,
            kind=kind,
            orchestrator_name=orchestrator_name,
            topology=topology,
            status=status,
            requested_by="alice",
            event_log_path=event_log_path,
            started_at="2026-01-01T00:00:00Z",
            metadata=dict(metadata or {}),
        )
    )
    return eid


def _make_wait(eid: str, wait_id: str = "w-1", *, fencing_epoch: int = 1) -> WaitRecord:
    """Build a valid active `WaitRecord`."""
    return WaitRecord(
        wait_id=wait_id,
        execution_id=eid,
        attempt_id="att-1",
        fencing_epoch=fencing_epoch,
        run_id="run-w1",
        step_seq=1,
        kind="approval",
        prompt_text="Approve?",
        response_schema_json='{"type": "object"}',
        requested_by_principal_id="u:alice",
        requested_by_actor="alice",
    )


def _write_token_file(tmp_path: Path, token: str, name: str = "tok") -> Path:
    """Write a 0o600 shim bearer token file."""
    p = tmp_path / name
    p.write_text(token, encoding="utf-8")
    os.chmod(p, 0o600)
    return p


def test_http_and_sqlite_execution_reporters_fencing_and_durability_routes(tmp_path: Path) -> None:
    """Verify FENCING_EPOCH_ENV, HttpExecutionClient, SqliteExecutionReporter, and internal durability HTTP routes."""
    assert FENCING_EPOCH_ENV == "PROVRUN_FENCING_EPOCH"
    assert FENCING_EPOCH_ENV in _BLOCKED_EXTRA_ENV
    assert FENCING_EPOCH_ENV in _NEVER_FORWARD_ENV_KEYS
    assert "pause_reason" in ALLOWED_SHIM_METADATA_KEYS
    scrubbed_env = build_worker_env(
        RuntimeConfig(topology="subprocess", env_allowlist=(FENCING_EPOCH_ENV,)),
        [],
        base_environ={FENCING_EPOCH_ENV: "99", "PATH": "/usr/bin"},
    )
    assert FENCING_EPOCH_ENV not in scrubbed_env

    store = SqliteExecutionStore(tmp_path / "executions.db")
    ev_log = tmp_path / "stream.jsonl"
    eid = _seed(store, status="running", event_log_path=str(ev_log))
    store.acquire_lease(eid, attempt_id="att-1", worker_node_id="n1")
    tok = store.mint_worker_token(eid, fencing_epoch=1)

    # 1. Validation of invalid fencing_epoch on constructors, env vars, and _exec_path traversal.
    with pytest.raises(RunSettingError, match="fencing_epoch must be a positive integer"):
        SqliteExecutionReporter(store, fencing_epoch=0)
    with pytest.raises(RunSettingError, match="fencing_epoch must be a positive integer"):
        SqliteExecutionReporter(store, fencing_epoch=True)
    with pytest.raises(RunSettingError, match="fencing_epoch must be a positive integer"):
        HttpExecutionClient("http://127.0.0.1:8000", tok, fencing_epoch=0)

    tok_file = _write_token_file(tmp_path, tok)
    for bad_ep in ("abc", "0", "-2"):
        with pytest.raises(RunSettingError, match="PROVRUN_FENCING_EPOCH must be a positive integer"):
            HttpExecutionClient.from_env(
                environ={
                    CONTROL_URL_ENV: "http://127.0.0.1:8000",
                    CONTROL_TOKEN_FILE_ENV: str(tok_file),
                    FENCING_EPOCH_ENV: bad_ep,
                }
            )
        with pytest.raises(RunSettingError, match="PROVRUN_FENCING_EPOCH must be a positive integer"):
            build_execution_reporter(executions_db=tmp_path / "executions.db", environ={FENCING_EPOCH_ENV: bad_ep})

    # 2. SqliteExecutionReporter with fencing_epoch, active_wait_id, legacy NotImplementedError fallback, and parking.
    rep_sql = build_execution_reporter(
        executions_db=tmp_path / "executions.db",
        event_log_path=ev_log,
        environ={FENCING_EPOCH_ENV: "1"},
    )
    assert isinstance(rep_sql, SqliteExecutionReporter) and rep_sql.fencing_epoch == 1
    assert rep_sql.get("exec-missing") is None
    # Strip fencing_epoch from handle metadata to verify SqliteExecutionReporter.get() reads authoritative lease epoch.
    h_strip = store.get(eid)
    assert h_strip is not None
    store.upsert(ExecutionHandle(**{**h_strip.__dict__, "metadata": {}}))
    snap0 = rep_sql.get(eid)
    assert snap0 is not None and snap0.fencing_epoch == 1 and snap0.active_wait_id is None
    assert rep_sql.heartbeat(eid).status == "running"
    assert rep_sql.append_events(eid, [{"type": "progress", "msg": "hi"}]) == 1
    assert rep_sql.attach_run_id(eid, "run-sql-1").run_ids == ("run-sql-1",)
    # Per-call fencing_epoch override with stale epoch fails closed on every mutating method.
    with pytest.raises(ExecutionFencedError, match="fenced_epoch_mismatch"):
        rep_sql.heartbeat(eid, fencing_epoch=9)
    with pytest.raises(ExecutionFencedError, match="fenced_epoch_mismatch"):
        rep_sql.append_events(eid, [{"type": "progress", "msg": "stale"}], fencing_epoch=9)
    with pytest.raises(ExecutionFencedError, match="fenced_epoch_mismatch"):
        rep_sql.attach_run_id(eid, "run-sql-stale", fencing_epoch=9)
    with pytest.raises(ExecutionFencedError, match="fenced_epoch_mismatch"):
        rep_sql.transition_status(eid, "paused", fencing_epoch=9)

    # Legacy store without get_active_wait/get_lease falls back cleanly in SqliteExecutionReporter.get().
    class _LegacySqliteProxy(SqliteExecutionStore):
        def get_lease(self, execution_id: str) -> Any:
            raise NotImplementedError("legacy")

        def get_active_wait(self, execution_id: str) -> Any:
            raise NotImplementedError("legacy")

    legacy_rep = SqliteExecutionReporter(_LegacySqliteProxy(tmp_path / "executions.db"))
    legacy_snap = legacy_rep.get(eid)
    assert legacy_snap is not None and legacy_snap.active_wait_id is None

    # SqliteExecutionReporter.transition_status can park cleanly to paused.
    eid_sql_pause = _seed(store, status="running")
    store.acquire_lease(eid_sql_pause, attempt_id="att-1", worker_node_id="n1")
    paused_snap = rep_sql.transition_status(eid_sql_pause, "paused", metadata={"pause_reason": "checkpoint"})
    assert paused_snap.status == "paused"

    # 3. Internal HTTP API routes mounted on FastAPI via TestClient + HttpExecutionClient over httpx ASGITransport.
    app = FastAPI()
    app.state.execution_store = store
    app.include_router(internal_executions_api_router())
    tc = TestClient(app)

    # Traversal check on guard.py & jobs_api.py
    assert tc.get("/api/v1/internal/executions/bad..id", headers={"Authorization": f"Bearer {tok}"}).status_code == 400
    with pytest.raises(Exception, match="invalid execution ID"):
        _validate_execution_id("bad..id")

    # Wire HttpExecutionClient through httpx transport delegating to FastAPI TestClient.
    class _TestClientTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            r = tc.request(
                request.method,
                str(request.url.raw_path, "utf-8"),
                headers=dict(request.headers),
                content=request.content,
            )
            return httpx.Response(status_code=r.status_code, headers=dict(r.headers), content=r.content)

    client = HttpExecutionClient.from_env(
        environ={
            CONTROL_URL_ENV: "http://127.0.0.1:8000",
            CONTROL_TOKEN_FILE_ENV: str(tok_file),
            FENCING_EPOCH_ENV: "1",
        },
        transport=_TestClientTransport(),
        max_retries=1,
    )
    assert client.fencing_epoch == 1
    assert client._exec_path("exec-v1..2") == "/api/v1/internal/executions/exec-v1..2"
    with pytest.raises(RunSettingError, match="invalid execution_id"):
        client.get("..")

    # GET snapshot, heartbeat, events, runs with fencing_epoch=1 succeed; stale epoch -> 409 ExecutionFencedError.
    s_get = client.get(eid)
    assert s_get is not None and s_get.fencing_epoch == 1 and s_get.active_wait_id is None
    assert client.heartbeat(eid).fencing_epoch == 1
    assert client.append_events(eid, [{"type": "progress", "msg": "http-1", "stream_seq": 2}]) == 1
    assert "run-http-1" in client.attach_run_id(eid, "run-http-1").run_ids
    with pytest.raises(ExecutionFencedError, match="fenced_epoch_mismatch"):
        client.heartbeat(eid, fencing_epoch=9)
    with pytest.raises(ExecutionFencedError, match="fenced_epoch_mismatch"):
        client.append_events(eid, [{"type": "progress", "msg": "stale"}], fencing_epoch=9)
    with pytest.raises(ExecutionFencedError, match="fenced_epoch_mismatch"):
        client.attach_run_id(eid, "run-stale-1", fencing_epoch=9)

    # POST /checkpoints: success, explicit override/None body epoch, retry-after-commit idempotency, conflict 409, 400s.
    cp_payload = {
        "attempt_id": "att-1",
        "step_seq": 1,
        "run_id": "run-http-1",
        "backend_kind": "pydantic_ai",
        "messages_sha256": "a" * 64,
        "messages_uri": "blob://cp/1",
        "journal_seq": 2,
        "fencing_epoch": None,
    }
    cp_doc = client.record_checkpoint(eid, cp_payload)
    assert cp_doc["step_seq"] == 1 and cp_doc["fencing_epoch"] == 1
    # Exact replay (e.g. post-commit 503 retry) succeeds idempotently; conflicting payload at same key still 409s!
    cp_replay = client.record_checkpoint(eid, cp_payload)
    assert cp_replay == cp_doc
    with pytest.raises(ExecutionFencedError, match="cannot record checkpoint"):
        client.record_checkpoint(eid, {**cp_payload, "messages_uri": "blob://cp/different"})
    # Explicit fencing_epoch kwarg overrides an existing fencing_epoch in body (here 9 overrides body's 1 -> 409!).
    with pytest.raises(ExecutionFencedError, match="fenced"):
        client.record_checkpoint(
            eid,
            {
                "attempt_id": "att-1",
                "step_seq": 2,
                "run_id": "run-http-1",
                "backend_kind": "pydantic_ai",
                "fencing_epoch": 1,
            },
            fencing_epoch=9,
        )
    hdrs = {"Authorization": f"Bearer {tok}"}
    assert tc.post(f"/api/v1/internal/executions/{eid}/checkpoints", headers=hdrs, json={}).status_code == 400
    assert (
        tc.post(
            f"/api/v1/internal/executions/{eid}/checkpoints", headers=hdrs, json={"fencing_epoch": True}
        ).status_code
        == 400
    )
    for bad_cp in (
        {"fencing_epoch": 1, "attempt_id": "", "run_id": "r", "backend_kind": "pydantic_ai", "step_seq": 1},
        {"fencing_epoch": 1, "attempt_id": "a", "run_id": "", "backend_kind": "pydantic_ai", "step_seq": 1},
        {"fencing_epoch": 1, "attempt_id": "a", "run_id": "r", "backend_kind": "", "step_seq": 1},
        {"fencing_epoch": 1, "attempt_id": "a", "run_id": "r", "backend_kind": "pydantic_ai", "step_seq": -1},
        {
            "fencing_epoch": 1,
            "attempt_id": "a",
            "run_id": "r",
            "backend_kind": "pydantic_ai",
            "step_seq": 1,
            "journal_seq": True,
        },
        {
            "fencing_epoch": 1,
            "attempt_id": "a",
            "run_id": "r",
            "backend_kind": "pydantic_ai",
            "step_seq": 1,
            "messages_uri": 123,
        },
        # Invalid backend_kind caught by CheckpointRecord.__post_init__ -> RunSettingError -> HTTP 400 (not 500!)
        {"fencing_epoch": 1, "attempt_id": "a", "run_id": "r", "backend_kind": "unknown_backend", "step_seq": 1},
    ):
        assert tc.post(f"/api/v1/internal/executions/{eid}/checkpoints", headers=hdrs, json=bad_cp).status_code == 400

    # POST /effects: success, validation 400s, __post_init__ RunSettingError -> 400, stale epoch -> 409.
    eff_doc = client.upsert_effect(
        eid,
        {
            "effect_key": f"{eid}:eff1",
            "attempt_id": "att-1",
            "server_uri": "mcp://acme/s/dev/t",
            "tool_name": "lookup",
            "semantics": "idempotent_with_key",
            "status": "completed",
            "request_sha256": "b" * 64,
            "response_sha256": "c" * 64,
            "fencing_epoch": None,
        },
    )
    assert eff_doc["effect_key"] == f"{eid}:eff1" and eff_doc["status"] == "completed"
    with pytest.raises(ExecutionFencedError, match="fenced"):
        client.upsert_effect(
            eid,
            {
                "effect_key": f"{eid}:eff2",
                "attempt_id": "att-1",
                "server_uri": "mcp://acme/s/dev/t",
                "tool_name": "lookup",
                "semantics": "idempotent_with_key",
                "status": "completed",
                "request_sha256": "b" * 64,
                "fencing_epoch": 1,
            },
            fencing_epoch=9,
        )
    for bad_eff in (
        {"fencing_epoch": 1, "effect_key": ""},
        {
            "fencing_epoch": 1,
            "effect_key": "k",
            "attempt_id": "a",
            "server_uri": "mcp://s",
            "tool_name": "t",
            "semantics": "idempotent_with_key",
            "status": "completed",
            "request_sha256": "b" * 64,
            "grant_consumed": "yes",
        },
        # Invalid semantics caught by EffectRecord.__post_init__ -> RunSettingError -> HTTP 400
        {
            "fencing_epoch": 1,
            "effect_key": "k",
            "attempt_id": "a",
            "server_uri": "mcp://s",
            "tool_name": "t",
            "semantics": "bogus_semantics",
            "status": "completed",
            "request_sha256": "b" * 64,
        },
    ):
        assert tc.post(f"/api/v1/internal/executions/{eid}/effects", headers=hdrs, json=bad_eff).status_code == 400

    # POST /waits: validation 400s, __post_init__ RunSettingError -> 400, stale epoch -> 409, success -> 200.
    for bad_w in (
        {"fencing_epoch": 1, "wait_id": ""},
        {
            "fencing_epoch": 1,
            "wait_id": "w-b",
            "attempt_id": "att-1",
            "run_id": "r1",
            "kind": "approval",
            "prompt_text": "ok?",
            "requested_by_principal_id": "u:a",
            "requested_by_actor": "a",
            "step_seq": -1,
            "response_schema_json": "{}",
        },
        {
            "fencing_epoch": 1,
            "wait_id": "w-b",
            "attempt_id": "att-1",
            "run_id": "r1",
            "kind": "approval",
            "prompt_text": "ok?",
            "requested_by_principal_id": "u:a",
            "requested_by_actor": "a",
            "forbid_self_approval": "no",
            "response_schema_json": "{}",
        },
        {
            "fencing_epoch": 1,
            "wait_id": "w-b",
            "attempt_id": "att-1",
            "run_id": "r1",
            "kind": "approval",
            "prompt_text": "ok?",
            "requested_by_principal_id": "u:a",
            "requested_by_actor": "a",
        },
        {
            "fencing_epoch": 1,
            "wait_id": "w-b",
            "attempt_id": "att-1",
            "run_id": "r1",
            "kind": "approval",
            "prompt_text": "ok?",
            "requested_by_principal_id": "u:a",
            "requested_by_actor": "a",
            "response_schema_json": "",
        },
        {
            "fencing_epoch": 1,
            "wait_id": "w-b",
            "attempt_id": "att-1",
            "run_id": "r1",
            "kind": "approval",
            "prompt_text": "ok?",
            "requested_by_principal_id": "u:a",
            "requested_by_actor": "a",
            "response_schema_json": '{"x": NaN}',
        },
        {
            "fencing_epoch": 1,
            "wait_id": "w-b",
            "attempt_id": "att-1",
            "run_id": "r1",
            "kind": "approval",
            "prompt_text": "ok?",
            "requested_by_principal_id": "u:a",
            "requested_by_actor": "a",
            "response_schema_json": "[]",
        },
        {
            "fencing_epoch": 1,
            "wait_id": "w-b",
            "attempt_id": "att-1",
            "run_id": "r1",
            "kind": "approval",
            "prompt_text": "ok?",
            "requested_by_principal_id": "u:a",
            "requested_by_actor": "a",
            "response_schema_json": "{}",
            "required_roles_json": "[123]",
        },
        # Invalid kind and empty quorum_policy caught by WaitRecord.__post_init__ -> RunSettingError -> HTTP 400
        {
            "fencing_epoch": 1,
            "wait_id": "w-b",
            "attempt_id": "att-1",
            "run_id": "r1",
            "kind": "not_a_kind",
            "prompt_text": "ok?",
            "requested_by_principal_id": "u:a",
            "requested_by_actor": "a",
            "response_schema_json": "{}",
        },
        {
            "fencing_epoch": 1,
            "wait_id": "w-b",
            "attempt_id": "att-1",
            "run_id": "r1",
            "kind": "approval",
            "prompt_text": "ok?",
            "requested_by_principal_id": "u:a",
            "requested_by_actor": "a",
            "response_schema_json": "{}",
            "quorum_policy": "",
        },
    ):
        assert tc.post(f"/api/v1/internal/executions/{eid}/waits", headers=hdrs, json=bad_w).status_code == 400

    wait_payload = {
        "wait_id": "w-http-1",
        "attempt_id": "att-1",
        "run_id": "run-http-1",
        "step_seq": 1,
        "kind": "approval",
        "prompt_text": "Approve deployment?",
        "response_schema_json": '{"type": "object"}',
        "requested_by_principal_id": "u:alice",
        "requested_by_actor": "alice",
        "fencing_epoch": None,
    }
    wait_resp = client.open_wait(eid, wait_payload)
    assert wait_resp["wait"]["wait_id"] == "w-http-1" and wait_resp["event_seq"] >= 1
    # Exact replay (post-commit 503 retry) succeeds idempotently; differing payload or second active wait still 409s!
    assert client.open_wait(eid, wait_payload) == wait_resp
    with pytest.raises(ExecutionFencedError, match="cannot open wait"):
        client.open_wait(eid, {**wait_payload, "prompt_text": "Changed prompt?"})
    with pytest.raises(ExecutionFencedError, match="cannot open wait"):
        client.open_wait(eid, {**wait_payload, "wait_id": "w-http-second-active"})
    # Explicit fencing_epoch=9 overrides body's fencing_epoch=1 -> 409!
    with pytest.raises(ExecutionFencedError, match="fenced"):
        client.open_wait(
            eid,
            {
                "wait_id": "w-http-stale",
                "attempt_id": "att-1",
                "run_id": "run-http-1",
                "step_seq": 2,
                "kind": "approval",
                "prompt_text": "Stale?",
                "response_schema_json": '{"type": "object"}',
                "requested_by_principal_id": "u:alice",
                "requested_by_actor": "alice",
                "fencing_epoch": 1,
            },
            fencing_epoch=9,
        )

    # Simulate real 503-after-commit transport retry on BOTH record_checkpoint() and open_wait()!
    commit_then_503_seen = {"cp": 0, "w": 0}

    class _CommitThen503Transport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            r = tc.request(
                request.method,
                str(request.url.raw_path, "utf-8"),
                headers=dict(request.headers),
                content=request.content,
            )
            path_s = str(request.url.raw_path, "utf-8")
            if path_s.endswith("/checkpoints") and commit_then_503_seen["cp"] == 0:
                commit_then_503_seen["cp"] += 1
                return httpx.Response(status_code=503, json={"detail": "transient gateway error"})
            if path_s.endswith("/waits") and commit_then_503_seen["w"] == 0:
                commit_then_503_seen["w"] += 1
                return httpx.Response(status_code=503, json={"detail": "transient gateway error"})
            return httpx.Response(status_code=r.status_code, headers=dict(r.headers), content=r.content)

    retry_dur_client = HttpExecutionClient(
        "http://127.0.0.1:8000",
        tok,
        transport=_CommitThen503Transport(),
        max_retries=1,
        backoff_base_seconds=0.0,
        fencing_epoch=1,
    )
    cp_retried = retry_dur_client.record_checkpoint(
        eid,
        {"attempt_id": "att-1", "step_seq": 5, "run_id": "run-http-1", "backend_kind": "pydantic_ai"},
    )
    assert cp_retried["step_seq"] == 5 and commit_then_503_seen["cp"] == 1
    eid_w_retry = _seed(store, status="running")
    store.acquire_lease(eid_w_retry, attempt_id="att-1", worker_node_id="n1")
    tok_wr = store.mint_worker_token(eid_w_retry, fencing_epoch=1)
    retry_w_client = HttpExecutionClient(
        "http://127.0.0.1:8000",
        tok_wr,
        transport=_CommitThen503Transport(),
        max_retries=1,
        backoff_base_seconds=0.0,
        fencing_epoch=1,
    )
    w_retried = retry_w_client.open_wait(
        eid_w_retry,
        {
            "wait_id": "w-http-retry-1",
            "attempt_id": "att-1",
            "run_id": "run-http-r1",
            "step_seq": 1,
            "kind": "approval",
            "prompt_text": "Retry safe?",
            "response_schema_json": '{"type": "object"}',
            "requested_by_principal_id": "u:alice",
            "requested_by_actor": "alice",
        },
    )
    assert w_retried["wait"]["wait_id"] == "w-http-retry-1" and commit_then_503_seen["w"] == 1
    retry_dur_client.close()
    retry_w_client.close()

    # Exact replay of an already-committed checkpoint or wait returns HTTP 409 Conflict once the lease
    # advances to a newer fencing_epoch OR while the new lease is mid-recovery (recovered_from_epoch != fencing_epoch).
    eid_rf = _seed(store, status="running")
    store.acquire_lease(eid_rf, attempt_id="att-1", worker_node_id="n1")
    tok_rf1 = store.mint_worker_token(eid_rf, fencing_epoch=1)
    hdrs_rf1 = {"Authorization": f"Bearer {tok_rf1}"}
    cp_rf_url = f"/api/v1/internal/executions/{eid_rf}/checkpoints"
    w_rf_url = f"/api/v1/internal/executions/{eid_rf}/waits"
    cp_rf_body = {
        "attempt_id": "att-1",
        "step_seq": 1,
        "run_id": "run-rf-1",
        "backend_kind": "pydantic_ai",
        "fencing_epoch": 1,
    }
    w_rf_body = {
        "wait_id": "w-rf-1",
        "attempt_id": "att-1",
        "run_id": "run-rf-1",
        "step_seq": 1,
        "kind": "approval",
        "prompt_text": "Approve?",
        "response_schema_json": '{"type": "object"}',
        "requested_by_principal_id": "u:alice",
        "requested_by_actor": "alice",
        "fencing_epoch": 1,
    }
    assert tc.post(cp_rf_url, headers=hdrs_rf1, json=cp_rf_body).status_code == 200
    assert tc.post(w_rf_url, headers=hdrs_rf1, json=w_rf_body).status_code == 200
    rec_lease, rec_won = store.claim_recovery_lease(
        eid_rf, expected_fencing_epoch=1, recovery_attempt_id="rec-2", worker_node_id="n2"
    )
    assert rec_won is True and rec_lease is not None
    assert rec_lease.fencing_epoch == 2 and rec_lease.recovered_from_epoch == 1
    assert store.mark_recovery_complete(eid_rf, fencing_epoch=2) is True
    tok_rf2 = store.mint_worker_token(eid_rf, fencing_epoch=2)
    hdrs_rf2 = {"Authorization": f"Bearer {tok_rf2}"}
    # Stale epoch 1 exact replay fails with 409 (lease moved to epoch 2).
    assert tc.post(cp_rf_url, headers=hdrs_rf2, json=cp_rf_body).status_code == 409
    assert tc.post(w_rf_url, headers=hdrs_rf2, json=w_rf_body).status_code == 409
    # Commit an epoch-2 checkpoint and wait, then simulate mid-recovery (recovered_from_epoch != fencing_epoch)
    # with an already-issued token: exact replay at epoch 2 must return 409 Conflict!
    cp_rf2_body = {**cp_rf_body, "step_seq": 2, "fencing_epoch": 2}
    w_rf2_body = {**w_rf_body, "wait_id": "w-rf-2", "step_seq": 2, "fencing_epoch": 2}
    store.resolve_wait(
        "w-rf-1",
        status="approved",
        decision="ok",
        response_json='{"ok": true}',
        resolved_by_principal_id="u:bob",
        resolved_by_actor="bob",
    )
    assert tc.post(cp_rf_url, headers=hdrs_rf2, json=cp_rf2_body).status_code == 200
    assert tc.post(w_rf_url, headers=hdrs_rf2, json=w_rf2_body).status_code == 200
    with store._connect() as conn:
        conn.execute("UPDATE provrun_worker_leases SET recovered_from_epoch = 1 WHERE execution_id = ?", (eid_rf,))
    assert tc.post(cp_rf_url, headers=hdrs_rf2, json=cp_rf2_body).status_code == 409
    assert tc.post(w_rf_url, headers=hdrs_rf2, json=w_rf2_body).status_code == 409

    # Wait replay pagination works past 10,000 global provrun_wait_events rows and returns None if event row absent.
    eid_many = _seed(store, status="running")
    store.acquire_lease(eid_many, attempt_id="att-1", worker_node_id="n1")
    with store._connect() as conn:
        conn.executemany(
            "INSERT INTO provrun_wait_events (wait_id, execution_id, event_type, payload_json, created_at) "
            "VALUES (?, ?, 'wait_resolved', '{}', '2026-01-01T00:00:00Z')",
            [("w-http-1", eid) for _ in range(10_005)],
        )
    w_high = _make_wait(eid_many, wait_id="w-high-seq")
    _, seq_high = store.open_wait(w_high)
    assert seq_high > 10_005
    replay_high = _find_matching_wait_replay(store, w_high)
    assert replay_high is not None and replay_high[0].wait_id == "w-high-seq" and replay_high[1] == seq_high
    with store._connect() as conn:
        conn.execute("DELETE FROM provrun_wait_events WHERE wait_id = 'w-high-seq'")
    assert _find_matching_wait_replay(store, w_high) is None

    # GET now surfaces authoritative active_wait_id; stale POST /status is fenced (409), valid epoch parks!
    s_with_wait = client.get(eid)
    assert s_with_wait is not None and s_with_wait.active_wait_id == "w-http-1"
    with pytest.raises(ExecutionFencedError, match="fenced_epoch_mismatch"):
        client.transition_status(eid, "paused", fencing_epoch=9)
    parked_http = client.transition_status(
        eid, "waiting_human", exit_code=0, metadata={"pause_reason": "need approval"}
    )
    assert parked_http.status == "waiting_human" and parked_http.active_wait_id == "w-http-1"
    stream_lines = [json.loads(ln) for ln in ev_log.read_text(encoding="utf-8").splitlines()]
    assert stream_lines[-1]["type"] == "waiting_human" and stream_lines[-1]["wait_id"] == "w-http-1"
    assert isinstance(stream_lines[-1]["n"], int) and stream_lines[-1]["n"] >= 1
    assert not any(ev.get("type") == "done" for ev in stream_lines)
    # Parked execution rejects subsequent POST /checkpoints with 409 (no false replay match on parked row).
    with pytest.raises(ExecutionFencedError, match="cannot mutate"):
        client.record_checkpoint(eid, cp_payload)

    # POST /status parked frame refuses symlinked event_log_path (never writes through symlink!) and dedupes park_key.
    victim = tmp_path / "victim.txt"
    victim.write_text("KEEP\n", encoding="utf-8")
    sym_log = tmp_path / "sym_stream.jsonl"
    sym_log.symlink_to(victim)
    eid_sym = _seed(store, status="running", event_log_path=str(sym_log))
    store.acquire_lease(eid_sym, attempt_id="att-1", worker_node_id="n1")
    tok_sym = store.mint_worker_token(eid_sym, fencing_epoch=1)
    r_sym = tc.post(
        f"/api/v1/internal/executions/{eid_sym}/status",
        headers={"Authorization": f"Bearer {tok_sym}"},
        json={"status": "paused", "fencing_epoch": 1},
    )
    assert r_sym.status_code == 200 and victim.read_text(encoding="utf-8") == "KEEP\n"
    # Direct helper checks: idempotent park_key dedup + non-regular file (directory) skip + OSError skip.
    dedup_log = tmp_path / "dedup_park.jsonl"
    dedup_log.write_text("\nnot-json\n", encoding="utf-8")
    _append_parked_event_if_missing(dedup_log, status="paused", execution_id=eid, wait_id=None, park_key="pk-1")
    _append_parked_event_if_missing(dedup_log, status="paused", execution_id=eid, wait_id=None, park_key="pk-1")
    assert dedup_log.read_text(encoding="utf-8").count("pk-1") == 1
    _append_parked_event_if_missing(tmp_path, status="paused", execution_id=eid, wait_id=None, park_key="pk-dir")
    fifo_path = tmp_path / "park.fifo"
    os.mkfifo(fifo_path)
    _append_parked_event_if_missing(fifo_path, status="paused", execution_id=eid, wait_id=None, park_key="pk-fifo")
    _append_parked_event_if_missing(
        tmp_path / "sym_stream.jsonl", status="paused", execution_id=eid, wait_id=None, park_key="pk-sym"
    )
    assert victim.read_text(encoding="utf-8") == "KEEP\n"

    # POST /status with app.state.job_supervisor enforces _safe_execution_log_path() confinement AND pins park_key epoch
    # even if prepare_resume() bumps the lease to epoch 2 right after report_execution_status() returns!
    sup_work = tmp_path / "sup_work"
    sup_app = FastAPI()
    sup_inst = JobSupervisor(
        store,
        work_dir=sup_work,
        evidence_db=tmp_path / "sup_ev.db",
        runs_root=tmp_path / "sup_runs",
        orchestrator=LocalProcessOrchestrator(store, work_dir=sup_work / "execs"),
    )
    sup_app.state.job_supervisor = sup_inst
    sup_app.include_router(internal_executions_api_router())
    tc_sup = TestClient(sup_app)

    outside_log = tmp_path / "outside_stream.jsonl"
    outside_log.write_text("", encoding="utf-8")
    eid_out = _seed(store, status="running", event_log_path=str(outside_log))
    store.acquire_lease(eid_out, attempt_id="att-1", worker_node_id="n1")
    tok_out = store.mint_worker_token(eid_out, fencing_epoch=1)
    r_out = tc_sup.post(
        f"/api/v1/internal/executions/{eid_out}/status",
        headers={"Authorization": f"Bearer {tok_out}"},
        json={"status": "paused", "fencing_epoch": 1},
    )
    assert r_out.status_code == 200 and outside_log.read_text(encoding="utf-8") == ""

    in_root_log = sup_work / "in_root_stream.jsonl"
    in_root_log.parent.mkdir(parents=True, exist_ok=True)
    in_root_log.write_text("", encoding="utf-8")
    eid_pk_race = _seed(store, status="running", event_log_path=str(in_root_log))
    store.acquire_lease(eid_pk_race, attempt_id="att-1", worker_node_id="n1")
    tok_pk_race = store.mint_worker_token(eid_pk_race, fencing_epoch=1)
    orig_report = store.report_execution_status

    def _racing_report(target_eid: str, target_st: str, **kw: Any) -> tuple[ExecutionHandle | None, bool, str]:
        res = orig_report(target_eid, target_st, **kw)
        if target_eid == eid_pk_race and res[1]:
            store.prepare_resume(eid_pk_race)
        return res

    store.report_execution_status = _racing_report  # type: ignore[method-assign] - simulate resume race
    try:
        r_pk_race = tc_sup.post(
            f"/api/v1/internal/executions/{eid_pk_race}/status",
            headers={"Authorization": f"Bearer {tok_pk_race}"},
            json={"status": "paused", "fencing_epoch": 1},
        )
    finally:
        store.report_execution_status = orig_report  # type: ignore[method-assign] - restore
    assert r_pk_race.status_code == 200
    pk_lines = [json.loads(ln) for ln in in_root_log.read_text(encoding="utf-8").splitlines()]
    assert len(pk_lines) == 1 and pk_lines[0]["park_key"] == f"park-{eid_pk_race}-epoch-1-wait-pause"

    # Under job_supervisor, POST /status creates a missing stream.jsonl inside allowed_log_roots(),
    # while rejecting '..' traversal paths and existing directories inside allowed_log_roots().
    missing_in_root = sup_work / "new-eid-dir" / "stream.jsonl"
    assert not missing_in_root.exists()
    eid_new_log = _seed(store, status="running", event_log_path=str(missing_in_root))
    store.acquire_lease(eid_new_log, attempt_id="att-1", worker_node_id="n1")
    tok_new_log = store.mint_worker_token(eid_new_log, fencing_epoch=1)
    r_new_log = tc_sup.post(
        f"/api/v1/internal/executions/{eid_new_log}/status",
        headers={"Authorization": f"Bearer {tok_new_log}"},
        json={"status": "paused", "fencing_epoch": 1},
    )
    assert r_new_log.status_code == 200 and missing_in_root.is_file()
    new_lines = [json.loads(ln) for ln in missing_in_root.read_text(encoding="utf-8").splitlines()]
    assert len(new_lines) == 1 and new_lines[0]["type"] == "paused"

    trav_log = sup_work / "sub" / ".." / "trav_stream.jsonl"
    eid_trav = _seed(store, status="running", event_log_path=str(trav_log))
    store.acquire_lease(eid_trav, attempt_id="att-1", worker_node_id="n1")
    tok_trav = store.mint_worker_token(eid_trav, fencing_epoch=1)
    assert (
        tc_sup.post(
            f"/api/v1/internal/executions/{eid_trav}/status",
            headers={"Authorization": f"Bearer {tok_trav}"},
            json={"status": "paused", "fencing_epoch": 1},
        ).status_code
        == 200
    )
    assert not (sup_work / "trav_stream.jsonl").exists()

    existing_dir_log = sup_work / "existing_dir_not_file"
    existing_dir_log.mkdir(parents=True, exist_ok=True)
    eid_dir = _seed(store, status="running", event_log_path=str(existing_dir_log))
    store.acquire_lease(eid_dir, attempt_id="att-1", worker_node_id="n1")
    tok_dir = store.mint_worker_token(eid_dir, fencing_epoch=1)
    assert (
        tc_sup.post(
            f"/api/v1/internal/executions/{eid_dir}/status",
            headers={"Authorization": f"Bearer {tok_dir}"},
            json={"status": "paused", "fencing_epoch": 1},
        ).status_code
        == 200
    )
    assert existing_dir_log.is_dir()

    # Retry-conflict recovery in HttpExecutionClient.transition_status checks fencing_epoch match!
    retry_calls = {"post": 0}

    class _RetryConflictTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                retry_calls["post"] += 1
                if retry_calls["post"] == 1:
                    return httpx.Response(status_code=503, json={"detail": "transient"})
                return httpx.Response(status_code=409, json={"detail": "already parked"})
            # GET returns matching status but epoch 2 (mismatched vs client epoch 1) on first probe, then epoch 1.
            ep = 2 if retry_calls["post"] == 2 else 1
            return httpx.Response(
                status_code=200,
                json={"execution_id": eid, "status": "paused", "fencing_epoch": ep, "run_ids": []},
            )

    retry_client = HttpExecutionClient(
        "http://127.0.0.1:8000",
        tok,
        transport=_RetryConflictTransport(),
        max_retries=1,
        backoff_base_seconds=0.0,
        fencing_epoch=1,
    )
    with pytest.raises(ExecutionFencedError, match="already parked"):
        retry_client.transition_status(eid, "paused")
    retry_calls["post"] = 0

    class _RetryMatchTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                retry_calls["post"] += 1
                if retry_calls["post"] == 1:
                    return httpx.Response(status_code=503, json={"detail": "transient"})
                return httpx.Response(status_code=409, json={"detail": "already parked"})
            return httpx.Response(
                status_code=200,
                json={"execution_id": eid, "status": "paused", "fencing_epoch": 1, "run_ids": []},
            )

    match_client = HttpExecutionClient(
        "http://127.0.0.1:8000",
        tok,
        transport=_RetryMatchTransport(),
        max_retries=1,
        backoff_base_seconds=0.0,
        fencing_epoch=1,
    )
    assert match_client.transition_status(eid, "paused").status == "paused"

    # Legacy store without get_lease/get_active_wait still works on GET and POST /status parked path.
    app_legacy = FastAPI()
    app_legacy.state.execution_store = _LegacySqliteProxy(tmp_path / "executions.db")
    app_legacy.include_router(internal_executions_api_router())
    tc_legacy = TestClient(app_legacy)
    eid_lp = _seed(store, status="running", event_log_path=str(tmp_path / "lp.jsonl"))
    tok_lp = store.mint_worker_token(eid_lp)
    assert (
        tc_legacy.get(
            f"/api/v1/internal/executions/{eid_lp}", headers={"Authorization": f"Bearer {tok_lp}"}
        ).status_code
        == 200
    )
    r_lp_park = tc_legacy.post(
        f"/api/v1/internal/executions/{eid_lp}/status",
        headers={"Authorization": f"Bearer {tok_lp}"},
        json={"status": "paused"},
    )
    assert r_lp_park.status_code == 200 and r_lp_park.json()["status"] == "paused"

    # ExecutionStatusSnapshot.from_dict parses active_wait_id cleanly.
    parsed_snap = ExecutionStatusSnapshot.from_dict(
        {"execution_id": eid, "status": "waiting_human", "fencing_epoch": 1, "active_wait_id": "w-http-1"}
    )
    assert parsed_snap.active_wait_id == "w-http-1"
    client.close()
    retry_client.close()
    match_client.close()


def test_orchestrator_worker_paused_and_waiting_human_outcomes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """orchestrator_worker reports paused or promotes to waiting_human when an active wait exists, exiting 0."""
    store = SqliteExecutionStore(tmp_path / "executions.db")
    ev_db = tmp_path / "evidence.db"

    run_counter = {"n": 0}

    class _FakePausedOutcome:
        status = "paused"
        error = None

        def __init__(self, run_id: str) -> None:
            self.run_id = run_id

        def to_dict(self) -> dict[str, Any]:
            return {"status": "paused", "run_id": self.run_id}

    class _FakeSingleRunExecutor:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            pass

        def execute_sync(self) -> _FakePausedOutcome:
            run_counter["n"] += 1
            return _FakePausedOutcome(f"run-pause-{run_counter['n']}")

    monkeypatch.setattr("provrun.orchestrator_worker.SingleRunExecutor", _FakeSingleRunExecutor)
    monkeypatch.setattr("provrun.orchestrator_worker.Catalog.open", lambda *_a, **_kw: object())

    run_doc = {
        "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "alice"},
        "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
    }

    # Case 1: paused with no active wait -> status='paused', exit 0
    eid_p = _seed(store, status="running", event_log_path=str(tmp_path / "w_pause.jsonl"))
    store.acquire_lease(eid_p, attempt_id="att-1", worker_node_id="n1")
    payload_p = tmp_path / "payload_p.json"
    payload_p.write_text(
        json.dumps(
            {
                "execution_id": eid_p,
                "kind": "single_run",
                "executions_db": str(tmp_path / "executions.db"),
                "event_log_path": str(tmp_path / "w_pause.jsonl"),
                "result_path": str(tmp_path / "res_p.json"),
                "payload": {
                    "run_file": run_doc,
                    "runs_root": str(tmp_path / "runs"),
                    "store_url": f"sqlite:///{ev_db}",
                },
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv(FENCING_EPOCH_ENV, "1")
    monkeypatch.delenv(CONTROL_URL_ENV, raising=False)
    monkeypatch.delenv(CONTROL_TOKEN_FILE_ENV, raising=False)
    assert run_worker_payload(payload_p) == 0
    h_p = store.get(eid_p)
    assert h_p is not None and h_p.status == "paused"

    # Case 2: paused with active wait in store -> promoted to status='waiting_human', exit 0
    eid_wh = _seed(store, status="running", event_log_path=str(tmp_path / "w_wh.jsonl"))
    store.acquire_lease(eid_wh, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_wh, wait_id="w-worker-1"))
    payload_wh = tmp_path / "payload_wh.json"
    payload_wh.write_text(
        json.dumps(
            {
                "execution_id": eid_wh,
                "kind": "single_run",
                "executions_db": str(tmp_path / "executions.db"),
                "event_log_path": str(tmp_path / "w_wh.jsonl"),
                "result_path": str(tmp_path / "res_wh.json"),
                "payload": {
                    "run_file": run_doc,
                    "runs_root": str(tmp_path / "runs"),
                    "store_url": f"sqlite:///{ev_db}",
                },
            }
        ),
        encoding="utf-8",
    )
    assert run_worker_payload(payload_wh) == 0
    h_wh = store.get(eid_wh)
    assert h_wh is not None and h_wh.status == "waiting_human"

    # Case 3: transient reporter.get() failure after pause returns 1 without failing execution or cancelling wait.
    eid_err = _seed(store, status="running", event_log_path=str(tmp_path / "w_err.jsonl"))
    store.acquire_lease(eid_err, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_err, wait_id="w-worker-transient"))
    payload_err = tmp_path / "payload_err.json"
    payload_err.write_text(
        json.dumps(
            {
                "execution_id": eid_err,
                "kind": "single_run",
                "executions_db": str(tmp_path / "executions.db"),
                "event_log_path": str(tmp_path / "w_err.jsonl"),
                "result_path": str(tmp_path / "res_err.json"),
                "payload": {
                    "run_file": run_doc,
                    "runs_root": str(tmp_path / "runs"),
                    "store_url": f"sqlite:///{ev_db}",
                },
            }
        ),
        encoding="utf-8",
    )

    class _TransientGetReporter(SqliteExecutionReporter):
        def get(self, execution_id: str) -> ExecutionStatusSnapshot | None:
            raise ProvrunError("transient 503 on GET")

    monkeypatch.setattr(
        "provrun.orchestrator_worker.build_execution_reporter",
        lambda **_kw: _TransientGetReporter(store, fencing_epoch=1),
    )
    assert run_worker_payload(payload_err) == 1
    h_err = store.get(eid_err)
    assert h_err is not None and h_err.status == "running"
    w_err = store.get_wait("w-worker-transient")
    assert w_err is not None and w_err.status == "active"


def test_job_supervisor_parked_states_fenced_launch_and_stale_watcher(tmp_path: Path) -> None:
    """Verify _is_current_attempt_epoch and JobSupervisor parked/fenced/stale-epoch/cancel/shutdown behavior."""
    store = SqliteExecutionStore(tmp_path / "executions.db")
    work_dir = tmp_path / "work"
    runs_dir = tmp_path / "runs"
    ev_db = tmp_path / "evidence.db"
    orch = LocalProcessOrchestrator(store, work_dir=work_dir / "execs")
    sup = JobSupervisor(store, work_dir=work_dir, evidence_db=ev_db, runs_root=runs_dir, orchestrator=orch)

    # 1. _exec_dir rejects traversal
    with pytest.raises(ProvuiError, match="invalid execution_id"):
        sup._exec_dir("bad..exec")

    # 2. _is_current_attempt_epoch checks None (lease-less vs newly leased!), matching, stale, mid-recovery, legacy.
    eid_ep = _seed(store, status="running")
    assert _is_current_attempt_epoch(store, eid_ep, None) is True
    assert _is_current_attempt_epoch(store, eid_ep, 1) is True
    store.acquire_lease(eid_ep, attempt_id="att-1", worker_node_id="n1")
    assert _is_current_attempt_epoch(store, eid_ep, None) is False
    assert _is_current_attempt_epoch(store, eid_ep, 1) is True
    assert _is_current_attempt_epoch(store, eid_ep, 2) is False
    store.claim_recovery_lease(eid_ep, expected_fencing_epoch=1, recovery_attempt_id="rec", worker_node_id="n2")
    assert _is_current_attempt_epoch(store, eid_ep, 2) is False

    class _NoLeaseStore(SqliteExecutionStore):
        def get_lease(self, execution_id: str) -> Any:
            raise NotImplementedError("legacy")

    assert _is_current_attempt_epoch(_NoLeaseStore(tmp_path / "executions.db"), eid_ep, 1) is True

    class _FakeProc:
        def __init__(self, rc: int = 0, release_event: threading.Event | None = None) -> None:
            self.pid = None
            self.rc = rc
            self.terminated = False
            self._ev = release_event

        def terminate(self) -> None:
            self.terminated = True

        def wait(self, timeout: float | None = None) -> int:
            del timeout
            if self._ev is not None:
                self._ev.wait(timeout=2.0)
            return self.rc

    # 3. _watch_process preserves parked status (no done frame) and ignores stale-epoch exit without releasing leases.
    eid_park = _seed(store, status="running", event_log_path=str(work_dir / "p_stream.jsonl"))
    stream_park = work_dir / "p_stream.jsonl"
    stream_park.parent.mkdir(parents=True, exist_ok=True)
    stream_park.touch()
    store.acquire_lease(eid_park, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_park, reason="pause")
    proc_park = _FakeProc(rc=0)
    sup._procs[eid_park] = proc_park  # type: ignore[assignment] - test stub proc
    sup._watch_process(eid_park, proc_park, stream_park)  # type: ignore[arg-type] - test stub proc
    assert store.get(eid_park).status == "paused"  # type: ignore[union-attr] - stayed parked
    assert stream_park.read_text(encoding="utf-8") == ""

    # Stale epoch watcher exit: execution resumed to epoch 2 before epoch 1 proc exits -> ignored cleanly!
    eid_stale = _seed(store, status="running", event_log_path=str(work_dir / "stale.jsonl"))
    stream_stale = work_dir / "stale.jsonl"
    stream_stale.touch()
    store.acquire_lease(eid_stale, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_stale)
    store.prepare_resume(eid_stale)
    store.claim_next_queued(orchestrator_name="local_process", max_concurrent=10)
    released_eids: list[str] = []
    orig_release = sup._release_orchestrator_leases
    sup._release_orchestrator_leases = lambda target: released_eids.append(target)  # type: ignore[method-assign] - spy
    proc_old = _FakeProc(rc=1)
    proc_new = _FakeProc(rc=0)
    sup._procs[eid_stale] = proc_new  # type: ignore[assignment] - live epoch 2 proc
    sup._watch_process(eid_stale, proc_old, stream_stale, attempt_epoch=1)  # type: ignore[arg-type] - stale epoch 1
    assert store.get(eid_stale).status == "running"  # type: ignore[union-attr] - live epoch 2 untouched
    assert released_eids == [] and sup._procs.get(eid_stale) is proc_new
    assert stream_stale.read_text(encoding="utf-8") == ""
    sup._release_orchestrator_leases = orig_release  # type: ignore[method-assign] - restore

    # Stale lease-less watcher (attempt_epoch=None): execution parks and resumes to epoch 2 while old proc runs.
    eid_nl_stale = _seed(store, status="running", event_log_path=str(work_dir / "nl_stale.jsonl"))
    stream_nl_stale = work_dir / "nl_stale.jsonl"
    stream_nl_stale.touch()

    class _ResumeDuringWaitProc(_FakeProc):
        def wait(self, timeout: float | None = None) -> int:
            del timeout
            store.park_execution(eid_nl_stale)
            store.prepare_resume(eid_nl_stale)
            store.claim_next_queued(orchestrator_name="local_process", max_concurrent=10)
            return 1

    proc_nl_old = _ResumeDuringWaitProc(rc=1)
    sup._procs[eid_nl_stale] = proc_nl_old  # type: ignore[assignment] - stub
    sup._watch_process(eid_nl_stale, proc_nl_old, stream_nl_stale, attempt_epoch=None)  # type: ignore[arg-type] - stub
    assert store.get(eid_nl_stale).status == "running"  # type: ignore[union-attr] - resumed epoch 2 preserved
    assert store.get_lease(eid_nl_stale).fencing_epoch == 2  # type: ignore[union-attr] - lease at epoch 2
    assert stream_nl_stale.read_text(encoding="utf-8") == ""

    # Stale lease-less watcher where resume to epoch 2 commits BEFORE _watch_process(attempt_epoch=None) starts!
    eid_nl_pre = _seed(store, status="running", event_log_path=str(work_dir / "nl_pre.jsonl"))
    stream_nl_pre = work_dir / "nl_pre.jsonl"
    stream_nl_pre.touch()
    store.park_execution(eid_nl_pre)
    store.prepare_resume(eid_nl_pre)
    store.claim_next_queued(orchestrator_name="local_process", max_concurrent=10)
    proc_nl_pre = _FakeProc(rc=1)
    sup._procs[eid_nl_pre] = proc_nl_pre  # type: ignore[assignment] - stub
    sup._watch_process(eid_nl_pre, proc_nl_pre, stream_nl_pre, attempt_epoch=None)  # type: ignore[arg-type] - stub
    assert store.get(eid_nl_pre).status == "running"  # type: ignore[union-attr] - epoch 2 not adopted/clobbered
    assert store.get_lease(eid_nl_pre).fencing_epoch == 2  # type: ignore[union-attr] - lease still epoch 2
    assert stream_nl_pre.read_text(encoding="utf-8") == ""

    # TOCTOU: lease acquired AFTER _is_current_attempt_epoch() returns True and right BEFORE transition_status()!
    eid_nl_toctou = _seed(store, status="running", event_log_path=str(work_dir / "nl_toctou.jsonl"))
    stream_nl_toctou = work_dir / "nl_toctou.jsonl"
    stream_nl_toctou.touch()
    proc_nl_toctou = _FakeProc(rc=1)
    sup._procs[eid_nl_toctou] = proc_nl_toctou  # type: ignore[assignment] - stub
    orig_trans_w = store.transition_status
    seen_require_no_lease: list[bool] = []

    def _race_acquire_before_trans(target_eid: str, target_st: str, **kw: Any) -> tuple[ExecutionHandle | None, bool]:
        if target_eid == eid_nl_toctou:
            seen_require_no_lease.append(bool(kw.get("require_no_lease")))
            store.acquire_lease(eid_nl_toctou, attempt_id="att-race", worker_node_id="n9")
        return orig_trans_w(target_eid, target_st, **kw)

    store.transition_status = _race_acquire_before_trans  # type: ignore[method-assign] - race simulation
    try:
        sup._watch_process(eid_nl_toctou, proc_nl_toctou, stream_nl_toctou, attempt_epoch=None)  # type: ignore[arg-type]
    finally:
        store.transition_status = orig_trans_w  # type: ignore[method-assign] - restore
    assert seen_require_no_lease == [True]
    assert store.get(eid_nl_toctou).status == "running"  # type: ignore[union-attr] - require_no_lease blocked overwrite
    assert stream_nl_toctou.read_text(encoding="utf-8") == ""

    # _watch_process handles legacy store get_lease() NotImplementedError and cancelled parked row.
    eid_canc_w = _seed(store, status="running", event_log_path=str(work_dir / "cw.jsonl"))
    stream_cw = work_dir / "cw.jsonl"
    stream_cw.touch()
    store.acquire_lease(eid_canc_w, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_canc_w)
    store.mark_cancel_requested(eid_canc_w)
    proc_cw = _FakeProc(rc=0)
    sup._procs[eid_canc_w] = proc_cw  # type: ignore[assignment] - stub
    sup._watch_process(eid_canc_w, proc_cw, stream_cw, attempt_epoch=1)  # type: ignore[arg-type] - stub
    assert store.get(eid_canc_w).status == "cancelled"  # type: ignore[union-attr] - cancelled
    assert "done" in stream_cw.read_text(encoding="utf-8")

    # Legacy store without get_lease() in _watch_process
    legacy_sup = JobSupervisor(
        _NoLeaseStore(tmp_path / "executions.db"),
        work_dir=work_dir,
        evidence_db=ev_db,
        runs_root=runs_dir,
        orchestrator=orch,
    )
    eid_leg_w = _seed(store, status="running", event_log_path=str(work_dir / "legw.jsonl"))
    stream_leg = work_dir / "legw.jsonl"
    stream_leg.touch()
    p_leg = _FakeProc(rc=0)
    legacy_sup._procs[eid_leg_w] = p_leg  # type: ignore[assignment] - stub
    legacy_sup._watch_process(eid_leg_w, p_leg, stream_leg)  # type: ignore[arg-type] - stub
    assert store.get(eid_leg_w).status == "completed"  # type: ignore[union-attr] - completed
    eid_leg_w2 = _seed(store, status="running", event_log_path=str(work_dir / "legw2.jsonl"))
    stream_leg2 = work_dir / "legw2.jsonl"
    stream_leg2.touch()
    p_leg2 = _FakeProc(rc=0)
    legacy_sup._procs[eid_leg_w2] = p_leg2  # type: ignore[assignment] - stub
    legacy_sup._watch_process(eid_leg_w2, p_leg2, stream_leg2, attempt_epoch=None)  # type: ignore[arg-type] - stub
    assert store.get(eid_leg_w2).status == "completed"  # type: ignore[union-attr] - completed without lease support

    # 4. _launch_claimed: ExecutionFencedError when cancel_requested=True cancels & writes done; also lost transition.
    eid_fl = _seed(
        store,
        status="queued",
        metadata={"source": "provui", "queued_for_dispatch": 1, "cancel_requested": True, "payload_path": "x"},
        event_log_path=str(work_dir / "fl.jsonl"),
    )
    (work_dir / "fl.jsonl").touch()

    def _fenced_launch(*_a: Any, **_kw: Any) -> Any:
        raise ExecutionFencedError("fenced")

    orig_launch = orch.launch_claimed
    orch.launch_claimed = _fenced_launch  # type: ignore[method-assign] - test stub
    h_fl = store.get(eid_fl)
    assert h_fl is not None
    with sup._lock:
        assert sup._spawn_locked(h_fl) is False
    assert store.get(eid_fl).status == "cancelled"  # type: ignore[union-attr] - cancelled on fenced launch
    assert "done" in (work_dir / "fl.jsonl").read_text(encoding="utf-8")

    # ExecutionFencedError when cancel_requested=False leaves a parked row untouched with NO done frame!
    eid_fl_nc = _seed(
        store,
        status="running",
        metadata={"source": "provui", "payload_path": "x"},
        event_log_path=str(work_dir / "fl_nc.jsonl"),
    )
    (work_dir / "fl_nc.jsonl").touch()
    store.acquire_lease(eid_fl_nc, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_fl_nc)
    h_fl_nc = store.get(eid_fl_nc)
    assert h_fl_nc is not None
    with sup._lock:
        assert sup._spawn_locked(h_fl_nc) is False
    assert store.get(eid_fl_nc).status == "paused"  # type: ignore[union-attr] - untouched parked row
    assert (work_dir / "fl_nc.jsonl").read_text(encoding="utf-8") == ""

    # Lost transition on parked row with cancel_requested=False leaves parked with NO done frame!
    eid_lost_park = _seed(
        store,
        status="running",
        metadata={"source": "provui", "payload_path": "x"},
        event_log_path=str(work_dir / "lost_park.jsonl"),
    )
    (work_dir / "lost_park.jsonl").touch()
    store.acquire_lease(eid_lost_park, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_lost_park)
    h_lp_nc = store.get(eid_lost_park)
    assert h_lp_nc is not None
    lost_park_proc = _FakeProc(rc=0)
    orch.launch_claimed = lambda *_a, **_kw: (lost_park_proc, h_lp_nc, False)  # type: ignore[method-assign] - stub
    with sup._lock:
        assert sup._spawn_locked(h_lp_nc) is False
    assert lost_park_proc.terminated is True
    assert store.get(eid_lost_park).status == "paused"  # type: ignore[union-attr] - stayed parked
    assert (work_dir / "lost_park.jsonl").read_text(encoding="utf-8") == ""

    # Lost transition on already-terminal row preserves terminal status and emits done frame!
    eid_lost_term = _seed(
        store,
        status="completed",
        metadata={"source": "provui", "payload_path": "x"},
        event_log_path=str(work_dir / "lost_term.jsonl"),
    )
    (work_dir / "lost_term.jsonl").touch()
    h_lt = store.get(eid_lost_term)
    assert h_lt is not None
    lost_term_proc = _FakeProc(rc=0)
    orch.launch_claimed = lambda *_a, **_kw: (lost_term_proc, h_lt, False)  # type: ignore[method-assign] - stub
    with sup._lock:
        assert sup._spawn_locked(h_lt) is False
    assert lost_term_proc.terminated is True
    assert store.get(eid_lost_term).status == "completed"  # type: ignore[union-attr] - stayed completed
    assert '"status": "completed"' in (work_dir / "lost_term.jsonl").read_text(encoding="utf-8")

    # Successful _spawn_locked() extracts fencing_epoch from updated.metadata (or get_lease()) and passes it!
    eid_ok_spawn = _seed(
        store,
        status="running",
        metadata={"source": "provui", "payload_path": "x", "fencing_epoch": 3},
        event_log_path=str(work_dir / "ok_spawn.jsonl"),
    )
    (work_dir / "ok_spawn.jsonl").touch()
    h_ok_sp = store.get(eid_ok_spawn)
    assert h_ok_sp is not None
    seen_watch_epochs: list[int | None] = []
    watch_done = threading.Event()
    orig_watch = sup._watch_process

    def _spy_watch(eid_w: str, proc_w: Any, sp_w: Path, *, attempt_epoch: int | None = None) -> None:
        del eid_w, proc_w, sp_w
        seen_watch_epochs.append(attempt_epoch)
        watch_done.set()

    sup._watch_process = _spy_watch  # type: ignore[method-assign] - spy
    orch.launch_claimed = lambda *_a, **_kw: (_FakeProc(rc=0), h_ok_sp, True)  # type: ignore[method-assign] - stub
    with sup._lock:
        assert sup._spawn_locked(h_ok_sp) is True
    assert watch_done.wait(timeout=2.0) and seen_watch_epochs == [3]
    sup._procs.pop(eid_ok_spawn, None)

    # Also cover _spawn_locked() reading get_lease() when metadata omits fencing_epoch, plus legacy store fallback.
    eid_lease_sp = _seed(
        store,
        status="running",
        metadata={"source": "provui", "payload_path": "x"},
        event_log_path=str(work_dir / "lease_sp.jsonl"),
    )
    (work_dir / "lease_sp.jsonl").touch()
    store.acquire_lease(eid_lease_sp, attempt_id="att-1", worker_node_id="n1")
    h_lease_sp = store.get(eid_lease_sp)
    assert h_lease_sp is not None
    h_lease_stripped = ExecutionHandle(**{**h_lease_sp.__dict__, "metadata": {"source": "provui", "payload_path": "x"}})
    watch_done.clear()
    orch.launch_claimed = lambda *_a, **_kw: (_FakeProc(rc=0), h_lease_stripped, True)  # type: ignore[method-assign]
    with sup._lock:
        assert sup._spawn_locked(h_lease_stripped) is True
    assert watch_done.wait(timeout=2.0) and seen_watch_epochs == [3, 1]
    sup._procs.pop(eid_lease_sp, None)

    watch_done.clear()
    legacy_sup._watch_process = _spy_watch  # type: ignore[method-assign] - spy
    with legacy_sup._lock:
        assert legacy_sup._spawn_locked(h_lease_stripped) is True
    assert watch_done.wait(timeout=2.0) and seen_watch_epochs == [3, 1, None]
    legacy_sup._procs.pop(eid_lease_sp, None)
    sup._watch_process = orig_watch  # type: ignore[method-assign] - restore

    # Lost transition with cancel_requested on parked row terminates spawned proc and cancels via allow_from_parked=True
    eid_lost = _seed(
        store,
        status="running",
        metadata={"source": "provui", "payload_path": "x"},
        event_log_path=str(work_dir / "lost.jsonl"),
    )
    (work_dir / "lost.jsonl").touch()
    store.acquire_lease(eid_lost, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_lost)
    store.mark_cancel_requested(eid_lost)
    lost_proc = _FakeProc(rc=0)
    h_lost = store.get(eid_lost)
    assert h_lost is not None
    orch.launch_claimed = lambda *_a, **_kw: (lost_proc, h_lost, False)  # type: ignore[method-assign] - stub
    with sup._lock:
        assert sup._spawn_locked(h_lost) is False
    assert lost_proc.terminated is True
    assert store.get(eid_lost).status == "cancelled"  # type: ignore[union-attr] - cancelled
    assert "done" in (work_dir / "lost.jsonl").read_text(encoding="utf-8")
    orch.launch_claimed = orig_launch  # type: ignore[method-assign] - restore

    # 5. _cancel_local_proc cancels parked rows cleanly, while shutdown() preserves durably parked rows & active waits
    # (even with a live _watch_process thread!) AND fences stale epochs from cancelling resumed attempts!
    eid_clp = _seed(store, status="running", event_log_path=str(work_dir / "clp.jsonl"))
    (work_dir / "clp.jsonl").touch()
    store.acquire_lease(eid_clp, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_clp)
    h_clp = store.get(eid_clp)
    assert h_clp is not None
    clp_res = sup._cancel_local_proc(eid_clp, h_clp, _FakeProc(rc=0))  # type: ignore[arg-type] - stub
    assert clp_res.status == "cancelled" and "done" in (work_dir / "clp.jsonl").read_text(encoding="utf-8")

    class _BlockingProc:
        """Minimal stub process whose wait() unblocks when terminate() is called."""

        def __init__(self, rc: int = 0) -> None:
            self.pid = 0
            self._rc = rc
            self.terminated = False
            self._ev = threading.Event()

        def terminate(self) -> None:
            self.terminated = True
            self._ev.set()

        def wait(self, timeout: float | None = None) -> int:
            self._ev.wait(timeout=timeout)
            return self._rc

    # (a) Parked execution with active wait and LIVE _watch_process thread survives shutdown() untouched.
    eid_sd = _seed(store, status="running", event_log_path=str(work_dir / "sd.jsonl"))
    (work_dir / "sd.jsonl").touch()
    store.acquire_lease(eid_sd, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_sd, wait_id="w-sd-1"))
    store.park_execution(eid_sd)
    sd_proc = _BlockingProc(rc=0)
    sup._procs[eid_sd] = sd_proc  # type: ignore[assignment] - stub
    sup._proc_epochs[eid_sd] = 1
    sd_watch = threading.Thread(
        target=sup._watch_process, args=(eid_sd, sd_proc, work_dir / "sd.jsonl"), kwargs={"attempt_epoch": 1}
    )
    sd_watch.start()

    # (b) Stale epoch-1 proc in _procs after execution parked, resumed, and claimed at epoch 2 must NOT cancel epoch 2!
    eid_sd_stale = _seed(store, status="running", event_log_path=str(work_dir / "sd_stale.jsonl"))
    (work_dir / "sd_stale.jsonl").touch()
    store.acquire_lease(eid_sd_stale, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_sd_stale)
    store.prepare_resume(eid_sd_stale)
    claimed_sd = store.claim_next_queued(orchestrator_name="local_process", max_concurrent=10)
    assert claimed_sd is not None and claimed_sd.execution_id == eid_sd_stale
    sd_stale_proc = _BlockingProc(rc=0)
    sup._procs[eid_sd_stale] = sd_stale_proc  # type: ignore[assignment] - stub
    sup._proc_epochs[eid_sd_stale] = 1

    # (c) Active leased running execution (with live _watch_process) + active unleased running execution are cancelled.
    eid_sd_leased = _seed(store, status="running", event_log_path=str(work_dir / "sd_leased.jsonl"))
    (work_dir / "sd_leased.jsonl").touch()
    store.acquire_lease(eid_sd_leased, attempt_id="att-1", worker_node_id="n1")
    sd_leased_proc = _BlockingProc(rc=0)
    sup._procs[eid_sd_leased] = sd_leased_proc  # type: ignore[assignment] - stub
    sup._proc_epochs[eid_sd_leased] = 1
    sd_leased_watch = threading.Thread(
        target=sup._watch_process,
        args=(eid_sd_leased, sd_leased_proc, work_dir / "sd_leased.jsonl"),
        kwargs={"attempt_epoch": 1},
    )
    sd_leased_watch.start()

    eid_sd_run = _seed(store, status="running", event_log_path=str(work_dir / "sd_run.jsonl"))
    (work_dir / "sd_run.jsonl").touch()
    sd_run_proc = _BlockingProc(rc=0)
    sup._procs[eid_sd_run] = sd_run_proc  # type: ignore[assignment] - stub
    # Direct _watch_process check on shutdown flag to guarantee the `elif is_shutdown:` branch is deterministically hit.
    eid_sd_wbranch = _seed(store, status="running", event_log_path=str(work_dir / "sd_wb.jsonl"))
    (work_dir / "sd_wb.jsonl").touch()
    sup._shutting_down.add(eid_sd_wbranch)
    sup._watch_process(eid_sd_wbranch, _FakeProc(rc=0), work_dir / "sd_wb.jsonl", attempt_epoch=None)  # type: ignore[arg-type] - stub
    wb_after = store.get(eid_sd_wbranch)
    assert wb_after is not None and wb_after.status == "cancelled" and wb_after.error == "server shutting down"

    sup.shutdown()
    sd_watch.join(timeout=2.0)
    sd_leased_watch.join(timeout=2.0)
    assert not sd_watch.is_alive() and not sd_leased_watch.is_alive()
    assert sd_proc.terminated is True and sd_stale_proc.terminated is True
    assert sd_leased_proc.terminated is True and sd_run_proc.terminated is True
    assert store.get(eid_sd).status == "waiting_human"  # type: ignore[union-attr] - shutdown preserves parked row
    assert store.get_wait("w-sd-1").status == "active"  # type: ignore[union-attr] - shutdown preserves active wait
    assert (work_dir / "sd.jsonl").read_text(encoding="utf-8") == ""
    assert store.get(eid_sd_stale).status == "running"  # type: ignore[union-attr] - stale epoch 1 did not cancel ep 2
    assert (work_dir / "sd_stale.jsonl").read_text(encoding="utf-8") == ""
    assert store.get(eid_sd_leased).status == "cancelled"  # type: ignore[union-attr] - leased active cancelled
    assert "done" in (work_dir / "sd_leased.jsonl").read_text(encoding="utf-8")
    assert store.get(eid_sd_run).status == "cancelled"  # type: ignore[union-attr] - unleased active cancelled
    assert "done" in (work_dir / "sd_run.jsonl").read_text(encoding="utf-8")

    # (d) Legacy store without get_lease() still cancels cleanly on shutdown().
    eid_sd_leg = _seed(store, status="running", event_log_path=str(work_dir / "sd_leg.jsonl"))
    (work_dir / "sd_leg.jsonl").touch()
    leg_sd_proc = _FakeProc(rc=0)
    legacy_sup._procs[eid_sd_leg] = leg_sd_proc  # type: ignore[assignment] - stub
    legacy_sup.shutdown()
    assert leg_sd_proc.terminated is True and store.get(eid_sd_leg).status == "cancelled"  # type: ignore[union-attr] - legacy shutdown

    # 6. cancel_execution() writes NO done frame when orchestrator.cancel() returns a non-terminal/parked handle.
    eid_ce = _seed(
        store,
        status="running",
        metadata={"source": "provui"},
        event_log_path=str(work_dir / "ce_nonterm.jsonl"),
    )
    (work_dir / "ce_nonterm.jsonl").touch()
    store.acquire_lease(eid_ce, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_ce)
    parked_ce_h = store.get(eid_ce)
    assert parked_ce_h is not None
    orig_cancel = orch.cancel

    async def _non_terminal_cancel(_eid: str) -> ExecutionHandle:
        return parked_ce_h

    orch.cancel = _non_terminal_cancel  # type: ignore[method-assign] - stub returning parked handle
    ce_res = asyncio.run(sup.cancel_execution(eid_ce))
    orch.cancel = orig_cancel  # type: ignore[method-assign] - restore
    assert ce_res is not None and ce_res.status == "paused"
    assert (work_dir / "ce_nonterm.jsonl").read_text(encoding="utf-8") == ""
