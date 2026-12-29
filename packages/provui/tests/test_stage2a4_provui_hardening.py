"""Tests for Stage 2 PR 2A-4 provui hardening: internal API bounds/501/confinement, JobSupervisor, and worker env."""

from __future__ import annotations

import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from provrun import ExecutionHandle, SqliteExecutionStore
from provui.internal_executions_api import internal_executions_api_router
from provui.jobs import JobSupervisor, _append_done_if_missing, _append_parked_event_if_missing
from provui.worker import _execute_tour_job


class _LegacyStoreNoDurability(SqliteExecutionStore):
    """ExecutionStore raising NotImplementedError on Stage 2 durability writers."""

    def record_checkpoint(self, checkpoint: Any) -> Any:
        raise NotImplementedError("legacy store has no checkpoints")

    def upsert_effect(self, effect: Any) -> Any:
        raise NotImplementedError("legacy store has no effects")

    def open_wait(self, wait: Any) -> Any:
        raise NotImplementedError("legacy store has no waits")


def test_internal_api_bounds_501_and_status_log_confinement(tmp_path: Path) -> None:
    """Verify int64 bounds (400), NotImplementedError (501), and JobSupervisor confinement on terminal POST /status."""
    legacy_store = _LegacyStoreNoDurability(tmp_path / "legacy.db")
    eid = "exec-20261229T000040Z-api40001"
    outside_log = tmp_path / "outside.ndjson"
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    legacy_store.upsert(
        ExecutionHandle(
            execution_id=eid,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            run_ids=(),
            requested_by="tester",
            event_log_path=str(outside_log),
            started_at="2026-01-01T00:00:00.000000Z",
        )
    )
    tok = legacy_store.mint_worker_token(eid)
    headers = {"Authorization": f"Bearer {tok}"}

    app = FastAPI()
    app.state.execution_store = legacy_store
    app.state.job_supervisor = SimpleNamespace(execution_store=legacy_store, allowed_log_roots=lambda: (work_dir,))
    app.include_router(internal_executions_api_router())
    client = TestClient(app)

    huge = (1 << 63) + 5
    # Out-of-range int64 fencing_epoch / step_seq / journal_seq -> HTTP 400!
    assert (
        client.post(
            f"/api/v1/internal/executions/{eid}/heartbeat", json={"fencing_epoch": huge}, headers=headers
        ).status_code
        == 400
    )
    assert (
        client.post(
            f"/api/v1/internal/executions/{eid}/checkpoints",
            json={
                "fencing_epoch": 1,
                "attempt_id": "a1",
                "run_id": "r1",
                "backend_kind": "pydantic_ai",
                "step_seq": huge,
            },
            headers=headers,
        ).status_code
        == 400
    )
    assert (
        client.post(
            f"/api/v1/internal/executions/{eid}/checkpoints",
            json={
                "fencing_epoch": 1,
                "attempt_id": "a1",
                "run_id": "r1",
                "backend_kind": "pydantic_ai",
                "step_seq": 0,
                "journal_seq": huge,
            },
            headers=headers,
        ).status_code
        == 400
    )
    assert (
        client.post(
            f"/api/v1/internal/executions/{eid}/waits",
            json={
                "fencing_epoch": 1,
                "wait_id": "w1",
                "attempt_id": "a1",
                "run_id": "r1",
                "step_seq": huge,
                "kind": "approval",
                "prompt_text": "ok?",
                "response_schema_json": "{}",
                "requested_by_principal_id": "p1",
                "requested_by_actor": "tester",
            },
            headers=headers,
        ).status_code
        == 400
    )

    # NotImplementedError on /checkpoints, /effects, /waits -> HTTP 501!
    assert (
        client.post(
            f"/api/v1/internal/executions/{eid}/checkpoints",
            json={"fencing_epoch": 1, "attempt_id": "a1", "run_id": "r1", "backend_kind": "pydantic_ai", "step_seq": 0},
            headers=headers,
        ).status_code
        == 501
    )
    assert (
        client.post(
            f"/api/v1/internal/executions/{eid}/effects",
            json={
                "fencing_epoch": 1,
                "effect_key": "k1",
                "attempt_id": "a1",
                "server_uri": "mcp://s/t",
                "tool_name": "t",
                "semantics": "idempotent_with_key",
                "status": "started",
                "request_sha256": "a" * 64,
            },
            headers=headers,
        ).status_code
        == 501
    )
    assert (
        client.post(
            f"/api/v1/internal/executions/{eid}/waits",
            json={
                "fencing_epoch": 1,
                "wait_id": "w1",
                "attempt_id": "a1",
                "run_id": "r1",
                "kind": "approval",
                "prompt_text": "ok?",
                "response_schema_json": "{}",
                "requested_by_principal_id": "p1",
                "requested_by_actor": "tester",
            },
            headers=headers,
        ).status_code
        == 501
    )

    # Terminal POST /status refuses to write done frame outside allowed_log_roots()!
    r_st = client.post(
        f"/api/v1/internal/executions/{eid}/status",
        json={"status": "completed", "exit_code": 0},
        headers=headers,
    )
    assert r_st.status_code == 200
    assert not outside_log.exists()


def test_jobs_mkdir_oserror_spawn_lease_guard_and_tour_strip_epoch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify OSError guard on mkdir, _spawn_locked lease guard when transitioned=False, and tour_strip_env."""
    # 1. _append_done_if_missing and _append_parked_event_if_missing tolerate OSError from parent.mkdir()!
    blocker_file = tmp_path / "not_a_dir"
    blocker_file.write_text("x", encoding="utf-8")
    impossible_log = blocker_file / "sub" / "stream.ndjson"
    _append_done_if_missing(impossible_log, status="completed", exit_code=0)
    _append_parked_event_if_missing(
        impossible_log, status="paused", execution_id="exec-x", wait_id=None, park_key="pk-1"
    )
    assert blocker_file.is_file()

    # 2. JobSupervisor._spawn_locked() does NOT call _release_orchestrator_leases(eid) when transitioned=False!
    exec_db = tmp_path / "exec.db"
    store = SqliteExecutionStore(exec_db)
    work_dir = tmp_path / "sup_work"
    released: list[str] = []

    class _FakeProc:
        pid = 99999

        def poll(self) -> int:
            return 0

        def wait(self, timeout: float | None = None) -> int:
            return 0

    class _FakeOrch:
        name = "local_process"

        def storage_roots(self) -> tuple[Path, ...]:
            return (work_dir,)

        def launch_claimed(self, handle: ExecutionHandle, **_kw: Any):
            return _FakeProc(), handle, False

        def release_leases(self, eid: str) -> None:
            released.append(eid)

    sup = JobSupervisor(
        execution_store=store,
        orchestrator=_FakeOrch(),  # type: ignore[arg-type] - minimal stub
        work_dir=work_dir,
        runs_root=tmp_path / "runs",
        evidence_db=tmp_path / "ev.db",
        catalog_config=None,
    )
    eid = "exec-20261229T000040Z-spwn0001"
    (work_dir / eid).mkdir(parents=True, exist_ok=True)
    spec_file = work_dir / eid / "spec.json"
    spec_file.write_text("{}", encoding="utf-8")
    stream_file = work_dir / eid / "stream.ndjson"
    h = ExecutionHandle(
        execution_id=eid,
        kind="single_run",
        orchestrator_name="local_process",
        topology="subprocess",
        status="queued",
        run_ids=(),
        requested_by="tester",
        event_log_path=str(stream_file),
        started_at="2026-01-01T00:00:00.000000Z",
        metadata={"spec_file": str(spec_file)},
    )
    store.upsert(h)
    assert sup._spawn_locked(h) is False
    assert released == []
    after = store.get(eid)
    assert after is not None and after.status == "queued"

    # 3. _execute_tour_job strips PROVRUN_FENCING_EPOCH from tour child_env!
    captured_env: dict[str, str] = {}

    class _StubTourPopen:
        def __init__(self, _cmd: Any, **kw: Any) -> None:
            captured_env.update(kw.get("env") or {})
            self.stdout = iter(())

        def wait(self, timeout: float | None = None) -> int:
            return 0

    tour_script = tmp_path / "repo" / "tours" / "fake.sh"
    tour_script.parent.mkdir(parents=True)
    tour_script.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    eid_t = "exec-20261229T000040Z-tour0001"
    store.upsert(
        ExecutionHandle(
            execution_id=eid_t,
            kind="tour",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            run_ids=(),
            requested_by="tester",
            event_log_path=str(tmp_path / "tour.ndjson"),
            started_at="2026-01-01T00:00:00.000000Z",
        )
    )
    store.acquire_lease(eid_t, attempt_id="att-tour-1", worker_node_id="tour-worker", lease_seconds=60.0)
    monkeypatch.setenv("PROVRUN_FENCING_EPOCH", "1")
    monkeypatch.setattr(
        "provui.worker.get_tour", lambda _tid: SimpleNamespace(id="fake", script="tours/fake.sh", supports_online=False)
    )
    monkeypatch.setattr(subprocess, "Popen", _StubTourPopen)
    rc = _execute_tour_job(
        SimpleNamespace(
            executions_db=str(exec_db),
            execution_id=eid_t,
            stream_file=str(tmp_path / "tour.ndjson"),
            log_file=str(tmp_path / "tour.log"),
            repo_root=str(tmp_path / "repo"),
            scratch_dir=str(tmp_path / "scratch"),
            tour_id="fake",
            online=False,
        )
    )
    assert rc == 0
    assert "PROVRUN_FENCING_EPOCH" not in captured_env
