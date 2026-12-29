"""Phase 0C tests: single-store ExecutionStore + Orchestrator in provui plus example gate."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import SqliteStore, verify_run
from provrun import (
    ExecutionHandle,
    ExecutionPlan,
    LocalProcessOrchestrator,
    RunSettings,
    RuntimeConfig,
    SqliteExecutionStore,
)
from provrun.access import Grant
from provrun.cli import main as provr_main
from provrun.orchestrator import _pid_start_ticks
from provui import (
    AllowAllBroker,
    JobSupervisor,
    PasswordFileAuthProvider,
    add_user,
    create_app,
    create_app_from_env,
    execution_to_public_dict,
)
from provui.broker import ActionRequest
from provui.cli import build_parser, main as provu_main
from provui.jobs import _redact_server_text, _safe_execution_log_path
from provui.jobs_api import _filter_live_item, _sse_frame


def _make_users_file(tmp_path: Path) -> Path:
    users_file = tmp_path / "users.yaml"
    add_user(
        users_file,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice Researcher",
        org="acme",
        roles=["researcher", "systems"],
        password="secret-password-123",
    )
    return users_file


async def _login_headers(client: httpx.AsyncClient) -> dict[str, str]:
    resp = await client.post("/auth/token", json={"username": "alice", "password": "secret-password-123"})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


def _seed_evidence_run(ev_store: SqliteStore, runs_dir: Path, *, rid: str, org: str, exp: str) -> None:
    w = ev_store.open_run(rid, runs_dir / rid)
    w.append(
        json.dumps(
            {
                "run_id": rid,
                "seq": 1,
                "time": "2026-12-09T12:00:00.000000Z",
                "type": "run_created",
                "component": "provrun",
                "actor": "alice@example.com",
                "confidence": "observed",
                "data": {
                    "org": org,
                    "domain": "fin",
                    "env": "prod",
                    "agent": "demo",
                    "experiment_id": exp,
                    "app_uri": f"app://{org}/fin/prod/app1",
                    "project_uri": f"project://{org}/fin/prod/proj1",
                },
            }
        )
    )
    w.seal(
        {
            "run_id": rid,
            "org": org,
            "domain": "fin",
            "env": "prod",
            "actor": "alice@example.com",
            "agent": "demo",
            "status": "completed",
            "experiment_id": exp,
            "app_uri": f"app://{org}/fin/prod/app1",
            "project_uri": f"project://{org}/fin/prod/proj1",
        }
    )
    w.close()


def test_single_store_execution_store_and_supervisor(tmp_path: Path) -> None:
    """JobSupervisor uses executions.db directly with zero jobs.db, atomic queue claim and redaction."""
    # Schema migration check: an older executions.db without log_path/exit_code/result_json migrates cleanly
    old_db = tmp_path / "legacy_exec.db"
    conn = sqlite3.connect(str(old_db))
    conn.execute(
        """
        CREATE TABLE provrun_executions (
            execution_id TEXT PRIMARY KEY,
            kind TEXT NOT NULL,
            orchestrator_name TEXT NOT NULL,
            topology TEXT NOT NULL,
            status TEXT NOT NULL,
            run_ids_json TEXT NOT NULL,
            external_ref TEXT,
            requested_by TEXT NOT NULL,
            event_log_path TEXT,
            started_at TEXT,
            finished_at TEXT,
            error TEXT,
            metadata_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.commit()
    conn.close()
    migrated_store = SqliteExecutionStore(old_db)
    assert migrated_store.count_running() == 0
    assert migrated_store.find_by_run_id("run-missing") is None
    assert migrated_store.attach_run_id("exec-missing", "run-1") is None

    exec_db = tmp_path / "executions.db"
    work_dir = tmp_path / "work"
    ev_db = tmp_path / "evidence.db"
    SqliteStore(ev_db, create=True)

    exec_store = SqliteExecutionStore(exec_db)
    orch = LocalProcessOrchestrator(exec_store, work_dir=work_dir / "executions")

    # Orchestrator-injected store derivation when execution_store=None
    sup_from_orch = JobSupervisor(work_dir=work_dir, evidence_db=ev_db, orchestrator=orch)
    assert sup_from_orch.execution_store is exec_store
    assert sup_from_orch.orchestrator is orch
    assert not (tmp_path / "jobs.db").exists()

    # Default sibling executions.db derivation when evidence_db=None
    sup_default = JobSupervisor(work_dir=tmp_path / "isolated" / "work")
    assert sup_default.execution_store.path == (tmp_path / "isolated" / "executions.db").resolve()

    # Read-only nonexistent store guards
    ro_missing = SqliteExecutionStore(tmp_path / "nope" / "executions.db", create=False)
    assert ro_missing.count_running() == 0
    assert ro_missing.find_by_run_id("run-1") is None
    assert ro_missing.list_reconcilable() == []

    # Public dict redaction omits host paths, PIDs, URIs and secret-like metadata keys
    raw_handle = ExecutionHandle(
        execution_id="exec-20261209T120000Z-deadbeef",
        kind="single_run",
        orchestrator_name="local_process",
        topology="subprocess",
        status="failed",
        run_ids=("run-20261209T120000Z-11223344",),
        external_ref="pid:99999",
        requested_by="alice@example.com",
        event_log_path="/tmp/secret-server-path/events.ndjson",
        log_path="/tmp/secret-server-path/worker.log",
        started_at="2026-12-09T12:00:00.000000Z",
        finished_at="2026-12-09T12:00:01.000000Z",
        exit_code=1,
        result={"detail": f"failed at {work_dir}/x.txt and /srv/secret/r.json"},
        error=(
            "ProveviError: cannot open sqlite:///srv/secret/evidence.db or sqlite:////srv/secret/ev2.db "
            "or '/tmp/my folder/secret.yaml'"
        ),
        metadata={
            "config": "/etc/secret/provcat.yaml",
            "api_key": "sk-never-leak",
            "pid_start_ticks": 123456,
            "run_file": "/srv/secret/run.yaml",
            "evidence_db": str(ev_db),
            "catalog": "/srv/secret/cat.yaml",
            "profile_pin": "profile://acme/fin/dev/base",
            "note": "loaded file:/srv/secret/run.yaml from /home/alice@corp/secret+1/run.yaml via /api/v1/executions",
            "nested": [{"secret_token": "x", "safe": "ok"}],
        },
    )
    pub = execution_to_public_dict(raw_handle, redact_roots=sup_from_orch.redact_roots())
    assert "event_log_path" not in pub
    assert "log_path" not in pub
    assert "external_ref" not in pub
    assert pub["exit_code"] == 1
    assert pub["run_id"] == "run-20261209T120000Z-11223344"
    dumped = json.dumps(pub)
    for forbidden in ("/srv/secret", str(work_dir), "sk-never-leak", "alice@corp", "my folder", "sqlite:///srv"):
        assert forbidden not in dumped
    assert pub["metadata"]["profile_pin"] == "profile://acme/fin/dev/base"
    assert "/api/v1/executions" in pub["metadata"]["note"]
    assert pub["metadata"]["nested"] == [{"safe": "ok"}]
    assert _redact_server_text("PATH=/usr/bin:/srv/secret/bin") == "PATH=<path>:<path>"
    assert _redact_server_text("config:/srv/secret/provcat.yaml") == "config:<path>"
    assert _redact_server_text("app://alpha/fin/prod/app1") == "app://alpha/fin/prod/app1"

    # Enqueue directly in executions.db -> external CLI cancel prevents dispatch() from spawning
    rf_dict = {
        "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "alice@example.com"},
        "agent": {
            "name": "q",
            "backend": "litellm",
            "model": "openai/gpt-4o-mini",
            "prompt": "hi",
            "settings": {"mock_response": "ok"},
        },
    }
    rec = sup_from_orch.enqueue_run(actor="alice@example.com", run_file_dict=rf_dict, dispatch_now=False)
    assert rec.status == "queued"
    assert exec_store.get(rec.execution_id) is not None

    # External cancel marks queued row cancelled; dispatch() never spawns it
    updated_c, transitioned_c = exec_store.transition_status(rec.execution_id, "cancelled", error="cancelled via cli")
    assert transitioned_c and updated_c is not None and updated_c.status == "cancelled"
    assert rec.execution_id not in sup_from_orch.dispatch()

    # Conflicting terminal overwrite is rejected atomically (preserve_terminal / transition_status)
    kept, transitioned_again = exec_store.transition_status(rec.execution_id, "failed", error="late fail")
    assert not transitioned_again and kept is not None and kept.status == "cancelled"
    kept_upsert = exec_store.upsert(
        ExecutionHandle(**{**rec.__dict__, "status": "failed", "error": "late"}),
        preserve_terminal=True,
    )
    assert kept_upsert.status == "cancelled"

    # attach_run_id + find_by_run_id work directly on executions.db
    exec_store.attach_run_id(rec.execution_id, "run-attached-1")
    found = sup_from_orch.find_by_run_id("run-attached-1")
    assert found is not None and found.execution_id == rec.execution_id

    # Spawn failure (missing spec.json for dag_sweep) transitions cleanly to failed
    bad_eid = "exec-20261209T120059Z-bad00001"
    exec_store.upsert(
        ExecutionHandle(
            execution_id=bad_eid,
            kind="dag_sweep",
            orchestrator_name="local_process",
            topology="subprocess",
            status="queued",
            requested_by="alice@example.com",
            started_at="2026-12-09T12:00:59.000000Z",
            metadata={"source": "provui", "queued_for_dispatch": True},
        )
    )
    sup_from_orch.dispatch()
    assert exec_store.get(bad_eid).status == "failed"  # type: ignore[union-attr]

    # tail_log redacts host paths and blocks symlinks/outside-root files
    log_file = work_dir / rec.execution_id / "worker.log"
    log_file.write_text(f"err at {work_dir}/a.py and /srv/secret/key.yaml\n", encoding="utf-8")
    tail = sup_from_orch.tail_log(rec.execution_id)
    assert len(tail) == 1 and "<work>" in tail[0] and "/srv/secret" not in tail[0]

    outside_log = tmp_path.parent / f"outside-tail-{tmp_path.name}.log"
    outside_log.write_text("OUTSIDE_LOG_SECRET\n", encoding="utf-8")
    sym_log = work_dir / "sym.log"
    sym_log.symlink_to(outside_log)
    try:
        sym_eid = "exec-20261209T120105Z-59001122"
        exec_store.upsert(
            ExecutionHandle(
                execution_id=sym_eid,
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="completed",
                log_path=str(sym_log),
                requested_by="alice@example.com",
            )
        )
        assert sup_from_orch.tail_log(sym_eid) == []
    finally:
        outside_log.unlink(missing_ok=True)

    # Orphaned running web AND CLI handles are reconciled uniformly in ONE reconcile() pass
    dead_web_id = "exec-20261209T120100Z-aabb1111"
    dead_web_stream = work_dir / dead_web_id / "stream.jsonl"
    dead_web_stream.parent.mkdir(parents=True, exist_ok=True)
    dead_web_stream.write_text('{"n": 1, "type": "log", "text": "hi"}\n', encoding="utf-8")
    exec_store.upsert(
        ExecutionHandle(
            execution_id=dead_web_id,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            external_ref="pid:99999999",
            event_log_path=str(dead_web_stream),
            requested_by="alice@example.com",
            started_at="2026-12-09T12:01:00.000000Z",
            metadata={"source": "provui"},
        )
    )
    dead_cli_id = "exec-20261209T120101Z-aabb2222"
    exec_store.upsert(
        ExecutionHandle(
            execution_id=dead_cli_id,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            external_ref="pid:99999998",
            requested_by="cli@example.com",
            started_at="2026-12-09T12:01:01.000000Z",
        )
    )
    # Completed run with dead PID must NOT get execution_failed appended on reconcile!
    done_cli_id = "exec-20261209T120102Z-aabb3333"
    done_cli_log = work_dir / f"{done_cli_id}.events.ndjson"
    done_cli_log.write_text('{"type": "execution_completed", "status": "completed"}\n', encoding="utf-8")
    exec_store.upsert(
        ExecutionHandle(
            execution_id=done_cli_id,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="completed",
            external_ref="pid:99999997",
            event_log_path=str(done_cli_log),
            requested_by="cli@example.com",
            started_at="2026-12-09T12:01:02.000000Z",
            finished_at="2026-12-09T12:01:03.000000Z",
        )
    )

    reconciled = sup_from_orch.reconcile()
    rec_ids = {h.execution_id for h in reconciled}
    assert {dead_web_id, dead_cli_id}.issubset(rec_ids)
    assert done_cli_id not in rec_ids
    assert "execution_failed" not in done_cli_log.read_text(encoding="utf-8")
    assert '"type": "done"' in dead_web_stream.read_text(encoding="utf-8")

    # Re-running reconcile() inside an active asyncio loop is idempotent (no duplicate reports)
    async def _reconcile_inside_loop():
        return sup_from_orch.reconcile()

    assert asyncio.run(_reconcile_inside_loop()) == []
    sup_from_orch.shutdown()


@pytest.mark.anyio
async def test_cli_and_web_executions_unified_api_and_security(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Unified /api/v1/executions* exposes CLI & web runs with RBAC, SSE filtering, cancel and reconcile."""
    users_file = _make_users_file(tmp_path)
    ev_db = tmp_path / "evidence.db"
    ev_store = SqliteStore(ev_db, create=True)
    exec_db = tmp_path / "executions.db"
    runs_dir = tmp_path / "runs"

    _seed_evidence_run(ev_store, runs_dir, rid="run-alpha-1", org="alpha", exp="alpha/fin/prod/exp-a")
    _seed_evidence_run(ev_store, runs_dir, rid="run-live-1", org="alpha", exp="alpha/fin/prod/exp-a")
    _seed_evidence_run(ev_store, runs_dir, rid="run-beta-1", org="beta", exp="beta/fin/prod/exp-secret")

    # 1. Execute a real provr CLI run against the shared evidence.db and executions.db
    run_yaml = tmp_path / "cli_run.yaml"
    run_yaml.write_text(
        yaml.safe_dump(
            {
                "run": {
                    "org": "acme",
                    "domain": "demo",
                    "env": "dev",
                    "actor": "cli-user@example.com",
                    "store": f"sqlite:///{ev_db}",
                },
                "agent": {
                    "name": "cli-demo",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "Say hello",
                    "settings": {"mock_response": "Hello from CLI"},
                },
            }
        ),
        encoding="utf-8",
    )
    rc = await asyncio.to_thread(
        provr_main, ["--runs", str(runs_dir), "run", str(run_yaml), "--executions-db", str(exec_db)]
    )
    assert rc == 0

    exec_store = SqliteExecutionStore(exec_db)
    cli_handles = exec_store.list(limit=10)
    assert len(cli_handles) == 1
    cli_eid = cli_handles[0].execution_id

    # Seed NDJSON log with path redaction, malformed seq, injected string/bool n, and >64KiB payload
    ev_log = tmp_path / "executions_work" / f"{cli_eid}.events.ndjson"
    ev_log.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        "",
        "{not-json",
        json.dumps(["not-a-dict"]),
        json.dumps({"n": "1\ndata: injected\n\n", "type": "log", "text": f"running inside {ev_log.parent}/sub"}),
        json.dumps(
            {"n": True, "type": "event", "seq": "not-an-int", "event": "step", "data": {"agent_path": "/input/doc.pdf"}}
        ),
        json.dumps({"type": "text", "text": "secret body text"}),
        json.dumps({"type": "execution_failed", "execution_id": cli_eid, "error": "secret error at /srv/secret/x.py"}),
        json.dumps(
            {
                "type": "step",
                "status": "running",
                "payload": {"response": "secret_resp", "path": "/srv/secret/nested.yaml"},
                "data": {"prompt": "secret_prompt"},
                "args": ["--secret-arg"],
            }
        ),
    ]
    for idx in range(700):
        lines.append(json.dumps({"type": "log", "text": f"chunk-{idx:04d}-" + ("x" * 100)}))
    ev_log.write_text("\n".join(lines) + "\n", encoding="utf-8")
    exec_store.upsert(ExecutionHandle(**{**cli_handles[0].__dict__, "event_log_path": str(ev_log)}))

    # Unit check _filter_live_item & _sse_frame resist bad seq and bool/str n
    assert _filter_live_item({"type": "event", "seq": "bad", "event": "x", "n": True}, "names") is not None
    bad_frame = _sse_frame({"n": "1\ndata: injected\n\n", "type": "log"})
    assert not bad_frame.startswith("id:") and "\ndata:" not in bad_frame
    assert not _sse_frame({"n": True, "type": "log"}).startswith("id:")

    # 2. Spawn live subprocess + in_process + orphan handles to test cancel, 409, and reconcile
    sleeper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
    live_cli_id = "exec-20261209T120500Z-11112222"
    inproc_cli_id = "exec-20261209T120501Z-33334444"
    orphan_alpha_id = "exec-20261209T120502Z-55556666"
    orphan_beta_id = "exec-20261209T120503Z-77778888"
    try:
        exec_store.upsert(
            ExecutionHandle(
                execution_id=live_cli_id,
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                run_ids=("run-live-1",),
                external_ref=f"pid:{sleeper.pid}",
                requested_by="cli-user@example.com",
                started_at="2026-12-09T12:05:00.000000Z",
                metadata={"pid_start_ticks": _pid_start_ticks(sleeper.pid)},
            )
        )
        exec_store.upsert(
            ExecutionHandle(
                execution_id=inproc_cli_id,
                kind="single_run",
                orchestrator_name="local_process",
                topology="in_process",
                status="running",
                external_ref=f"pid:{sleeper.pid}",
                requested_by="cli-user@example.com",
                started_at="2026-12-09T12:05:01.000000Z",
            )
        )
        exec_store.upsert(
            ExecutionHandle(
                execution_id=orphan_alpha_id,
                kind="dag_sweep",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                run_ids=("run-alpha-1",),
                external_ref="pid:99999996",
                requested_by="cli-user@example.com",
                started_at="2026-12-09T12:05:02.000000Z",
            )
        )
        exec_store.upsert(
            ExecutionHandle(
                execution_id=orphan_beta_id,
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                run_ids=("run-beta-1",),
                external_ref="pid:99999995",
                requested_by="cli-user@example.com",
                started_at="2026-12-09T12:05:03.000000Z",
            )
        )

        # Build provui app via create_app_from_env using core PROVEVI_STORE + whitespace PROVUI_EXECUTIONS_DB fallback
        app = create_app_from_env(
            {
                "PROVUI_USERS_FILE": str(users_file),
                "PROVUI_SESSION_SECRET": "a-very-long-session-secret-012345",
                "PROVEVI_STORE": f"sqlite:///{ev_db}",
                "PROVUI_EXECUTIONS_DB": "   ",
                "PROVEVI_EXECUTIONS_DB": str(exec_db),
                "PROVUI_RUNS_ROOT": str(runs_dir),
            }
        )
        assert not (tmp_path / "jobs.db").exists()

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            headers = await _login_headers(client)

            # Legacy /api/v1/jobs routes are gone (404)
            assert (await client.get("/api/v1/jobs", headers=headers)).status_code == 404

            # /system/health reports executions_configured and orchestrator name
            health = await client.get("/api/v1/system/health", headers=headers)
            assert health.status_code == 200
            assert health.json()["executions_configured"] is True
            assert health.json()["orchestrator"] == "local_process"

            # GET /api/v1/executions lists all handles with true running_count
            r_list = await client.get("/api/v1/executions", headers=headers)
            assert r_list.status_code == 200
            body = r_list.json()
            assert body["configured"] is True
            assert body["orchestrator"] == "local_process"
            assert body["running_count"] >= 4
            ids = {e["execution_id"] for e in body["executions"]}
            assert {cli_eid, live_cli_id, inproc_cli_id, orphan_alpha_id, orphan_beta_id}.issubset(ids)
            assert all("event_log_path" not in e and "external_ref" not in e for e in body["executions"])

            # Empty query params treated cleanly as unset; invalid params rejected
            assert (await client.get("/api/v1/executions?status=&kind=", headers=headers)).status_code == 200
            assert (await client.get("/api/v1/executions?status=bogus", headers=headers)).status_code == 400
            assert (await client.get("/api/v1/executions?kind=bogus", headers=headers)).status_code == 400
            assert (await client.get("/api/v1/executions/bad..id", headers=headers)).status_code == 400
            assert (
                await client.get("/api/v1/executions/exec-20260101T000000Z-00000000", headers=headers)
            ).status_code == 404
            assert (
                await client.get("/api/v1/executions/exec-20260101T000000Z-00000000/events", headers=headers)
            ).status_code == 404
            assert (
                await client.get(f"/api/v1/executions/{cli_eid}/events?level=bogus", headers=headers)
            ).status_code == 400
            assert (
                await client.delete("/api/v1/executions/exec-20260101T000000Z-00000000", headers=headers)
            ).status_code == 404

            # GET /api/v1/executions/{cli_eid} includes log_tail
            r_exec = await client.get(f"/api/v1/executions/{cli_eid}", headers=headers)
            assert r_exec.status_code == 200
            assert r_exec.json()["execution"]["status"] == "completed"
            assert r_exec.json()["log_tail"] == []

            # Stream CLI events at names / usage / bodies (checking filtering, redaction & >64KiB chunking)
            sse_names = await client.get(f"/api/v1/executions/{cli_eid}/events?level=names", headers=headers)
            assert sse_names.status_code == 200
            assert "secret error" not in sse_names.text
            assert "secret_resp" not in sse_names.text
            assert "secret body text" not in sse_names.text
            assert "data: injected" not in sse_names.text
            assert '"type": "done"' in sse_names.text

            sse_usage = await client.get(f"/api/v1/executions/{cli_eid}/events?level=usage", headers=headers)
            assert sse_usage.status_code == 200
            assert "<work>" in sse_usage.text
            assert "secret error" not in sse_usage.text
            assert "secret_resp" not in sse_usage.text
            assert "secret body text" not in sse_usage.text
            assert "chunk-0699-" in sse_usage.text
            assert '"type": "done"' in sse_usage.text

            sse_bodies = await client.get(
                f"/api/v1/executions/{cli_eid}/events?level=bodies",
                headers={**headers, "Last-Event-ID": "1"},
            )
            assert sse_bodies.status_code == 200
            assert "secret body text" in sse_bodies.text
            assert "/input/doc.pdf" in sse_bodies.text
            assert "/srv/secret" not in sse_bodies.text
            assert '"type": "done"' in sse_bodies.text

            # Cross-process in_process cancel returns HTTP 409
            assert (await client.delete(f"/api/v1/executions/{inproc_cli_id}", headers=headers)).status_code == 409

            # Live CLI subprocess cancelled via DELETE /api/v1/runs/{run_id} (shared find_by_run_id!)
            r_cancel_run = await client.delete("/api/v1/runs/run-live-1", headers=headers)
            assert r_cancel_run.status_code == 200
            assert r_cancel_run.json()["execution"]["status"] == "cancelled"
            sleeper.wait(timeout=5)
            assert sleeper.returncode is not None
    finally:
        if sleeper.poll() is None:
            sleeper.kill()
            sleeper.wait(timeout=5)

    # 3. SelectiveDenyBroker RBAC across list/show/events/cancel/reconcile
    class SelectiveDenyBroker(AllowAllBroker):
        def decide_action(self, req: ActionRequest) -> Grant:
            deny_pairs = {
                ("run.read", "run://beta/fin/prod/default/default/run-beta-1"),
                ("evidence.read", "run://beta/fin/prod/default/default/run-beta-1"),
                ("evidence.bodies", "run://alpha/fin/prod/default/default/run-alpha-1"),
                ("run.cancel", "run://beta/fin/prod/default/default/run-beta-1"),
            }
            if (req.action, req.resource) in deny_pairs:
                return Grant("g-deny", req.resource, "api", "deny", "selective deny", None, "selective")
            return super().decide_action(req)

    provider = PasswordFileAuthProvider(users_file=users_file, session_secret="a-very-long-session-secret-012345")
    sup_rbac = JobSupervisor(exec_store, work_dir=tmp_path / "executions_work", evidence_db=ev_db, runs_root=runs_dir)
    app_rbac = create_app(
        auth_provider=provider,
        broker=SelectiveDenyBroker(),
        evidence_store=ev_store,
        job_supervisor=sup_rbac,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_rbac), base_url="http://test") as client_r:
        h_r = await _login_headers(client_r)
        r_e = await client_r.get("/api/v1/executions?limit=500", headers=h_r)
        assert r_e.status_code == 200
        vis_ids = {e["execution_id"] for e in r_e.json()["executions"]}
        assert orphan_alpha_id in vis_ids and orphan_beta_id not in vis_ids

        assert (await client_r.get(f"/api/v1/executions/{orphan_beta_id}", headers=h_r)).status_code == 403
        assert (await client_r.get(f"/api/v1/executions/{orphan_beta_id}/events", headers=h_r)).status_code == 403
        assert (await client_r.delete(f"/api/v1/executions/{orphan_beta_id}", headers=h_r)).status_code == 403
        assert (await client_r.delete("/api/v1/runs/run-beta-1", headers=h_r)).status_code == 403
        assert (
            await client_r.get(f"/api/v1/executions/{orphan_alpha_id}/events?level=bodies", headers=h_r)
        ).status_code == 403
        assert (await client_r.get("/api/v1/runs/run-alpha-1/events?level=bodies", headers=h_r)).status_code == 403

        # Reconcile only reconciles alpha and leaves beta untouched
        r_rec = await client_r.post("/api/v1/executions/reconcile", headers=h_r)
        assert r_rec.status_code == 200
        rec_ids = {e["execution_id"] for e in r_rec.json()["reconciled_executions"]}
        assert orphan_alpha_id in rec_ids and orphan_beta_id not in rec_ids
        assert exec_store.get(orphan_beta_id).status == "running"  # type: ignore[union-attr]

    # 4. >=500 queued dispatchable web handles must NOT starve an older orphaned CLI queued handle
    old_cli_id = "exec-20261209T010000Z-00009999"
    exec_store.upsert(
        ExecutionHandle(
            execution_id=old_cli_id,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="queued",
            requested_by="cli@example.com",
            started_at="2020-01-01T00:00:00.000000Z",
        )
    )
    for i in range(505):
        exec_store.upsert(
            ExecutionHandle(
                execution_id=f"exec-20261209T020000Z-{i:08x}",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="queued",
                requested_by="alice@example.com",
                started_at="2020-01-01T00:00:00.000000Z",
                metadata={"source": "provui", "queued_for_dispatch": True},
            )
        )
    orch_reconcile = LocalProcessOrchestrator(exec_store)
    reconciled_big = await orch_reconcile.reconcile()
    assert any(h.execution_id == old_cli_id for h in reconciled_big)
    assert exec_store.get("exec-20261209T020000Z-00000000").status == "queued"  # type: ignore[union-attr]

    # 5. Symlink confinement check on _safe_execution_log_path
    outside = tmp_path.parent / f"outside-sse-{tmp_path.name}.jsonl"
    outside.write_text('{"type": "log", "text": "SECRET"}\n', encoding="utf-8")
    sym = sup_rbac.work_dir / "sym.jsonl"
    sym.symlink_to(outside)
    try:
        roots = sup_rbac.allowed_log_roots()
        assert _safe_execution_log_path(str(outside), roots) is None
        assert _safe_execution_log_path(str(sym), roots) is None
    finally:
        outside.unlink(missing_ok=True)

    # 6. Unconfigured app & provu serve --executions-db
    app_unconf = create_app(auth_provider=provider, broker=AllowAllBroker())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_unconf), base_url="http://test") as client_u:
        h_u = await _login_headers(client_u)
        r_u = await client_u.get("/api/v1/executions", headers=h_u)
        assert r_u.status_code == 200 and r_u.json()["configured"] is False

    parser = build_parser()
    parsed_args = parser.parse_args(["serve", "--executions-db", str(exec_db)])
    assert parsed_args.executions_db == str(exec_db)

    captured_env: dict[str, Any] = {}

    def _fake_uvicorn_run(_app: Any, **_kw: Any) -> None:
        captured_env["exec_db"] = _app.state.job_supervisor.execution_store.path

    import uvicorn

    monkeypatch.setattr(uvicorn, "run", _fake_uvicorn_run)
    monkeypatch.setenv("PROVUI_USERS_FILE", str(users_file))
    monkeypatch.setenv("PROVUI_SESSION_SECRET", "a-very-long-session-secret-012345")
    assert provu_main(["serve", "--executions-db", str(exec_db)]) == 0
    assert captured_env["exec_db"] == exec_db.resolve()


def test_phase0c_examples_verification_gate(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Example verification gate: financial_analysis manifests and custom_executors run end-to-end."""
    repo_root = Path(__file__).resolve().parents[3]
    fin_manifests = repo_root / "examples" / "financial_analysis" / "manifests"
    for manifest in sorted(fin_manifests.glob("tutorial*.yaml")):
        assert provr_main(["lint", str(manifest)]) == 0
        capsys.readouterr()
        assert provr_main(["dag", str(manifest), "--format", "mermaid"]) == 0
        assert "flowchart" in capsys.readouterr().out

    def _load_mod(name: str, path: Path):
        spec = importlib.util.spec_from_file_location(name, path)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        spec.loader.exec_module(mod)
        return mod

    csv_mod = _load_mod("csv_retriever_gate", repo_root / "examples" / "custom_executors" / "csv_retriever.py")
    sum_mod = _load_mod("summary_executor_gate", repo_root / "examples" / "custom_executors" / "summary_executor.py")

    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg_path = tmp_path / "catalog.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(store_root)}},
                "schemes": {
                    "data": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///data/{org}/{domain}/{env}/{path}",
                    },
                    "run": {
                        "parts": ["org", "domain", "env", "run_id"],
                        "rest": "path",
                        "target": "local:///runs/{org}/{domain}/{env}/{run_id}/{path}",
                    },
                },
                "cache": {"root": str(tmp_path / "cache")},
            }
        ),
        encoding="utf-8",
    )
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    sample_csv = (repo_root / "examples" / "custom_executors" / "sample_metrics.csv").read_bytes()
    cat.put("data://acme/fin/dev/sample_metrics.csv", sample_csv)
    cat.put("data://acme/fin/dev/report.txt", b"Acme FY2025 revenue was $120M (+15% YoY).")

    runs_dir = tmp_path / "runs"
    ev_store = SqliteStore(tmp_path / "evidence.db", create=True)
    exec_store = SqliteExecutionStore(tmp_path / "executions.db")
    orch = LocalProcessOrchestrator(exec_store)

    csv_exec = csv_mod.CsvRetrieverExecutor(
        catalog=cat,
        org="acme",
        domain="fin",
        env="dev",
        actor="gate@example.com",
        csv_uri="data://acme/fin/dev/sample_metrics.csv",
        prompt="Which segment grew fastest?",
        model="openai/gpt-4o-mini",
        runs_root=runs_dir,
        store=ev_store,
        mock_response="Cloud Services grew fastest.",
    )
    rs = RunSettings(org="acme", domain="fin", env="dev", actor="gate@example.com")

    async def _run_both():
        h1 = await orch.submit(
            ExecutionPlan(kind="single_run", run_settings=rs, runtime_config=RuntimeConfig(topology="in_process")),
            callable_fn=csv_exec.execute,
        )
        o1 = await orch.wait(h1)

        sum_exec = sum_mod.SummaryExecutor(
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="gate@example.com",
            input_uri="data://acme/fin/dev/report.txt",
            prompt="What was FY2025 revenue?",
            model="openai/gpt-4o-mini",
            summary_model="openai/gpt-4o-mini",
            runs_root=runs_dir,
            store=ev_store,
            bundle_scheme="run",
            summary_mock_response="Summary: Acme revenue $120M.",
            answer_mock_response="$120M (+15% YoY).",
        )
        h2 = await orch.submit(
            ExecutionPlan(kind="single_run", run_settings=rs, runtime_config=RuntimeConfig(topology="in_process")),
            callable_fn=sum_exec.execute,
        )
        o2 = await orch.wait(h2)
        return o1, o2

    o1, o2 = asyncio.run(_run_both())
    assert o1.handle.status == "completed" and o1.result.status == "completed"
    assert verify_run(o1.result.folder, catalog=cat, store=ev_store).ok
    assert o2.handle.status == "completed" and o2.result.summary_outcome.status == "completed"
    assert o2.result.answer_outcome is not None and o2.result.answer_outcome.status == "completed"
    assert verify_run(o2.result.summary_outcome.folder, catalog=cat, store=ev_store).ok
    assert verify_run(o2.result.answer_outcome.folder, catalog=cat, store=ev_store).ok


@pytest.mark.anyio
async def test_single_store_r1_adversarial_regressions(tmp_path: Path) -> None:
    """Regression suite covering Single-Store Round 1 adversarial findings 1-6."""
    users_file = _make_users_file(tmp_path)
    ev_db = tmp_path / "evidence.db"
    ev_store = SqliteStore(ev_db, create=True)
    exec_db = tmp_path / "executions.db"
    work_dir = tmp_path / "work"
    runs_dir = tmp_path / "runs"

    exec_store = SqliteExecutionStore(exec_db)
    orch = LocalProcessOrchestrator(exec_store, work_dir=work_dir / "executions")
    sup = JobSupervisor(exec_store, work_dir=work_dir, evidence_db=ev_db, runs_root=runs_dir, orchestrator=orch)

    # --- MUST-FIX 1: freshly claimed running row (external_ref=None) survives reconcile ---
    rf_dict = {
        "run": {"org": "beta", "domain": "fin", "env": "prod", "actor": "alice@example.com"},
        "agent": {
            "name": "q",
            "backend": "litellm",
            "model": "openai/gpt-4o-mini",
            "prompt": "hi",
            "settings": {"mock_response": "ok"},
        },
    }
    enq = sup.enqueue_run(
        actor="alice@example.com",
        run_file_dict=rf_dict,
        project_uri="project://beta/fin/prod/proj1",
        dispatch_now=False,
    )
    claimed = exec_store.claim_next_queued(orchestrator_name=orch.name, max_concurrent=2)
    assert claimed is not None and claimed.execution_id == enq.execution_id
    assert claimed.status == "running" and claimed.external_ref is None
    assert await orch.reconcile() == []
    assert exec_store.get(claimed.execution_id).status == "running"  # type: ignore[union-attr]

    # --- MUST-FIX 2: expected_status prevents overwriting running; cancel_execution falls through ---
    still_run, changed = exec_store.transition_status(
        claimed.execution_id, "cancelled", expected_status="queued", error="too late"
    )
    assert not changed and still_run is not None and still_run.status == "running"

    # Simulate queued -> running race inside cancel_execution by racing status before transition_status
    sleeper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
    race_id = "exec-20261209T150000Z-race0001"
    try:
        exec_store.upsert(
            ExecutionHandle(
                execution_id=race_id,
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                external_ref=f"pid:{sleeper.pid}",
                requested_by="alice@example.com",
                metadata={"pid_start_ticks": _pid_start_ticks(sleeper.pid)},
            )
        )
        orig_get = exec_store.get
        calls = {"n": 0}

        def _racy_get(eid: str) -> ExecutionHandle | None:
            h = orig_get(eid)
            if eid == race_id and calls["n"] == 0 and h is not None:
                calls["n"] += 1
                # Pretend initial read saw queued just before dispatch claimed it!
                return ExecutionHandle(**{**h.__dict__, "status": "queued"})
            return h

        exec_store.get = _racy_get  # type: ignore[method-assign]
        try:
            canc = await sup.cancel_execution(race_id)
        finally:
            exec_store.get = orig_get  # type: ignore[method-assign]
        assert canc is not None and canc.status == "cancelled"
        sleeper.wait(timeout=5)
        assert sleeper.returncode is not None
    finally:
        if sleeper.poll() is None:
            sleeper.kill()
            sleeper.wait(timeout=5)

    # --- MUST-FIX 3: enqueue_judge and enqueue_mlflow_copy persist run_ids atomically in initial insert ---
    j_handle = sup.enqueue_judge(
        actor="alice@example.com",
        run_ids=["run-1", "run-2"],
        metric_name="acc",
        mode="contains",
        contains="ok",
        dispatch_now=False,
    )
    assert j_handle.run_ids == ("run-1", "run-2") and j_handle.status == "queued"
    m_handle = sup.enqueue_mlflow_copy(
        actor="alice@example.com",
        run_ids=["run-3"],
        tracking_uri=f"sqlite:///{tmp_path / 'ml.db'}",
        dispatch_now=False,
    )
    assert m_handle.run_ids == ("run-3",) and m_handle.status == "queued"

    # --- MUST-FIX 4: queued execution carries project_uri, app_uri and org/domain/env scope for RBAC ---
    q_beta = sup.enqueue_run(
        actor="alice@example.com",
        run_file_dict=rf_dict,
        project_uri="project://beta/fin/prod/proj1",
        dispatch_now=False,
    )
    assert q_beta.metadata.get("project_uri") == "project://beta/fin/prod/proj1"
    assert q_beta.metadata.get("org") == "beta"

    sw_both = sup.enqueue_sweep(
        actor="alice@example.com",
        sweep_dict={"run": {"org": "beta", "domain": "fin", "env": "prod"}, "setups": {}, "questions": []},
        project_uri="project://beta/fin/prod/proj1",
        app_uri="app://beta/fin/prod/proj1/web",
        dispatch_now=False,
    )
    assert sw_both.metadata.get("project_uri") == "project://beta/fin/prod/proj1"
    assert sw_both.metadata.get("app_uri") == "app://beta/fin/prod/proj1/web"
    assert sw_both.metadata.get("org") == "beta"

    class DenyBetaProjectBroker(AllowAllBroker):
        def decide_action(self, req: ActionRequest) -> Grant:
            if req.resource == "project://beta/fin/prod/proj1" or req.scope.get("org") == "beta":
                return Grant("g-deny", req.resource, "api", "deny", "beta denied", None, "deny_beta")
            return super().decide_action(req)

    provider = PasswordFileAuthProvider(users_file=users_file, session_secret="a-very-long-session-secret-012345")
    app_b = create_app(
        auth_provider=provider,
        broker=DenyBetaProjectBroker(),
        evidence_store=ev_store,
        job_supervisor=sup,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_b), base_url="http://test") as client:
        hdrs = await _login_headers(client)
        assert (await client.get(f"/api/v1/executions/{q_beta.execution_id}", headers=hdrs)).status_code == 403
        assert (await client.get(f"/api/v1/executions/{q_beta.execution_id}/events", headers=hdrs)).status_code == 403
        assert (await client.delete(f"/api/v1/executions/{q_beta.execution_id}", headers=hdrs)).status_code == 403
        listed = (await client.get("/api/v1/executions?limit=500", headers=hdrs)).json()["executions"]
        assert all(e["execution_id"] != q_beta.execution_id for e in listed)

    # --- MUST-FIX 5: _execute_run_job writes done ONLY AFTER finalizing executions.db (with exit_code) ---
    from types import SimpleNamespace
    from provui.worker import _execute_run_job

    run_h = sup.enqueue_run(
        actor="alice@example.com",
        run_file_dict=rf_dict,
        mock_response="hello world",
        dispatch_now=False,
    )
    stream_p = Path(run_h.event_log_path)  # type: ignore[arg-type]
    rc = await _execute_run_job(
        SimpleNamespace(
            executions_db=str(exec_db),
            execution_id=run_h.execution_id,
            spec_file=str(work_dir / run_h.execution_id / "spec.json"),
            stream_file=str(stream_p),
            runs_root=str(runs_dir),
            evidence_db=str(ev_db),
            catalog_config=None,
            catalog_cache=None,
        )
    )
    assert rc == 0
    final_h = exec_store.get(run_h.execution_id)
    assert final_h is not None and final_h.status == "completed" and final_h.exit_code == 0
    done_lines = [json.loads(line) for line in stream_p.read_text(encoding="utf-8").splitlines() if line.strip()]
    done_events = [item for item in done_lines if item.get("type") == "done"]
    assert len(done_events) == 1 and done_events[0].get("exit_code") == 0

    # --- MUST-FIX 6: system_smoke.sh targets --executions-db and /api/v1/executions* ---
    smoke_path = Path(__file__).resolve().parents[1] / "scripts" / "system_smoke.sh"
    smoke_txt = smoke_path.read_text(encoding="utf-8")
    assert "--executions-db" in smoke_txt and "/api/v1/executions/" in smoke_txt
    assert "--jobs-db" not in smoke_txt and "/api/v1/jobs" not in smoke_txt


@pytest.mark.anyio
async def test_single_store_r2_adversarial_regressions(tmp_path: Path) -> None:
    """Regression suite covering Single-Store Round 2 adversarial findings 1-3."""
    users_file = _make_users_file(tmp_path)
    ev_db = tmp_path / "evidence.db"
    ev_store = SqliteStore(ev_db, create=True)
    exec_db = tmp_path / "executions.db"
    work_dir = tmp_path / "work"
    runs_dir = tmp_path / "runs"

    from provcat import EmptyConfig
    from provrun import AgentSpec, run_agent

    out_a = await run_agent(
        AgentSpec(
            name="prod-a",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="hi",
            settings={"mock_response": "ok-a"},
        ),
        catalog=Catalog.open(EmptyConfig()),
        org="alpha",
        domain="fin",
        env="prod",
        actor="alice@example.com",
        runs_root=runs_dir,
        store=ev_store,
    )
    rid_a = out_a.run_id
    _seed_evidence_run(ev_store, runs_dir, rid="run-prod-b", org="alpha", exp="alpha/fin/prod/exp-a")

    exec_store = SqliteExecutionStore(exec_db)
    sup = JobSupervisor(exec_store, work_dir=work_dir, evidence_db=ev_db, runs_root=runs_dir)

    # --- R2 MUST-FIX 3: spec.json is 0o600 for run, sweep, judge, and mlflow_copy ---
    rf_dict = {
        "run": {"org": "alpha", "domain": "fin", "env": "prod", "actor": "alice@example.com"},
        "agent": {
            "name": "q",
            "backend": "litellm",
            "model": "openai/gpt-4o-mini",
            "prompt": "secret prompt",
            "settings": {"mock_response": "ok"},
        },
    }
    h_run = sup.enqueue_run(actor="alice@example.com", run_file_dict=rf_dict, dispatch_now=False)
    h_sw = sup.enqueue_sweep(
        actor="alice@example.com",
        sweep_dict={"run": {"org": "alpha", "domain": "fin", "env": "prod"}, "setups": {}, "questions": []},
        dispatch_now=False,
    )
    h_jd = sup.enqueue_judge(
        actor="alice@example.com",
        run_ids=[rid_a],
        metric_name="acc",
        mode="contains",
        contains="ok",
        dispatch_now=False,
    )
    h_ml = sup.enqueue_mlflow_copy(
        actor="alice@example.com",
        run_ids=[rid_a],
        tracking_uri=f"sqlite:///{tmp_path / 'ml.db'}",
        dispatch_now=False,
    )
    for h in (h_run, h_sw, h_jd, h_ml):
        spec_p = work_dir / h.execution_id / "spec.json"
        assert (spec_p.stat().st_mode & 0o777) == 0o600
        exec_store.transition_status(h.execution_id, "cancelled", error="cleanup")

    # --- R2 MUST-FIX 2: pre-Popen failures in _spawn_locked fail cleanly without stranding running ---
    dir_log = work_dir / "not-a-file-dir"
    dir_log.mkdir(parents=True, exist_ok=True)
    bad_log_id = "exec-20261209T152000Z-bad00002"
    exec_store.upsert(
        ExecutionHandle(
            execution_id=bad_log_id,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="queued",
            log_path=str(dir_log),
            requested_by="alice@example.com",
            started_at="2026-12-09T15:20:00.000000Z",
            metadata={"source": "provui", "queued_for_dispatch": True},
        )
    )
    bad_id = "bad..exec-id-for-dir"
    exec_store.upsert(
        ExecutionHandle(
            execution_id=bad_id,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="queued",
            requested_by="alice@example.com",
            started_at="2026-12-09T15:20:01.000000Z",
            metadata={"source": "provui", "queued_for_dispatch": True},
        )
    )
    assert sup.dispatch() == []
    assert exec_store.get(bad_log_id).status == "failed"  # type: ignore[union-attr]
    assert exec_store.get(bad_id).status == "failed"  # type: ignore[union-attr]
    assert exec_store.count_running() == 0

    # --- R2 MUST-FIX 1: find_by_run_id filters producer kinds so batch judge/mlflow never hijacks /runs/{id} ---
    prod_id = "exec-20261209T152100Z-aaaa0001"
    batch_id = "exec-20261209T152105Z-bbbb0002"
    batch_stream = work_dir / batch_id / "stream.jsonl"
    batch_stream.parent.mkdir(parents=True, exist_ok=True)
    batch_stream.write_text('{"n": 1, "type": "log", "text": "BATCH_JUDGE_STREAM"}\n', encoding="utf-8")
    exec_store.upsert(
        ExecutionHandle(
            execution_id=prod_id,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="completed",
            run_ids=(rid_a,),
            requested_by="alice@example.com",
            started_at="2026-12-09T15:21:00.000000Z",
            finished_at="2026-12-09T15:21:01.000000Z",
        )
    )
    exec_store.upsert(
        ExecutionHandle(
            execution_id=batch_id,
            kind="judge_pass",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            run_ids=(rid_a, "run-prod-b"),
            event_log_path=str(batch_stream),
            requested_by="alice@example.com",
            started_at="2026-12-09T15:21:05.000000Z",
        )
    )
    assert sup.find_by_run_id(rid_a, kinds=("single_run", "dag_sweep")).execution_id == prod_id  # type: ignore[union-attr]
    assert sup.find_by_run_id(rid_a, kinds=()) is None

    provider = PasswordFileAuthProvider(users_file=users_file, session_secret="a-very-long-session-secret-012345")
    app = create_app(
        auth_provider=provider,
        broker=AllowAllBroker(),
        evidence_store=ev_store,
        job_supervisor=sup,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        hdrs = await _login_headers(client)
        # GET /api/v1/runs/{rid_a}/events replays rid_a, NOT the running judge_pass stream
        r_ev = await client.get(f"/api/v1/runs/{rid_a}/events", headers=hdrs)
        assert r_ev.status_code == 200
        assert "BATCH_JUDGE_STREAM" not in r_ev.text
        assert "run_created" in r_ev.text

        # DELETE /api/v1/runs/{rid_a} targets prod_id, leaving the running batch judge_pass untouched
        r_del = await client.delete(f"/api/v1/runs/{rid_a}", headers=hdrs)
        assert r_del.status_code == 200
        assert r_del.json()["execution"]["execution_id"] == prod_id
        assert exec_store.get(batch_id).status == "running"  # type: ignore[union-attr]


@pytest.mark.anyio
async def test_single_store_r3_adversarial_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression suite covering Single-Store Round 3 adversarial findings 1-2."""
    from types import SimpleNamespace
    from provui.worker import _execute_tour_job

    exec_db = tmp_path / "executions.db"
    exec_store = SqliteExecutionStore(exec_db)

    # --- R3 MUST-FIX 1a: cross-process cancel vs owning LocalProcessOrchestrator._watch_subprocess ---
    owner_orch = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "owner_work")
    caller_orch = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "caller_work")

    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        "import time; time.sleep(30)",
        start_new_session=True,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    eid = "exec-20261209T153500Z-cc001122"
    ev_log = tmp_path / "owner_work" / f"{eid}.events.ndjson"
    ev_log.parent.mkdir(parents=True, exist_ok=True)
    exec_store.upsert(
        ExecutionHandle(
            execution_id=eid,
            kind="single_run",
            orchestrator_name=owner_orch.name,
            topology="subprocess",
            status="running",
            external_ref=f"pid:{proc.pid}",
            event_log_path=str(ev_log),
            requested_by="cli@example.com",
            metadata={"pid_start_ticks": _pid_start_ticks(proc.pid)},
        )
    )
    owner_orch._procs[eid] = proc
    watch_task = asyncio.create_task(owner_orch._watch_subprocess(eid, proc))

    # Cross-process cancel from a separate Orchestrator instance must record "cancelled", NOT "failed"
    res_cancel = await caller_orch.cancel(eid)
    res_watch = await watch_task
    assert res_cancel.status == "cancelled"
    assert res_watch.status == "cancelled"
    assert exec_store.get(eid).status == "cancelled"  # type: ignore[union-attr]

    # --- R3 MUST-FIX 1b: JobSupervisor._watch_process honors durable cancel_requested marker ---
    sup = JobSupervisor(exec_store, work_dir=tmp_path / "sup_work")
    web_eid = "exec-20261209T153501Z-cc003344"
    web_stream = tmp_path / "sup_work" / web_eid / "stream.jsonl"
    web_stream.parent.mkdir(parents=True, exist_ok=True)
    exec_store.upsert(
        ExecutionHandle(
            execution_id=web_eid,
            kind="single_run",
            orchestrator_name=sup.orchestrator.name,
            topology="subprocess",
            status="running",
            event_log_path=str(web_stream),
            requested_by="alice@example.com",
            metadata={"source": "provui", "cancel_requested": True},
        )
    )
    failing_proc = subprocess.Popen([sys.executable, "-c", "import sys; sys.exit(15)"])
    sup._watch_process(web_eid, failing_proc, web_stream)
    assert exec_store.get(web_eid).status == "cancelled"  # type: ignore[union-attr]

    # --- R3 MUST-FIX 2: tour worker strips server PROVEVI_STORE / PROVEVI_EXECUTIONS_DB ---
    from provui.tours import get_tour

    entry = get_tour("provcat-tutorial")
    assert entry is not None
    fake_repo = tmp_path / "repo"
    tour_script = fake_repo / entry.script
    tour_script.parent.mkdir(parents=True, exist_ok=True)
    tour_script.write_text(
        "#!/usr/bin/env bash\n"
        'echo "STORE=${PROVEVI_STORE:-UNSET}"\n'
        'echo "EXECDB=${PROVEVI_EXECUTIONS_DB:-UNSET}"\n'
        'echo "UIEXEC=${PROVUI_EXECUTIONS_DB:-UNSET}"\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("PROVEVI_STORE", "sqlite:///srv/server-evidence.db")
    monkeypatch.setenv("PROVEVI_EXECUTIONS_DB", "/srv/server-executions.db")
    monkeypatch.setenv("PROVUI_EXECUTIONS_DB", "/srv/ui-executions.db")

    tour_eid = "exec-20261209T153502Z-70001122"
    tour_stream = tmp_path / "tour_stream.jsonl"
    tour_log = tmp_path / "tour.log"
    exec_store.upsert(
        ExecutionHandle(
            execution_id=tour_eid,
            kind="tour",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tour_stream),
            log_path=str(tour_log),
            requested_by="alice@example.com",
            metadata={"source": "provui"},
        )
    )
    rc = _execute_tour_job(
        SimpleNamespace(
            executions_db=str(exec_db),
            execution_id=tour_eid,
            tour_id="provcat-tutorial",
            repo_root=str(fake_repo),
            stream_file=str(tour_stream),
            log_file=str(tour_log),
            scratch_dir=str(tmp_path / "tour_scratch"),
            online=False,
        )
    )
    assert rc == 0
    out_log = tour_log.read_text(encoding="utf-8")
    assert "STORE=UNSET" in out_log
    assert "EXECDB=UNSET" in out_log
    assert "UIEXEC=UNSET" in out_log


@pytest.mark.anyio
async def test_single_store_r4_adversarial_regressions(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Regression suite covering Single-Store Round 4 adversarial findings 1-3."""
    exec_db = tmp_path / "executions.db"
    exec_store = SqliteExecutionStore(exec_db)
    orch = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "work")

    # --- R4 MUST-FIX 1a: mark_cancel_requested never overwrites status ---
    assert exec_store.mark_cancel_requested("exec-missing") is None
    q_id = "exec-20261209T154500Z-aa001122"
    q_log = tmp_path / "work" / f"{q_id}.events.ndjson"
    q_log.parent.mkdir(parents=True, exist_ok=True)
    exec_store.upsert(
        ExecutionHandle(
            execution_id=q_id,
            kind="single_run",
            orchestrator_name=orch.name,
            topology="subprocess",
            status="queued",
            event_log_path=str(q_log),
            requested_by="alice@example.com",
        )
    )
    q_cancelled = await orch.cancel(q_id)
    assert q_cancelled.status == "cancelled"
    assert "execution_cancelled" in q_log.read_text(encoding="utf-8")
    # Terminal row is untouched by mark_cancel_requested
    still_term = exec_store.mark_cancel_requested(q_id)
    assert still_term is not None and still_term.status == "cancelled"

    # --- R4 MUST-FIX 1b: queued -> running race during cross-process LocalProcessOrchestrator.cancel ---
    sleeper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
    race_id = "exec-20261209T154501Z-bb001122"
    try:
        exec_store.upsert(
            ExecutionHandle(
                execution_id=race_id,
                kind="single_run",
                orchestrator_name=orch.name,
                topology="subprocess",
                status="running",
                external_ref=f"pid:{sleeper.pid}",
                requested_by="cli@example.com",
                metadata={"pid_start_ticks": _pid_start_ticks(sleeper.pid)},
            )
        )
        orig_get = exec_store.get
        seen = {"n": 0}

        def _stale_queued_get(eid: str) -> ExecutionHandle | None:
            h = orig_get(eid)
            if eid == race_id and seen["n"] == 0 and h is not None:
                seen["n"] += 1
                # First read in cancel() sees stale queued/None while DB is already running with pid
                return ExecutionHandle(**{**h.__dict__, "status": "queued", "external_ref": None})
            return h

        exec_store.get = _stale_queued_get  # type: ignore[method-assign]
        try:
            res = await orch.cancel(race_id)
        finally:
            exec_store.get = orig_get  # type: ignore[method-assign]
        assert res.status == "cancelled"
        sleeper.wait(timeout=5)
        assert sleeper.returncode is not None
    finally:
        if sleeper.poll() is None:
            sleeper.kill()
            sleeper.wait(timeout=5)

    # --- R4 MUST-FIX 2: reconcile classifies dead cancel_requested handle as cancelled (not failed) ---
    sup = JobSupervisor(exec_store, work_dir=tmp_path / "sup_work", orchestrator=orch)
    canc_id = "exec-20261209T154502Z-cc001122"
    canc_stream = tmp_path / "sup_work" / canc_id / "stream.jsonl"
    canc_stream.parent.mkdir(parents=True, exist_ok=True)
    canc_stream.write_text('{"n": 1, "type": "log", "text": "starting"}\n', encoding="utf-8")
    exec_store.upsert(
        ExecutionHandle(
            execution_id=canc_id,
            kind="single_run",
            orchestrator_name=orch.name,
            topology="subprocess",
            status="running",
            external_ref="pid:99999991",
            event_log_path=str(canc_stream),
            requested_by="alice@example.com",
            metadata={"source": "provui", "cancel_requested": True},
        )
    )
    rec_list = sup.reconcile()
    rec_h = next(h for h in rec_list if h.execution_id == canc_id)
    assert rec_h.status == "cancelled"
    assert exec_store.get(canc_id).status == "cancelled"  # type: ignore[union-attr]
    stream_txt = canc_stream.read_text(encoding="utf-8")
    assert "execution_cancelled" in stream_txt
    assert '"status": "cancelled"' in stream_txt

    # --- R4 MUST-FIX 3: provr executions list --kind accepts tour and mlflow_copy ---
    for kind, eid in (("tour", "exec-20261209T154503Z-dd001122"), ("mlflow_copy", "exec-20261209T154504Z-ee001122")):
        exec_store.upsert(
            ExecutionHandle(
                execution_id=eid,
                kind=kind,
                orchestrator_name="local_process",
                topology="subprocess",
                status="completed",
                requested_by="alice@example.com",
            )
        )
        rc = await asyncio.to_thread(
            provr_main, ["executions", "list", "--executions-db", str(exec_db), "--kind", kind, "--json"]
        )
        assert rc == 0
        out = json.loads(capsys.readouterr().out)
        assert any(item["execution_id"] == eid for item in out)

    # --- R5 MUST-FIX 1a: _spawn_locked terminates worker when cancel_requested arrives mid-spawn ---
    import provrun.orchestrator as orch_mod

    rf_dict = {
        "run": {"org": "alpha", "domain": "fin", "env": "prod", "actor": "alice@example.com"},
        "agent": {
            "name": "q",
            "backend": "litellm",
            "model": "openai/gpt-4o-mini",
            "prompt": "hi",
            "settings": {"mock_response": "ok"},
        },
    }
    enq = sup.enqueue_run(actor="alice@example.com", run_file_dict=rf_dict, dispatch_now=False)
    orig_ticks = orch_mod._pid_start_ticks
    fired = {"done": False}

    def _racy_ticks(p: int) -> int | None:
        if not fired["done"]:
            fired["done"] = True
            exec_store.mark_cancel_requested(enq.execution_id)
        return orig_ticks(p)

    orch_mod._pid_start_ticks = _racy_ticks  # type: ignore[assignment]
    try:
        started = sup.dispatch()
    finally:
        orch_mod._pid_start_ticks = orig_ticks  # type: ignore[assignment]
    assert enq.execution_id not in started
    assert enq.execution_id not in sup._procs
    assert exec_store.get(enq.execution_id).status == "cancelled"  # type: ignore[union-attr]

    # --- R5 MUST-FIX 1b: LocalProcessOrchestrator.cancel signals late-bound PID written after mark ---
    late_sleeper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
    late_id = "exec-20261209T155500Z-f0001122"
    try:
        exec_store.upsert(
            ExecutionHandle(
                execution_id=late_id,
                kind="single_run",
                orchestrator_name=orch.name,
                topology="subprocess",
                status="running",
                external_ref=None,
                requested_by="cli@example.com",
            )
        )
        orig_mark = exec_store.mark_cancel_requested

        def _mark_then_bind_pid(eid_arg: str) -> ExecutionHandle | None:
            res_m = orig_mark(eid_arg)
            if eid_arg == late_id:
                exec_store.transition_status(
                    late_id,
                    "running",
                    external_ref=f"pid:{late_sleeper.pid}",
                    metadata={"pid_start_ticks": _pid_start_ticks(late_sleeper.pid)},
                )
            return res_m

        exec_store.mark_cancel_requested = _mark_then_bind_pid  # type: ignore[method-assign]
        try:
            res_late = await orch.cancel(late_id)
        finally:
            exec_store.mark_cancel_requested = orig_mark  # type: ignore[method-assign]
        assert res_late.status == "cancelled"
        late_sleeper.wait(timeout=5)
        assert late_sleeper.returncode is not None
    finally:
        if late_sleeper.poll() is None:
            late_sleeper.kill()
            late_sleeper.wait(timeout=5)


@pytest.mark.anyio
async def test_single_store_edge_branch_coverage(tmp_path: Path) -> None:
    """Cover remaining edge branches in orchestrator, JobSupervisor, and jobs_api."""
    import provui.jobs as jobs_mod
    import provui.jobs_api as jobs_api_mod
    from provrun.errors import ProvrunError

    users_file = _make_users_file(tmp_path)
    ev_db = tmp_path / "evidence.db"
    ev_store = SqliteStore(ev_db, create=True)
    exec_db = tmp_path / "executions.db"
    work_dir = tmp_path / "work"
    runs_dir = tmp_path / "runs"

    exec_store = SqliteExecutionStore(exec_db)
    orch = LocalProcessOrchestrator(exec_store, work_dir=work_dir / "executions")
    sup = JobSupervisor(exec_store, work_dir=work_dir, evidence_db=ev_db, runs_root=runs_dir, orchestrator=orch)

    # 1. ExecutionStore.upsert(preserve_terminal=True) on non-terminal handle + count_running(orchestrator_name=...)
    idem_h = ExecutionHandle(
        execution_id="exec-20261209T160000Z-aaaa0001",
        kind="single_run",
        orchestrator_name=orch.name,
        topology="subprocess",
        status="running",
        requested_by="alice@example.com",
    )
    saved = exec_store.upsert(idem_h, preserve_terminal=True)
    assert saved.execution_id == idem_h.execution_id
    assert exec_store.count_running(orchestrator_name=orch.name) == 1
    assert exec_store.count_running(orchestrator_name="other") == 0

    # 2. LocalProcessOrchestrator.reconcile(skip_ids=...) skips listed ID
    skipped_res = await orch.reconcile(skip_ids={idem_h.execution_id})
    assert all(h.execution_id != idem_h.execution_id for h in skipped_res)

    # 3. LocalProcessOrchestrator.cancel races: queued -> completed and running -> completed before mark
    race_q = ExecutionHandle(
        execution_id="exec-20261209T160001Z-aaaa0002",
        kind="single_run",
        orchestrator_name="local",
        topology="subprocess",
        status="queued",
        requested_by="alice@example.com",
    )
    exec_store.upsert(race_q)
    orig_trans = exec_store.transition_status

    def _complete_on_queued_cancel(eid: str, status: str, **kw: Any):
        if eid == race_q.execution_id and kw.get("expected_status") == "queued":
            orig_trans(eid, "completed", finished_at="2026-12-09T16:00:02Z")
        return orig_trans(eid, status, **kw)

    exec_store.transition_status = _complete_on_queued_cancel  # type: ignore[method-assign]
    try:
        res_rq = await orch.cancel(race_q.execution_id)
    finally:
        exec_store.transition_status = orig_trans  # type: ignore[method-assign]
    assert res_rq.status == "completed"

    race_r = ExecutionHandle(
        execution_id="exec-20261209T160003Z-aaaa0003",
        kind="single_run",
        orchestrator_name="local",
        topology="subprocess",
        status="running",
        requested_by="alice@example.com",
    )
    exec_store.upsert(race_r)
    orig_mark = exec_store.mark_cancel_requested

    def _complete_before_mark(eid: str):
        if eid == race_r.execution_id:
            exec_store.transition_status(eid, "completed", finished_at="2026-12-09T16:00:04Z")
        return orig_mark(eid)

    exec_store.mark_cancel_requested = _complete_before_mark  # type: ignore[method-assign]
    try:
        res_rr = await orch.cancel(race_r.execution_id)
    finally:
        exec_store.mark_cancel_requested = orig_mark  # type: ignore[method-assign]
    assert res_rr.status == "completed"

    # 4. jobs.py symlink/path guards
    root_a = tmp_path / "root_a"
    root_a.mkdir()
    real_dir = tmp_path / "real_dir"
    real_dir.mkdir()
    sym_sub = root_a / "sym_sub"
    sym_sub.symlink_to(real_dir)
    nested_file = sym_sub / "ev.jsonl"
    nested_file.write_text("{}\n", encoding="utf-8")
    assert jobs_mod._has_symlink_under(nested_file, root_a) is True
    assert jobs_mod._has_symlink_under(Path("/tmp/unrelated_file.jsonl"), root_a) is True
    assert jobs_mod._safe_execution_log_path("", [root_a]) is None
    assert jobs_mod._safe_execution_log_path(str(root_a), [root_a]) is None
    # Non-resolved root alias (like macOS /var -> /private/var): parent is symlink, root itself is a real subdir
    root_alias = tmp_path / "root_alias"
    root_alias.symlink_to(root_a)
    sub_real = root_a / "sub"
    sub_real.mkdir()
    plain_file = sub_real / "plain.jsonl"
    plain_file.write_text("{}\n", encoding="utf-8")
    alias_root = root_alias / "sub"
    assert jobs_mod._safe_execution_log_path(str(alias_root / "plain.jsonl"), [alias_root]) == plain_file.resolve()

    # 5. JobSupervisor.reconcile forwards predicate and skip_ids to any Orchestrator implementation
    seen_reconcile: list[tuple[object, tuple[str, ...]]] = []

    class _PlainOrch:
        name = "plain"

        async def reconcile(self, *, predicate=None, skip_ids=()) -> list[ExecutionHandle]:
            seen_reconcile.append((predicate, tuple(skip_ids)))
            return []

    sup_plain = JobSupervisor(
        exec_store,
        work_dir=work_dir / "plain",
        evidence_db=ev_db,
        runs_root=runs_dir,
        orchestrator=_PlainOrch(),  # type: ignore[arg-type]
    )
    assert sup_plain.reconcile() == []
    assert seen_reconcile == [(None, ())]

    # 6. enqueue_mlflow_copy URL redaction branches (http host:port and bare string)
    m_http = sup.enqueue_mlflow_copy(
        actor="alice@example.com",
        run_ids=["run-1"],
        tracking_uri="http://user:secret@mlflow.internal:5000/track",
        dispatch_now=False,
    )
    assert (m_http.metadata or {}).get("params", {}).get("tracking_uri") == "http://mlflow.internal:5000/track"
    m_bare = sup.enqueue_mlflow_copy(
        actor="alice@example.com",
        run_ids=["run-2"],
        tracking_uri="custom-backend",
        dispatch_now=False,
    )
    assert (m_bare.metadata or {}).get("params", {}).get("tracking_uri") == "configured"

    # 7. _build_worker_cmd error branches (tour without repo_root, unknown kind)
    with pytest.raises(jobs_mod.ProvuiError, match="repo_root"):
        sup._build_worker_cmd(
            ExecutionHandle(
                execution_id="exec-20261209T160005Z-aaaa0004",
                kind="tour",
                orchestrator_name="local",
                topology="subprocess",
                status="running",
            ),
            work_dir / "tour_tmp",
            work_dir / "tour_tmp" / "worker.log",
            work_dir / "tour_tmp" / "events.jsonl",
        )
    with pytest.raises(jobs_mod.ProvuiError, match="no worker dispatcher"):
        sup._build_worker_cmd(
            ExecutionHandle(
                execution_id="exec-20261209T160006Z-aaaa0005",
                kind="unknown_kind",
                orchestrator_name="local",
                topology="subprocess",
                status="running",
            ),
            work_dir / "unk_tmp",
            work_dir / "unk_tmp" / "worker.log",
            work_dir / "unk_tmp" / "events.jsonl",
        )

    # 8. JobSupervisor.cancel_execution branches:
    # (a) queued -> already completed race (line 1051)
    sup_rq = ExecutionHandle(
        execution_id="exec-20261209T160007Z-aaaa0006",
        kind="single_run",
        orchestrator_name="local",
        topology="subprocess",
        status="queued",
        requested_by="alice@example.com",
    )
    exec_store.upsert(sup_rq)

    def _complete_sup_q(eid: str, status: str, **kw: Any):
        if eid == sup_rq.execution_id and kw.get("expected_status") == "queued":
            orig_trans(eid, "completed", finished_at="2026-12-09T16:00:08Z")
        return orig_trans(eid, status, **kw)

    exec_store.transition_status = _complete_sup_q  # type: ignore[method-assign]
    try:
        res_sq = await sup.cancel_execution(sup_rq.execution_id)
    finally:
        exec_store.transition_status = orig_trans  # type: ignore[method-assign]
    assert res_sq is not None and res_sq.status == "completed"

    # (b) in-flight _spawning wait + cross-process provui execution with event_log_path (lines 1059, 1066-1068)
    cross_dir = work_dir / "exec-20261209T160009Z-aaaa0007"
    cross_dir.mkdir(parents=True, exist_ok=True)
    cross_log = cross_dir / "events.jsonl"
    cross_log.write_text(json.dumps({"event": "started", "seq": 1}) + "\n", encoding="utf-8")
    cross_h = ExecutionHandle(
        execution_id="exec-20261209T160009Z-aaaa0007",
        kind="single_run",
        orchestrator_name="local",
        topology="subprocess",
        status="running",
        event_log_path=str(cross_log),
        requested_by="alice@example.com",
        metadata={"source": "provui"},
    )
    exec_store.upsert(cross_h)
    sup._spawning.add(cross_h.execution_id)

    async def _clear_spawning():
        await asyncio.sleep(0.06)
        with sup._lock:
            sup._spawning.discard(cross_h.execution_id)

    clear_task = asyncio.create_task(_clear_spawning())
    res_cross = await sup.cancel_execution(cross_h.execution_id)
    await clear_task
    assert res_cross is not None and res_cross.status == "cancelled"
    assert '"type": "done"' in cross_log.read_text(encoding="utf-8")

    # 9. jobs_api helper branches
    assert jobs_api_mod._normalize_resource_uri("///") is None
    assert jobs_api_mod._strip_usage_keys([{"prompt": "secret", "keep": 2}]) == [{"keep": 2}]
    assert jobs_api_mod._safe_int(True, default=9) == 9
    assert jobs_api_mod._safe_int(3.14, default=7) == 7

    # 10. jobs_api HTTP branches: DELETE /api/v1/runs/{id} 409 on ProvrunError + /events RBAC denials
    add_user(
        users_file,
        user_id="bob",
        actor="bob@example.com",
        display_name="Bob Beta",
        org="beta",
        roles=["researcher"],
        password="bob-password-123",
    )
    add_user(
        users_file,
        user_id="viewer",
        actor="viewer@example.com",
        display_name="Viewer Acme",
        org="acme",
        roles=["executive"],
        password="viewer-password-123",
    )

    class _EdgeBroker(AllowAllBroker):
        def decide_action(self, req: ActionRequest) -> Grant:
            if req.principal.org == "beta" and req.action == "evidence.read" and req.resource.startswith("run://"):
                return Grant("g-deny-1", req.resource, "api", "deny", "org mismatch", None, "edge")
            if (
                req.principal.actor == "viewer@example.com"
                and req.action == "evidence.bodies"
                and req.resource.startswith("run://")
            ):
                return Grant("g-deny-2", req.resource, "api", "deny", "bodies denied", None, "edge")
            return super().decide_action(req)

    app = create_app(
        auth_provider=PasswordFileAuthProvider(
            users_file=users_file, session_secret="a-very-long-session-secret-012345"
        ),
        broker=_EdgeBroker(),
        evidence_store=ev_store,
        job_supervisor=sup,
    )
    app_sup: JobSupervisor = sup
    # Seed a completed run in acme/fin/prod in evidence.db so bob (beta-only) is denied replay,
    # and viewer (no evidence.bodies) is denied bodies
    _seed_evidence_run(
        ev_store,
        runs_dir,
        rid="run-20261209T160010Z-11223344",
        org="acme",
        exp="experiment://acme/fin/prod/exp1",
    )
    # Seed an active execution for another acme run so bob is denied active /events
    active_rid = "run-20261209T160011Z-22334455"
    app_sup.execution_store.upsert(
        ExecutionHandle(
            execution_id="exec-20261209T160011Z-aaaa0008",
            kind="single_run",
            orchestrator_name="local",
            topology="subprocess",
            status="running",
            run_ids=(active_rid,),
            requested_by="alice@example.com",
            metadata={"source": "provui", "org": "acme", "domain": "fin", "env": "prod"},
        )
    )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        alice_h = await _login_headers(client)
        r_bob_tok = await client.post("/auth/token", json={"username": "bob", "password": "bob-password-123"})
        assert r_bob_tok.status_code == 200
        bob_h = {"Authorization": f"Bearer {r_bob_tok.json()['access_token']}"}
        r_view_tok = await client.post("/auth/token", json={"username": "viewer", "password": "viewer-password-123"})
        assert r_view_tok.status_code == 200
        viewer_h = {"Authorization": f"Bearer {r_view_tok.json()['access_token']}"}

        # Bob (beta-only) cannot read active acme execution's run events -> 403
        r_active_deny = await client.get(f"/api/v1/runs/{active_rid}/events", headers=bob_h)
        assert r_active_deny.status_code == 403
        # Bob cannot read replayed acme run events -> 403
        r_replay_deny = await client.get("/api/v1/runs/run-20261209T160010Z-11223344/events", headers=bob_h)
        assert r_replay_deny.status_code == 403
        # Executive (no evidence.bodies) cannot read replayed run with level=bodies -> 403
        r_bodies_deny = await client.get(
            "/api/v1/runs/run-20261209T160010Z-11223344/events?level=bodies",
            headers=viewer_h,
        )
        assert r_bodies_deny.status_code == 403
        # DELETE /api/v1/runs/{id} maps ProvrunError -> 409
        orig_cancel = app_sup.cancel_execution

        async def _boom_cancel(_eid: str):
            raise ProvrunError("cannot cancel right now")

        app_sup.cancel_execution = _boom_cancel  # type: ignore[method-assign]
        try:
            r_409 = await client.delete(f"/api/v1/runs/{active_rid}", headers=alice_h)
        finally:
            app_sup.cancel_execution = orig_cancel  # type: ignore[method-assign]
        assert r_409.status_code == 409
        assert "cannot cancel right now" in r_409.json()["detail"]
