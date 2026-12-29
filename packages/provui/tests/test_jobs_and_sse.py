"""Tests for Phase 3 persistent jobs queue, out-of-process workers, SSE streams, experiment diff and agents."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
import types
from pathlib import Path

import httpx
import pytest
from moto.server import ThreadedMotoServer

from provcat import EmptyConfig, YamlConfig
from provevi import SqliteStore
from provrun import ExecutionHandle, ExecutionStore, SqliteExecutionStore, RunFile, RunSettingError, new_execution_id
from provrun.access import Grant
from provui import (
    AppConfig,
    ConfigError,
    JobSupervisor,
    PasswordFileAuthProvider,
    ProvuiError,
    add_user,
    create_app,
    create_app_from_env,
    seed_demo,
)
from provui import worker as worker_mod
from provui.app import _detect_repo_root
from provui.broker import ActionRequest, AllowAllBroker
from provui.cli import main as provu_main
from provui.jobs import _append_done_if_missing, _pid_alive, execution_to_public_dict
from provui.jobs_api import (
    _agent_name_resource,
    _create_run_resource,
    _diff_exp_resource,
    _experiment_body_resource,
    _filter_live_item,
    _run_file_to_dict,
    _tail_execution_sse,
)


def _make_auth(tmp_path: Path) -> tuple[PasswordFileAuthProvider, dict[str, str], Path]:
    users_file = tmp_path / "users.yaml"
    rec = add_user(
        users_file,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice Researcher",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="correct-horse-battery-staple",
    )
    provider = PasswordFileAuthProvider(users_file=users_file, session_secret="s" * 32)
    token = provider.issue_bearer_token(rec.principal)
    return provider, {"Authorization": f"Bearer {token}"}, users_file


def _parse_sse(text: str) -> list[dict]:
    items: list[dict] = []
    for block in text.strip().split("\n\n"):
        for line in block.splitlines():
            if line.startswith("data:"):
                items.append(json.loads(line[5:].strip()))
    return items


def _wait_terminal(store: ExecutionStore, execution_id: str, timeout: float = 20.0) -> ExecutionHandle:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rec = store.get(execution_id)
        if rec is not None and rec.status in {"completed", "failed", "cancelled"}:
            return rec
        time.sleep(0.05)
    raise AssertionError(f"execution {execution_id} did not finish within {timeout}s; state={store.get(execution_id)}")


def _seed_exec(
    store: ExecutionStore,
    *,
    kind: str = "single_run",
    status: str = "queued",
    actor: str = "alice@example.com",
    orchestrator_name: str = "local_process",
    external_ref: str | None = None,
    log_path: Path | None = None,
    event_log_path: Path | None = None,
    run_ids: tuple[str, ...] = (),
    metadata: dict[str, object] | None = None,
) -> ExecutionHandle:
    handle = ExecutionHandle(
        execution_id=new_execution_id(),
        kind=kind,
        orchestrator_name=orchestrator_name,
        topology="subprocess",
        status=status,
        run_ids=run_ids,
        external_ref=external_ref,
        requested_by=actor,
        event_log_path=str(event_log_path) if event_log_path is not None else None,
        log_path=str(log_path) if log_path is not None else None,
        metadata={"source": "provui", **(metadata or {})},
    )
    return store.upsert(handle)


def test_job_store_helpers_reconcile_and_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Helper edge cases
    assert _pid_alive(None) is False
    assert _pid_alive(0) is False
    assert _pid_alive(99999999) is False
    assert _pid_alive(os.getpid()) is True

    # PermissionError from os.kill means process exists
    monkeypatch.setattr(os, "kill", lambda _pid, _sig: (_ for _ in ()).throw(PermissionError("denied")))
    assert _pid_alive(12345) is True
    monkeypatch.undo()

    # Zombie /proc stat reports not alive; missing /proc stat returns True
    orig_read_text = Path.read_text
    orig_read_bytes = Path.read_bytes
    monkeypatch.setattr(
        Path,
        "read_text",
        lambda self, *a, **kw: (
            "123 (worker) Z 1 2 3" if str(self).startswith("/proc/") else orig_read_text(self, *a, **kw)
        ),
    )
    assert _pid_alive(os.getpid()) is False
    monkeypatch.setattr(
        Path,
        "read_text",
        lambda self, *a, **kw: (
            (_ for _ in ()).throw(OSError("no proc"))
            if str(self).startswith("/proc/")
            else orig_read_text(self, *a, **kw)
        ),
    )
    assert _pid_alive(os.getpid()) is True
    monkeypatch.undo()

    # expect_worker=True rejects PID reuse (pytest is not provui.worker) and falls back cleanly on OSError
    assert _pid_alive(os.getpid(), expect_worker=True) is False
    monkeypatch.setattr(
        Path,
        "read_bytes",
        lambda self: (
            (_ for _ in ()).throw(OSError("no cmdline")) if str(self).endswith("/cmdline") else orig_read_bytes(self)
        ),
    )
    assert _pid_alive(os.getpid(), expect_worker=True) is True
    monkeypatch.undo()

    # _append_done_if_missing handles malformed lines and idempotency
    stream_file = tmp_path / "stream.jsonl"
    stream_file.write_text('\n{bad-json\n{"n": 1, "type": "log", "text": "hi"}\n', encoding="utf-8")
    _append_done_if_missing(stream_file, status="completed", run_id="run-1", exit_code=0)
    _append_done_if_missing(stream_file, status="failed", run_id="run-1", exit_code=1)
    lines = [
        json.loads(line) for line in stream_file.read_text().splitlines() if line.startswith("{") and "type" in line
    ]
    assert len(lines) == 2 and lines[-1]["type"] == "done" and lines[-1]["status"] == "completed"

    # ExecutionStore + JobSupervisor CRUD, validation, log tailing and reconciliation
    store = SqliteExecutionStore(tmp_path / "executions.db")
    missing_eid = "exec-20260101T000000Z-00000000"
    with pytest.raises(RunSettingError, match="invalid execution status"):
        store.transition_status(missing_eid, "bogus")
    assert store.transition_status(missing_eid, "completed") == (None, False)

    with pytest.raises(ProvuiError, match="at least 1"):
        JobSupervisor(store, work_dir=tmp_path / "w", max_concurrent_jobs=0)
    sup = JobSupervisor(store, work_dir=tmp_path / "w", max_concurrent_jobs=2)
    assert sup.tail_log(missing_eid) == []
    with pytest.raises(ProvuiError, match="invalid execution_id"):
        sup._exec_dir("../escape")

    rec = _seed_exec(
        store, kind="single_run", status="queued", actor="alice@example.com", metadata={"params": {"x": 1}}
    )
    assert sup.list_executions(status="queued", kind="single_run")[0].execution_id == rec.execution_id
    log_p = tmp_path / "w" / "worker.log"
    stream_p = tmp_path / "w" / "stream.jsonl"
    log_p.parent.mkdir(parents=True, exist_ok=True)
    log_p.write_text(f"path {tmp_path / 'w'} line\n" * 40, encoding="utf-8")
    stream_p.touch()
    updated, transitioned = store.transition_status(
        rec.execution_id,
        "running",
        external_ref="pid:99999999",
        log_path=str(log_p),
        event_log_path=str(stream_p),
    )
    assert transitioned is True and updated is not None

    # tail_log truncates and redacts roots
    tail = sup.tail_log(rec.execution_id, max_lines=5, max_bytes=200)
    assert len(tail) <= 5 and all(str(tmp_path / "w") not in ln for ln in tail)
    assert any("<work>" in ln for ln in tail)

    # Missing log file returns empty tail
    log_p.unlink()
    assert sup.tail_log(rec.execution_id) == []

    # reconcile() marks dead PID as failed
    reconciled = sup.reconcile()
    assert [h.execution_id for h in reconciled] == [rec.execution_id]
    finished = store.get(rec.execution_id)
    assert finished is not None and finished.status == "failed"
    pub = execution_to_public_dict(finished, redact_roots=sup.redact_roots())
    assert pub["execution_id"] == rec.execution_id and "log_path" not in pub
    # Re-finishing terminal execution is idempotent
    still_failed, changed = store.transition_status(rec.execution_id, "completed")
    assert changed is False and still_failed is not None and still_failed.status == "failed"
    assert sup.cancel("exec-20260101T000000Z-deadbeef") is None
    assert sup.cancel(rec.execution_id).status == "failed"

    # Unbuildable kind (dag_sweep without evidence_db/spec.json) fails cleanly during dispatch without blocking work
    sweep = _seed_exec(
        store,
        kind="dag_sweep",
        status="queued",
        actor="alice@example.com",
        metadata={"queued_for_dispatch": True},
    )
    assert sup.dispatch() == []
    assert store.get(sweep.execution_id).status == "failed"

    # Dispatch skips failed spawn and continues to next queued execution
    sweep2 = _seed_exec(
        store,
        kind="dag_sweep",
        status="queued",
        actor="alice@example.com",
        metadata={"queued_for_dispatch": True},
    )
    next_run = _seed_exec(
        store,
        kind="single_run",
        status="queued",
        actor="alice@example.com",
        metadata={"queued_for_dispatch": True},
    )
    (sup._exec_dir(next_run.execution_id) / "spec.json").write_text("{}", encoding="utf-8")
    spawned_calls: list[str] = []

    class _DummySub:
        pid = 55555

        def wait(self, timeout=None):
            return 0

    def _fake_popen(*_a, **_kw):
        spawned_calls.append("spawned")
        return _DummySub()

    monkeypatch.setattr("provui.jobs.subprocess.Popen", _fake_popen)
    started_ids = sup.dispatch()
    assert started_ids == [next_run.execution_id]
    assert store.get(sweep2.execution_id).status == "failed"
    _wait_terminal(store, next_run.execution_id, timeout=5.0)
    monkeypatch.undo()

    # Spawn OSError marks execution failed cleanly
    monkeypatch.setattr("provui.jobs.subprocess.Popen", lambda *_a, **_kw: (_ for _ in ()).throw(OSError("exec fail")))
    bad_run = sup.enqueue_run(
        actor="alice@example.com",
        run_file_dict={
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@example.com"},
            "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
        },
    )
    assert bad_run.status == "failed" and "failed to spawn worker" in (bad_run.error or "")
    monkeypatch.undo()

    # Tour validation errors when repo_root is unset or script missing
    with pytest.raises(ProvuiError, match="requires repo_root"):
        sup.enqueue_tour(actor="alice@example.com", tour_id="provcat-tutorial")
    empty_repo = tmp_path / "empty-repo"
    empty_repo.mkdir()
    sup_empty_repo = JobSupervisor(store, work_dir=tmp_path / "w2", repo_root=empty_repo)
    with pytest.raises(ProvuiError, match="tour script not found"):
        sup_empty_repo.enqueue_tour(actor="alice@example.com", tour_id="provcat-tutorial")
    sup.shutdown()
    assert sup.dispatch() == []

    # AppConfig Phase 3 env vars + CLI flags
    _, _, users_file = _make_auth(tmp_path)
    cfg = AppConfig.from_env(
        {
            "PROVUI_USERS_FILE": str(users_file),
            "PROVUI_SESSION_SECRET": "x" * 32,
            "PROVUI_EXECUTIONS_DB": str(tmp_path / "custom-executions.db"),
            "PROVUI_RUNS_ROOT": str(tmp_path / "custom-runs"),
            "PROVUI_MAX_CONCURRENT_JOBS": "4",
            "PROVUI_REPO_ROOT": str(empty_repo),
        }
    )
    assert cfg.executions_db == tmp_path / "custom-executions.db"
    assert cfg.runs_root == tmp_path / "custom-runs"
    assert cfg.max_concurrent_jobs == 4
    assert cfg.repo_root == empty_repo
    with pytest.raises(ConfigError, match="PROVUI_MAX_CONCURRENT_JOBS must be an integer"):
        AppConfig.from_env(
            {
                "PROVUI_USERS_FILE": str(users_file),
                "PROVUI_SESSION_SECRET": "x" * 32,
                "PROVUI_MAX_CONCURRENT_JOBS": "no",
            }
        )
    with pytest.raises(ConfigError, match="between 1 and 32"):
        AppConfig.from_env(
            {
                "PROVUI_USERS_FILE": str(users_file),
                "PROVUI_SESSION_SECRET": "x" * 32,
                "PROVUI_MAX_CONCURRENT_JOBS": "99",
            }
        )

    # create_app_from_env builds JobSupervisor automatically when PROVUI_EXECUTIONS_DB is set
    env_app = create_app_from_env(
        {
            "PROVUI_USERS_FILE": str(users_file),
            "PROVUI_SESSION_SECRET": "x" * 32,
            "PROVUI_EXECUTIONS_DB": str(tmp_path / "env-executions.db"),
        }
    )
    assert env_app.state.job_supervisor is not None
    env_app.state.job_supervisor.shutdown()

    # provu serve forwards Phase 3 flags
    called: dict[str, object] = {}
    fake_uvicorn = types.ModuleType("uvicorn")
    fake_uvicorn.run = lambda app, *, host, port: called.update(app=app, host=host, port=port)
    monkeypatch.setitem(sys.modules, "uvicorn", fake_uvicorn)
    monkeypatch.setenv("PROVUI_SESSION_SECRET", "x" * 32)
    rc = provu_main(
        [
            "serve",
            "--users",
            str(users_file),
            "--executions-db",
            str(tmp_path / "cli-executions.db"),
            "--runs-root",
            str(tmp_path / "cli-runs"),
            "--max-concurrent-jobs",
            "3",
            "--repo-root",
            str(empty_repo),
        ]
    )
    assert rc == 0 and called["app"].state.job_supervisor.max_concurrent_jobs == 3
    called["app"].state.job_supervisor.shutdown()


def test_phase3_end_to_end_runs_tours_sse_diff_and_cancel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"

        demo_dir = tmp_path / "demo"
        summary = seed_demo(demo_dir, s3_endpoint=endpoint, org="acme", env="dev")
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

        # Synthetic fast tour scripts in a temporary repo root for deterministic tests.
        fake_repo = tmp_path / "repo"
        (fake_repo / "tours" / "provcat-tutorial").mkdir(parents=True)
        (fake_repo / "tours" / "provcat-tutorial" / "run.sh").write_text(
            f"#!/usr/bin/env bash\necho 'Step 1 running in {fake_repo}'\n"
            'echo "ports:$TOUR_S3_PORT:$TOUR_OTLP_PORT"\n'
            "echo 'Step 2 complete'\n",
            encoding="utf-8",
        )
        (fake_repo / "tours" / "provrun").mkdir(parents=True)
        (fake_repo / "tours" / "provrun" / "run.sh").write_text(
            "#!/usr/bin/env bash\ntrap 'exit 143' TERM\necho 'Started slow tour' \"$@\"\nsleep 30\n",
            encoding="utf-8",
        )
        (fake_repo / "tours" / "provevi").mkdir(parents=True)
        (fake_repo / "tours" / "provevi" / "run.sh").write_text(
            "#!/usr/bin/env bash\necho 'failing tour'\nexit 3\n",
            encoding="utf-8",
        )

        provider, headers, _ = _make_auth(tmp_path)
        source = YamlConfig(Path(summary["catalog"]), writable=True)
        ev_store = SqliteStore(Path(summary["evidence_db"]), create=False)
        exec_store = SqliteExecutionStore(tmp_path / "executions.db")
        supervisor = JobSupervisor(
            exec_store,
            work_dir=tmp_path / "jobs-work",
            max_concurrent_jobs=1,
            catalog_config=summary["catalog"],
            catalog_cache=Path(summary["cache_root"]),
            evidence_db=Path(summary["evidence_db"]),
            runs_root=Path(summary["runs_root"]),
            repo_root=fake_repo,
            cancel_grace_seconds=0.5,
        )
        app = create_app(
            auth_provider=provider,
            catalog_source=source,
            catalog_cache=Path(summary["cache_root"]),
            evidence_store=ev_store,
            job_supervisor=supervisor,
        )
        unconfigured = create_app(
            auth_provider=provider, catalog_source=EmptyConfig(), evidence_store=None, job_supervisor=None
        )

        async def _check() -> None:
            missing_eid = "exec-20260101T000000Z-00000000"
            # Unconfigured server returns 503 on execution actions and configured=False on list endpoints.
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=unconfigured), base_url="http://test") as uc:
                r_execs = await uc.get("/api/v1/executions", headers=headers)
                assert r_execs.status_code == 200 and r_execs.json()["configured"] is False
                assert (await uc.get(f"/api/v1/executions/{missing_eid}", headers=headers)).status_code == 503
                assert (await uc.get(f"/api/v1/executions/{missing_eid}/events", headers=headers)).status_code == 503
                assert (await uc.delete(f"/api/v1/executions/{missing_eid}", headers=headers)).status_code == 503
                assert (await uc.post("/api/v1/tours/provcat-tutorial/run", headers=headers)).status_code == 503
                assert (await uc.get("/api/v1/agents", headers=headers)).json()["configured"] is False
                assert (await uc.get("/api/v1/agents/acme/a", headers=headers)).status_code == 404
                assert (await uc.get("/api/v1/runs/run-1/events", headers=headers)).status_code == 404
                assert (await uc.get("/api/v1/runs/run-1/rerun-spec", headers=headers)).status_code == 404
                assert (await uc.delete("/api/v1/runs/run-1", headers=headers)).status_code == 503

            async with app.router.lifespan_context(app):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                    # System health & tours report Phase 3 + execution_enabled=True.
                    health = (await client.get("/api/v1/system/health", headers=headers)).json()
                    assert health["phase"] == 5 and health["jobs_configured"] is True
                    tours = (await client.get("/api/v1/tours", headers=headers)).json()
                    assert tours["execution_enabled"] is True

                    # 1. Pre-flight dry_run (guided + YAML) and validation errors.
                    base_exp = "experiment://acme/risk/dev/revenue-assistant/baseline"
                    base_project = "project://acme/risk/dev/revenue-assistant"
                    report_uri = "data://acme/demo/dev/reports/revenue-q4.txt"
                    guided_payload = {
                        "run": {
                            "org": "acme",
                            "domain": "risk",
                            "env": "dev",
                            "actor": "spoofed@evil.example",
                            "bundle_scheme": "run",
                        },
                        "project": base_project,
                        "experiment": base_exp,
                        "agent": {
                            "name": "revenue-agent",
                            "backend": "litellm",
                            "model": "gpt-4o-mini",
                            "instructions": "Cite the staged filing.",
                            "prompt": "Summarize Q4 revenue.",
                            "inputs": [report_uri],
                            "stream": True,
                        },
                        "dry_run": True,
                        "mock_response": "Q4 revenue rose 18 percent YoY.",
                        "live_level": "bodies",
                    }
                    dry = await client.post("/api/v1/runs", json=guided_payload, headers=headers)
                    assert dry.status_code == 200
                    dry_body = dry.json()
                    assert dry_body["dry_run"] is True
                    assert dry_body["run_file"]["run"]["actor"] == "alice@example.com"  # anti-spoofing
                    assert len(dry_body["grants"]) == 3
                    assert dry_body["telemetry_policy_sha256"]

                    # YAML dry_run works and rejects secret settings & invalid live_level / telemetry.
                    yaml_body = (
                        "run:\n  org: acme\n  domain: risk\n  env: dev\n  actor: other\n"
                        "agent:\n  name: y\n  backend: litellm\n  model: m\n  prompt: hi\n"
                    )
                    assert (
                        await client.post("/api/v1/runs", json={"yaml": yaml_body, "dry_run": True}, headers=headers)
                    ).status_code == 200
                    assert (
                        await client.post("/api/v1/runs", json={"dry_run": True}, headers=headers)
                    ).status_code == 400
                    assert (
                        await client.post(
                            "/api/v1/runs", json={**guided_payload, "live_level": "invalid"}, headers=headers
                        )
                    ).status_code == 400
                    bad_secret_yaml = yaml_body + "  settings:\n    api_key: sk-nope\n"
                    assert (
                        await client.post(
                            "/api/v1/runs", json={"yaml": bad_secret_yaml, "dry_run": True}, headers=headers
                        )
                    ).status_code == 400
                    assert (
                        await client.post(
                            "/api/v1/runs",
                            json={**guided_payload, "telemetry": {"live": "bogus-level"}},
                            headers=headers,
                        )
                    ).status_code == 400

                    # 2. Enqueue a real out-of-process kind=single_run execution, stream SSE, verify run in SQLite + S3!
                    launch = await client.post(
                        "/api/v1/runs", json={**guided_payload, "dry_run": False}, headers=headers
                    )
                    assert launch.status_code == 202
                    run_exec_id = launch.json()["execution_id"]
                    done_rec = await asyncio.to_thread(_wait_terminal, exec_store, run_exec_id, 25.0)
                    assert done_rec.status == "completed", done_rec
                    assert done_rec.run_ids
                    done_run_id = done_rec.run_ids[0]

                    # Stream execution SSE: default usage omits text, bodies includes text, Last-Event-ID resumes.
                    usage_sse = await client.get(f"/api/v1/executions/{run_exec_id}/events", headers=headers)
                    assert usage_sse.status_code == 200
                    usage_items = _parse_sse(usage_sse.text)
                    assert any(it["type"] == "event" for it in usage_items)
                    assert not any(it["type"] == "text" for it in usage_items)

                    job_sse = await client.get(f"/api/v1/executions/{run_exec_id}/events?level=bodies", headers=headers)
                    assert job_sse.status_code == 200
                    job_items = _parse_sse(job_sse.text)
                    assert any(it["type"] == "event" for it in job_items)
                    assert any(it["type"] == "text" for it in job_items)
                    assert job_items[-1]["type"] == "done" and job_items[-1]["status"] == "completed"

                    names_sse = await client.get(
                        f"/api/v1/executions/{run_exec_id}/events?level=names", headers=headers
                    )
                    assert names_sse.status_code == 200
                    names_items = _parse_sse(names_sse.text)
                    assert not any(it["type"] == "text" for it in names_items)
                    assert any(it["type"] == "event" for it in names_items)
                    assert all(
                        "payload" not in it and "refs" not in it and "spec" not in (it.get("data") or {})
                        for it in names_items
                        if it["type"] == "event"
                    )
                    assert names_items[-1]["type"] == "done"
                    assert (
                        await client.get(f"/api/v1/executions/{run_exec_id}/events?level=bogus", headers=headers)
                    ).status_code == 400

                    mid_n = job_items[len(job_items) // 2]["n"]
                    resumed_sse = await client.get(
                        f"/api/v1/executions/{run_exec_id}/events",
                        headers={**headers, "Last-Event-ID": str(mid_n)},
                    )
                    resumed_items = _parse_sse(resumed_sse.text)
                    assert resumed_items and all(it["n"] > mid_n for it in resumed_items)
                    # Bad Last-Event-ID rejected with 400.
                    assert (
                        await client.get(
                            f"/api/v1/executions/{run_exec_id}/events",
                            headers={**headers, "Last-Event-ID": "not-an-int"},
                        )
                    ).status_code == 400
                    assert (
                        await client.get(
                            f"/api/v1/executions/{run_exec_id}/events",
                            headers={**headers, "Last-Event-ID": "-1"},
                        )
                    ).status_code == 400

                    # Verify the newly created worker run passes cryptographic verify_run().
                    ver = await client.post(f"/api/v1/evidence/runs/{done_run_id}/verify", headers=headers)
                    assert ver.status_code == 200 and ver.json()["ok"] is True

                    # Stream sealed run via /api/v1/runs/{run_id}/events (provevi.live.replay) + Last-Event-ID.
                    replay_sse = await client.get(f"/api/v1/runs/{done_run_id}/events?level=bodies", headers=headers)
                    assert replay_sse.status_code == 200
                    replay_items = _parse_sse(replay_sse.text)
                    assert replay_items[-1]["type"] == "done" and replay_items[-1]["status"] == "completed"
                    replay_resumed = await client.get(
                        f"/api/v1/runs/{done_run_id}/events?level=usage",
                        headers={**headers, "Last-Event-ID": "2"},
                    )
                    assert all(it["n"] > 2 for it in _parse_sse(replay_resumed.text))
                    assert (
                        await client.get(f"/api/v1/runs/{done_run_id}/events?level=bogus", headers=headers)
                    ).status_code == 400
                    assert (await client.get("/api/v1/runs/run-missing/events", headers=headers)).status_code == 404

                    # 3. One-click rerun-spec recovers full spec (prompt, instructions, stream, bundle, pins).
                    rerun = await client.get(f"/api/v1/runs/{done_run_id}/rerun-spec", headers=headers)
                    assert rerun.status_code == 200
                    rr_body = rerun.json()
                    assert rr_body["parent_run"] == done_run_id
                    assert "?at=" in rr_body["run_file"]["agent"]["inputs"][0]["uri"]
                    assert rr_body["run_file"]["agent"]["prompt"] == "Summarize Q4 revenue."
                    assert rr_body["run_file"]["agent"]["instructions"] == "Cite the staged filing."
                    assert rr_body["run_file"]["agent"]["stream"] is True
                    assert rr_body["run_file"]["run"]["bundle_scheme"] == "run"
                    assert "?at=" in rr_body["run_file"]["experiment"]
                    assert "agent:" in rr_body["yaml"]
                    assert (await client.get("/api/v1/runs/run-missing/rerun-spec", headers=headers)).status_code == 404

                    # 3b. Validation & security guards: run.store override, mock_response incompatibility,
                    # telemetry narrowing to None, unrooted file:// confinement, and inherited default_experiment.
                    store_override_yaml = (
                        "run:\n  org: acme\n  domain: risk\n  env: dev\n  actor: a\n"
                        "  store: sqlite:////tmp/evil.db\n"
                        "agent:\n  name: y\n  backend: litellm\n  model: m\n  prompt: hi\n"
                    )
                    assert (
                        await client.post(
                            "/api/v1/runs", json={"yaml": store_override_yaml, "dry_run": True}, headers=headers
                        )
                    ).status_code == 400
                    assert (
                        await client.post(
                            "/api/v1/runs",
                            json={
                                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                                "agent": {"name": "a", "backend": "pydantic-ai", "model": "m", "prompt": "p"},
                                "mock_response": "nope",
                                "dry_run": True,
                            },
                            headers=headers,
                        )
                    ).status_code == 400
                    assert (
                        await client.post(
                            "/api/v1/runs",
                            json={
                                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                                "agent": {
                                    "name": "a",
                                    "backend": "litellm",
                                    "model": "m",
                                    "prompt": "p",
                                    "tools": ["t"],
                                },
                                "mock_response": "nope",
                                "dry_run": True,
                            },
                            headers=headers,
                        )
                    ).status_code == 400
                    narrowed = await client.post(
                        "/api/v1/runs",
                        json={
                            **guided_payload,
                            "telemetry": {"destinations": {}},
                            "dry_run": True,
                        },
                        headers=headers,
                    )
                    assert narrowed.status_code == 200 and narrowed.json()["live_level"] is None
                    # App without explicit experiment inherits default_experiment and unknown app fails softly
                    inherited = await client.post(
                        "/api/v1/runs",
                        json={
                            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                            "project": base_project,
                            "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
                            "dry_run": True,
                        },
                        headers=headers,
                    )
                    assert inherited.status_code == 200
                    assert any(g["resource"] == base_exp for g in inherited.json()["grants"])
                    unknown_proj_dry = await client.post(
                        "/api/v1/runs",
                        json={
                            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                            "project": "project://acme/risk/dev/does-not-exist",
                            "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
                            "dry_run": True,
                        },
                        headers=headers,
                    )
                    assert unknown_proj_dry.status_code == 200
                    # Unrooted file:// input or allow URI blocked with 403
                    assert (
                        await client.post(
                            "/api/v1/runs",
                            json={
                                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                                "agent": {
                                    "name": "a",
                                    "backend": "litellm",
                                    "model": "m",
                                    "prompt": "p",
                                    "inputs": ["file:///etc/passwd"],
                                },
                                "dry_run": True,
                            },
                            headers=headers,
                        )
                    ).status_code == 403
                    assert (
                        await client.post(
                            "/api/v1/runs",
                            json={
                                "run": {
                                    "org": "acme",
                                    "domain": "risk",
                                    "env": "dev",
                                    "actor": "alice",
                                    "allow": ["file:///etc/shadow"],
                                },
                                "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
                                "dry_run": True,
                            },
                            headers=headers,
                        )
                    ).status_code == 403
                    # Unrooted file:// experiment, diff, {version} inputs, entry-override experiment.yaml,
                    # and match-constrained / dynamic-store run bundle schemes all blocked with 403.
                    unrooted_cfg = tmp_path / "unrooted.yaml"
                    unrooted_cfg.write_text(
                        "stores:\n"
                        "  unrooted-local: {driver: file}\n"
                        "  local-acme: {driver: file}\n"
                        "schemes:\n"
                        "  experiment:\n"
                        "    parts: [org, domain, env, project, name]\n"
                        "    rest: path\n"
                        '    target: "file:///tmp/{org}/{domain}/{env}/{project}/{name}/{path}"\n'
                        "  model:\n"
                        "    parts: [org, domain, env, project, name]\n"
                        '    target: "unrooted-local:///etc/{version}"\n'
                        "  run:\n"
                        "    parts: [org, domain, env]\n"
                        "    rest: path\n"
                        '    match: {env: "only-prod"}\n'
                        '    target: "unrooted-local:///tmp/{org}/{domain}/{env}/{path}"\n'
                        "  dynrun:\n"
                        "    parts: [org, domain, env, run_id, sub]\n"
                        "    rest: path\n"
                        '    match: {org: "acme", run_id: "run-2026.*", sub: "output"}\n'
                        '    target: "local-{org}:///tmp/{domain}/{env}/{run_id}/{sub}/{path}"\n'
                        "  entryrun:\n"
                        "    parts: [org, domain, env]\n"
                        "    rest: path\n"
                        '    target: "s3://safe-bucket/{org}/{domain}/{env}/{path}"\n'
                        "entries:\n"
                        '  "entryrun://acme/risk/dev": {target: "file:///tmp/entryrun"}\n'
                        '  "experiment://acme/risk/dev/p/masked": {target: "s3://safe-bucket/masked"}\n',
                        encoding="utf-8",
                    )
                    unrooted_app = create_app(
                        auth_provider=provider,
                        catalog_source=YamlConfig(unrooted_cfg, writable=True),
                        evidence_store=ev_store,
                        job_supervisor=supervisor,
                    )
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=unrooted_app), base_url="http://test"
                    ) as uc_file:
                        for exp_target in ("experiment://acme/risk/dev/p/e", "experiment://acme/risk/dev/p/masked"):
                            assert (
                                await uc_file.post(
                                    "/api/v1/experiments",
                                    json={"uri": exp_target, "kind": "ml", "description": "x"},
                                    headers=headers,
                                )
                            ).status_code == 403
                            assert (
                                await uc_file.get(
                                    "/api/v1/experiments/diff",
                                    params={
                                        "left_pin": f"{exp_target}?at=commit:1",
                                        "right_pin": f"{exp_target}?at=commit:2",
                                    },
                                    headers=headers,
                                )
                            ).status_code == 403
                        # Masked experiment.yaml entry fallback blocked on POST /api/v1/runs
                        assert (
                            await uc_file.post(
                                "/api/v1/runs",
                                json={
                                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                                    "experiment": "experiment://acme/risk/dev/p/masked",
                                    "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
                                    "dry_run": True,
                                },
                                headers=headers,
                            )
                        ).status_code == 403
                        # Also block ?at=stage:prod when schemes.experiment requires {ref} on an unrooted file store
                        ref_cfg = tmp_path / "unrooted-ref.yaml"
                        ref_cfg.write_text(
                            "stores:\n"
                            "  unrooted-local: {driver: file}\n"
                            "schemes:\n"
                            "  experiment:\n"
                            "    parts: [org, domain, env, project, name]\n"
                            "    rest: path\n"
                            '    target: "unrooted-local:///etc/{ref}/{path}"\n'
                            "entries:\n"
                            '  "experiment://acme/risk/dev/p/masked": {target: "s3://safe-bucket/masked"}\n',
                            encoding="utf-8",
                        )
                        ref_app = create_app(
                            auth_provider=provider,
                            catalog_source=YamlConfig(ref_cfg, writable=True),
                            evidence_store=ev_store,
                            job_supervisor=supervisor,
                        )
                        async with httpx.AsyncClient(
                            transport=httpx.ASGITransport(app=ref_app), base_url="http://test"
                        ) as uc_ref:
                            assert (
                                await uc_ref.post(
                                    "/api/v1/runs",
                                    json={
                                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                                        "experiment": "experiment://acme/risk/dev/p/masked?at=stage:prod",
                                        "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
                                        "dry_run": True,
                                    },
                                    headers=headers,
                                )
                            ).status_code == 403
                        # {version}-templated unrooted file:// scheme blocked with ?at=version:...
                        assert (
                            await uc_file.post(
                                "/api/v1/runs",
                                json={
                                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                                    "agent": {
                                        "name": "a",
                                        "backend": "litellm",
                                        "model": "m",
                                        "prompt": "p",
                                        "inputs": ["model://acme/risk/dev/proj/x?at=version:passwd"],
                                    },
                                    "dry_run": True,
                                },
                                headers=headers,
                            )
                        ).status_code == 403
                        for bad_scheme in ("run", "file", "unrooted-local", "entryrun", "dynrun"):
                            assert (
                                await uc_file.post(
                                    "/api/v1/runs",
                                    json={
                                        "run": {
                                            "org": "acme",
                                            "domain": "risk",
                                            "env": "dev",
                                            "actor": "alice",
                                            "bundle_scheme": bad_scheme,
                                        },
                                        "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
                                        "dry_run": True,
                                    },
                                    headers=headers,
                                )
                            ).status_code == 403

                    # 4. Run allowlisted tour out-of-process, check catalog project_uri resolution, log redaction + SSE.
                    t_resp = await client.post(
                        "/api/v1/tours/provcat-tutorial/run", json={"online": False}, headers=headers
                    )
                    assert t_resp.status_code == 202
                    assert t_resp.json()["execution"]["app_uri"] == "project://acme/tours/dev/provcat-tutorial"
                    tour_exec_id = t_resp.json()["execution_id"]
                    tour_done = await asyncio.to_thread(_wait_terminal, exec_store, tour_exec_id, 15.0)
                    assert tour_done.status == "completed"

                    tour_detail = await client.get(f"/api/v1/executions/{tour_exec_id}", headers=headers)
                    assert tour_detail.status_code == 200
                    td_body = tour_detail.json()
                    assert "log_path" not in td_body["execution"] and "event_log_path" not in td_body["execution"]
                    assert any("<work>" in line for line in td_body["log_tail"])

                    tour_sse = await client.get(f"/api/v1/executions/{tour_exec_id}/events", headers=headers)
                    tour_items = _parse_sse(tour_sse.text)
                    assert any(it["type"] == "log" and "<work>" in it["text"] for it in tour_items)
                    port_lines = [it["text"] for it in tour_items if it["type"] == "log" and "ports:" in it["text"]]
                    assert port_lines and port_lines[0].strip().count(":") == 2
                    _, s3_p, otlp_p = port_lines[0].strip().split(":")
                    assert s3_p.isdigit() and otlp_p.isdigit()
                    assert tour_items[-1]["type"] == "done" and tour_items[-1]["status"] == "completed"

                    # Failing tour exits cleanly with status=failed.
                    t_fail = await client.post("/api/v1/tours/provevi/run", headers=headers)
                    assert t_fail.status_code == 202
                    fail_done = await asyncio.to_thread(_wait_terminal, exec_store, t_fail.json()["execution_id"], 15.0)
                    assert fail_done.status == "failed" and fail_done.exit_code == 3

                    # Tour errors: unknown tour (404), invalid project_uri (400), online clamped.
                    assert (await client.post("/api/v1/tours/unknown/run", headers=headers)).status_code == 404
                    assert (
                        await client.post(
                            "/api/v1/tours/provcat-tutorial/run",
                            json={"project_uri": "app://acme/tours/dev/b"},
                            headers=headers,
                        )
                    ).status_code == 400
                    clamped_online = await client.post(
                        "/api/v1/tours/provcat-tutorial/run", json={"online": True}, headers=headers
                    )
                    assert clamped_online.status_code == 202
                    assert clamped_online.json()["execution"]["metadata"]["params"]["online"] is False
                    await asyncio.to_thread(_wait_terminal, exec_store, clamped_online.json()["execution_id"], 15.0)

                    # 5. Concurrency cap (max_concurrent_jobs=1) + cancellation of queued AND running executions!
                    slow1 = await client.post("/api/v1/tours/provrun/run", json={"online": True}, headers=headers)
                    assert slow1.status_code == 202
                    slow1_id = slow1.json()["execution_id"]
                    slow2 = await client.post("/api/v1/tours/provrun/run", headers=headers)
                    assert slow2.status_code == 202
                    slow2_id = slow2.json()["execution_id"]
                    assert exec_store.get(slow2_id).status == "queued"

                    # Cancel queued execution first, then cancel running execution.
                    c2 = await client.delete(f"/api/v1/executions/{slow2_id}", headers=headers)
                    assert c2.status_code == 200 and c2.json()["execution"]["status"] == "cancelled"
                    c1 = await client.delete(f"/api/v1/executions/{slow1_id}", headers=headers)
                    assert c1.status_code == 200 and c1.json()["execution"]["status"] == "cancelled"

                    # DELETE /api/v1/runs/{run_id} and execution list/validation error branches.
                    assert (await client.delete(f"/api/v1/runs/{done_run_id}", headers=headers)).status_code == 200
                    assert (await client.delete("/api/v1/runs/run-no-job", headers=headers)).status_code == 404
                    assert (
                        await client.get("/api/v1/executions?status=completed&kind=single_run", headers=headers)
                    ).status_code == 200
                    assert (await client.get("/api/v1/executions?status=bad", headers=headers)).status_code == 400
                    assert (await client.get("/api/v1/executions?kind=bad", headers=headers)).status_code == 400
                    assert (await client.get("/api/v1/executions/bad..id", headers=headers)).status_code == 400
                    assert (await client.get(f"/api/v1/executions/{missing_eid}", headers=headers)).status_code == 404
                    assert (
                        await client.delete(f"/api/v1/executions/{missing_eid}", headers=headers)
                    ).status_code == 404
                    assert (
                        await client.get(f"/api/v1/executions/{missing_eid}/events", headers=headers)
                    ).status_code == 404

                    # 6. Author two versions of an experiment and diff them side by side!
                    new_exp_uri = "experiment://acme/risk/dev/revenue-assistant/authored-eval"
                    v1 = await client.post(
                        "/api/v1/experiments",
                        json={
                            "uri": new_exp_uri,
                            "kind": "agent-eval",
                            "description": "First version of authored eval",
                            "inputs": [report_uri],
                            "metrics": ["accuracy"],
                            "project": base_project,
                            "type": "revenue-qa",
                            "message": "v1",
                        },
                        headers=headers,
                    )
                    assert v1.status_code == 200
                    pin1 = v1.json()["pin"]

                    v2 = await client.post(
                        "/api/v1/experiments",
                        json={
                            "uri": new_exp_uri,
                            "kind": "agent-eval",
                            "description": "Second version with citation metric",
                            "inputs": [report_uri],
                            "metrics": ["accuracy", "citation_precision"],
                            "project": base_project,
                            "type": "revenue-qa",
                            "message": "v2",
                        },
                        headers=headers,
                    )
                    assert v2.status_code == 200
                    pin2 = v2.json()["pin"]

                    diff = await client.get(
                        "/api/v1/experiments/diff",
                        params={"left_pin": pin1, "right_pin": pin2},
                        headers=headers,
                    )
                    assert diff.status_code == 200
                    diff_body = diff.json()
                    changed_fields = {c["field"] for c in diff_body["changes"]}
                    assert changed_fields == {"description", "metrics"}
                    assert "citation_precision" in diff_body["unified_diff"]

                    # 7. Agents registry endpoints.
                    agents_res = await client.get("/api/v1/agents", headers=headers)
                    assert agents_res.status_code == 200 and len(agents_res.json()["agents"]) >= 1
                    first_agent_id = agents_res.json()["agents"][0]["id"]
                    agent_det = await client.get(f"/api/v1/agents/{first_agent_id}", headers=headers)
                    assert agent_det.status_code == 200 and agent_det.json()["agent"]["id"] == first_agent_id
                    assert (await client.get("/api/v1/agents/acme/..bad", headers=headers)).status_code == 400
                    assert (await client.get("/api/v1/agents/acme/no/such/agent", headers=headers)).status_code == 404

            # 8. RBAC exact-deny checks on create_run (guided, YAML, allow, inherited exp),
            # executions/{id}/events (evidence.read), agents trailing slash, author/diff experiment.
            denied = {report_uri, new_exp_uri, first_agent_id}
            denied_actions: set[tuple[str, str]] = {("evidence.read", run_exec_id), ("run.create", "*")}

            class _DenyBroker(AllowAllBroker):
                def decide_action(self, request: ActionRequest) -> Grant:
                    if request.resource in denied or (request.action, request.resource) in denied_actions:
                        return Grant(
                            id="deny-p3",
                            uri=request.resource,
                            mode="write",
                            decision="deny",
                            reason=f"denied {request.action}:{request.resource}",
                            expires_at=None,
                            policy="test-deny",
                        )
                    return super().decide_action(request)

            guarded = create_app(
                auth_provider=provider,
                broker=_DenyBroker(),
                catalog_source=source,
                catalog_cache=Path(summary["cache_root"]),
                evidence_store=ev_store,
                job_supervisor=supervisor,
            )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=guarded), base_url="http://test") as gc:
                # GET /executions/{id}/events requires evidence.read (denied even when run.read is allowed)
                assert (await gc.get(f"/api/v1/executions/{run_exec_id}", headers=headers)).status_code == 200
                assert (await gc.get(f"/api/v1/executions/{run_exec_id}/events", headers=headers)).status_code == 403
                # Trailing slash on /agents/{name:path} cannot bypass canonical agent:// deny
                assert (await gc.get(f"/api/v1/agents/{first_agent_id}/", headers=headers)).status_code == 403
                # YAML create_run extracts experiment / app for @require and never trusts decoy JSON app/experiment
                yaml_denied_exp = (
                    f"run:\n  org: acme\n  domain: risk\n  env: dev\n  actor: a\n"
                    f"experiment: {new_exp_uri}\n"
                    f"agent:\n  name: a\n  backend: litellm\n  model: m\n  prompt: p\n"
                )
                assert (
                    await gc.post("/api/v1/runs", json={"yaml": yaml_denied_exp, "dry_run": True}, headers=headers)
                ).status_code == 403
                yaml_adhoc = (
                    "run:\n  org: acme\n  domain: risk\n  env: dev\n  actor: a\n"
                    "agent:\n  name: a\n  backend: litellm\n  model: m\n  prompt: p\n"
                )
                assert (
                    await gc.post(
                        "/api/v1/runs",
                        json={"yaml": yaml_adhoc, "project": base_project, "dry_run": True},
                        headers=headers,
                    )
                ).status_code == 403
                # Guided run with allowed app still passes outer @require before checking inner inputs/allow
                assert (
                    await gc.post(
                        "/api/v1/runs",
                        json={
                            "run": {
                                "org": "acme",
                                "domain": "risk",
                                "env": "dev",
                                "actor": "alice",
                                "allow": [report_uri],
                            },
                            "project": base_project,
                            "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
                            "dry_run": True,
                        },
                        headers=headers,
                    )
                ).status_code == 403
                assert (
                    await gc.post(
                        "/api/v1/runs",
                        json={
                            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                            "project": base_project,
                            "agent": {
                                "name": "a",
                                "backend": "litellm",
                                "model": "m",
                                "prompt": "p",
                                "inputs": [report_uri],
                            },
                            "dry_run": True,
                        },
                        headers=headers,
                    )
                ).status_code == 403
                assert (
                    await gc.post(
                        "/api/v1/experiments",
                        json={"uri": new_exp_uri, "kind": "ml", "description": "blocked"},
                        headers=headers,
                    )
                ).status_code == 403
                assert (
                    await gc.get(
                        "/api/v1/experiments/diff",
                        params={"left_pin": f"{base_exp}?at=commit:abc", "right_pin": pin2},
                        headers=headers,
                    )
                ).status_code == 403

        asyncio.run(_check())

        # 9. In-process worker.main() checks for run + tour (ensures full coverage of worker.py).
        w_store = SqliteExecutionStore(tmp_path / "worker-inproc.db")
        w_run = _seed_exec(w_store, kind="single_run", status="running", actor="alice@example.com")
        spec_f = tmp_path / "inproc-spec.json"
        spec_f.write_text(
            json.dumps(
                {
                    "run_file": {
                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@example.com"},
                        "agent": {
                            "name": "inproc-agent",
                            "backend": "litellm",
                            "model": "gpt-4o-mini",
                            "prompt": "Hello",
                            "stream": True,
                        },
                    },
                    "mock_response": "Hello world from worker",
                    "live_level": "bodies",
                }
            ),
            encoding="utf-8",
        )
        w_stream = tmp_path / "inproc-run.jsonl"
        rc_run = worker_mod.main(
            [
                "run",
                "--executions-db",
                str(w_store.path),
                "--execution-id",
                w_run.execution_id,
                "--spec-file",
                str(spec_f),
                "--stream-file",
                str(w_stream),
                "--runs-root",
                str(tmp_path / "inproc-runs"),
                "--evidence-db",
                str(tmp_path / "inproc-ev.db"),
            ]
        )
        assert rc_run == 0 and w_store.get(w_run.execution_id).status == "completed"

        # Worker rejects run.store override and handles live_level=None cleanly without widening
        assert worker_mod._live_policy(None).live_level() is None
        w_bad_store = _seed_exec(w_store, kind="single_run", status="running", actor="alice@example.com")
        bad_store_spec = tmp_path / "bad-store-spec.json"
        bad_store_spec.write_text(
            json.dumps(
                {
                    "run_file": {
                        "run": {
                            "org": "acme",
                            "domain": "risk",
                            "env": "dev",
                            "actor": "alice@example.com",
                            "store": "sqlite:////tmp/nope.db",
                        },
                        "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
                    },
                    "live_level": None,
                }
            ),
            encoding="utf-8",
        )
        rc_bad_store = worker_mod.main(
            [
                "run",
                "--executions-db",
                str(w_store.path),
                "--execution-id",
                w_bad_store.execution_id,
                "--spec-file",
                str(bad_store_spec),
                "--stream-file",
                str(tmp_path / "bad-store.jsonl"),
                "--runs-root",
                str(tmp_path / "inproc-runs"),
            ]
        )
        assert rc_bad_store == 1 and w_store.get(w_bad_store.execution_id).status == "failed"

        # Worker also enforces unrooted file:// confinement independently (including inherited default_experiment)
        w_unrooted = _seed_exec(w_store, kind="single_run", status="running", actor="alice@example.com")
        unrooted_worker_cfg = tmp_path / "worker-unrooted.yaml"
        unrooted_worker_cfg.write_text(
            "schemes:\n"
            "  experiment:\n"
            "    parts: [org, domain, env, project, name]\n"
            "    rest: path\n"
            '    target: "file:///tmp/{org}/{domain}/{env}/{project}/{name}/{path}"\n'
            "projects:\n"
            '  "project://acme/risk/dev/bad-proj":\n'
            "    kind: agent\n"
            "    description: bad\n"
            "    owner: ops\n"
            '    default_experiment: "experiment://acme/risk/dev/p/e"\n',
            encoding="utf-8",
        )
        unrooted_spec = tmp_path / "unrooted-worker-spec.json"
        unrooted_spec.write_text(
            json.dumps(
                {
                    "run_file": {
                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@example.com"},
                        "project": "project://acme/risk/dev/bad-proj",
                        "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
                    },
                    "live_level": "names",
                }
            ),
            encoding="utf-8",
        )
        rc_unrooted = worker_mod.main(
            [
                "run",
                "--executions-db",
                str(w_store.path),
                "--execution-id",
                w_unrooted.execution_id,
                "--spec-file",
                str(unrooted_spec),
                "--stream-file",
                str(tmp_path / "unrooted-worker.jsonl"),
                "--runs-root",
                str(tmp_path / "inproc-runs"),
                "--catalog-config",
                str(unrooted_worker_cfg),
            ]
        )
        assert rc_unrooted == 1 and w_store.get(w_unrooted.execution_id).status == "failed"

        # Worker tolerates unknown app gracefully when checking inherited default_experiment
        w_missing_app = _seed_exec(w_store, kind="single_run", status="running", actor="alice@example.com")
        missing_app_spec = tmp_path / "missing-app-spec.json"
        missing_app_spec.write_text(
            json.dumps(
                {
                    "run_file": {
                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@example.com"},
                        "project": "project://acme/risk/dev/no-such-proj",
                        "agent": {
                            "name": "a",
                            "backend": "litellm",
                            "model": "m",
                            "prompt": "p",
                            "inputs": ["file:///etc/passwd"],
                        },
                    },
                    "live_level": "names",
                }
            ),
            encoding="utf-8",
        )
        rc_missing_app = worker_mod.main(
            [
                "run",
                "--executions-db",
                str(w_store.path),
                "--execution-id",
                w_missing_app.execution_id,
                "--spec-file",
                str(missing_app_spec),
                "--stream-file",
                str(tmp_path / "missing-app.jsonl"),
                "--runs-root",
                str(tmp_path / "inproc-runs"),
            ]
        )
        assert rc_missing_app == 1 and w_store.get(w_missing_app.execution_id).status == "failed"

        w_tour = _seed_exec(w_store, kind="tour", status="running", actor="alice@example.com")
        rc_tour = worker_mod.main(
            [
                "tour",
                "--executions-db",
                str(w_store.path),
                "--execution-id",
                w_tour.execution_id,
                "--tour-id",
                "provcat-tutorial",
                "--repo-root",
                str(fake_repo),
                "--stream-file",
                str(tmp_path / "inproc-tour.jsonl"),
                "--log-file",
                str(tmp_path / "inproc-tour.log"),
                "--scratch-dir",
                str(tmp_path / "inproc-scratch"),
            ]
        )
        assert rc_tour == 0 and w_store.get(w_tour.execution_id).status == "completed"

        # Unknown tour and missing script error branches in worker.main().
        w_bad1 = _seed_exec(w_store, kind="tour", status="running", actor="alice@example.com")
        assert (
            worker_mod.main(
                [
                    "tour",
                    "--executions-db",
                    str(w_store.path),
                    "--execution-id",
                    w_bad1.execution_id,
                    "--tour-id",
                    "nope",
                    "--repo-root",
                    str(fake_repo),
                    "--stream-file",
                    str(tmp_path / "bad1.jsonl"),
                    "--log-file",
                    str(tmp_path / "bad1.log"),
                    "--scratch-dir",
                    str(tmp_path / "bad1-scratch"),
                ]
            )
            == 2
        )
        w_bad2 = _seed_exec(w_store, kind="tour", status="running", actor="alice@example.com")
        assert (
            worker_mod.main(
                [
                    "tour",
                    "--executions-db",
                    str(w_store.path),
                    "--execution-id",
                    w_bad2.execution_id,
                    "--tour-id",
                    "provevi-tutorial",
                    "--repo-root",
                    str(fake_repo),
                    "--stream-file",
                    str(tmp_path / "bad2.jsonl"),
                    "--log-file",
                    str(tmp_path / "bad2.log"),
                    "--scratch-dir",
                    str(tmp_path / "bad2-scratch"),
                ]
            )
            == 2
        )
    finally:
        server.stop()


def test_phase3_edge_branches_and_full_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # 1. _detect_repo_root returns None when neither cwd nor package dir contains tours/tutorial/run.sh.
    empty = tmp_path / "no-tours"
    empty.mkdir()
    monkeypatch.setattr(Path, "is_file", lambda _self: False)
    assert _detect_repo_root(None) is None
    monkeypatch.undo()

    # 2. JobSupervisor edge branches: _terminate_pid, _watch_process, shutdown.
    store = SqliteExecutionStore(tmp_path / "edge-executions.db")
    sup = JobSupervisor(store, work_dir=tmp_path / "edge-work", max_concurrent_jobs=2, cancel_grace_seconds=0.05)

    # _terminate_pid ProcessLookupError / PermissionError (with _pid_alive mocked True)
    monkeypatch.setattr("provui.jobs._pid_alive", lambda _pid, **_kw: True)
    monkeypatch.setattr(os, "killpg", lambda _pid, _sig: (_ for _ in ()).throw(ProcessLookupError()))
    sup._terminate_pid(99999)
    monkeypatch.setattr(os, "killpg", lambda _pid, _sig: (_ for _ in ()).throw(PermissionError()))
    sup._terminate_pid(99999)

    # _terminate_pid SIGKILL escalation when process ignores SIGTERM
    sigs: list[int] = []

    def _record_sig(_pid: int, sig: int) -> None:
        sigs.append(sig)
        if sig == 9:
            raise ProcessLookupError()

    monkeypatch.setattr(os, "killpg", _record_sig)
    sup._terminate_pid(12345)
    assert len(sigs) == 2 and sigs[-1] == 9
    monkeypatch.undo()

    # _watch_process fallback when worker exited with code 0 or 2 without calling transition_status()
    class _FakeProc:
        def __init__(self, rc: int, timeout_on_wait: bool = False) -> None:
            self.pid = 424242
            self._rc = rc
            self._timeout = timeout_on_wait

        def wait(self, timeout=None):
            if self._timeout and timeout is not None:
                raise worker_mod.subprocess.TimeoutExpired("cmd", timeout)
            return self._rc

    s_ok = tmp_path / "ok.jsonl"
    j_ok = _seed_exec(
        store, kind="single_run", status="running", actor="a@example.com", external_ref="pid:1", event_log_path=s_ok
    )
    sup._watch_process(j_ok.execution_id, _FakeProc(0), s_ok)
    assert store.get(j_ok.execution_id).status == "completed"

    s_err = tmp_path / "err.jsonl"
    j_err = _seed_exec(
        store, kind="single_run", status="running", actor="a@example.com", external_ref="pid:1", event_log_path=s_err
    )
    sup._watch_process(j_err.execution_id, _FakeProc(2), s_err)
    assert store.get(j_err.execution_id).status == "failed"

    # Queued cancel when event_log_path is already set
    q_stream = sup.work_dir / "q.jsonl"
    q_stream.parent.mkdir(parents=True, exist_ok=True)
    q_stream.touch()
    j_q = _seed_exec(store, kind="single_run", status="queued", actor="a@example.com", event_log_path=q_stream)
    assert sup.cancel(j_q.execution_id).status == "cancelled" and '"type": "done"' in q_stream.read_text(
        encoding="utf-8"
    )

    # Running cancel where proc.wait times out
    to_stream = sup.work_dir / "to.jsonl"
    to_stream.touch()
    j_to = _seed_exec(
        store,
        kind="single_run",
        status="running",
        actor="a@example.com",
        external_ref="pid:99999999",
        event_log_path=to_stream,
    )
    sup._procs[j_to.execution_id] = _FakeProc(0, timeout_on_wait=True)
    assert sup.cancel(j_to.execution_id).status == "cancelled"
    sup._procs.pop(j_to.execution_id, None)

    # _spawn_locked when transition_status returns (None, False) (raced cancellation)
    j_race = _seed_exec(store, kind="single_run", status="running", actor="a@example.com")
    (sup._exec_dir(j_race.execution_id) / "spec.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr("provui.jobs.subprocess.Popen", lambda *_a, **_kw: _FakeProc(0))
    monkeypatch.setattr(sup.execution_store, "transition_status", lambda *_a, **_kw: (None, False))
    monkeypatch.setattr(sup, "_terminate_pid", lambda _pid: None)
    assert sup._spawn_locked(j_race) is False
    monkeypatch.undo()

    # shutdown() terminates active procs cleanly (including TimeoutExpired)
    sd_stream = tmp_path / "sd.jsonl"
    sd_stream.touch()
    j_sd = _seed_exec(
        store,
        kind="single_run",
        status="running",
        actor="a@example.com",
        external_ref="pid:99999999",
        event_log_path=sd_stream,
    )
    sup._procs[j_sd.execution_id] = _FakeProc(0, timeout_on_wait=True)
    sup.shutdown()
    assert store.get(j_sd.execution_id).status == "cancelled"

    # 3. jobs_api helpers & SSE edge branches
    rf_full = RunFile.from_dict(
        {
            "run": {
                "org": "acme",
                "domain": "risk",
                "env": "dev",
                "actor": "a@example.com",
                "allow": ["data://acme/demo/dev/x.txt"],
                "bundle_scheme": "run",
                "store": "file",
            },
            "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
            "telemetry": {"destinations": {}},
        }
    )
    rf_d = _run_file_to_dict(rf_full)
    assert rf_d["run"]["allow"] == ["data://acme/demo/dev/x.txt"] and rf_d["run"]["store"] == "file"
    assert rf_d["telemetry"] == {"destinations": {}}

    class _FakeReq:
        def __init__(
            self,
            body: bytes = b"{}",
            qp: dict[str, str] | None = None,
            pp: dict[str, str] | None = None,
            disconnect_after: int = 99,
        ) -> None:
            self._body = body
            self.query_params = qp or {}
            self.path_params = pp or {}
            self._calls = 0
            self._disconnect_after = disconnect_after

        async def body(self) -> bytes:
            return self._body

        async def is_disconnected(self) -> bool:
            self._calls += 1
            return self._calls > self._disconnect_after

    # Seed one real run in ev_store before entering the async event loop.
    provider, headers, _ = _make_auth(tmp_path)
    ev_store = SqliteStore(tmp_path / "edge-ev.db", create=True)
    spec_f = tmp_path / "ev-spec.json"
    spec_f.write_text(
        json.dumps(
            {
                "run_file": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@example.com"},
                    "agent": {"name": "ag", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "hi"},
                },
                "mock_response": "hello",
                "live_level": "bodies",
            }
        ),
        encoding="utf-8",
    )
    j_ev = _seed_exec(store, kind="single_run", status="running", actor="alice@example.com")
    assert (
        worker_mod.main(
            [
                "run",
                "--executions-db",
                str(store.path),
                "--execution-id",
                j_ev.execution_id,
                "--spec-file",
                str(spec_f),
                "--stream-file",
                str(tmp_path / "ev-stream.jsonl"),
                "--runs-root",
                str(tmp_path / "ev-runs"),
                "--evidence-db",
                str(ev_store.path),
            ]
        )
        == 0
    )
    seeded_handle = store.get(j_ev.execution_id)
    assert seeded_handle is not None and seeded_handle.run_ids
    seeded_rid = seeded_handle.run_ids[0]

    async def _check_async_helpers() -> None:
        assert await _experiment_body_resource(_FakeReq(b"{}")) == "*"
        assert (
            await _experiment_body_resource(_FakeReq(b'{"uri": "acme/risk/dev/p/e"}'))
            == "experiment://acme/risk/dev/p/e"
        )
        assert _diff_exp_resource(_FakeReq(qp={})) == "*"
        assert (
            _diff_exp_resource(_FakeReq(qp={"left_pin": "acme/risk/dev/p/e?at=commit:1"}))
            == "experiment://acme/risk/dev/p/e"
        )
        assert _agent_name_resource(_FakeReq(pp={"name": "acme/bot/"})) == "acme/bot"
        assert _agent_name_resource(_FakeReq(pp={})) == "*"
        from provcat import AccessDenied, Catalog

        empty_cat = Catalog(EmptyConfig().load(None))
        assert worker_mod._target_is_unrooted_file(empty_cat, None) is False
        assert worker_mod._target_is_unrooted_file(empty_cat, "no-scheme-here") is False
        assert worker_mod._target_is_unrooted_file(empty_cat, "s3://bucket/key") is False
        assert worker_mod._target_is_unrooted_file(empty_cat, "{any}://bucket/key") is True
        worker_mod._assert_uri_confined(empty_cat, "unknown://acme/risk/dev/x")
        with pytest.raises(ProvuiError, match="unrooted file://"):
            worker_mod._assert_uri_confined(empty_cat, "file:relative-path")
        # _open_worker_catalog replaces unrooted file:// stores with _BlockedFileStore at the Catalog boundary
        guarded_cat = worker_mod._open_worker_catalog(None, None)
        with pytest.raises(AccessDenied, match="unrooted file://"):
            guarded_cat.read("file:///etc/passwd")
        assert (
            await _create_run_resource(
                _FakeReq(
                    json.dumps(
                        {
                            "yaml": (
                                "run:\n  org: acme\n  domain: risk\n  env: dev\n  actor: a\n"
                                "project: project://acme/risk/dev/a\n"
                                "agent:\n  name: n\n  backend: litellm\n  model: m\n  prompt: p\n"
                            )
                        }
                    ).encode()
                )
            )
            == "project://acme/risk/dev/a"
        )
        assert await _create_run_resource(_FakeReq(b'{"yaml": "not: [valid"}')) == "*"
        assert _filter_live_item({"type": "text", "text": "secret"}, "names") is None
        ev_no_n = _filter_live_item(
            {"type": "event", "run_id": "r1", "seq": 1, "event": "model_called", "data": {"prompt": "secret"}},
            "names",
        )
        assert ev_no_n is not None and "n" not in ev_no_n and "prompt" not in (ev_no_n.get("data") or {})

        # _tail_execution_sse: disconnect, missing exec, bad lines, done skip, filtered text, synth done, partial line.
        out1 = [f async for f in _tail_execution_sse(_FakeReq(disconnect_after=0), sup, j_ok.execution_id, after=0)]
        assert out1 == []
        out2 = [f async for f in _tail_execution_sse(_FakeReq(), sup, "exec-20260101T000000Z-00000000", after=0)]
        assert out2 == []

        # Stream with blank, bad JSON, non-dict JSON, filtered text, and already-skipped done
        s_p = sup.work_dir / "weird.jsonl"
        s_p.write_text(
            '\n{bad\n"just-a-string"\n{"n": 1, "type": "text", "text": "skip"}\n'
            '{"n": 2, "type": "done", "status": "completed"}\n',
            encoding="utf-8",
        )
        j_s = _seed_exec(
            store,
            kind="single_run",
            status="completed",
            actor="a@example.com",
            external_ref="pid:1",
            event_log_path=s_p,
        )
        out3 = [f async for f in _tail_execution_sse(_FakeReq(), sup, j_s.execution_id, after=5, level="names")]
        assert out3 == []

        # Terminal execution without a done frame emits synthetic done including run_id
        nd_p = sup.work_dir / "nodone.jsonl"
        nd_p.write_text('{"n": 1, "type": "log", "text": "hi"}\n', encoding="utf-8")
        j_nodone = _seed_exec(
            store,
            kind="single_run",
            status="failed",
            actor="a@example.com",
            external_ref="pid:1",
            event_log_path=nd_p,
            run_ids=("run-synth",),
        )
        out_nd = [f async for f in _tail_execution_sse(_FakeReq(), sup, j_nodone.execution_id, after=0)]
        parsed_nd = _parse_sse("".join(out_nd))
        assert parsed_nd[-1]["type"] == "done" and parsed_nd[-1]["run_id"] == "run-synth"

        # Partial JSON line written across two polls is buffered and emitted cleanly once newline arrives
        part_p = sup.work_dir / "partial.jsonl"
        part_p.write_text('{"n": 1, "type": "log", ', encoding="utf-8")
        j_part = _seed_exec(
            store,
            kind="single_run",
            status="running",
            actor="a@example.com",
            external_ref="pid:1",
            event_log_path=part_p,
        )

        async def _finish_partial() -> None:
            await asyncio.sleep(0.06)
            with part_p.open("a", encoding="utf-8") as h:
                h.write('"text": "chunk"}\n{"n": 2, "type": "done", "status": "completed"}\n')
            store.transition_status(j_part.execution_id, "completed")

        writer_task = asyncio.create_task(_finish_partial())
        out_part = [f async for f in _tail_execution_sse(_FakeReq(), sup, j_part.execution_id, after=0)]
        await writer_task
        parsed_part = _parse_sse("".join(out_part))
        assert parsed_part[0]["text"] == "chunk" and parsed_part[1]["type"] == "done"

        # Active execution poll sleeps once then disconnects
        j_act = _seed_exec(
            store,
            kind="single_run",
            status="running",
            actor="a@example.com",
            external_ref="pid:1",
            event_log_path=sup.work_dir / "empty.jsonl",
        )
        out4 = [f async for f in _tail_execution_sse(_FakeReq(disconnect_after=1), sup, j_act.execution_id, after=0)]
        assert out4 == []

        # Active execution linked to a run_id routes /runs/{run_id}/events to _tail_execution_sse
        live_s = sup.work_dir / "live-run.jsonl"
        live_s.write_text('{"n": 1, "type": "done", "status": "completed", "run_id": "run-live1"}\n', encoding="utf-8")
        j_live = _seed_exec(
            store,
            kind="single_run",
            status="running",
            actor="alice@example.com",
            external_ref="pid:1",
            event_log_path=live_s,
        )
        store.attach_run_id(j_live.execution_id, "run-live1")

        edge_app = create_app(
            auth_provider=provider,
            catalog_source=EmptyConfig(),
            evidence_store=ev_store,
            job_supervisor=sup,
        )
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=edge_app), base_url="http://test") as ec:
            live_resp = await ec.get("/api/v1/runs/run-live1/events", headers=headers)
            assert live_resp.status_code == 200 and _parse_sse(live_resp.text)[0]["run_id"] == "run-live1"

            # rerun-spec fallback: non-dev env uses logical URI, experiment_id fallback without pin, skips bad log line
            orig_run = ev_store.run
            orig_read_run = ev_store.read_run

            class _BadLineRec:
                def lines(self):
                    out = ["{bad-line"]
                    for line in orig_read_run(seeded_rid).lines():
                        obj = json.loads(line)
                        if obj.get("type") == "run_created":
                            obj["data"]["env"] = "prod"
                            obj["data"].pop("experiment_pin", None)
                            obj["data"]["experiment"] = "acme/risk/prod/p/e"
                        out.append(json.dumps(obj))
                    return out

            monkeypatch.setattr(
                ev_store,
                "run",
                lambda rid: {
                    **orig_run(rid),
                    "env": "prod",
                    "experiment_pin": None,
                    "experiment_id": "acme/risk/prod/p/e",
                },
            )
            monkeypatch.setattr(
                ev_store,
                "inputs",
                lambda _rid: [
                    {"uri": "data://acme/risk/prod/a.txt", "pinned": "s3://b/k?at=commit:1", "agent_path": "a.txt"}
                ],
            )
            monkeypatch.setattr(ev_store, "read_run", lambda _rid: _BadLineRec())
            rr_prod = await ec.get(f"/api/v1/runs/{seeded_rid}/rerun-spec", headers=headers)
            assert rr_prod.status_code == 200
            rr_prod_rf = rr_prod.json()["run_file"]
            assert rr_prod_rf["agent"]["inputs"][0]["uri"] == "data://acme/risk/prod/a.txt"
            assert rr_prod_rf["experiment"] == "experiment://acme/risk/prod/p/e"
            monkeypatch.undo()

            # Corrupt replay -> 400
            monkeypatch.setattr(
                "provui.jobs_api.replay",
                lambda *_a, **_kw: (_ for _ in ()).throw(
                    worker_mod.TelemetryPolicy.__mro__[0] and __import__("provevi").ProveviError("tampered")
                ),
            )
            assert (await ec.get(f"/api/v1/runs/{seeded_rid}/events", headers=headers)).status_code == 400
            monkeypatch.undo()

            # Replay disconnect stops early
            monkeypatch.setattr("fastapi.Request.is_disconnected", lambda _self: asyncio.sleep(0, result=True))
            disc_resp = await ec.get(f"/api/v1/runs/{seeded_rid}/events", headers=headers)
            assert disc_resp.status_code == 200 and disc_resp.text == ""
            monkeypatch.undo()

            # enqueue_run ProvuiError -> 400
            monkeypatch.setattr(sup, "enqueue_run", lambda **_kw: (_ for _ in ()).throw(ProvuiError("bad enqueue")))
            err_resp = await ec.post(
                "/api/v1/runs",
                json={
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                    "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
                },
                headers=headers,
            )
            assert err_resp.status_code == 400
            monkeypatch.undo()

    asyncio.run(_check_async_helpers())

    # 4. In-process worker.py remaining branches: SIGTERM cancellation of run & tour + --online + failing tour exit
    repo_e = tmp_path / "repo-edge"
    (repo_e / "tours" / "provrun").mkdir(parents=True)
    (repo_e / "tours" / "provrun" / "run.sh").write_text(
        '#!/usr/bin/env bash\necho fail "$@"\nexit 4\n', encoding="utf-8"
    )
    j_tf = _seed_exec(store, kind="tour", status="running", actor="alice@example.com")
    rc_tf = worker_mod.main(
        [
            "tour",
            "--executions-db",
            str(store.path),
            "--execution-id",
            j_tf.execution_id,
            "--tour-id",
            "provrun",
            "--repo-root",
            str(repo_e),
            "--stream-file",
            str(tmp_path / "tf.jsonl"),
            "--log-file",
            str(tmp_path / "tf.log"),
            "--scratch-dir",
            str(tmp_path / "tf-scratch"),
            "--online",
        ]
    )
    assert rc_tf == 1 and store.get(j_tf.execution_id).status == "failed"

    # Trigger _forward_term in tour worker via self-signaling script (exec replaces bash so no orphan sleep)
    (repo_e / "tours" / "provrun" / "run.sh").write_text(
        f"#!/usr/bin/env bash\nkill -TERM {os.getpid()}\nexec sleep 5\n",
        encoding="utf-8",
    )
    j_tc = _seed_exec(store, kind="tour", status="running", actor="alice@example.com")
    rc_tc = worker_mod.main(
        [
            "tour",
            "--executions-db",
            str(store.path),
            "--execution-id",
            j_tc.execution_id,
            "--tour-id",
            "provrun",
            "--repo-root",
            str(repo_e),
            "--stream-file",
            str(tmp_path / "tc.jsonl"),
            "--log-file",
            str(tmp_path / "tc.log"),
            "--scratch-dir",
            str(tmp_path / "tc-scratch"),
        ]
    )
    assert rc_tc == 143 and store.get(j_tc.execution_id).status == "cancelled"

    # Trigger _forward_term OSError branch when child.terminate() raises OSError
    (repo_e / "tours" / "provrun" / "run.sh").write_text(
        f"#!/usr/bin/env bash\nkill -TERM {os.getpid()}\nexec sleep 5\n",
        encoding="utf-8",
    )
    orig_term = worker_mod.subprocess.Popen.terminate

    def _term_and_raise(proc: object) -> None:
        orig_term(proc)
        raise OSError("gone")

    j_tc2 = _seed_exec(store, kind="tour", status="running", actor="alice@example.com")
    with monkeypatch.context() as mp:
        mp.setattr(worker_mod.subprocess.Popen, "terminate", _term_and_raise)
        rc_tc2 = worker_mod.main(
            [
                "tour",
                "--executions-db",
                str(store.path),
                "--execution-id",
                j_tc2.execution_id,
                "--tour-id",
                "provrun",
                "--repo-root",
                str(repo_e),
                "--stream-file",
                str(tmp_path / "tc2.jsonl"),
                "--log-file",
                str(tmp_path / "tc2.log"),
                "--scratch-dir",
                str(tmp_path / "tc2-scratch"),
            ]
        )
    assert rc_tc2 == 143 and store.get(j_tc2.execution_id).status == "cancelled"

    # Trigger _execute_run_job SIGTERM CancelledError branch
    class _CancellingLive:
        class _Feed:
            run_id = "run-canc"

        feed = _Feed()

        def __init__(self) -> None:
            self.cancelled = False

        def cancel(self) -> None:
            self.cancelled = True

        async def follow(self):
            os.kill(os.getpid(), worker_mod.signal.SIGTERM)
            await asyncio.sleep(0.02)
            yield {"n": 1, "type": "done", "status": "cancelled", "run_id": "run-canc"}

        async def result(self):
            raise asyncio.CancelledError()

    monkeypatch.setattr(worker_mod, "start_run", lambda *_a, **_kw: _CancellingLive())
    j_rc = _seed_exec(store, kind="single_run", status="running", actor="alice@example.com")
    rc_rc = worker_mod.main(
        [
            "run",
            "--executions-db",
            str(store.path),
            "--execution-id",
            j_rc.execution_id,
            "--spec-file",
            str(tmp_path / "ev-spec.json"),
            "--stream-file",
            str(tmp_path / "rc.jsonl"),
            "--runs-root",
            str(tmp_path / "ev-runs"),
        ]
    )
    assert rc_rc == 143 and store.get(j_rc.execution_id).status == "cancelled"
    monkeypatch.undo()


def test_r1_fixes_app_derived_project_broker_symlinks_and_legacy_rejections(tmp_path: Path) -> None:
    """Verify R1 fixes: 5-seg app->project auth/inheritance, symlink verify blocks, and legacy 400 rejections."""
    import yaml
    from provcat import Catalog
    from provevi import ProjectManifest, ProveviError, sha256_bytes, write_project
    from provevi.events import EvidenceEvent
    from provui.worker import _resolve_owner_project_uri

    # 1. _resolve_owner_project_uri and _canonical_app_instance_uri cover valid & invalid inputs
    from provui.noun_api import _canonical_app_instance_uri

    ev_store = SqliteStore(tmp_path / "r1_ev.db", create=True)
    proj_uri = "project://acme/risk/dev/rev"
    app_uri = "app://acme/risk/dev/rev/chat"
    assert _canonical_app_instance_uri(app_uri) == app_uri
    for bad_app_inst in (
        "project://acme/risk/dev/rev",
        "app://acme/risk/dev/../chat",
        "app://acme/risk/dev/rev/chat?at=commit:1",
        "app://acme/risk/dev/legacy4",
    ):
        with pytest.raises(ProveviError):
            _canonical_app_instance_uri(bad_app_inst)
    assert _resolve_owner_project_uri(proj_uri, None, ev_store) == proj_uri
    assert _resolve_owner_project_uri(None, None, ev_store) is None
    assert _resolve_owner_project_uri(None, "not a uri://bad", ev_store) is None
    assert _resolve_owner_project_uri(None, "app://acme/risk/dev/legacy4", ev_store) is None
    assert _resolve_owner_project_uri(None, "app://acme/risk/dev/rev/overview", ev_store) is None
    assert _resolve_owner_project_uri(None, app_uri, ev_store) == proj_uri
    assert _resolve_owner_project_uri(None, app_uri) == proj_uri

    # 2. Rooted local catalog with project default_experiment + one sealed run on disk
    store_root = tmp_path / "cat_store"
    store_root.mkdir()
    cache_root = tmp_path / "cat_cache"
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(store_root)}},
                "schemes": {
                    "experiment": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///experiments/{org}/{domain}/{env}/{path}",
                    },
                    "run": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///runs/{org}/{domain}/{env}/{path}",
                    },
                },
                "cache": {"root": str(cache_root)},
            }
        ),
        encoding="utf-8",
    )
    source = YamlConfig(cfg_path, writable=True)
    cat = Catalog.open(source, cache_root=cache_root)
    def_exp = "experiment://acme/risk/dev/rev/default-exp"
    write_project(
        cat,
        proj_uri,
        ProjectManifest(kind="agent", description="Rev", default_experiment=def_exp),
    )

    rid = "run-20261209T120000Z-11223344"
    rfolder = runs_root / rid
    w = ev_store.open_run(rid, rfolder / "evidence")
    e0 = EvidenceEvent(
        run_id=rid,
        seq=0,
        time="2026-12-09T12:00:00.000000Z",
        type="run_created",
        component="provrun",
        actor="alice@example.com",
        data={"org": "acme", "domain": "risk", "env": "dev", "agent": "a"},
    )
    w.append(e0.line())
    w.seal(
        {
            "run_id": rid,
            "events": 1,
            "last": sha256_bytes(e0.line().encode()),
            "complete": True,
            "payloads": [],
        }
    )

    provider, headers, _ = _make_auth(tmp_path)
    sup = JobSupervisor(
        execution_store=SqliteExecutionStore(tmp_path / "executions.db"),
        work_dir=tmp_path / "work",
        runs_root=runs_root,
        evidence_db=tmp_path / "r1_ev.db",
        catalog_config=cfg_path,
        catalog_cache=cache_root,
        max_concurrent_jobs=1,
    )

    denied_resources: set[str] = set()

    class _SelectiveDenyBroker(AllowAllBroker):
        def decide_action(self, request: ActionRequest) -> Grant:
            if request.resource in denied_resources:
                return Grant(
                    id="deny-r1",
                    uri=request.resource,
                    mode="read",
                    decision="deny",
                    reason=f"denied {request.action}:{request.resource}",
                    expires_at=None,
                    policy="test-r1",
                )
            return super().decide_action(request)

    app = create_app(
        auth_provider=provider,
        broker=_SelectiveDenyBroker(),
        catalog_source=source,
        catalog_cache=cache_root,
        evidence_store=ev_store,
        job_supervisor=sup,
    )

    async def _check() -> None:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            # Legacy fields explicitly return 400 rather than silently succeeding
            assert (
                await client.post(
                    "/api/v1/experiments",
                    json={
                        "uri": "experiment://acme/risk/dev/rev/leg",
                        "description": "d",
                        "app": "app://acme/risk/dev/rev",
                    },
                    headers=headers,
                )
            ).status_code == 400
            assert (
                await client.post(
                    "/api/v1/tours/provcat-tutorial/run",
                    json={"app_uri": proj_uri},
                    headers=headers,
                )
            ).status_code == 400
            assert (await client.get(f"/api/v1/experiments?app={proj_uri}", headers=headers)).status_code == 400

            run_payload = {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "app": app_uri,
                "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
                "dry_run": True,
            }
            sweep_payload = {
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                    "app": app_uri,
                    "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                    "questions": [{"id": "q1", "prompt": "hi"}],
                },
            }

            # Denying derived project:// blocks both POST /api/v1/runs and POST /api/v1/evals/sweeps
            denied_resources.clear()
            denied_resources.add(proj_uri)
            assert (await client.post("/api/v1/runs", json=run_payload, headers=headers)).status_code == 403
            assert (await client.post("/api/v1/evals/sweeps", json=sweep_payload, headers=headers)).status_code == 403

            # Denying inherited default_experiment blocks both POST /api/v1/runs and POST /api/v1/evals/sweeps
            denied_resources.clear()
            denied_resources.add(def_exp)
            assert (await client.post("/api/v1/runs", json=run_payload, headers=headers)).status_code == 403
            assert (await client.post("/api/v1/evals/sweeps", json=sweep_payload, headers=headers)).status_code == 403

            # Allowing both succeeds on dry_run; 5-segment ?app= works on /runs and /evals/summary
            denied_resources.clear()
            ok_run = await client.post("/api/v1/runs", json=run_payload, headers=headers)
            assert ok_run.status_code == 200 and ok_run.json()["dry_run"] is True
            assert (await client.get(f"/api/v1/runs?app={app_uri}", headers=headers)).status_code == 200
            assert (await client.get(f"/api/v1/evals/summary?app={app_uri}", headers=headers)).status_code == 200

            # Verify endpoint rejects symlinked bundle.json and symlinked output/
            outside = tmp_path / "sym_outside"
            outside.mkdir()
            (outside / "b.json").write_text('{"pinned": "run://acme/risk/dev/x?at=commit:1"}', encoding="utf-8")
            bjson = rfolder / "bundle.json"
            bjson.symlink_to(outside / "b.json")
            try:
                v_b = await client.post(f"/api/v1/evidence/runs/{rid}/verify", headers=headers)
                assert v_b.status_code == 200 and v_b.json()["ok"] is False
            finally:
                bjson.unlink()

            out_dir = rfolder / "output"
            out_dir.symlink_to(outside)
            try:
                v_o = await client.post(f"/api/v1/evidence/runs/{rid}/verify", headers=headers)
                assert v_o.status_code == 200 and v_o.json()["ok"] is False
            finally:
                out_dir.unlink()

    try:
        asyncio.run(_check())
    finally:
        sup.shutdown()


def test_create_run_image_uri_rbac_and_confinement(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """POST /api/v1/runs enforces catalog.read RBAC and confinement on container image:// URIs."""
    from provcat import Catalog, ImageAttestation, ImageManifest, ImageSource, write_image
    from provrun import CodeManifest, CodeSource, ContainerRuntime, write_code_pkg
    from provui import jobs_api as jobs_api_mod

    store_root = tmp_path / "cat_store"
    store_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        "stores:\n"
        "  local:\n"
        "    driver: file\n"
        f"    root: {store_root}\n"
        "    versioned: true\n"
        "schemes:\n"
        "  image:\n"
        "    parts: [org, domain, env]\n"
        "    rest: path\n"
        "    pass_selector: true\n"
        "    target: local:///images/{org}/{domain}/{env}/{path}\n"
        "  code+pkg:\n"
        "    parts: [org, domain, env]\n"
        "    rest: path\n"
        "    pass_selector: true\n"
        "    target: local:///code/{org}/{domain}/{env}/{path}\n"
        "  code:\n"
        "    parts: [org, domain, env]\n"
        "    rest: path\n"
        "    pass_selector: true\n"
        "    target: local:///repos/{org}/{domain}/{env}/{path}\n"
        "  run:\n"
        "    parts: [org, domain, env]\n"
        "    rest: path\n"
        "    pass_selector: true\n"
        "    target: local:///runs/{org}/{domain}/{env}/{path}\n",
        encoding="utf-8",
    )
    source = YamlConfig(cfg_path, writable=True)
    cache_root = tmp_path / "cache"
    cat = Catalog.open(source, cache_root=cache_root)
    src_uri = "code://acme/risk/dev/worker-src"
    src_local = tmp_path / "src_local"
    src_local.mkdir()
    (src_local / "worker.py").write_text("print('ok')\n", encoding="utf-8")
    cat.put(f"{src_uri}/worker.py", src_local / "worker.py")
    src_commit = cat.commit(src_uri, "seed").selector.value
    img_m = ImageManifest(
        kind="worker",
        name="risk-img",
        digest="sha256:" + "a" * 64,
        source=ImageSource(kind="registry", ref="ghcr.io/acme/risk-img:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_pin, _ = write_image(cat, "image://acme/risk/dev/risk-img", img_m)
    code_m = CodeManifest(
        kind="workflow",
        name="risk-pkg",
        source=CodeSource(repo=src_uri, commit=src_commit),
        container=ContainerRuntime(image=img_pin, entrypoint=("python", "/code/worker.py")),
    )
    code_pin, _ = write_code_pkg(cat, "code+pkg://acme/risk/dev/risk-pkg", code_m)

    provider, headers, _ = _make_auth(tmp_path)
    ev_store = SqliteStore(tmp_path / "evidence.db")
    sup = JobSupervisor(
        execution_store=SqliteExecutionStore(tmp_path / "executions.db"),
        work_dir=tmp_path / "work",
        runs_root=tmp_path / "runs",
        evidence_db=tmp_path / "evidence.db",
        catalog_config=cfg_path,
        catalog_cache=cache_root,
        max_concurrent_jobs=1,
    )
    denied_resources: set[str] = set()

    class _SelectiveDenyBroker(AllowAllBroker):
        def decide_action(self, request: ActionRequest) -> Grant:
            if request.resource in denied_resources:
                return Grant(
                    id="g-deny-img",
                    uri=request.resource,
                    mode="read",
                    decision="deny",
                    reason=f"denied {request.action}:{request.resource}",
                    expires_at=None,
                    policy="test-img",
                )
            return super().decide_action(request)

    app = create_app(
        auth_provider=provider,
        broker=_SelectiveDenyBroker(),
        catalog_source=source,
        catalog_cache=cache_root,
        evidence_store=ev_store,
        job_supervisor=sup,
    )
    run_payload = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
        "agent": {
            "name": "w",
            "backend": "workflow",
            "model": code_pin,
            "prompt": "hi",
            "settings": {"runtime": "docker"},
        },
        "dry_run": True,
    }

    async def _check() -> None:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            # 1. Allowed dry_run passes _check_image_uri RBAC & confinement
            ok = await client.post("/api/v1/runs", json=run_payload, headers=headers)
            assert ok.status_code == 200, ok.text
            assert ok.json()["dry_run"] is True

            # 2. RBAC deny on image:// folder blocks with 403
            denied_resources.add("image://acme/risk/dev/risk-img")
            try:
                r_deny = await client.post("/api/v1/runs", json=run_payload, headers=headers)
                assert r_deny.status_code == 403
            finally:
                denied_resources.clear()

            # 3. Confinement failure on image:// URI returns 403
            orig_confine = jobs_api_mod._assert_uri_confined

            def _fail_image_confine(c, u):
                if u.startswith("image://"):
                    raise ProvuiError("unconfined image URI")
                return orig_confine(c, u)

            monkeypatch.setattr(jobs_api_mod, "_assert_uri_confined", _fail_image_confine)
            r_conf = await client.post("/api/v1/runs", json=run_payload, headers=headers)
            assert r_conf.status_code == 403 and "unconfined" in r_conf.text

    try:
        asyncio.run(_check())
    finally:
        sup.shutdown()
