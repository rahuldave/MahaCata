"""Stage 1 PR 1C tests: Local Control Plane HTTP API, ExecutionReporter, HttpExecutionClient, and env scrubbing."""

from __future__ import annotations

import asyncio
import os
import socket
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
import yaml
from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient

from provcat import Catalog, YamlConfig
from provevi import SqliteStore
from provrun import (
    CONTROL_TOKEN_FILE_ENV,
    CONTROL_URL_ENV,
    ExecutionFencedError,
    ExecutionHandle,
    ExecutionPlan,
    ExecutionReporter,
    HttpExecutionClient,
    LocalProcessOrchestrator,
    ProvrunError,
    RunSettingError,
    RunSettings,
    RuntimeConfig,
    SqliteExecutionReporter,
    SqliteExecutionStore,
    build_bwrap_command,
    build_docker_run_command,
    build_execution_reporter,
    build_sandbox_exec_command,
    build_worker_env,
    read_control_token_file,
)
from provrun.mcp_gateway import BrokerGateway, BrokerGatewayServer
from provrun.sandbox_uv import _build_unisolated_command
from provui import (
    AuthProvider,
    JobSupervisor,
    Principal,
    RouteGuardError,
    WorkerTokenAPIRoute,
    create_app,
    internal_worker_router,
    require,
    require_worker_token,
    verify_route_guards,
)
from provui.jobs import execution_to_public_dict


class _StaticAuth(AuthProvider):
    """Minimal AuthProvider authenticating one static researcher principal for tests."""

    name = "static_test"

    def authenticate_credentials(self, username: str, password: str) -> Principal | None:
        return None

    def issue_session(self, principal: Principal, response: Any) -> str:
        return "test-cookie-tok"

    def clear_session(self, response: Any) -> None:
        pass

    async def resolve_request(self, request: Any) -> Principal | None:
        return Principal(id="alice", actor="alice", display_name="Alice", org="acme", roles=("researcher",))


def _make_catalog(tmp_path: Path) -> tuple[Catalog, Path]:
    """Create a local file-backed provcat catalog for PR 1C tests."""
    store_root = tmp_path / "cat_store"
    store_root.mkdir(parents=True, exist_ok=True)
    cache_root = tmp_path / "cat_cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root)}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
        },
        "cache": {"root": str(cache_root)},
    }
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    return cat, cfg_path


def _free_port() -> int:
    """Allocate an available ephemeral loopback TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class _BackgroundUvicorn:
    """Run a FastAPI app on a real loopback TCP port in a background thread for end-to-end HTTP shim tests."""

    def __init__(self, app: FastAPI) -> None:
        self.port = _free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        config = uvicorn.Config(app, host="127.0.0.1", port=self.port, log_level="error")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    def __enter__(self) -> _BackgroundUvicorn:
        self._thread.start()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if self._server.started:
                return self
            time.sleep(0.02)
        raise RuntimeError("background uvicorn server failed to start")

    def __exit__(self, *args: object) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=5.0)


def test_sqlite_execution_store_tokens_heartbeat_dedup_and_migration(tmp_path: Path) -> None:
    """SqliteExecutionStore migrates legacy DBs, hashes shim tokens, deduplicates seqs, and guards run_ids."""
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_path))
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

    store = SqliteExecutionStore(db_path)
    stream_a = tmp_path / "exec-a.jsonl"
    stream_b = tmp_path / "exec-b.jsonl"
    store.upsert(
        ExecutionHandle(
            execution_id="exec-a",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(stream_a),
        )
    )
    store.upsert(
        ExecutionHandle(
            execution_id="exec-b",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(stream_b),
        )
    )

    tok_a = store.mint_worker_token("exec-a")
    tok_b = store.mint_worker_token("exec-b")
    assert tok_a != tok_b

    # Raw token must NEVER be stored in SQLite or exposed on ExecutionHandle.to_dict()
    raw_db_bytes = db_path.read_bytes()
    assert tok_a.encode("utf-8") not in raw_db_bytes
    h_a = store.get("exec-a")
    assert h_a is not None
    assert "shim_token_sha256" not in h_a.to_dict()
    assert "shim_token_sha256" not in execution_to_public_dict(h_a)

    # Constant-time authentication distinguishes ok vs forbidden (cross-exec) vs unauthorized
    assert store.verify_worker_token("exec-a", tok_a) is True
    assert store.authenticate_worker_token("exec-a", tok_a) == "ok"
    assert store.authenticate_worker_token("exec-b", tok_a) == "forbidden"
    assert store.verify_worker_token("exec-b", tok_a) is False
    assert store.authenticate_worker_token("exec-a", "unknown-tok") == "unauthorized"
    assert store.authenticate_worker_token("exec-a", "") == "unauthorized"
    assert store.authenticate_worker_token("exec-b", tok_b) == "ok"

    # Nonexistent DB verify returns unauthorized
    missing_store = SqliteExecutionStore(tmp_path / "missing.db", create=False)
    assert missing_store.authenticate_worker_token("exec-a", tok_a) == "unauthorized"

    # Minting on missing or terminal fails
    with pytest.raises(ProvrunError, match="not found"):
        store.mint_worker_token("exec-missing")

    # Heartbeat updates heartbeat_at and external_ref; upsert preserves existing heartbeat_at and shim_token_sha256
    hb_h, hb_ok, hb_reason = store.heartbeat("exec-a", external_ref="pid:4242", allow_host_pid_update=True)
    assert hb_ok and hb_reason == "ok" and hb_h is not None
    assert hb_h.heartbeat_at is not None and hb_h.external_ref == "pid:4242"
    store.upsert(
        ExecutionHandle(
            execution_id="exec-a",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(stream_a),
        )
    )
    assert store.verify_worker_token("exec-a", tok_a) is True
    preserved = store.get("exec-a")
    assert preserved is not None and preserved.heartbeat_at == hb_h.heartbeat_at

    # Missing heartbeat
    assert store.heartbeat("exec-missing") == (None, False, "not_found")

    # Event batch deduplication by (execution_id, seq)
    acc1, ded1, r1 = store.append_events_batch(
        "exec-a",
        [{"seq": 1, "type": "step", "msg": "first"}, {"seq": 2, "type": "step", "msg": "second"}],
    )
    assert (acc1, ded1, r1) == (2, 0, "ok")
    acc2, ded2, r2 = store.append_events_batch(
        "exec-a",
        [{"seq": 2, "type": "step", "msg": "dup"}, {"seq": 3, "type": "step", "msg": "third"}],
    )
    assert (acc2, ded2, r2) == (1, 1, "ok")
    events_read = store.read_events(stream_a)
    assert [e["seq"] for e in events_read] == [1, 2, 3]

    # Validation errors on bad event/seq and symlink event_log_path
    with pytest.raises(RunSettingError, match="mapping"):
        store.append_events_batch("exec-a", ["bad"])  # type: ignore[list-item]
    with pytest.raises(RunSettingError, match="event seq must be an integer"):
        store.append_events_batch("exec-a", [{"seq": -1, "type": "x"}])
    with pytest.raises(RunSettingError, match="event seq must be an integer"):
        store.append_events_batch("exec-a", [{"seq": True, "type": "x"}])
    target_real = tmp_path / "real_target.txt"
    target_real.write_text("do-not-overwrite", encoding="utf-8")
    sym_log = tmp_path / "sym.jsonl"
    sym_log.symlink_to(target_real)
    with pytest.raises(OSError):
        store.append_events_batch("exec-a", [{"seq": 99, "type": "x"}], event_log_path=sym_log)
    assert store.append_events_batch("exec-missing", [{"seq": 1, "type": "x"}]) == (0, 0, "not_found")

    # run_id format validation, idempotency, and cross-execution collision rejection
    with pytest.raises(RunSettingError, match="invalid run_id"):
        store.attach_run_id_checked("exec-a", "../bad/id")
    h_r1, ok_r1, rsn_r1 = store.attach_run_id_checked("exec-a", "run-shared-1")
    assert ok_r1 and rsn_r1 == "ok" and h_r1 is not None and h_r1.run_ids == ("run-shared-1",)
    # Idempotent repeat on same execution
    h_r1_rep, ok_r1_rep, _ = store.attach_run_id_checked("exec-a", "run-shared-1")
    assert ok_r1_rep and h_r1_rep is not None and h_r1_rep.run_ids == ("run-shared-1",)
    # Collision on exec-b rejected
    _, ok_col, rsn_col = store.attach_run_id_checked("exec-b", "run-shared-1")
    assert not ok_col and rsn_col == "run_id_owned_by_other_execution"
    assert store.attach_run_id_checked("exec-missing", "run-x") == (None, False, "not_found")

    # Cancel requested fences heartbeat
    store.mark_cancel_requested("exec-b")
    _, hb_c_ok, hb_c_rsn = store.heartbeat("exec-b")
    assert not hb_c_ok and hb_c_rsn == "cancel_requested"

    # Terminal status checks + foreign run_id collision on terminal report
    with pytest.raises(RunSettingError, match="terminal status"):
        store.report_terminal_status("exec-b", "running")
    with pytest.raises(RunSettingError, match="invalid run_id"):
        store.report_terminal_status("exec-b", "completed", run_ids=["bad/id"])
    assert store.report_terminal_status("exec-missing", "completed") == (None, False, "not_found")
    _, ok_t_col, rsn_t_col = store.report_terminal_status("exec-b", "failed", run_ids=["run-shared-1"])
    assert not ok_t_col and rsn_t_col == "run_id_owned_by_other_execution"

    h_done, ok_done, rsn_done = store.report_terminal_status(
        "exec-a",
        "completed",
        exit_code=0,
        run_ids=["run-shared-1", "run-a-2"],
        result={"summary": "ok"},
        metadata={"extra": 1},
    )
    assert ok_done and rsn_done == "ok" and h_done is not None
    assert h_done.status == "completed" and h_done.run_ids == ("run-shared-1", "run-a-2")
    assert h_done.result == {"summary": "ok"} and h_done.exit_code == 0

    # Further mutations on terminal exec-a are fenced
    _, ok_dup, rsn_dup = store.report_terminal_status("exec-a", "failed")
    assert not ok_dup and rsn_dup == "terminal"
    _, ok_hb_term, rsn_hb_term = store.heartbeat("exec-a")
    assert not ok_hb_term and rsn_hb_term == "terminal"
    assert store.append_events_batch("exec-a", [{"seq": 10, "type": "late"}]) == (0, 0, "terminal")
    _, ok_att_term, rsn_att_term = store.attach_run_id_checked("exec-a", "run-late")
    assert not ok_att_term and rsn_att_term == "terminal"
    with pytest.raises(ProvrunError, match="terminal execution"):
        store.mint_worker_token("exec-a")


def test_guard_worker_token_verification_and_broker_gateway_isolation(tmp_path: Path) -> None:
    """verify_route_guards accepts @require_worker_token strictly under /api/v1/internal/executions/{execution_id}."""
    # Cannot combine @require and @require_worker_token
    with pytest.raises(RouteGuardError, match="cannot be combined"):

        @require("run.read")
        @require_worker_token
        async def _both_a() -> dict[str, str]:
            return {}

    with pytest.raises(RouteGuardError, match="cannot be combined"):

        @require_worker_token
        @require("run.read")
        async def _both_b() -> dict[str, str]:
            return {}

    # Rejects @require_worker_token outside /api/v1/internal/executions/{execution_id}
    app_bad_path = FastAPI()
    bad_r = internal_worker_router(prefix="/api/v1/runs")

    @bad_r.get("/{execution_id}")
    @require_worker_token
    async def _wrong_prefix() -> dict[str, str]:
        return {}

    app_bad_path.include_router(bad_r)
    with pytest.raises(RouteGuardError, match="unprotected"):
        verify_route_guards(app_bad_path)

    # Rejects unscoped route under /api/v1/internal/executions/list (missing {execution_id} segment)
    app_unscoped = FastAPI()
    unscoped_r = internal_worker_router(prefix="/api/v1/internal/executions")

    @unscoped_r.get("/list")
    @require_worker_token
    async def _unscoped() -> dict[str, str]:
        return {}

    app_unscoped.include_router(unscoped_r)
    with pytest.raises(RouteGuardError, match="unprotected"):
        verify_route_guards(app_unscoped)

    # Rejects @require_worker_token on plain APIRouter (not WorkerTokenAPIRoute)
    app_plain = FastAPI()
    plain_r = APIRouter(prefix="/api/v1/internal/executions")

    @plain_r.get("/{execution_id}")
    @require_worker_token
    async def _plain_route() -> dict[str, str]:
        return {}

    app_plain.include_router(plain_r)
    with pytest.raises(RouteGuardError, match="unprotected"):
        verify_route_guards(app_plain)

    # Rejects WorkerTokenAPIRoute missing @require_worker_token
    app_missing_dec = FastAPI()
    miss_r = APIRouter(prefix="/api/v1/internal/executions", route_class=WorkerTokenAPIRoute)

    @miss_r.get("/{execution_id}")
    async def _no_dec() -> dict[str, str]:
        return {}

    app_missing_dec.include_router(miss_r)
    with pytest.raises(RouteGuardError, match="unprotected"):
        verify_route_guards(app_missing_dec)

    # BrokerGatewayServer NEVER mounts /api/v1/internal/executions/* (returns 404)
    gw = BrokerGateway(allow_http_loopback=True)
    with BrokerGatewayServer(gw, tcp_host="127.0.0.1", tcp_port=0) as srv:
        assert srv.url is not None
        r = httpx.get(f"{srv.url}/api/v1/internal/executions/exec-1", headers={"Authorization": "Bearer fake"})
        assert r.status_code == 404


def test_internal_api_auth_origin_cookie_fencing_and_http_client_retry(tmp_path: Path) -> None:
    """Internal API rejects Origin/Cookie/cross-exec tokens and HttpExecutionClient retries 502/503/504 idempotently."""
    _, cfg_path = _make_catalog(tmp_path)
    ev_db = tmp_path / "ev.db"
    store_ev = SqliteStore(ev_db, create=True)
    exec_store = SqliteExecutionStore(tmp_path / "executions.db")
    sup = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work",
        catalog_config=str(cfg_path),
        evidence_db=ev_db,
        runs_root=tmp_path / "runs",
    )
    app = create_app(
        auth_provider=_StaticAuth(),
        catalog_source=YamlConfig(cfg_path),
        evidence_store=store_ev,
        job_supervisor=sup,
    )

    stream_1 = tmp_path / "work" / "exec-1.jsonl"
    stream_2 = tmp_path / "work" / "exec-2.jsonl"
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-1",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(stream_1),
        )
    )
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-2",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(stream_2),
        )
    )
    tok_1 = exec_store.mint_worker_token("exec-1")
    tok_2 = exec_store.mint_worker_token("exec-2")

    client = TestClient(app)
    # 1. Missing/malformed/unknown token -> 401
    assert client.get("/api/v1/internal/executions/exec-1").status_code == 401
    assert client.get("/api/v1/internal/executions/exec-1", headers={"Authorization": "Basic abc"}).status_code == 401
    assert (
        client.get("/api/v1/internal/executions/exec-1", headers={"Authorization": "Bearer wrong"}).status_code == 401
    )

    # 2. Cross-execution token -> 403 Forbidden
    r_cross = client.get("/api/v1/internal/executions/exec-2", headers={"Authorization": f"Bearer {tok_1}"})
    assert r_cross.status_code == 403
    assert "access-control-allow-origin" not in {k.lower() for k in r_cross.headers}

    # 3. Browser Origin header -> 403 Forbidden and NO CORS headers
    r_orig = client.get(
        "/api/v1/internal/executions/exec-1",
        headers={"Authorization": f"Bearer {tok_1}", "Origin": "https://evil.example"},
    )
    assert r_orig.status_code == 403
    assert not any(k.lower().startswith("access-control-") for k in r_orig.headers)

    # 4. User session Cookie header -> 403 Forbidden even with valid Bearer token
    r_cookie = client.get(
        "/api/v1/internal/executions/exec-1",
        headers={"Authorization": f"Bearer {tok_1}", "Cookie": "provui_session=fake"},
    )
    assert r_cookie.status_code == 403

    # 5. Invalid execution_id format -> 400
    r_bad_id = client.get(
        "/api/v1/internal/executions/bad$id",
        headers={"Authorization": f"Bearer {tok_1}"},
    )
    assert r_bad_id.status_code == 400

    # 6. Validation errors on internal endpoints (oversized events/result, invalid JSON, bad status, bad batch)
    h1 = {"Authorization": f"Bearer {tok_1}"}
    assert (
        client.post(
            "/api/v1/internal/executions/exec-1/heartbeat", json={"external_ref": "x" * 300}, headers=h1
        ).status_code
        == 400
    )
    assert client.post("/api/v1/internal/executions/exec-1/events", content=b"{bad", headers=h1).status_code == 400
    assert client.post("/api/v1/internal/executions/exec-1/events", json=["list"], headers=h1).status_code == 400
    assert (
        client.post("/api/v1/internal/executions/exec-1/events", json={"events": "not-list"}, headers=h1).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/internal/executions/exec-1/events", json={"events": [{"type": "a"}] * 257}, headers=h1
        ).status_code
        == 400
    )
    assert (
        client.post("/api/v1/internal/executions/exec-1/events", json={"events": ["not-obj"]}, headers=h1).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/internal/executions/exec-1/events", json={"events": [{"type": ""}]}, headers=h1
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/internal/executions/exec-1/events", json={"events": [{"type": "x", "seq": -2}]}, headers=h1
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/internal/executions/exec-1/events", content=b"x" * (1024 * 1024 + 10), headers=h1
        ).status_code
        == 413
    )
    # Single-event shorthand works
    r_single = client.post("/api/v1/internal/executions/exec-1/events", json={"seq": 0, "type": "ping"}, headers=h1)
    assert r_single.status_code == 200 and r_single.json()["accepted"] == 1
    assert (
        client.post("/api/v1/internal/executions/exec-1/runs", json={"run_id": "bad/run"}, headers=h1).status_code
        == 400
    )
    assert (
        client.post("/api/v1/internal/executions/exec-1/status", json={"status": "running"}, headers=h1).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/internal/executions/exec-1/status",
            json={"status": "completed", "run_ids": ["bad/run"]},
            headers=h1,
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/internal/executions/exec-1/status",
            json={"status": "completed", "result_payload": {"big": "a" * (2 * 1024 * 1024 + 10)}},
            headers=h1,
        ).status_code
        == 413
    )

    # 7. HttpExecutionClient full lifecycle + bounded retry with jitter on 502/503/504 + TransportError
    attempts = {"count": 0}

    def _flaky_handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if request.url.path.endswith("/events") and attempts["count"] == 1:
            return httpx.Response(503, json={"detail": "transient gateway error"})
        if request.url.path.endswith("/events") and attempts["count"] == 2:
            raise httpx.ConnectError("temporary disconnect")
        # Forward to real FastAPI app via TestClient
        resp = client.request(
            request.method,
            str(request.url.raw_path.decode("ascii")),
            content=request.content,
            headers=dict(request.headers),
        )
        return httpx.Response(resp.status_code, content=resp.content, headers=dict(resp.headers))

    flaky_transport = httpx.MockTransport(_flaky_handler)
    with HttpExecutionClient(
        "http://127.0.0.1:8000",
        tok_1,
        max_retries=3,
        backoff_base_seconds=0.001,
        backoff_max_seconds=0.002,
        transport=flaky_transport,
    ) as http_cli:
        assert isinstance(http_cli, ExecutionReporter)
        # First call hits 503 -> ConnectError -> 200 (idempotent seq=1)
        acc = http_cli.append_events("exec-1", [{"type": "progress", "step": 1}])
        assert acc == 1 and attempts["count"] == 3
        assert http_cli.append_events("exec-1", []) == 0

        # Explicit duplicate seq is deduped cleanly on retry
        assert http_cli.append_events("exec-1", [{"seq": 1, "type": "progress", "step": 1}]) == 0

        snap_get = http_cli.get("exec-1")
        assert snap_get is not None and snap_get.status == "running" and snap_get.fencing_epoch == 0

        snap_hb = http_cli.heartbeat("exec-1", external_ref="pid:777")
        assert snap_hb.heartbeat_at is not None

        snap_run = http_cli.attach_run_id("exec-1", "run-http-1")
        assert "run-http-1" in snap_run.run_ids

        # Report terminal status (also verify allowlist drops non-allowlisted & reserved metadata keys)
        snap_fin = http_cli.transition_status(
            "exec-1",
            "completed",
            exit_code=0,
            run_ids=["run-http-1"],
            result={"ok": True},
            metadata={"exit_code": 0, "note": "drop-unlisted", "cancel_requested": True, "secret_x": "drop"},
        )
        assert snap_fin.status == "completed"
        stored_1 = exec_store.get("exec-1")
        assert stored_1 is not None and stored_1.result == {"ok": True}
        assert stored_1.metadata.get("exit_code") == 0
        assert "secret_x" not in stored_1.metadata
        assert "note" not in stored_1.metadata
        assert not stored_1.metadata.get("cancel_requested")
        # Server appended done frame cleanly
        ev_lines = exec_store.read_events(stream_1)
        assert any(e.get("type") == "done" for e in ev_lines)

        # Second terminal transition raises ExecutionFencedError (HTTP 409)
        with pytest.raises(ExecutionFencedError):
            http_cli.transition_status("exec-1", "failed")
        with pytest.raises(ExecutionFencedError):
            http_cli.heartbeat("exec-1")
        with pytest.raises(ExecutionFencedError):
            http_cli.append_events("exec-1", [{"type": "late"}])
        with pytest.raises(ExecutionFencedError):
            http_cli.attach_run_id("exec-1", "run-late")

    # 8. Cross-execution run_id collision via HttpExecutionClient raises ExecutionFencedError (409)
    with HttpExecutionClient("http://127.0.0.1:8000", tok_2, transport=flaky_transport) as http_cli_2:
        with pytest.raises(ExecutionFencedError):
            http_cli_2.attach_run_id("exec-2", "run-http-1")
        # Cancel exec-2 -> heartbeat raises ExecutionFencedError
        exec_store.mark_cancel_requested("exec-2")
        with pytest.raises(ExecutionFencedError):
            http_cli_2.heartbeat("exec-2")

    # 9. App without job_supervisor returns 503
    app_no_sup = create_app(auth_provider=_StaticAuth(), catalog_source=YamlConfig(cfg_path))
    r_503 = TestClient(app_no_sup).get(
        "/api/v1/internal/executions/exec-1", headers={"Authorization": f"Bearer {tok_1}"}
    )
    assert r_503.status_code == 503

    sup.shutdown()


def test_http_execution_client_validation_token_file_and_sqlite_reporter(tmp_path: Path) -> None:
    """Validate token file O_NOFOLLOW checks, URL validation, client error paths, and SqliteExecutionReporter."""
    # read_control_token_file checks
    tok_path = tmp_path / "ctrl.token"
    tok_path.write_text("valid-shim-token-123\n", encoding="utf-8")
    os.chmod(tok_path, 0o600)
    assert read_control_token_file(tok_path) == "valid-shim-token-123"

    loose_tok = tmp_path / "loose.token"
    loose_tok.write_text("loose-tok\n", encoding="utf-8")
    os.chmod(loose_tok, 0o644)
    with pytest.raises(ProvrunError, match="0o600"):
        read_control_token_file(loose_tok)

    sym_tok = tmp_path / "sym.token"
    sym_tok.symlink_to(tok_path)
    with pytest.raises(ProvrunError, match="cannot open control token file"):
        read_control_token_file(sym_tok)

    dir_tok = tmp_path / "dir.token"
    dir_tok.mkdir()
    with pytest.raises(ProvrunError, match="regular file"):
        read_control_token_file(dir_tok)

    big_tok = tmp_path / "big.token"
    big_tok.write_text("x" * 5000, encoding="utf-8")
    os.chmod(big_tok, 0o600)
    with pytest.raises(ProvrunError, match="maximum size"):
        read_control_token_file(big_tok)

    bad_tok = tmp_path / "bad.token"
    bad_tok.write_text("bad token with space", encoding="utf-8")
    os.chmod(bad_tok, 0o600)
    with pytest.raises(ProvrunError, match="valid token"):
        read_control_token_file(bad_tok)

    # URL & token validation
    with pytest.raises(RunSettingError, match="non-empty printable"):
        HttpExecutionClient("http://127.0.0.1:8000", "bad\ntok")
    with pytest.raises(RunSettingError, match="max_retries"):
        HttpExecutionClient("http://127.0.0.1:8000", "tok", max_retries=-1)
    with pytest.raises(RunSettingError, match="non-empty URL"):
        HttpExecutionClient("", "tok")
    with pytest.raises(RunSettingError, match="control characters"):
        HttpExecutionClient("http://127.0.0.1:8000/\r\n", "tok")
    with pytest.raises(RunSettingError, match="http:// or https://"):
        HttpExecutionClient("ftp://127.0.0.1:8000", "tok")
    with pytest.raises(RunSettingError, match="embedded credentials"):
        HttpExecutionClient("http://user:pass@127.0.0.1:8000", "tok")
    with pytest.raises(RunSettingError, match="query or fragment"):
        HttpExecutionClient("http://127.0.0.1:8000?a=1", "tok")
    with pytest.raises(RunSettingError, match="requires https://"):
        HttpExecutionClient("http://remote.example.com:8000", "tok")

    # from_env & build_execution_reporter validation
    with pytest.raises(RunSettingError, match=CONTROL_URL_ENV):
        HttpExecutionClient.from_env(environ={})
    with pytest.raises(RunSettingError, match=CONTROL_TOKEN_FILE_ENV):
        HttpExecutionClient.from_env(environ={CONTROL_URL_ENV: "http://127.0.0.1:8000"})
    with pytest.raises(RunSettingError, match="executions_db is required"):
        build_execution_reporter(environ={})

    # Exhausted transport error, 404 -> None, 403 -> ProvrunError, non-JSON -> ProvrunError, bad exec_id
    def _err_handler(req: httpx.Request) -> httpx.Response:
        if "transport" in req.url.path:
            raise httpx.ConnectError("down")
        if "notfound" in req.url.path:
            return httpx.Response(404, json={"detail": "missing"})
        if "nonjson" in req.url.path:
            return httpx.Response(200, content=b"plain-text")
        if "listjson" in req.url.path:
            return httpx.Response(200, json=[1, 2])
        return httpx.Response(403, json={"detail": "forbidden"})

    with HttpExecutionClient(
        "https://cp.example.com",
        "secret-tok",
        max_retries=1,
        backoff_base_seconds=0.001,
        transport=httpx.MockTransport(_err_handler),
    ) as cli:
        with pytest.raises(RunSettingError, match="invalid execution_id"):
            cli.get("../escape")
        with pytest.raises(ProvrunError, match="ConnectError"):
            cli.get("exec-transport")
        assert cli.get("exec-notfound") is None
        with pytest.raises(ProvrunError, match="HTTP error \\(403\\)"):
            cli.get("exec-other")
        with pytest.raises(ProvrunError, match="non-JSON object"):
            cli.get("exec-nonjson")
        with pytest.raises(ProvrunError, match="non-JSON object"):
            cli.get("exec-listjson")

    # SqliteExecutionReporter fallback full coverage
    db_p = tmp_path / "fallback.db"
    store = SqliteExecutionStore(db_p)
    stream_p = tmp_path / "fb.jsonl"
    store.upsert(
        ExecutionHandle(
            execution_id="exec-fb",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(stream_p),
        )
    )
    rep = build_execution_reporter(executions_db=db_p, event_log_path=stream_p, environ={})
    assert isinstance(rep, SqliteExecutionReporter)
    assert rep.get("exec-missing") is None
    assert rep.append_events("exec-fb", []) == 0
    assert rep.append_events("exec-fb", [{"type": "hello"}, {"seq": 5, "type": "jump"}]) == 2
    assert rep.append_events("exec-fb", [{"seq": 5, "type": "dup"}]) == 0
    hb = rep.heartbeat("exec-fb", external_ref="pid:12")
    assert hb.heartbeat_at is not None
    att = rep.attach_run_id("exec-fb", "run-fb-1")
    assert att.run_ids == ("run-fb-1",)
    fin = rep.transition_status("exec-fb", "completed", exit_code=0, result={"done": True})
    assert fin.status == "completed"
    with pytest.raises(ExecutionFencedError):
        rep.heartbeat("exec-fb")
    with pytest.raises(ExecutionFencedError):
        rep.append_events("exec-fb", [{"type": "late"}])
    with pytest.raises(ExecutionFencedError):
        rep.attach_run_id("exec-fb", "run-late")
    with pytest.raises(ExecutionFencedError):
        rep.transition_status("exec-fb", "failed")
    with pytest.raises(ProvrunError, match="not found"):
        rep.heartbeat("exec-missing")
    with pytest.raises(ProvrunError, match="not found"):
        rep.append_events("exec-missing", [{"type": "x"}])
    with pytest.raises(ProvrunError, match="not found"):
        rep.attach_run_id("exec-missing", "run-x")
    with pytest.raises(ProvrunError, match="not found"):
        rep.transition_status("exec-missing", "completed")
    rep.close()


def test_control_plane_env_scrubbing_across_all_untrusted_sandboxes_and_containers(tmp_path: Path) -> None:
    """PROVRUN_CONTROL_URL, PROVRUN_CONTROL_TOKEN_FILE, and PROVRUN_CONTROL_TOKEN never cross into workers."""
    secret_env = {
        "PROVRUN_CONTROL_URL": "http://127.0.0.1:9999",
        "PROVRUN_CONTROL_TOKEN_FILE": "/tmp/host-secret.token",
        "PROVRUN_CONTROL_TOKEN": "raw-shim-token",
        "PROVRUN_CONTROL_CUSTOM": "also-blocked",
        "SAFE_VAR": "ok",
    }

    # 1. build_worker_env strips control vars even if requested in env_allowlist
    rc = RuntimeConfig(topology="subprocess", env_allowlist=tuple(secret_env.keys()))
    w_env = build_worker_env(rc, [], base_environ=secret_env)
    assert "SAFE_VAR" in w_env
    for k in ("PROVRUN_CONTROL_URL", "PROVRUN_CONTROL_TOKEN_FILE", "PROVRUN_CONTROL_TOKEN"):
        assert k not in w_env

    # 2. bwrap, sandbox-exec, unisolated sandbox_uv, and docker_orchestrator all scrub PROVRUN_CONTROL_*
    code_d = tmp_path / "code"
    code_d.mkdir()
    in_d = tmp_path / "in"
    in_d.mkdir()
    out_d = tmp_path / "out"
    out_d.mkdir()
    scr_d = tmp_path / "scr"
    scr_d.mkdir()
    ev_d = tmp_path / "ev"
    ev_d.mkdir()
    venv_d = tmp_path / "venv"
    (venv_d / "bin").mkdir(parents=True)

    bwrap_argv = build_bwrap_command(
        bwrap_bin="/usr/bin/bwrap",
        code_dir=code_d,
        venv_dir=venv_d,
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_dir=ev_d,
        entrypoint=("python", "w.py"),
        extra_env=secret_env,
    )
    bwrap_joined = " ".join(bwrap_argv)
    assert "PROVRUN_CONTROL_" not in bwrap_joined
    assert "raw-shim-token" not in bwrap_joined

    _, sb_env = build_sandbox_exec_command(
        sandbox_exec_bin="/usr/bin/sandbox-exec",
        code_dir=code_d,
        venv_dir=venv_d,
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_dir=ev_d,
        entrypoint=("python", "w.py"),
        extra_env=secret_env,
    )
    assert not any(k.startswith("PROVRUN_CONTROL_") for k in sb_env)

    _, uni_env = _build_unisolated_command(
        code_dir=code_d,
        venv_dir=venv_d,
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_dir=ev_d,
        skills_dir=None,
        python_executable=None,
        entrypoint=("python", "w.py"),
        extra_env=secret_env,
    )
    assert not any(k.startswith("PROVRUN_CONTROL_") for k in uni_env)

    docker_argv = build_docker_run_command(
        docker_bin="/usr/bin/docker",
        image="python:3.12-slim",
        container_name="mahacata-test-c1",
        execution_id="exec-1",
        run_id="run-1",
        code_dir=code_d,
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_file=ev_d / "events.ndjson",
        entrypoint=("python", "w.py"),
        extra_env=secret_env,
    )
    docker_joined = " ".join(docker_argv)
    assert "PROVRUN_CONTROL_" not in docker_joined
    assert "raw-shim-token" not in docker_joined


def test_e2e_trusted_shims_report_over_http_with_zero_sqlite_arg(tmp_path: Path) -> None:
    """End-to-end: both provui.worker (no --executions-db) and orchestrator_worker report over real HTTP."""
    _, cfg_path = _make_catalog(tmp_path)
    ev_db = tmp_path / "e2e_ev.db"
    ev_store = SqliteStore(ev_db, create=True)
    exec_store = SqliteExecutionStore(tmp_path / "e2e_exec.db")
    runs_root = tmp_path / "runs"
    work_dir = tmp_path / "work"

    # Build app first with a placeholder supervisor, then bind real loopback port and set control_plane_url
    sup = JobSupervisor(
        exec_store,
        work_dir=work_dir,
        catalog_config=str(cfg_path),
        evidence_db=ev_db,
        runs_root=runs_root,
    )
    app = create_app(
        auth_provider=_StaticAuth(),
        catalog_source=YamlConfig(cfg_path),
        evidence_store=ev_store,
        job_supervisor=sup,
    )

    with _BackgroundUvicorn(app) as srv:
        sup.control_plane_url = srv.base_url
        assert isinstance(sup.orchestrator, LocalProcessOrchestrator)
        sup.orchestrator.control_plane_url = srv.base_url

        # 1. Verify JobSupervisor._build_worker_cmd omits --executions-db when control_plane_url is active
        probe_h = ExecutionHandle(
            execution_id="exec-cmd-check",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
        )
        cmd_built = sup._build_worker_cmd(probe_h, work_dir, work_dir / "w.log", work_dir / "s.jsonl")
        assert "--executions-db" not in cmd_built

        # 2. Enqueue a real single_run job via JobSupervisor -> provui.worker reports over HTTP!
        rf_dict: dict[str, Any] = {
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
            "agent": {
                "name": "http-shim-agent",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "hello control plane",
                "settings": {"mock_response": "shim-http-ok"},
            },
        }
        handle = sup.enqueue_run(
            actor="alice",
            run_file_dict=rf_dict,
            mode="lenient",
            mock_response="shim-http-ok",
        )
        deadline = time.monotonic() + 25.0
        final_h = exec_store.get(handle.execution_id)
        while time.monotonic() < deadline and (final_h is None or final_h.status in {"queued", "running"}):
            time.sleep(0.1)
            final_h = exec_store.get(handle.execution_id)

        assert final_h is not None
        assert final_h.status == "completed", f"unexpected status={final_h.status} error={final_h.error}"
        assert final_h.heartbeat_at is not None
        assert len(final_h.run_ids) == 1
        assert isinstance(final_h.result, dict) and final_h.result.get("status") == "completed"
        # Control token file must be cleaned up once JobSupervisor reaps the exited subprocess
        tok_file = sup.orchestrator.work_dir / ".control_tokens" / f"{handle.execution_id}.control.token"
        cleanup_deadline = time.monotonic() + 5.0
        while time.monotonic() < cleanup_deadline and tok_file.exists():
            time.sleep(0.05)
        assert not tok_file.exists()
        # Stream JSONL received progress + done over HTTP
        assert final_h.event_log_path is not None
        stream_evs = exec_store.read_events(final_h.event_log_path)
        assert any(e.get("type") == "done" for e in stream_evs)

        # 3. LocalProcessOrchestrator.submit(topology="subprocess") -> provrun.orchestrator_worker reports over HTTP!
        orch = LocalProcessOrchestrator(
            exec_store,
            work_dir=tmp_path / "orch_work",
            control_plane_url=srv.base_url,
        )
        plan = ExecutionPlan(
            execution_id="exec-orch-http-1",
            kind="single_run",
            run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
            requested_by="alice",
            runtime_config=RuntimeConfig(topology="subprocess"),
            payload={
                "run_file": rf_dict,
                "catalog_config": str(cfg_path),
                "evidence_store": f"sqlite:///{ev_db}",
                "runs_root": str(runs_root),
                "mode": "lenient",
            },
        )

        async def _run_subproc() -> Any:
            h_sub = await orch.submit(plan)
            return await orch.wait(h_sub)

        outcome = asyncio.run(_run_subproc())
        assert outcome.handle.status == "completed", f"error={outcome.handle.error}"
        assert outcome.handle.heartbeat_at is not None
        assert len(outcome.handle.run_ids) == 1
        assert isinstance(outcome.result, dict) and outcome.result.get("status") == "completed"
        assert not (orch.work_dir / ".control_tokens" / "exec-orch-http-1.control.token").exists()

    sup.shutdown()


def test_stage1c_r1_adversarial_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression tests covering all 11 Round 1 adversarial MUST-FIX findings."""
    from provrun.http_execution_client import bound_result_payload
    from provrun.orchestrator import _append_ndjson_nofollow
    from provui import AppConfig, ConfigError

    _, cfg_path = _make_catalog(tmp_path)
    ev_db = tmp_path / "r1_ev.db"
    ev_store = SqliteStore(ev_db, create=True)
    exec_store = SqliteExecutionStore(tmp_path / "r1_exec.db")
    sup = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work",
        catalog_config=str(cfg_path),
        evidence_db=ev_db,
        runs_root=tmp_path / "runs",
    )
    app = create_app(
        auth_provider=_StaticAuth(),
        catalog_source=YamlConfig(cfg_path),
        evidence_store=ev_store,
        job_supervisor=sup,
    )
    tc = TestClient(app)

    # MF-1: AppConfig validates PROVUI_CONTROL_PLANE_URL at startup; provu serve does not auto-derive non-loopback http
    users_file = tmp_path / "users.yaml"
    users_file.write_text("users: []\n", encoding="utf-8")
    base_env = {
        "PROVUI_USERS_FILE": str(users_file),
        "PROVUI_SESSION_SECRET": "s" * 32,
    }
    with pytest.raises(ConfigError, match="PROVUI_CONTROL_PLANE_URL"):
        AppConfig.from_env({**base_env, "PROVUI_CONTROL_PLANE_URL": "http://192.168.1.50:8000"})
    cfg_https = AppConfig.from_env({**base_env, "PROVUI_CONTROL_PLANE_URL": "https://cp.example.com:8443"})
    assert cfg_https.control_plane_url == "https://cp.example.com:8443"

    # Simulate provu serve --host 192.168.1.50 vs --host 0.0.0.0 vs --host ::
    from provui import cli as provu_cli

    seen_cfgs: list[AppConfig] = []

    def _fake_build(c: AppConfig) -> Any:
        seen_cfgs.append(c)
        return app

    monkeypatch.setattr(provu_cli, "_build_app_from_config", _fake_build)
    import uvicorn as _uv

    monkeypatch.setattr(_uv, "run", lambda *a, **kw: None)
    for host_arg in ("192.168.1.50", "0.0.0.0", "::"):
        for k, v in base_env.items():
            monkeypatch.setenv(k, v)
        monkeypatch.delenv("PROVUI_CONTROL_PLANE_URL", raising=False)
        provu_cli.main(["serve", "--host", host_arg, "--port", "8123"])
    assert seen_cfgs[0].control_plane_url is None  # non-loopback -> stays None (SQLite fallback)
    assert seen_cfgs[1].control_plane_url == "http://127.0.0.1:8123"
    assert seen_cfgs[2].control_plane_url == "http://[::1]:8123"
    monkeypatch.undo()

    # Setup running executions for MF-2..MF-8
    stream_r1 = tmp_path / "work" / "exec-r1.jsonl"
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-r1",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(stream_r1),
        )
    )
    tok_r1 = exec_store.mint_worker_token("exec-r1")
    hdr_r1 = {"Authorization": f"Bearer {tok_r1}"}

    # MF-2: Reject NaN / Infinity in /events and /status; reject oversized metadata (>64 KiB)
    assert (
        tc.post(
            "/api/v1/internal/executions/exec-r1/events", content=b'{"type":"x","v":NaN}', headers=hdr_r1
        ).status_code
        == 400
    )
    assert (
        tc.post(
            "/api/v1/internal/executions/exec-r1/events", content=b'{"type":"x","v":Infinity}', headers=hdr_r1
        ).status_code
        == 400
    )
    assert (
        tc.post(
            "/api/v1/internal/executions/exec-r1/status",
            content=b'{"status":"completed","result_payload":{"v":NaN}}',
            headers=hdr_r1,
        ).status_code
        == 400
    )
    assert (
        tc.post(
            "/api/v1/internal/executions/exec-r1/status",
            json={"status": "completed", "metadata": {"shim_version": "a" * 70_000}},
            headers=hdr_r1,
        ).status_code
        == 413
    )

    # MF-3: Unlisted metadata (e.g. fencing_epoch="bad") is dropped and never crashes GET
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-m3",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "work" / "exec-m3.jsonl"),
        )
    )
    tok_m3 = exec_store.mint_worker_token("exec-m3")
    r_m3 = tc.post(
        "/api/v1/internal/executions/exec-m3/status",
        json={"status": "completed", "metadata": {"fencing_epoch": "not-an-int", "org": "evil", "shim_version": "1"}},
        headers={"Authorization": f"Bearer {tok_m3}"},
    )
    assert r_m3.status_code == 200 and r_m3.json()["fencing_epoch"] == 0
    r_m3_get = tc.get("/api/v1/internal/executions/exec-m3", headers={"Authorization": f"Bearer {tok_m3}"})
    assert r_m3_get.status_code == 200 and r_m3_get.json()["fencing_epoch"] == 0
    h_m3 = exec_store.get("exec-m3")
    assert h_m3 is not None and "fencing_epoch" not in h_m3.metadata and "org" not in h_m3.metadata
    assert h_m3.metadata.get("shim_version") == "1"

    # MF-4: SQLite 64-bit seq overflow and 32-bit exit_code overflow / bool exit_code return 400 (not 500)
    assert (
        tc.post(
            "/api/v1/internal/executions/exec-r1/events",
            json={"events": [{"seq": 10**25, "type": "overflow"}]},
            headers=hdr_r1,
        ).status_code
        == 400
    )
    assert (
        tc.post(
            "/api/v1/internal/executions/exec-r1/status",
            json={"status": "completed", "exit_code": 10**15},
            headers=hdr_r1,
        ).status_code
        == 400
    )
    assert (
        tc.post(
            "/api/v1/internal/executions/exec-r1/status",
            json={"status": "completed", "exit_code": True},
            headers=hdr_r1,
        ).status_code
        == 400
    )

    # MF-5: Partial os.write loops cleanly until every byte is written
    partial_path = tmp_path / "partial.jsonl"
    real_write = os.write
    calls = {"n": 0}

    def _short_write(fd: int, data: Any) -> int:
        calls["n"] += 1
        mv = memoryview(data)
        return real_write(fd, mv[:5])

    monkeypatch.setattr(os, "write", _short_write)
    _append_ndjson_nofollow(partial_path, ['{"seq":1,"type":"ok"}\n'])
    monkeypatch.undo()
    assert calls["n"] >= 4
    assert partial_path.read_text(encoding="utf-8") == '{"seq":1,"type":"ok"}\n'

    # MF-6: Path traversal execution_id rejected in ExecutionPlan and _prepare_control_plane_env
    with pytest.raises(RunSettingError, match="invalid execution_id"):
        ExecutionPlan(
            execution_id="../escape",
            kind="single_run",
            run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        )
    orch_r1 = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "orch_r1")
    with pytest.raises(RunSettingError, match="invalid execution_id"):
        orch_r1._prepare_control_plane_env("../escape")

    # MF-7: cancel_requested=True fences status="completed" with 409, while allowing status="cancelled"
    exec_store.mark_cancel_requested("exec-r1")
    r_c_comp = tc.post(
        "/api/v1/internal/executions/exec-r1/status",
        json={"status": "completed", "exit_code": 0},
        headers=hdr_r1,
    )
    assert r_c_comp.status_code == 409
    r_c_can = tc.post(
        "/api/v1/internal/executions/exec-r1/status",
        json={"status": "cancelled", "exit_code": 143, "error_summary": "cancelled"},
        headers=hdr_r1,
    )
    assert r_c_can.status_code == 200 and r_c_can.json()["status"] == "cancelled"

    # MF-8: HttpExecutionClient.transition_status recovers idempotently when retry hits 409 after server commit
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-m8",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "work" / "exec-m8.jsonl"),
        )
    )
    tok_m8 = exec_store.mint_worker_token("exec-m8")
    drop_first_resp = {"dropped": False}

    def _commit_then_drop(req: httpx.Request) -> httpx.Response:
        real_resp = tc.request(
            req.method,
            req.url.raw_path.decode("ascii"),
            content=req.content,
            headers=dict(req.headers),
        )
        if req.method == "POST" and req.url.path.endswith("/status") and not drop_first_resp["dropped"]:
            drop_first_resp["dropped"] = True
            raise httpx.ReadTimeout("response lost after commit")
        return httpx.Response(real_resp.status_code, content=real_resp.content, headers=dict(real_resp.headers))

    with HttpExecutionClient(
        "http://127.0.0.1:8000",
        tok_m8,
        max_retries=2,
        backoff_base_seconds=0.001,
        transport=httpx.MockTransport(_commit_then_drop),
    ) as cli_m8:
        snap_m8 = cli_m8.transition_status("exec-m8", "completed", exit_code=0, result={"ok": True})
        assert snap_m8.status == "completed" and drop_first_resp["dropped"] is True

    # MF-9: bound_result_payload truncates > max_bytes payloads cleanly instead of failing with 413
    huge_res = {"status": "completed", "run_id": "run-big-1", "blob": "z" * 3_000_000}
    bounded = bound_result_payload(huge_res)
    assert isinstance(bounded, dict) and bounded["truncated"] is True and bounded["run_id"] == "run-big-1"

    # MF-10: _stop_managed_containers_by_label does not create or open any SQLite executions.db
    from provrun.docker_orchestrator import _stop_managed_containers_by_label

    monkeypatch.setattr("provrun.docker_orchestrator.shutil.which", lambda name: None)
    _stop_managed_containers_by_label("exec-nosqlite")
    monkeypatch.undo()

    # MF-11: Cross-process LocalProcessOrchestrator.wait() returns final.result when result_path is absent
    orch_wait = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "orch_wait_fresh")
    outcome_wait = asyncio.run(orch_wait.wait("exec-m8"))
    assert outcome_wait.handle.status == "completed" and outcome_wait.result == {"ok": True}

    sup.shutdown()


def test_stage1c_r2_adversarial_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression tests covering all 3 Round 2 adversarial MUST-FIX findings."""
    import json as _json
    from types import SimpleNamespace

    from provrun.http_execution_client import bound_result_payload
    from provui.worker import _fenced_exit_code, _finish_execution

    _, cfg_path = _make_catalog(tmp_path)
    ev_db = tmp_path / "r2_ev.db"
    ev_store = SqliteStore(ev_db, create=True)
    exec_store = SqliteExecutionStore(tmp_path / "r2_exec.db")
    sup = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work",
        catalog_config=str(cfg_path),
        evidence_db=ev_db,
        runs_root=tmp_path / "runs",
    )
    app = create_app(
        auth_provider=_StaticAuth(),
        catalog_source=YamlConfig(cfg_path),
        evidence_store=ev_store,
        job_supervisor=sup,
    )
    tc = TestClient(app)

    # MF-1a: POST /events rejects terminal event types so stream.jsonl cannot be poisoned before POST /status
    stream_c = tmp_path / "work" / "exec-c.jsonl"
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-c",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(stream_c),
        )
    )
    tok_c = exec_store.mint_worker_token("exec-c")
    hdr_c = {"Authorization": f"Bearer {tok_c}"}
    for term_type in ("done", "execution_completed", "execution_failed", "execution_cancelled"):
        r_bad_ev = tc.post(
            "/api/v1/internal/executions/exec-c/events",
            json={"events": [{"seq": 1, "type": term_type}]},
            headers=hdr_c,
        )
        assert r_bad_ev.status_code == 400
    assert not stream_c.exists()

    # MF-1b: _finish_execution returns False and writes NO done frame when cancel_requested fences status="completed"
    exec_store.mark_cancel_requested("exec-c")
    rep_sql = SqliteExecutionReporter(exec_store, event_log_path=stream_c)
    committed = _finish_execution(
        rep_sql,
        "exec-c",
        stream_path=stream_c,
        status="completed",
        exit_code=0,
        artifacts=["out.txt"],
    )
    assert committed is False
    assert not stream_c.exists()
    assert _fenced_exit_code(rep_sql, "exec-c") == 143

    # MF-1c: JobSupervisor._watch_process finalizes cancel_requested as "cancelled" even on exit_code=0
    sup._watch_process("exec-c", SimpleNamespace(wait=lambda: 0), stream_c)  # type: ignore[arg-type]
    h_c_after = exec_store.get("exec-c")
    assert h_c_after is not None and h_c_after.status == "cancelled"
    c_evs = exec_store.read_events(stream_c)
    assert any(e.get("type") == "done" and e.get("status") == "cancelled" for e in c_evs)

    # MF-1d: LocalProcessOrchestrator._watch_subprocess finalizes cancel_requested as "cancelled" even on returncode=0
    stream_sub = tmp_path / "work" / "exec-sub-c.jsonl"
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-sub-c",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(stream_sub),
        )
    )
    exec_store.mark_cancel_requested("exec-sub-c")
    orch_r2 = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "orch_r2")

    class _ZeroExitProc:
        returncode = 0

        async def communicate(self) -> tuple[bytes, bytes]:
            return b"", b""

    h_sub = asyncio.run(orch_r2._watch_subprocess("exec-sub-c", _ZeroExitProc()))  # type: ignore[arg-type]
    assert h_sub.status == "cancelled"

    # MF-1e: POST /status accepts artifacts and writes them into done frame only after commit
    stream_art = tmp_path / "work" / "exec-art.jsonl"
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-art",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(stream_art),
        )
    )
    tok_art = exec_store.mint_worker_token("exec-art")
    r_art_bad = tc.post(
        "/api/v1/internal/executions/exec-art/status",
        json={"status": "completed", "artifacts": [123]},
        headers={"Authorization": f"Bearer {tok_art}"},
    )
    assert r_art_bad.status_code == 400
    r_art_ok = tc.post(
        "/api/v1/internal/executions/exec-art/status",
        json={"status": "completed", "exit_code": 0, "artifacts": ["report.md"]},
        headers={"Authorization": f"Bearer {tok_art}"},
    )
    assert r_art_ok.status_code == 200
    art_evs = exec_store.read_events(stream_art)
    assert any(e.get("type") == "done" and e.get("artifacts") == ["report.md"] for e in art_evs)

    # MF-2: bound_result_payload strictly enforces max_bytes even on huge summary strings or tiny caps
    huge_summary = {"run_id": "x" * 2_500_000, "bundle": "y" * 2_500_000, "status": "completed"}
    b1 = bound_result_payload(huge_summary, max_bytes=2048)
    assert len(_json.dumps(b1, allow_nan=False).encode("utf-8")) <= 2048
    assert b1["truncated"] is True and len(b1["run_id"]) <= 1024
    b_tiny = bound_result_payload(huge_summary, max_bytes=30)
    assert b_tiny == {"truncated": True}
    b_bad = bound_result_payload({"bad": object()})
    assert b_bad["truncated"] is True

    # MF-3: HttpExecutionClient passes trust_env=False so ambient HTTP_PROXY cannot steal the bearer token
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:1")
    with HttpExecutionClient("http://127.0.0.1:8000", "tok-no-proxy") as cli_np:
        assert cli_np._client._trust_env is False
    monkeypatch.undo()

    # R3 MF-3: POST /status rejects traversal/absolute/overlong artifacts; HttpExecutionClient filters them safely
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-r3-art",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "work" / "exec-r3-art.jsonl"),
        )
    )
    tok_r3 = exec_store.mint_worker_token("exec-r3-art")
    for bad_art in ("/etc/passwd", "../secret.txt", "a\\b.txt", "a\nb.txt", "x" * 600):
        assert (
            tc.post(
                "/api/v1/internal/executions/exec-r3-art/status",
                json={"status": "completed", "artifacts": [bad_art]},
                headers={"Authorization": f"Bearer {tok_r3}"},
            ).status_code
            == 400
        )

    def _fwd(req: httpx.Request) -> httpx.Response:
        r = tc.request(req.method, req.url.raw_path.decode("ascii"), content=req.content, headers=dict(req.headers))
        return httpx.Response(r.status_code, content=r.content, headers=dict(r.headers))

    with HttpExecutionClient("http://127.0.0.1:8000", tok_r3, transport=httpx.MockTransport(_fwd)) as cli_r3:
        snap_r3 = cli_r3.transition_status(
            "exec-r3-art",
            "completed",
            exit_code=0,
            artifacts=["ok/report.md", "../drop", "/abs", "z" * 600],
        )
        assert snap_r3.status == "completed"
    r3_evs = exec_store.read_events(tmp_path / "work" / "exec-r3-art.jsonl")
    assert any(e.get("type") == "done" and e.get("artifacts") == ["ok/report.md"] for e in r3_evs)

    # R3 MF-2: orchestrator_worker fenced transition_status + failing reporter.get() never overwrites to "failed"
    from provrun.orchestrator_worker import run_worker_payload

    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-r3-fence",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "work" / "exec-r3-fence.jsonl"),
        )
    )
    exec_store.mark_cancel_requested("exec-r3-fence")

    class _FenceThenBrokenGetReporter(SqliteExecutionReporter):
        def heartbeat(self, execution_id: str, *, external_ref: str | None = None) -> Any:
            return SimpleNamespace(status="running", cancel_requested=False)

        def get(self, execution_id: str) -> Any:
            raise ProvrunError("transient get failure")

    payload_p = tmp_path / "r3_fence_payload.json"
    payload_p.write_text(
        _json.dumps(
            {
                "execution_id": "exec-r3-fence",
                "kind": "single_run",
                "executions_db": str(tmp_path / "r2_exec.db"),
                "event_log_path": str(tmp_path / "work" / "exec-r3-fence.jsonl"),
                "result_path": str(tmp_path / "r3_fence_res.json"),
                "payload": {
                    "catalog_config": str(cfg_path),
                    "evidence_store": f"sqlite:///{ev_db}",
                    "runs_root": str(tmp_path / "runs"),
                    "mode": "lenient",
                    "run_file": {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                        "agent": {
                            "name": "fence-a",
                            "backend": "litellm",
                            "model": "openai/gpt-4o-mini",
                            "prompt": "hi",
                            "settings": {"mock_response": "ok"},
                        },
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "provrun.orchestrator_worker.build_execution_reporter",
        lambda **kw: _FenceThenBrokenGetReporter(exec_store, event_log_path=tmp_path / "work" / "exec-r3-fence.jsonl"),
    )
    rc_fenced = run_worker_payload(payload_p)
    monkeypatch.undo()
    assert rc_fenced == 1
    h_fenced = exec_store.get("exec-r3-fence")
    assert h_fenced is not None and h_fenced.status == "running"  # NOT corrupted to "failed"!

    # R4 MF-1: LiveFeed event(seq=0), text(no seq), event(seq=1) never collide or drop in SQLite or HTTP reporter
    for mode_tag in ("sqlite", "http"):
        eid_lf = f"exec-r4-lf-{mode_tag}"
        st_lf = tmp_path / "work" / f"{eid_lf}.jsonl"
        exec_store.upsert(
            ExecutionHandle(
                execution_id=eid_lf,
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                event_log_path=str(st_lf),
            )
        )
        items_lf = [
            {"type": "event", "seq": 0, "kind": "run_created"},
            {"type": "text", "n": 2, "text": "hello"},
            {"type": "event", "seq": 1, "kind": "run_completed"},
        ]
        if mode_tag == "sqlite":
            rep_lf = SqliteExecutionReporter(exec_store, event_log_path=st_lf)
            for it in items_lf:
                assert rep_lf.append_events(eid_lf, [it]) == 1
        else:
            tok_lf = exec_store.mint_worker_token(eid_lf)
            with HttpExecutionClient("http://127.0.0.1:8000", tok_lf, transport=httpx.MockTransport(_fwd)) as cli_lf:
                for it in items_lf:
                    assert cli_lf.append_events(eid_lf, [it]) == 1
        recorded_lf = exec_store.read_events(st_lf)
        assert len(recorded_lf) == 3
        assert [(e["type"], e.get("seq")) for e in recorded_lf] == [
            ("event", 0),
            ("text", None),
            ("event", 1),
        ]

    # R4 MF-2a: 409 retry recovery GET failure still raises ExecutionFencedError (never ProvrunError)
    r4_attempts = {"post": 0}

    def _r4_409_broken_get(req: httpx.Request) -> httpx.Response:
        if req.method == "POST":
            r4_attempts["post"] += 1
            if r4_attempts["post"] == 1:
                return httpx.Response(503, json={"detail": "transient"})
            return httpx.Response(409, json={"detail": "cancel_requested"})
        raise httpx.ConnectError("get failed")

    with HttpExecutionClient(
        "http://127.0.0.1:8000",
        "tok-r4-get",
        max_retries=2,
        backoff_base_seconds=0.001,
        transport=httpx.MockTransport(_r4_409_broken_get),
    ) as cli_r4_g:
        with pytest.raises(ExecutionFencedError):
            cli_r4_g.transition_status("exec-r4-g", "completed", exit_code=0)

    # R4 MF-2b: non-fenced reporting error in orchestrator_worker post-seal never overwrites execution to "failed"
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-r4-rep-err",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "work" / "exec-r4-rep-err.jsonl"),
        )
    )
    ts_calls: list[str] = []

    class _BrokenStatusReporter(SqliteExecutionReporter):
        def heartbeat(self, execution_id: str, *, external_ref: str | None = None) -> Any:
            return SimpleNamespace(status="running", cancel_requested=False)

        def transition_status(self, execution_id: str, status: str, **kwargs: Any) -> Any:
            ts_calls.append(status)
            raise ProvrunError("transient status transport failure")

    payload_p2 = tmp_path / "r4_reperr_payload.json"
    p2_doc = _json.loads(payload_p.read_text(encoding="utf-8"))
    p2_doc["execution_id"] = "exec-r4-rep-err"
    payload_p2.write_text(_json.dumps(p2_doc), encoding="utf-8")
    monkeypatch.setattr(
        "provrun.orchestrator_worker.build_execution_reporter",
        lambda **kw: _BrokenStatusReporter(exec_store, event_log_path=tmp_path / "work" / "exec-r4-rep-err.jsonl"),
    )
    rc_reperr = run_worker_payload(payload_p2)
    monkeypatch.undo()
    assert rc_reperr == 1
    assert ts_calls == ["completed"]  # NEVER called transition_status(..., "failed")!
    h_reperr = exec_store.get("exec-r4-rep-err")
    assert h_reperr is not None and h_reperr.status == "running"

    sup.shutdown()


def test_stage1c_full_branch_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise remaining defensive branches across PR 1C modules (tests only, zero production edits)."""
    import json as _json
    from types import SimpleNamespace

    from fastapi import HTTPException
    from provrun.http_execution_client import (
        ExecutionStatusSnapshot,
        _is_safe_artifact_rel_path,
        bound_result_payload,
    )
    from provrun.orchestrator import _append_ndjson_nofollow, _atomic_write_text_secret
    from provrun.orchestrator_worker import run_worker_payload
    from provui.guard import _is_internal_executions_path, current_worker_execution_id
    from provui.internal_executions_api import _require_execution_store

    # 1. http_execution_client defensive branches
    assert bound_result_payload(None) is None
    assert (
        bound_result_payload({"status": "completed", "nested": {"x": 1}, "pad": "a" * 300}, max_bytes=120)["truncated"]
        is True
    )
    assert bound_result_payload({"pad": "a" * 300}, max_bytes=10) == {"truncated": True}
    assert _is_safe_artifact_rel_path("") is False
    snap_bad_ep = ExecutionStatusSnapshot.from_handle(
        ExecutionHandle(
            execution_id="e1",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            metadata={"fencing_epoch": "bad"},
        )
    )
    assert snap_bad_ep.fencing_epoch == 0

    tok_file = tmp_path / "f.tok"
    tok_file.write_text("my-tok-val", encoding="utf-8")
    os.chmod(tok_file, 0o600)
    cli_env = HttpExecutionClient.from_env(
        environ={CONTROL_URL_ENV: "http://127.0.0.1:8000", CONTROL_TOKEN_FILE_ENV: str(tok_file)}
    )
    cli_env.close()

    # SqliteExecutionReporter & HttpExecutionClient explicit stream_seq branches
    exec_store = SqliteExecutionStore(tmp_path / "cov_exec.db")
    st_p = tmp_path / "cov.jsonl"
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-cov",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(st_p),
        )
    )
    rep = SqliteExecutionReporter(exec_store, event_log_path=st_p)
    assert rep.append_events("exec-cov", [{"stream_seq": 10, "type": "ev"}]) == 1
    assert rep.append_events("exec-cov", [{"stream_seq": 10, "type": "ev"}]) == 0

    def _ok_events(req: httpx.Request) -> httpx.Response:
        if req.method == "GET":
            return httpx.Response(200, json={"execution_id": "exec-cov", "status": "failed", "cancel_requested": False})
        if req.url.path.endswith("/status"):
            return httpx.Response(409, json={"detail": "conflict"})
        return httpx.Response(200, json={"accepted": 1, "deduped": 0})

    with HttpExecutionClient(
        "http://127.0.0.1:8000",
        "tok",
        max_retries=1,
        backoff_base_seconds=0.001,
        transport=httpx.MockTransport(_ok_events),
    ) as cli_cov:
        assert cli_cov.append_events("exec-cov", [{"stream_seq": 20, "type": "ev"}, {"seq": 25, "type": "ev"}]) == 1
        # Retry conflict where GET returns a different status -> raises ExecutionFencedError
        call_n = {"n": 0}

        def _retry_diff(req: httpx.Request) -> httpx.Response:
            if req.method == "POST":
                call_n["n"] += 1
                if call_n["n"] == 1:
                    return httpx.Response(503, json={"detail": "retry"})
                return httpx.Response(409, json={"detail": "conflict"})
            return httpx.Response(200, json={"execution_id": "exec-cov", "status": "failed", "cancel_requested": False})

        cli_cov._client = httpx.Client(base_url="http://127.0.0.1:8000", transport=httpx.MockTransport(_retry_diff))
        with pytest.raises(ExecutionFencedError):
            cli_cov.transition_status("exec-cov", "completed", exit_code=0)

    # 2. orchestrator.py defensive branches
    _append_ndjson_nofollow(st_p, [])
    monkeypatch.setattr(os, "write", lambda fd, data: 0)
    with pytest.raises(OSError, match="short write"):
        _append_ndjson_nofollow(st_p, ['{"a":1}\n'])
    monkeypatch.undo()

    monkeypatch.setattr(os, "replace", lambda a, b: (_ for _ in ()).throw(OSError("replace fail")))
    with pytest.raises(OSError, match="replace fail"):
        _atomic_write_text_secret(tmp_path / "fail.tok", "abc")
    monkeypatch.undo()

    with pytest.raises(RunSettingError, match="finite JSON"):
        exec_store.append_events_batch("exec-cov", [{"seq": 99, "type": "x", "v": float("nan")}])
    with pytest.raises(RunSettingError, match="finite JSON"):
        exec_store.report_terminal_status("exec-cov", "completed", result={"v": float("inf")})

    # _prepare_control_plane_env on store without mint_worker_token
    class _NoMintStore:
        def storage_dir(self) -> Path:
            return tmp_path

    orch_nm = LocalProcessOrchestrator(_NoMintStore(), work_dir=tmp_path / "nm")  # type: ignore[arg-type]
    assert orch_nm._prepare_control_plane_env("exec-nm") == {}

    # 3. guard.py & internal_executions_api.py defensive branches
    assert _is_internal_executions_path("/api/v1/other/x/y") is False
    with pytest.raises(HTTPException) as exc_cwid:
        current_worker_execution_id(SimpleNamespace(state=SimpleNamespace()))  # type: ignore[arg-type]
    assert exc_cwid.value.status_code == 401
    with pytest.raises(HTTPException) as exc_req_s:
        _require_execution_store(SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace())))  # type: ignore[arg-type]
    assert exc_req_s.value.status_code == 503

    # Store with only verify_worker_token (no authenticate_worker_token) + 404/validation paths on internal endpoints
    class _VerifyOnlyStore:
        def verify_worker_token(self, eid: str, tok: str) -> bool:
            return eid == "exec-vo" and tok == "vo-tok"

        def get(self, eid: str) -> Any:
            return None

        def heartbeat(self, eid: str, *, external_ref: str | None = None) -> tuple[Any, bool, str]:
            return None, False, "not_found"

        def append_events_batch(self, eid: str, events: Any) -> tuple[int, int, str]:
            return 0, 0, "not_found"

        def attach_run_id_checked(self, eid: str, rid: str) -> tuple[Any, bool, str]:
            return None, False, "not_found"

        def report_terminal_status(self, eid: str, status: str, **kw: Any) -> tuple[Any, bool, str]:
            return None, False, "not_found"

    _, cfg_path = _make_catalog(tmp_path)
    app_vo = create_app(auth_provider=_StaticAuth(), catalog_source=YamlConfig(cfg_path))
    app_vo.state.execution_store = _VerifyOnlyStore()
    tc_vo = TestClient(app_vo)
    h_vo = {"Authorization": "Bearer vo-tok"}
    assert tc_vo.get("/api/v1/internal/executions/exec-vo", headers=h_vo).status_code == 404
    assert tc_vo.post("/api/v1/internal/executions/exec-vo/heartbeat", content=b"", headers=h_vo).status_code == 404
    assert tc_vo.post("/api/v1/internal/executions/exec-vo/events", content=b"", headers=h_vo).status_code == 400
    assert (
        tc_vo.post("/api/v1/internal/executions/exec-vo/events", json={"type": "ok"}, headers=h_vo).status_code == 404
    )
    assert tc_vo.post("/api/v1/internal/executions/exec-vo/runs", json={"run_id": ""}, headers=h_vo).status_code == 400
    assert (
        tc_vo.post("/api/v1/internal/executions/exec-vo/runs", json={"run_id": "run-1"}, headers=h_vo).status_code
        == 404
    )
    assert (
        tc_vo.post(
            "/api/v1/internal/executions/exec-vo/status", json={"status": "completed", "run_ids": "bad"}, headers=h_vo
        ).status_code
        == 400
    )
    assert (
        tc_vo.post(
            "/api/v1/internal/executions/exec-vo/status",
            json={"status": "completed", "error_summary": 123},
            headers=h_vo,
        ).status_code
        == 400
    )
    assert (
        tc_vo.post(
            "/api/v1/internal/executions/exec-vo/status", json={"status": "completed", "metadata": "bad"}, headers=h_vo
        ).status_code
        == 400
    )
    assert (
        tc_vo.post("/api/v1/internal/executions/exec-vo/status", json={"status": "completed"}, headers=h_vo).status_code
        == 404
    )
    # Streaming > max_bytes without Content-Length (chunked) hits line 77
    assert (
        tc_vo.post(
            "/api/v1/internal/executions/exec-vo/heartbeat",
            content=(b"x" * 10000 for _ in range(8)),
            headers=h_vo,
        ).status_code
        == 413
    )

    # 4. orchestrator_worker.py heartbeat fenced + error path + cancelled fenced return 143
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-ow-hb",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "ow_hb.jsonl"),
        )
    )
    exec_store.mark_cancel_requested("exec-ow-hb")
    p_hb = tmp_path / "ow_hb.json"
    p_hb.write_text(
        _json.dumps(
            {
                "execution_id": "exec-ow-hb",
                "kind": "single_run",
                "executions_db": str(tmp_path / "cov_exec.db"),
                "event_log_path": str(tmp_path / "ow_hb.jsonl"),
                "payload": {},
            }
        ),
        encoding="utf-8",
    )
    assert run_worker_payload(p_hb) == 143

    # unsupported kind hits except Exception + SQLite execution_failed write
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-ow-bad",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "ow_bad.jsonl"),
        )
    )
    p_bad = tmp_path / "ow_bad.json"
    p_bad.write_text(
        _json.dumps(
            {
                "execution_id": "exec-ow-bad",
                "kind": "unknown_kind",
                "executions_db": str(tmp_path / "cov_exec.db"),
                "event_log_path": str(tmp_path / "ow_bad.jsonl"),
                "payload": {"catalog_config": str(cfg_path)},
            }
        ),
        encoding="utf-8",
    )
    assert run_worker_payload(p_bad) == 1
    assert any(e.get("type") == "execution_failed" for e in exec_store.read_events(tmp_path / "ow_bad.jsonl"))

    # 5. provui/worker.py _fenced_exit_code non-cancelled fallback returns 1
    from provui.worker import _fenced_exit_code

    assert _fenced_exit_code(rep, "exec-cov") == 1


def test_stage1c_remaining_branch_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover every remaining defensive and fenced branch across Stage 1C modified modules."""
    import argparse
    import asyncio
    import json as _json

    import provui.internal_executions_api as int_api_mod
    import provui.worker as worker_mod
    from provrun.http_execution_client import (
        CONTROL_TOKEN_FILE_ENV,
        CONTROL_URL_ENV,
        _validate_control_base_url,
        bound_result_payload,
        build_execution_reporter,
    )
    from provrun.orchestrator import _append_ndjson_nofollow
    from provrun.orchestrator_worker import run_worker_payload
    from provui.jobs import _append_done_if_missing

    _, cfg_path = _make_catalog(tmp_path)
    ev_db = tmp_path / "fb_ev.db"
    ev_store = SqliteStore(ev_db, create=True)
    exec_db = tmp_path / "fb_exec.db"
    exec_store = SqliteExecutionStore(exec_db)

    # 1. http_execution_client.py: non-scalar key skipped in bound_result_payload (L97),
    # space in base_url (L240), exhausted retry loop fallback (L502), error_summary (L593),
    # and build_execution_reporter HTTP branch (L631).
    bounded = bound_result_payload({"run_id": ["not-a-scalar"], "big": "x" * 2000}, max_bytes=200)
    assert bounded["truncated"] is True and "run_id" not in bounded

    with pytest.raises(RunSettingError, match="whitespace"):
        _validate_control_base_url("http://127.0.0.1:8000/bad path")

    seen_status_bodies: list[dict[str, Any]] = []

    def _mock_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/status"):
            seen_status_bodies.append(_json.loads(req.content.decode("utf-8")))
            return httpx.Response(200, json={"execution_id": "exec-m", "status": "failed"})
        return httpx.Response(200, json={"execution_id": "exec-m", "status": "running"})

    tok_file = tmp_path / "fb.token"
    tok_file.write_text("fb-secret-token", encoding="utf-8")
    os.chmod(tok_file, 0o600)
    http_rep = build_execution_reporter(
        environ={CONTROL_URL_ENV: "http://127.0.0.1:8000", CONTROL_TOKEN_FILE_ENV: str(tok_file)},
        transport=httpx.MockTransport(_mock_handler),
    )
    assert isinstance(http_rep, HttpExecutionClient)
    try:
        http_rep.transition_status("exec-m", "failed", error_summary="explicit-boom")
        assert seen_status_bodies[-1]["error_summary"] == "explicit-boom"
        http_rep.max_retries = -1
        with pytest.raises(ProvrunError, match="unknown"):
            http_rep._request_json("GET", "/api/v1/internal/executions/exec-m")
    finally:
        http_rep.close()

    # 2. orchestrator.py: non-regular event_log_path (L135), corrupted hash row (L1038),
    # and control token symlink escape guard (L1736).
    with monkeypatch.context() as mp:
        mp.setattr("provrun.orchestrator.stat.S_ISREG", lambda _m: False)
        with pytest.raises(ProvrunError, match="not a regular file"):
            _append_ndjson_nofollow(tmp_path / "nonreg.ndjson", ['{"x": 1}\n'])

    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-badhash",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
        )
    )
    tok_bh = exec_store.mint_worker_token("exec-badhash")

    class _FakeConn:
        def execute(self, *_a: Any, **_k: Any) -> Any:
            return self

        def fetchone(self) -> dict[str, Any]:
            return {"execution_id": "exec-badhash", "shim_token_sha256": None}

        def close(self) -> None:
            return None

    with monkeypatch.context() as mp:
        mp.setattr(exec_store, "_connect", lambda readonly=False: _FakeConn())
        assert exec_store.authenticate_worker_token("exec-badhash", tok_bh) == "unauthorized"

    orch = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "orch_work")
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-escape",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="queued",
        )
    )
    ct_dir = tmp_path / "orch_work" / ".control_tokens"
    ct_dir.mkdir(parents=True, exist_ok=True)
    outside_tok = tmp_path / "outside.token"
    outside_tok.write_text("x", encoding="utf-8")
    (ct_dir / "exec-escape.control.token").symlink_to(outside_tok)
    with pytest.raises(RunSettingError, match="escaped"):
        orch._prepare_control_plane_env("exec-escape")

    # 3. orchestrator_worker.py: HttpExecutionClient result payload (L258) + fenced cancelled 143 (L266).
    ow_status_payloads: list[dict[str, Any]] = []

    def _ow_fenced_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path.endswith("/heartbeat"):
            return httpx.Response(200, json={"execution_id": "exec-ow-http-f", "status": "running"})
        if req.method == "POST" and req.url.path.endswith("/runs"):
            return httpx.Response(200, json={"execution_id": "exec-ow-http-f", "status": "running"})
        if req.method == "POST" and req.url.path.endswith("/events"):
            return httpx.Response(200, json={"accepted": 1})
        if req.method == "POST" and req.url.path.endswith("/status"):
            ow_status_payloads.append(_json.loads(req.content.decode("utf-8")))
            return httpx.Response(409, json={"detail": "execution already cancelled"})
        if req.method == "GET":
            return httpx.Response(
                200,
                json={"execution_id": "exec-ow-http-f", "status": "cancelled", "cancel_requested": True},
            )
        return httpx.Response(404, json={"detail": "not found"})

    ow_http_client = HttpExecutionClient(
        base_url="http://127.0.0.1:8000",
        token="ow-fenced-tok",
        transport=httpx.MockTransport(_ow_fenced_handler),
        max_retries=0,
    )
    ow_payload_path = tmp_path / "ow_http_fenced.json"
    ow_payload_path.write_text(
        _json.dumps(
            {
                "execution_id": "exec-ow-http-f",
                "kind": "single_run",
                "result_path": str(tmp_path / "ow_http_fenced.result.json"),
                "payload": {
                    "catalog_config": str(cfg_path),
                    "runs_root": str(tmp_path / "ow_runs"),
                    "evidence_store": f"sqlite:///{ev_db}",
                    "run_file": {
                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                        "agent": {
                            "name": "a1",
                            "backend": "litellm",
                            "model": "openai/gpt-4o-mini",
                            "prompt": "hi",
                            "settings": {"mock_response": "hello"},
                        },
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    with monkeypatch.context() as mp:
        mp.setattr("provrun.orchestrator_worker.build_execution_reporter", lambda **_kw: ow_http_client)
        assert run_worker_payload(ow_payload_path) == 143
    assert ow_status_payloads and "result_payload" in ow_status_payloads[0]

    # 4. internal_executions_api.py: defensive non-finite JSON checks on result_payload & metadata.
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-nan",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "nan.jsonl"),
        )
    )
    tok_nan = exec_store.mint_worker_token("exec-nan")
    sup = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "sup_work",
        catalog_config=str(cfg_path),
        evidence_db=ev_db,
        runs_root=tmp_path / "sup_runs",
    )
    app = create_app(
        auth_provider=_StaticAuth(),
        catalog_source=YamlConfig(cfg_path),
        evidence_store=ev_store,
        job_supervisor=sup,
    )
    tc = TestClient(app)
    h_nan = {"Authorization": f"Bearer {tok_nan}"}

    async def _nan_result(_req: Any, **_kw: Any) -> dict[str, Any]:
        return {"status": "completed", "result_payload": float("nan")}

    async def _nan_meta(_req: Any, **_kw: Any) -> dict[str, Any]:
        return {"status": "completed", "metadata": {"exit_code": float("nan")}}

    with monkeypatch.context() as mp:
        mp.setattr(int_api_mod, "_read_bounded_json_object", _nan_result)
        r_res = tc.post("/api/v1/internal/executions/exec-nan/status", json={"status": "completed"}, headers=h_nan)
        assert r_res.status_code == 400 and "result_payload" in r_res.text

        mp.setattr(int_api_mod, "_read_bounded_json_object", _nan_meta)
        r_meta = tc.post("/api/v1/internal/executions/exec-nan/status", json={"status": "completed"}, headers=h_nan)
        assert r_meta.status_code == 400 and "metadata" in r_meta.text

    # 5. jobs.py: _append_done_if_missing non-regular file (L269-270) and fstat OSError (L271-273).
    nonreg_s = tmp_path / "nonreg_done.jsonl"
    nonreg_s.write_text("", encoding="utf-8")
    with monkeypatch.context() as mp:
        mp.setattr("provui.jobs.stat.S_ISREG", lambda _m: False)
        _append_done_if_missing(nonreg_s, status="completed")
    assert nonreg_s.read_text(encoding="utf-8") == ""

    with monkeypatch.context() as mp:
        mp.setattr("provui.jobs.os.fstat", lambda _fd: (_ for _ in ()).throw(OSError("fstat boom")))
        _append_done_if_missing(nonreg_s, status="completed")
    assert nonreg_s.read_text(encoding="utf-8") == ""

    # 6. provui/worker.py: heartbeat ExecutionFencedError -> 143 on all 5 job entry points
    # AND _finish_execution returning False -> _fenced_exit_code on all 5 job bodies.
    fenced_eid = "exec-worker-fenced"
    fenced_stream = tmp_path / "fenced_stream.jsonl"
    exec_store.upsert(
        ExecutionHandle(
            execution_id=fenced_eid,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="cancelled",
            event_log_path=str(fenced_stream),
        )
    )
    exec_store.mark_cancel_requested(fenced_eid)
    fenced_rep = SqliteExecutionReporter(exec_store, event_log_path=fenced_stream)
    runs_dir = tmp_path / "w_runs"
    runs_dir.mkdir(exist_ok=True)

    run_spec = tmp_path / "w_run.json"
    run_spec.write_text(
        _json.dumps(
            {
                "run_file": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                    "agent": {
                        "name": "a1",
                        "backend": "litellm",
                        "model": "openai/gpt-4o-mini",
                        "prompt": "hi",
                        "settings": {"mock_response": "ok"},
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    run_args = argparse.Namespace(
        executions_db=str(exec_db),
        execution_id=fenced_eid,
        spec_file=str(run_spec),
        stream_file=str(fenced_stream),
        runs_root=str(runs_dir),
        evidence_db=str(ev_db),
        catalog_config=str(cfg_path),
        catalog_cache=None,
        node_cache=None,
        allow_loopback_mcp=False,
    )
    assert asyncio.run(worker_mod._execute_run_job(run_args)) == 143
    assert asyncio.run(worker_mod._execute_run_job_body(run_args, fenced_rep, fenced_eid, fenced_stream)) == 143

    fake_repo = tmp_path / "fake_tour_repo"
    tour_script = fake_repo / "tours" / "provcat" / "run.sh"
    tour_script.parent.mkdir(parents=True, exist_ok=True)
    tour_script.write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
    tour_args = argparse.Namespace(
        executions_db=str(exec_db),
        execution_id=fenced_eid,
        tour_id="provcat",
        repo_root=str(fake_repo),
        stream_file=str(fenced_stream),
        log_file=str(tmp_path / "tour.log"),
        scratch_dir=str(tmp_path / "tour_scratch"),
        online=False,
    )
    assert worker_mod._execute_tour_job(tour_args) == 143
    assert worker_mod._execute_tour_job_body(tour_args, fenced_rep, fenced_eid, fenced_stream) == 143

    sweep_spec = tmp_path / "w_sweep.json"
    sweep_spec.write_text(
        _json.dumps(
            {
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                    "setups": [
                        {
                            "name": "s1",
                            "backend": "litellm",
                            "model": "openai/gpt-4o-mini",
                            "settings": {"mock_response": "ok"},
                        }
                    ],
                    "questions": [{"id": "q1", "prompt": "hi"}],
                }
            }
        ),
        encoding="utf-8",
    )
    sweep_args = argparse.Namespace(
        executions_db=str(exec_db),
        execution_id=fenced_eid,
        spec_file=str(sweep_spec),
        stream_file=str(fenced_stream),
        runs_root=str(runs_dir),
        evidence_db=str(ev_db),
        catalog_config=str(cfg_path),
        catalog_cache=None,
        node_cache=None,
        allow_loopback_mcp=False,
    )
    assert asyncio.run(worker_mod._execute_sweep_job(sweep_args)) == 143
    assert asyncio.run(worker_mod._execute_sweep_job_body(sweep_args, fenced_rep, fenced_eid, fenced_stream)) == 143

    judge_spec = tmp_path / "w_judge.json"
    judge_spec.write_text(
        _json.dumps({"mode": "contains", "metric_name": "m1", "rubric": "ok", "run_ids": []}),
        encoding="utf-8",
    )
    judge_args = argparse.Namespace(
        executions_db=str(exec_db),
        execution_id=fenced_eid,
        spec_file=str(judge_spec),
        stream_file=str(fenced_stream),
        runs_root=str(runs_dir),
        evidence_db=str(ev_db),
        catalog_config=str(cfg_path),
        catalog_cache=None,
        node_cache=None,
        allow_loopback_mcp=False,
    )
    assert asyncio.run(worker_mod._execute_judge_job(judge_args)) == 143
    assert asyncio.run(worker_mod._execute_judge_job_body(judge_args, fenced_rep, fenced_eid, fenced_stream)) == 143

    ml_spec = tmp_path / "w_mlflow.json"
    ml_spec.write_text(
        _json.dumps({"run_ids": [], "tracking_uri": f"sqlite:///{tmp_path / 'ml.db'}", "level": "usage"}),
        encoding="utf-8",
    )
    ml_args = argparse.Namespace(
        executions_db=str(exec_db),
        execution_id=fenced_eid,
        spec_file=str(ml_spec),
        stream_file=str(fenced_stream),
        runs_root=str(runs_dir),
        evidence_db=str(ev_db),
    )
    assert worker_mod._execute_mlflow_copy_job(ml_args) == 143
    assert worker_mod._execute_mlflow_copy_job_body(ml_args, fenced_rep, fenced_eid, fenced_stream) == 143
