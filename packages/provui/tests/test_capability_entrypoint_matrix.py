"""Permanent Capability x Entrypoint parity matrix tests across CLI, API, jobs, worker, and evidence."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import yaml
from fastapi.testclient import TestClient

from provcat import Catalog, NodeBlobCache
from provevi import SqliteStore, TelemetryPolicy
from provrun import AgentSpec, RunFile, RunSettings, SweepSpec, run_file_sync
from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore
from provui.app import create_app_from_env
from provui.auth import add_user
from provui.errors import ProvuiError
from provui.evidence_api import _safe_payload_bytes
from provui.jobs import JobSupervisor
from provui.tours import TOURS
from provui.worker import (
    _assert_sweep_confined,
    _expand_agent_manifest_uris,
    _worker_telemetry_policy,
)


def _setup_env(tmp_path: Path) -> tuple[Path, Path, Path, Path, Path, Catalog, str]:
    """Create a rooted catalog, profile, evidence DB, runs_root, and auth DB for matrix tests."""
    root = tmp_path / "catroot"
    root.mkdir()
    cfg_dict = {
        "stores": {
            "local": {"driver": "file", "root": str(root)},
            "unrooted": {"driver": "file"},
        },
        "schemes": {
            s: {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": f"local:///{s}/{{org}}/{{domain}}/{{env}}/{{path}}",
                "pass_selector": True,
            }
            for s in (
                "data",
                "prompt",
                "skill",
                "model",
                "agent",
                "profile",
                "mcp",
                "project",
                "app",
                "experiment",
                "run",
            )
        },
    }
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg_dict), encoding="utf-8")
    cat = Catalog(cfg_dict, cache=NodeBlobCache(tmp_path / "nc"))

    prof_f = tmp_path / "profile.yaml"
    prof_f.write_text(
        yaml.safe_dump(
            {
                "surfaces": {"allowed_surface_types": ["web", "api"], "external_facing_allowed": False},
                "execution": {"allowed_runtimes": ["bwrap"]},
            }
        ),
        encoding="utf-8",
    )
    cat.put("profile://acme/risk/dev/matrix-prof/profile.yaml", prof_f)
    committed_p = str(cat.commit("profile://acme/risk/dev/matrix-prof", "init"))
    _, _, qs_p = committed_p.partition("?")
    prof_pin = f"profile://acme/risk/dev/matrix-prof?{qs_p}" if qs_p else "profile://acme/risk/dev/matrix-prof"

    exp_f = tmp_path / "experiment.yaml"
    exp_f.write_text(
        yaml.safe_dump({"kind": "agent-eval", "project": "project://acme/risk/dev/default", "description": "default"}),
        encoding="utf-8",
    )
    cat.put("experiment://acme/risk/dev/default/default/experiment.yaml", exp_f)
    cat.commit("experiment://acme/risk/dev/default/default", "init")

    ev_db = tmp_path / "evidence.db"
    runs_root = tmp_path / "runs"
    users_file = tmp_path / "users.yaml"
    add_user(
        users_file,
        user_id="alice",
        actor="alice@acme.test",
        display_name="Alice",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="secret-password",
    )
    return cfg_path, ev_db, runs_root, users_file, tmp_path / "exec.db", cat, prof_pin


def _wait_terminal(store: SqliteExecutionStore, exec_id: str, timeout: float = 20.0) -> ExecutionHandle:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rec = store.get(exec_id)
        if rec is not None and rec.status in {"completed", "succeeded", "failed", "cancelled"}:
            return rec
        time.sleep(0.1)
    raise AssertionError(f"execution {exec_id} did not terminate in {timeout}s")


def test_capability_entrypoint_matrix_runs_sweeps_judges_and_policy_ceiling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Assert runtime, mode, profile_pin, surface, external_facing, session_id, and telemetry ceiling parity."""
    cfg_path, ev_db, runs_root, auth_db, exec_db, cat, prof_pin = _setup_env(tmp_path)

    # Set a server-wide PROVRUN_TELEMETRY_POLICY ceiling
    ceiling_path = tmp_path / "telemetry_ceiling.yaml"
    ceiling_path.write_text(
        yaml.safe_dump({"version": 1, "destinations": {"provui": {"kind": "live", "receives": "usage"}}}),
        encoding="utf-8",
    )
    monkeypatch.setenv("PROVRUN_TELEMETRY_POLICY", str(ceiling_path))

    # Seed one completed run so judge endpoint has a target
    ev_store = SqliteStore(ev_db)
    seed_rec = run_file_sync(
        RunFile(
            settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice"),
            agent=AgentSpec(
                name="seed",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="q",
                settings={"mock_response": "seed answer"},
            ),
        ),
        catalog=cat,
        store=ev_store,
        runs_root=runs_root,
    )

    app = create_app_from_env(
        {
            "PROVUI_CATALOG_CONFIG": str(cfg_path),
            "PROVUI_EVIDENCE_DB": str(ev_db),
            "PROVUI_USERS_FILE": str(auth_db),
            "PROVUI_SESSION_SECRET": "0123456789abcdef0123456789abcdef",
            "PROVUI_RUNS_ROOT": str(runs_root),
            "PROVUI_EXECUTIONS_DB": str(exec_db),
            "PROVUI_NODE_CACHE": str(tmp_path / "nc"),
            "PROVUI_ALLOW_LOOPBACK_MCP": "true",
        }
    )
    sup = app.state.job_supervisor
    with TestClient(app) as client:
        r_login = client.post("/auth/login", json={"username": "alice", "password": "secret-password"})
        assert r_login.status_code == 200

        # 1) POST /api/v1/runs: dry_run validates mode, runtime, surface, external_facing, telemetry ceiling
        base_run = {
            "run": {"org": "acme", "domain": "risk", "env": "dev"},
            "agent": {
                "name": "a1",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "hello",
                "settings": {"mock_response": "hi"},
            },
            "profile_pin": prof_pin,
            "surface": "web",
            "runtime": "bwrap",
            "mode": "lenient",
            "session_id": "sess-api-run",
            "dry_run": True,
        }
        r_dry = client.post("/api/v1/runs", json=base_run)
        assert r_dry.status_code == 200, r_dry.text
        dry_body = r_dry.json()
        assert dry_body["mode"] == "lenient"
        assert dry_body["runtime"] == "bwrap"
        assert dry_body["session_id"] == "sess-api-run"
        assert dry_body["surface"] == "web"

        # Reject bad mode, bad runtime, disallowed external_facing, or telemetry widening above ceiling
        assert client.post("/api/v1/runs", json={**base_run, "mode": "bogus"}).status_code == 400
        assert client.post("/api/v1/runs", json={**base_run, "runtime": "bogus"}).status_code == 400
        assert client.post("/api/v1/runs", json={**base_run, "external_facing": True}).status_code == 400
        # live_level above ceiling is clamped down to ceiling ("usage"), while widening telemetry block returns 400
        r_clamp = client.post("/api/v1/runs", json={**base_run, "live_level": "bodies"})
        assert r_clamp.status_code == 200
        assert r_clamp.json()["live_level"] == "usage"
        assert (
            client.post(
                "/api/v1/runs",
                json={
                    **base_run,
                    "telemetry": {"destinations": {"provui": {"receives": "bodies"}}},
                },
            ).status_code
            == 400
        )

        # Enqueue an actual run with mode + runtime + session_id
        r_go = client.post("/api/v1/runs", json={**base_run, "dry_run": False})
        assert r_go.status_code == 202, r_go.text
        h_run = _wait_terminal(sup.execution_store, r_go.json()["execution"]["execution_id"])
        assert h_run.status == "completed"

        # 2) POST /api/v1/evals/sweeps: runtime, session_id, profile_pin, surface, external_facing, telemetry ceiling
        sweep_body = {
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
            },
            "profile_pin": prof_pin,
            "surface": "api",
            "runtime": "bwrap",
            "mode": "lenient",
            "session_id": "sess-api-sweep",
        }
        assert client.post("/api/v1/evals/sweeps", json={**sweep_body, "runtime": "bogus"}).status_code == 400
        assert client.post("/api/v1/evals/sweeps", json={**sweep_body, "session_id": "bad/id"}).status_code == 400
        assert client.post("/api/v1/evals/sweeps", json={**sweep_body, "external_facing": True}).status_code == 400
        assert (
            client.post(
                "/api/v1/evals/sweeps",
                json={
                    **sweep_body,
                    "sweep": {
                        **sweep_body["sweep"],
                        "telemetry": {"destinations": {"provui": {"receives": "bodies"}}},
                    },
                },
            ).status_code
            == 400
        )
        r_sw = client.post("/api/v1/evals/sweeps", json=sweep_body)
        assert r_sw.status_code == 202, r_sw.text
        h_sw = _wait_terminal(sup.execution_store, r_sw.json()["execution"]["execution_id"])
        assert h_sw.status == "completed"

        # 3) POST /api/v1/evals/judges: governance, runtime, surface, session_id, profile_pin, telemetry
        judge_body = {
            "run_ids": [seed_rec.run_id],
            "metric_name": "quality",
            "mode": "llm",
            "rubric": "Score answer",
            "model": "openai/gpt-4o-mini",
            "mock_response": '{"score": 0.9, "rationale": "solid"}',
            "profile_pin": prof_pin,
            "surface": "api",
            "evidence_mode": "lenient",
            "runtime": "bwrap",
            "session_id": "sess-api-judge",
        }
        assert client.post("/api/v1/evals/judges", json={**judge_body, "evidence_mode": "bad"}).status_code == 400
        assert client.post("/api/v1/evals/judges", json={**judge_body, "runtime": "bad"}).status_code == 400
        assert client.post("/api/v1/evals/judges", json={**judge_body, "surface": "   "}).status_code == 400
        assert client.post("/api/v1/evals/judges", json={**judge_body, "session_id": "bad/id"}).status_code == 400
        assert client.post("/api/v1/evals/judges", json={**judge_body, "external_facing": True}).status_code == 400
        assert (
            client.post(
                "/api/v1/evals/judges",
                json={**judge_body, "telemetry": {"destinations": {"provui": {"receives": "bodies"}}}},
            ).status_code
            == 400
        )
        r_j = client.post("/api/v1/evals/judges", json=judge_body)
        assert r_j.status_code == 202, r_j.text
        h_j = _wait_terminal(sup.execution_store, r_j.json()["execution"]["execution_id"])
        assert h_j.status == "completed"

        # 4) MF-6: DELETE /api/v1/runs/{candidate_run_id} must NOT cancel a judge_pass targeting it,
        # while DELETE /api/v1/runs/{judge_child_run_id} DOES cancel the owning judge_pass!
        judge_child_rid = "run-20261215T000000Z-11223344"
        judge_exec = ExecutionHandle(
            execution_id="exec-judge-cancel-1",
            kind="judge_pass",
            orchestrator_name="local_process",
            topology="subprocess",
            requested_by="alice@acme.test",
            status="running",
            run_ids=(seed_rec.run_id, judge_child_rid),
            metadata={"target_run_ids": [seed_rec.run_id]},
        )
        sup.execution_store.upsert(judge_exec)
        assert client.delete(f"/api/v1/runs/{seed_rec.run_id}").status_code == 404
        with patch.object(sup, "cancel_execution", return_value=judge_exec) as mock_cancel:
            r_del = client.delete(f"/api/v1/runs/{judge_child_rid}")
            assert r_del.status_code == 200, r_del.text
            assert r_del.json()["cancelled"] is True
            mock_cancel.assert_awaited_once_with("exec-judge-cancel-1")


def test_supervisor_reconcile_tours_payload_fallback_and_worker_confinement(tmp_path: Path) -> None:
    """Verify Docker reconcile, tours catalog, custom store payload fallback, and worker MCP confinement."""
    cfg_path, ev_db, runs_root, _, exec_db, cat, _ = _setup_env(tmp_path)

    # 1) TOURS includes sandbox-mcp and benefits-migration
    tour_ids = {t.id for t in TOURS}
    assert {"sandbox-mcp", "benefits-migration"} <= tour_ids

    # 2) _worker_telemetry_policy reconstructs explicit base_policy and falls back to _live_policy
    pol_doc = {"version": 1, "destinations": {"provui": {"kind": "live", "receives": "usage"}}}
    pol = _worker_telemetry_policy({"base_policy": pol_doc}, live_level=None)
    assert isinstance(pol, TelemetryPolicy)
    assert pol.live_level() == "usage"
    pol_fallback = _worker_telemetry_policy({}, live_level="names")
    assert pol_fallback.live_level() == "names"

    # 3) _expand_agent_manifest_uris expands mcp_servers & provcat_ro_prefixes unless overridden
    ag_f = tmp_path / "agent.yaml"
    ag_f.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "name": "mcp-ag",
                "model": "openai/gpt-4o-mini",
                "mcp_servers": ["mcp://acme/risk/dev/tools"],
                "provcat_ro_prefixes": ["data://acme/risk/dev/docs"],
            }
        ),
        encoding="utf-8",
    )
    cat.put("agent://acme/risk/dev/mcp-ag/agent.yaml", ag_f)
    expanded = _expand_agent_manifest_uris(cat, "agent://acme/risk/dev/mcp-ag")
    assert "mcp://acme/risk/dev/tools" in expanded
    assert "data://acme/risk/dev/docs" in expanded
    expanded_ovr = _expand_agent_manifest_uris(
        cat, "agent://acme/risk/dev/mcp-ag", has_mcp_override=True, has_ro_override=True
    )
    assert "mcp://acme/risk/dev/tools" not in expanded_ovr
    assert "data://acme/risk/dev/docs" not in expanded_ovr

    # _assert_sweep_confined blocks unrooted file:// URIs in setup.mcp_servers and setup.provcat_ro_prefixes
    unconfined_cat = Catalog(
        {
            "stores": {"unrooted": {"driver": "file"}},
            "schemes": {
                "mcp": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "unrooted:///tmp/{org}/{domain}/{env}/{path}",
                }
            },
        }
    )
    bad_spec = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "setups": [
                {
                    "name": "bad-mcp",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "mcp_servers": ["mcp://acme/risk/dev/tools"],
                }
            ],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    with pytest.raises(ProvuiError):
        _assert_sweep_confined(unconfined_cat, bad_spec)

    # 4) JobSupervisor.reconcile() reconciles LocalDockerOrchestrator alongside subprocess orchestrator
    sup = JobSupervisor(
        SqliteExecutionStore(exec_db),
        work_dir=tmp_path / "work",
        evidence_db=ev_db,
        runs_root=runs_root,
        catalog_config=str(cfg_path),
    )
    try:
        # _worker_runtime_config forwards image & network_mode
        img_handle = ExecutionHandle(
            execution_id="exec-img-1",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            requested_by="alice@acme.test",
            status="queued",
            metadata={"image": "img@sha256:abc", "network_mode": "internal"},
        )
        rcfg = sup._worker_runtime_config(img_handle)
        assert rcfg.image == "img@sha256:abc"
        assert rcfg.network_mode == "internal"

        fake_handle = ExecutionHandle(
            execution_id="docker-reconciled-1",
            kind="single_run",
            orchestrator_name="local_docker",
            topology="single_container",
            requested_by="alice@acme.test",
            status="failed",
        )
        fake_docker = MagicMock()

        async def _fake_rec(*args: Any, **kwargs: Any) -> list[ExecutionHandle]:
            return [fake_handle]

        fake_docker.reconcile = _fake_rec
        with patch("provrun.docker_orchestrator.LocalDockerOrchestrator", return_value=fake_docker):
            reconciled = sup.reconcile()
        assert any(h.execution_id == "docker-reconciled-1" for h in reconciled)

        # MF-5: JobSupervisor.cancel_execution dispatches LocalDockerOrchestrator handles to Docker cancel
        import asyncio

        docker_running = ExecutionHandle(
            execution_id="exec-docker-cancel-1",
            kind="single_run",
            orchestrator_name="local_docker",
            topology="single_container",
            requested_by="alice@acme.test",
            status="running",
        )
        sup.execution_store.upsert(docker_running)
        docker_cancelled = ExecutionHandle(
            execution_id="exec-docker-cancel-1",
            kind="single_run",
            orchestrator_name="local_docker",
            topology="single_container",
            requested_by="alice@acme.test",
            status="cancelled",
        )
        cancel_called: list[str] = []

        async def _fake_docker_cancel(eid: str) -> ExecutionHandle:
            cancel_called.append(eid)
            return docker_cancelled

        fake_docker.cancel = _fake_docker_cancel
        with patch("provrun.docker_orchestrator.LocalDockerOrchestrator", return_value=fake_docker) as mock_docker_cls:
            mock_docker_cls.name = "local_docker"
            res_cancel = asyncio.run(sup.cancel_execution("exec-docker-cancel-1"))
        assert res_cancel is not None and res_cancel.status == "cancelled"
        assert cancel_called == ["exec-docker-cancel-1"]
    finally:
        sup.shutdown()

    # 5) _safe_payload_bytes falls back to store.read_run(run_id).payload_bytes(sha256) and handles RunNotFound
    import hashlib
    from provevi import RunNotFound

    run_folder = runs_root / "custom-run-1"
    (run_folder / "evidence").mkdir(parents=True)
    payload_raw = b'{"hello":"custom"}'
    payload_sha = hashlib.sha256(payload_raw).hexdigest()
    fake_rec = MagicMock()
    fake_rec.payload_bytes.return_value = payload_raw
    fake_store = MagicMock()
    fake_store.run_folder.return_value = run_folder
    fake_store.read_run.return_value = fake_rec
    raw = _safe_payload_bytes(
        fake_store,
        "custom-run-1",
        payload_sha,
        runs_root=runs_root,
    )
    assert raw == payload_raw
    fake_store.read_run.side_effect = RunNotFound("missing")
    assert _safe_payload_bytes(fake_store, "custom-run-1", payload_sha, runs_root=runs_root) is None


def test_pr2_r1_security_and_policy_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression tests for R1 MUST-FIX 1, 2, 3, and 4."""
    from types import SimpleNamespace
    from provui.broker import ActionRequest, AllowAllBroker, Grant
    from provui.jobs_api import _build_server_base_telemetry_policy

    cfg_path, ev_db, runs_root, auth_db, exec_db, cat, prof_pin = _setup_env(tmp_path)

    # --- MF-1: non-"provui" live destination clamping + no widening of operator policy ---
    browser_pol = tmp_path / "browser_policy.yaml"
    browser_pol.write_text(
        yaml.safe_dump({"version": 1, "destinations": {"browser": {"kind": "live", "receives": "usage"}}}),
        encoding="utf-8",
    )
    monkeypatch.setenv("PROVRUN_TELEMETRY_POLICY", str(browser_pol))
    fake_req = SimpleNamespace(
        app=SimpleNamespace(
            state=SimpleNamespace(mlflow_tracking_uri="http://mlflow.local:5000", mlflow_level="bodies")
        )
    )
    pol_b, doc_b = _build_server_base_telemetry_policy(fake_req, live_level="bodies")  # type: ignore[arg-type]
    assert pol_b.live_level() == "usage"
    assert "browser" in doc_b["destinations"] and "provui" not in doc_b["destinations"]
    # Operator policy must NOT be widened with mlflow destination or extra hosts!
    assert "mlflow" not in doc_b["destinations"]
    assert "mlflow.local" not in doc_b["hosts"]

    # Operator policy with NO live destination must NOT inject live streaming
    otlp_only = tmp_path / "otlp_only.yaml"
    otlp_only.write_text(
        yaml.safe_dump({"version": 1, "hosts": [], "destinations": {}}),
        encoding="utf-8",
    )
    monkeypatch.setenv("PROVRUN_TELEMETRY_POLICY", str(otlp_only))
    pol_o, doc_o = _build_server_base_telemetry_policy(fake_req, live_level="bodies")  # type: ignore[arg-type]
    assert pol_o.live_level() is None
    assert doc_o["destinations"] == {}

    # When PROVRUN_TELEMETRY_POLICY has an endpoint, preserve it; when unset, normalize non-sqlite DB URIs (R2 MF-1)
    otlp_ep = tmp_path / "otlp_ep.yaml"
    otlp_ep.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "hosts": ["otel.example.com"],
                "destinations": {
                    "otlp": {"kind": "otlp", "receives": "usage", "endpoint": "https://otel.example.com/v1/traces"}
                },
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("PROVRUN_TELEMETRY_POLICY", str(otlp_ep))
    _, doc_ep = _build_server_base_telemetry_policy(fake_req, live_level=None)  # type: ignore[arg-type]
    assert doc_ep["destinations"]["otlp"]["endpoint"] == "https://otel.example.com/v1/traces"

    monkeypatch.delenv("PROVRUN_TELEMETRY_POLICY", raising=False)
    pol_def, doc_def = _build_server_base_telemetry_policy(fake_req, live_level="usage")  # type: ignore[arg-type]
    assert pol_def.live_level() == "usage"
    assert "mlflow" in doc_def["destinations"] and "mlflow.local" in doc_def["hosts"]

    # R2 MF-1: PostgreSQL+driver URI with credentials is normalized and hostname added to hosts
    pg_req = SimpleNamespace(
        app=SimpleNamespace(
            state=SimpleNamespace(
                mlflow_tracking_uri="postgresql+psycopg://user:secret@db.example.com:5432/mlflow",
                mlflow_level="usage",
            )
        )
    )
    pol_pg, doc_pg = _build_server_base_telemetry_policy(pg_req, live_level="usage")  # type: ignore[arg-type]
    assert "secret" not in doc_pg["destinations"]["mlflow"]["endpoint"]
    assert "db.example.com" in doc_pg["hosts"]
    assert pol_pg.live_level() == "usage"

    # Seed an agent manifest with provcat_ro_prefixes + a run in dev and a run in prod
    ag_ro = tmp_path / "agent_ro.yaml"
    ag_ro.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "name": "ro-agent",
                "model": "openai/gpt-4o-mini",
                "provcat_ro_prefixes": ["data://acme/risk/dev/docs"],
            }
        ),
        encoding="utf-8",
    )
    cat.put("agent://acme/risk/dev/ro-agent/agent.yaml", ag_ro)
    ev_store = SqliteStore(ev_db)
    dev_rec = run_file_sync(
        RunFile(
            settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice"),
            agent=AgentSpec(
                name="seed-dev",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="q",
                settings={"mock_response": "dev ans"},
            ),
        ),
        catalog=cat,
        store=ev_store,
        runs_root=runs_root,
    )
    prod_exp_f = tmp_path / "prod_exp.yaml"
    prod_exp_f.write_text(
        yaml.safe_dump({"kind": "agent-eval", "project": "project://acme/risk/prod/default", "description": "prod"}),
        encoding="utf-8",
    )
    cat.put("experiment://acme/risk/prod/default/default/experiment.yaml", prod_exp_f)
    cat.commit("experiment://acme/risk/prod/default/default", "init")
    prod_rec = run_file_sync(
        RunFile(
            settings=RunSettings(org="acme", domain="risk", env="prod", actor="alice"),
            agent=AgentSpec(
                name="seed-prod",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="q",
                settings={"mock_response": "prod ans"},
            ),
        ),
        catalog=cat,
        store=ev_store,
        runs_root=runs_root,
        mode="lenient",
    )

    # Custom broker denying: (a) restricted mcp.yaml, (b) mcp://acme/risk/dev/provcat-ro
    class _SelectiveDenyBroker(AllowAllBroker):
        def decide_action(self, request: ActionRequest) -> Grant:
            if request.resource in {
                "mcp://acme/risk/dev/restricted/mcp.yaml",
                "mcp://acme/risk/dev/provcat-ro",
            }:
                return Grant(
                    id="deny-sel",
                    uri=request.resource,
                    mode=request.action,
                    decision="deny",
                    reason=f"denied {request.resource}",
                    expires_at=None,
                    policy="test",
                )
            return super().decide_action(request)

    app = create_app_from_env(
        {
            "PROVUI_CATALOG_CONFIG": str(cfg_path),
            "PROVUI_EVIDENCE_DB": str(ev_db),
            "PROVUI_USERS_FILE": str(auth_db),
            "PROVUI_SESSION_SECRET": "0123456789abcdef0123456789abcdef",
            "PROVUI_RUNS_ROOT": str(runs_root),
            "PROVUI_EXECUTIONS_DB": str(exec_db),
            "PROVUI_NODE_CACHE": str(tmp_path / "nc"),
            "PROVUI_ALLOW_LOOPBACK_MCP": "true",
        }
    )
    app.state.broker = _SelectiveDenyBroker()
    with TestClient(app) as client:
        assert client.post("/auth/login", json={"username": "alice", "password": "secret-password"}).status_code == 200

        # --- MF-2: POST /api/v1/evals/lint denies unauthorized mcp.yaml and POST /api/v1/runs denies mcp.yaml ---
        r_lint_deny = client.post(
            "/api/v1/evals/lint",
            json={
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev"},
                    "setups": [
                        {
                            "name": "s1",
                            "backend": "workflow",
                            "model": "workflow:ok",
                            "mcp_servers": ["mcp://acme/risk/dev/restricted"],
                        }
                    ],
                    "questions": [{"id": "q1", "prompt": "hi"}],
                }
            },
        )
        assert r_lint_deny.status_code == 403

        r_run_deny = client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "risk", "env": "dev"},
                "agent": {
                    "name": "a1",
                    "backend": "workflow",
                    "model": "workflow:ok",
                    "prompt": "hi",
                    "mcp_servers": ["mcp://acme/risk/dev/restricted"],
                },
                "dry_run": True,
            },
        )
        assert r_run_deny.status_code == 403

        # --- MF-3: enqueue_sweep denies inherited provcat_ro_prefixes from agent.yaml ---
        r_sw_ro_deny = client.post(
            "/api/v1/evals/sweeps",
            json={
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev"},
                    "setups": [{"name": "s1", "agent": "agent://acme/risk/dev/ro-agent"}],
                    "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
                }
            },
        )
        assert r_sw_ro_deny.status_code == 403

        # --- MF-4: enqueue_judge rejects unconfined bundle_scheme="file" & preflights mixed-env prod strict ---
        r_j_unconf = client.post(
            "/api/v1/evals/judges",
            json={
                "run_ids": [dev_rec.run_id],
                "metric_name": "m1",
                "mode": "llm",
                "rubric": "check",
                "model": "openai/gpt-4o-mini",
                "mock_response": '{"score": 1.0, "rationale": "ok"}',
                "bundle_scheme": "file",
            },
        )
        assert r_j_unconf.status_code == 403

        # Mixed-env (dev + prod) with runtime="none" must fail preflight on prod (strict forbids runtime="none")
        r_j_mixed = client.post(
            "/api/v1/evals/judges",
            json={
                "run_ids": [dev_rec.run_id, prod_rec.run_id],
                "metric_name": "m2",
                "mode": "llm",
                "rubric": "check",
                "model": "openai/gpt-4o-mini",
                "mock_response": '{"score": 1.0, "rationale": "ok"}',
                "profile_pin": prof_pin,
                "surface": "api",
                "runtime": "none",
            },
        )
        assert r_j_mixed.status_code == 400

        # Direct provcat_ro_prefixes on sweep setup hits broker check on mcp://.../provcat-ro -> 403
        r_sw_direct_ro = client.post(
            "/api/v1/evals/sweeps",
            json={
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev"},
                    "setups": [
                        {
                            "name": "s1",
                            "backend": "workflow",
                            "model": "workflow:ok",
                            "provcat_ro_prefixes": ["data://acme/risk/dev/docs"],
                        }
                    ],
                    "questions": [{"id": "q1", "prompt": "hi"}],
                }
            },
        )
        assert r_sw_direct_ro.status_code == 403

        # Lint with setup.agent + explicit mcp_servers & provcat_ro_prefixes overrides
        r_lint_ovr = client.post(
            "/api/v1/evals/lint",
            json={
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev"},
                    "setups": [
                        {
                            "name": "s1",
                            "agent": "agent://acme/risk/dev/ro-agent",
                            "mcp_servers": ["mcp://acme/risk/dev/ok"],
                            "provcat_ro_prefixes": ["data://acme/risk/dev/docs"],
                        }
                    ],
                    "questions": [{"id": "q1", "prompt": "hi"}],
                }
            },
        )
        assert r_lint_ovr.status_code == 200

        # Unconfined judge reference asset returns 403
        r_j_unconf_ref = client.post(
            "/api/v1/evals/judges",
            json={
                "run_ids": [dev_rec.run_id],
                "metric_name": "m3",
                "mode": "reference",
                "reference_uri": "unrooted:///tmp/ref.txt",
            },
        )
        assert r_j_unconf_ref.status_code == 403

        # --- R4 MF-2: offline mocked model:// with unset credential_ref works on POST /runs YAML and /sweeps ---
        cred_m_f = tmp_path / "api_cred_model.yaml"
        cred_m_f.write_text(
            yaml.safe_dump(
                {
                    "version": 1,
                    "name": "api-cred-mini",
                    "backend": "litellm",
                    "provider": "openai",
                    "pinned_model_id": "gpt-4o-mini-2024-07-18",
                    "endpoint": {"credential_ref": "env:PROVUI_TEST_UNSET_MOCK_KEY_XYZ"},
                }
            ),
            encoding="utf-8",
        )
        cat.put("model://acme/risk/dev/api-cred-mini/model.yaml", cred_m_f)
        cat.commit("model://acme/risk/dev/api-cred-mini", "init")
        r_yaml_mock = client.post(
            "/api/v1/runs",
            json={
                "yaml": yaml.safe_dump(
                    {
                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.test"},
                        "agent": {
                            "name": "yaml-mock",
                            "backend": "litellm",
                            "model": "model://acme/risk/dev/api-cred-mini",
                            "prompt": "hi",
                            "settings": {"mock_response": "yaml ok"},
                        },
                    }
                ),
            },
        )
        assert r_yaml_mock.status_code == 202, r_yaml_mock.text
        h_ym = _wait_terminal(app.state.job_supervisor.execution_store, r_yaml_mock.json()["execution"]["execution_id"])
        assert h_ym.status == "completed"

        # Top-level payload.mock_response on POST /api/v1/runs merges before preflight (skips unset cred)
        # and rejects provcat_ro_prefixes with 400.
        r_top_mock = client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "risk", "env": "dev"},
                "agent": {
                    "name": "top-mock",
                    "backend": "litellm",
                    "model": "model://acme/risk/dev/api-cred-mini",
                    "prompt": "hi",
                },
                "mock_response": "top ok",
            },
        )
        assert r_top_mock.status_code == 202, r_top_mock.text
        h_tm = _wait_terminal(app.state.job_supervisor.execution_store, r_top_mock.json()["execution"]["execution_id"])
        assert h_tm.status == "completed"
        assert (
            client.post(
                "/api/v1/runs",
                json={
                    "run": {"org": "acme", "domain": "risk", "env": "dev"},
                    "agent": {
                        "name": "bad-mock-ro",
                        "backend": "litellm",
                        "model": "openai/gpt-4o-mini",
                        "prompt": "hi",
                        "provcat_ro_prefixes": ["data://acme/risk/dev/docs"],
                    },
                    "mock_response": "nope",
                },
            ).status_code
            == 400
        )

        r_sw_mock = client.post(
            "/api/v1/evals/sweeps",
            json={
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev"},
                    "setups": [
                        {"name": "s1", "backend": "litellm", "model": "model://acme/risk/dev/api-cred-mini"},
                    ],
                    "questions": [{"id": "q1", "prompt": "hi", "mock_response": "sw mock ok"}],
                }
            },
        )
        assert r_sw_mock.status_code == 202, r_sw_mock.text
        h_swm = _wait_terminal(app.state.job_supervisor.execution_store, r_sw_mock.json()["execution"]["execution_id"])
        assert h_swm.status == "completed"

    # --- R2 MF-2: enqueue_judge enforces run.create on app-inherited profile_pin ---
    cfg_doc = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    cfg_doc["projects"] = {
        "project://acme/risk/dev/proj1": {
            "kind": "agent",
            "description": "p",
        }
    }
    cfg_doc["apps"] = {
        "app://acme/risk/dev/proj1/app1": {
            "name": "App1",
            "status": "active",
            "default_experiment": "experiment://acme/risk/dev/proj1/exp1",
            "profile_pin": prof_pin,
            "surfaces": ["api"],
        }
    }
    cfg_path.write_text(yaml.safe_dump(cfg_doc), encoding="utf-8")
    exp1_f = tmp_path / "exp1.yaml"
    exp1_f.write_text(
        yaml.safe_dump({"kind": "agent-eval", "project": "project://acme/risk/dev/proj1", "description": "e1"}),
        encoding="utf-8",
    )
    cat_e1 = Catalog.open(str(cfg_path))
    cat_e1.put("experiment://acme/risk/dev/proj1/exp1/experiment.yaml", exp1_f)
    cat_e1.commit("experiment://acme/risk/dev/proj1/exp1", "init")

    class _DenyProfileRunCreateBroker(AllowAllBroker):
        def decide_action(self, request: ActionRequest) -> Grant:
            if request.action == "run.create" and request.resource.startswith("profile://acme/risk/dev/matrix-prof"):
                return Grant(
                    id="deny-prof-rc",
                    uri=request.resource,
                    mode=request.action,
                    decision="deny",
                    reason="profile run.create denied",
                    expires_at=None,
                    policy="test",
                )
            return super().decide_action(request)

    app_mf2 = create_app_from_env(
        {
            "PROVUI_CATALOG_CONFIG": str(cfg_path),
            "PROVUI_EVIDENCE_DB": str(ev_db),
            "PROVUI_USERS_FILE": str(auth_db),
            "PROVUI_SESSION_SECRET": "0123456789abcdef0123456789abcdef",
            "PROVUI_RUNS_ROOT": str(runs_root),
            "PROVUI_EXECUTIONS_DB": str(tmp_path / "exec_mf2.db"),
            "PROVUI_NODE_CACHE": str(tmp_path / "nc"),
        }
    )
    app_mf2.state.broker = _DenyProfileRunCreateBroker()
    with TestClient(app_mf2) as c_mf2:
        assert c_mf2.post("/auth/login", json={"username": "alice", "password": "secret-password"}).status_code == 200
        r_j_mf2 = c_mf2.post(
            "/api/v1/evals/judges",
            json={
                "run_ids": [dev_rec.run_id],
                "metric_name": "m_mf2",
                "mode": "llm",
                "rubric": "check",
                "model": "openai/gpt-4o-mini",
                "mock_response": '{"score": 1.0, "rationale": "ok"}',
                "app": "app://acme/risk/dev/proj1/app1",
                "surface": "api",
            },
        )
        assert r_j_mf2.status_code == 403, r_j_mf2.text

    # --- Unconfined profile ancestor in sweep & judge preflight returns 400 ---
    child_prof_f = tmp_path / "child_prof.yaml"
    child_prof_f.write_text(
        yaml.safe_dump({"inheritance": {"parent": "profile://acme/unconf/dev/parent?at=commit:0000000"}}),
        encoding="utf-8",
    )
    cat_u = Catalog.open(str(cfg_path))
    cat_u.put("profile://acme/risk/dev/child-unconf/profile.yaml", child_prof_f)
    c_pin_raw = str(cat_u.commit("profile://acme/risk/dev/child-unconf", "init"))
    c_pin = f"profile://acme/risk/dev/child-unconf?{c_pin_raw.partition('?')[2]}"
    cfg_u_doc = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    cfg_u_doc["entries"] = {"profile://acme/unconf/dev/parent": {"target": "unrooted:///tmp/parent"}}
    cfg_u_path = tmp_path / "provcat_unconf_anc.yaml"
    cfg_u_path.write_text(yaml.safe_dump(cfg_u_doc), encoding="utf-8")
    app_anc = create_app_from_env(
        {
            "PROVUI_CATALOG_CONFIG": str(cfg_u_path),
            "PROVUI_EVIDENCE_DB": str(ev_db),
            "PROVUI_USERS_FILE": str(auth_db),
            "PROVUI_SESSION_SECRET": "0123456789abcdef0123456789abcdef",
            "PROVUI_RUNS_ROOT": str(runs_root),
            "PROVUI_EXECUTIONS_DB": str(tmp_path / "exec_anc.db"),
        }
    )
    with TestClient(app_anc) as c_anc:
        assert c_anc.post("/auth/login", json={"username": "alice", "password": "secret-password"}).status_code == 200
        assert (
            c_anc.post(
                "/api/v1/evals/sweeps",
                json={
                    "sweep": {
                        "run": {"org": "acme", "domain": "risk", "env": "dev"},
                        "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                        "questions": [{"id": "q1", "prompt": "hi"}],
                    },
                    "profile_pin": c_pin,
                },
            ).status_code
            == 403
        )
        assert (
            c_anc.post(
                "/api/v1/evals/judges",
                json={
                    "run_ids": [dev_rec.run_id],
                    "metric_name": "m_anc",
                    "mode": "llm",
                    "rubric": "check",
                    "model": "openai/gpt-4o-mini",
                    "mock_response": '{"score": 1.0, "rationale": "ok"}',
                    "profile_pin": c_pin,
                },
            ).status_code
            == 403
        )

    # --- Direct coverage for jobs.py optional fields and worker.py in-process run/sweep/judge branches ---
    import argparse
    import asyncio
    import json
    from provui.worker import _execute_judge_job, _execute_run_job, _execute_sweep_job

    sup_unit = JobSupervisor(
        SqliteExecutionStore(tmp_path / "unit_exec.db"),
        work_dir=tmp_path / "unit_work",
        evidence_db=ev_db,
        runs_root=runs_root,
        catalog_config=str(cfg_path),
    )
    try:
        h_r = sup_unit.enqueue_run(
            actor="alice",
            run_file_dict={
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "agent": {
                    "name": "u",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "hi",
                    "settings": {"mock_response": "ok"},
                },
            },
            mode="lenient",
            runtime="bwrap",
            image="img@sha256:abc",
            network_mode="internal",
            dispatch_now=False,
        )
        assert h_r.metadata["image"] == "img@sha256:abc" and h_r.metadata["network_mode"] == "internal"
        h_s = sup_unit.enqueue_sweep(
            actor="alice",
            sweep_dict={
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
            },
            runtime="bwrap",
            session_id="sess-u-sw",
            credential_refs=["env:TEST_KEY"],
            dispatch_now=False,
        )
        assert h_s.metadata["credential_refs"] == ["env:TEST_KEY"]
        h_j_u = sup_unit.enqueue_judge(
            actor="alice",
            run_ids=[dev_rec.run_id],
            metric_name="m_u",
            rubric="r",
            mode="llm",
            model="openai/gpt-4o-mini",
            mock_response='{"score": 1.0, "rationale": "ok"}',
            project_uri="project://acme/risk/dev/proj1",
            app_uri="app://acme/risk/dev/proj1/app1",
            profile_pin=prof_pin,
            bundle_scheme="file",
            external_facing=True,
            telemetry={"destinations": {}},
            credential_refs=["env:TEST_KEY"],
            dispatch_now=False,
        )
        assert h_j_u.metadata["credential_refs"] == ["env:TEST_KEY"]

        # Execute each queued job in-process so worker.py branches get direct coverage
        w_dir = tmp_path / "unit_work"
        assert (
            asyncio.run(
                _execute_run_job(
                    argparse.Namespace(
                        executions_db=str(tmp_path / "unit_exec.db"),
                        execution_id=h_r.execution_id,
                        spec_file=str(w_dir / h_r.execution_id / "spec.json"),
                        stream_file=str(w_dir / h_r.execution_id / "stream.jsonl"),
                        runs_root=str(runs_root),
                        evidence_db=str(ev_db),
                        catalog_config=str(cfg_path),
                        catalog_cache=None,
                        node_cache=str(tmp_path / "nc"),
                        allow_loopback_mcp=True,
                    )
                )
            )
            == 0
        )
        assert (
            asyncio.run(
                _execute_sweep_job(
                    argparse.Namespace(
                        executions_db=str(tmp_path / "unit_exec.db"),
                        execution_id=h_s.execution_id,
                        spec_file=str(w_dir / h_s.execution_id / "spec.json"),
                        stream_file=str(w_dir / h_s.execution_id / "stream.jsonl"),
                        runs_root=str(runs_root),
                        evidence_db=str(ev_db),
                        catalog_config=str(cfg_path),
                        catalog_cache=None,
                        node_cache=str(tmp_path / "nc"),
                        allow_loopback_mcp=True,
                    )
                )
            )
            == 0
        )
        # Judge with bundle_scheme="file" fails confinement inside _execute_judge_job
        assert (
            asyncio.run(
                _execute_judge_job(
                    argparse.Namespace(
                        executions_db=str(tmp_path / "unit_exec.db"),
                        execution_id=h_j_u.execution_id,
                        spec_file=str(w_dir / h_j_u.execution_id / "spec.json"),
                        stream_file=str(w_dir / h_j_u.execution_id / "stream.jsonl"),
                        runs_root=str(runs_root),
                        evidence_db=str(ev_db),
                        catalog_config=str(cfg_path),
                        catalog_cache=None,
                        node_cache=str(tmp_path / "nc"),
                        allow_loopback_mcp=True,
                    )
                )
            )
            == 1
        )
        assert json.loads((w_dir / h_j_u.execution_id / "spec.json").read_text(encoding="utf-8"))["external_facing"]
    finally:
        sup_unit.shutdown()
