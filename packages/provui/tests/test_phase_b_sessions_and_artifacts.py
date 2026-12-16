"""Phase B provui tests for session_id APIs and bodies-gated SSE done artifacts."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import yaml
from fastapi.testclient import TestClient

from provcat import Catalog, YamlConfig
from provevi import Experiment, SqliteStore, write_experiment, write_profile
from provui.app import AppConfig, _build_app_from_config
from provui.auth import hash_password
from provui.jobs import _append_done_if_missing


def _make_users_file(tmp_path: Path) -> Path:
    """Create a scrypt users.yaml with an operator and a restricted user account."""
    p = tmp_path / "users.yaml"
    doc = {
        "users": [
            {
                "id": "alice",
                "password_hash": hash_password("alice-pass-123"),
                "actor": "alice@acme.example",
                "org": "acme",
                "roles": ["researcher", "systems"],
            },
            {
                "id": "viewer",
                "password_hash": hash_password("viewer-pass-123"),
                "actor": "viewer@acme.example",
                "org": "acme",
                "roles": ["user"],
            },
        ]
    }
    p.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    return p


def _make_catalog_yaml(tmp_path: Path) -> tuple[Path, Catalog]:
    """Create a rooted commit-capable catalog YAML file and open Catalog."""
    root = tmp_path / "store"
    root.mkdir(parents=True, exist_ok=True)
    cfg: dict[str, Any] = {
        "stores": {
            "local": {"driver": "file", "root": str(root)},
        },
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "model": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///models/{org}/{domain}/{env}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
            "project": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///projects/{org}/{domain}/{env}/{name}/{path}",
            },
            "app": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///apps/{org}/{domain}/{env}/{path}",
            },
            "experiment": {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
        },
    }
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    cat = Catalog.open(YamlConfig(cfg_path, writable=True), cache_root=tmp_path / "cache")
    return cfg_path, cat


def _parse_sse(body: str) -> list[dict[str, Any]]:
    """Parse SSE text into decoded JSON payloads."""
    items: list[dict[str, Any]] = []
    for block in body.split("\n\n"):
        data_lines = [line[5:].lstrip(" ") for line in block.splitlines() if line.startswith("data:")]
        if data_lines:
            items.append(json.loads("\n".join(data_lines)))
    return items


def _wait_exec(client: TestClient, headers: dict[str, str], eid: str, timeout: float = 20.0) -> dict[str, Any]:
    """Poll GET /api/v1/executions/{eid} until it reaches a terminal state."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = client.get(f"/api/v1/executions/{eid}", headers=headers)
        assert resp.status_code == 200
        ex = resp.json()["execution"]
        if ex["status"] in {"completed", "failed", "cancelled"}:
            return ex
        time.sleep(0.1)
    raise AssertionError(f"execution {eid} did not finish within {timeout}s")


def test_session_id_end_to_end_and_bodies_gated_sse_artifacts(tmp_path: Path) -> None:
    """POST /api/v1/runs persists session_id, session endpoints return ordered runs, and done artifacts are gated."""
    users_file = _make_users_file(tmp_path)
    cfg_path, cat = _make_catalog_yaml(tmp_path)
    write_experiment(
        cat,
        "experiment://acme/benefits/dev/default/default",
        Experiment(kind="agent-eval", description="Default dev experiment"),
        message="seed default experiment",
    )
    ev_db = tmp_path / "evidence.db"
    SqliteStore(ev_db, create=True)

    app = _build_app_from_config(
        AppConfig(
            catalog_config=str(cfg_path),
            catalog_writable=True,
            catalog_cache=tmp_path / "cache",
            evidence_db=ev_db,
            executions_db=tmp_path / "executions.db",
            runs_root=tmp_path / "runs",
            users_file=users_file,
            session_secret="phase-b-test-secret-0123456789abcdef",
        )
    )

    with TestClient(app) as client:
        tok_resp = client.post("/auth/token", json={"username": "alice", "password": "alice-pass-123"})
        assert tok_resp.status_code == 200
        headers = {"Authorization": f"Bearer {tok_resp.json()['access_token']}"}

        # Invalid session_id fails with 400 on POST /api/v1/runs, GET /api/v1/runs and GET /api/v1/sessions/{sid}/runs.
        bad_payload = {
            "run": {"org": "acme", "domain": "benefits", "env": "dev"},
            "agent": {"name": "nav", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "hi"},
            "session_id": "../escape",
            "mock_response": "ok",
        }
        assert client.post("/api/v1/runs", json=bad_payload, headers=headers).status_code == 400
        assert client.get("/api/v1/runs", params={"session_id": "../escape"}, headers=headers).status_code == 400
        for bad_surface in ("   ", "bad\nsurface", "x" * 129):
            assert (
                client.post(
                    "/api/v1/runs",
                    json={
                        "run": {"org": "acme", "domain": "benefits", "env": "dev"},
                        "agent": {"name": "nav", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "hi"},
                        "surface": bad_surface,
                        "mock_response": "ok",
                    },
                    headers=headers,
                ).status_code
                == 400
            )
            assert client.get("/api/v1/runs", params={"surface": bad_surface}, headers=headers).status_code == 400
        assert client.get("/api/v1/sessions/bad..sid/runs", headers=headers).status_code == 400

        # Preflight echoes session_id.
        turn1_payload = {
            "run": {"org": "acme", "domain": "benefits", "env": "dev"},
            "agent": {
                "name": "nav",
                "backend": "litellm",
                "model": "gpt-4o-mini",
                "prompt": "turn 1",
                "output_schema": {"type": "object", "required": ["answer"]},
            },
            "session_id": "sess-ui-001",
            "surface": "react_app",
            "mock_response": '{"answer": "first"}',
            "dry_run": True,
        }
        pre = client.post("/api/v1/runs", json=turn1_payload, headers=headers)
        assert pre.status_code == 200
        assert pre.json()["session_id"] == "sess-ui-001"

        # Submit turn 1 and wait.
        turn1_payload["dry_run"] = False
        sub1 = client.post("/api/v1/runs", json=turn1_payload, headers=headers)
        assert sub1.status_code == 202
        eid1 = sub1.json()["execution_id"]
        assert sub1.json()["execution"]["session_id"] == "sess-ui-001"
        ex1 = _wait_exec(client, headers, eid1)
        assert ex1["status"] == "completed", ex1
        rid1 = ex1["run_id"]
        assert rid1 is not None
        # GET /api/v1/executions/{eid} must NOT expose bodies-gated artifacts list.
        assert "artifacts" not in (ex1.get("result") or {})

        # SSE stream at level=bodies includes relative artifacts on done frame without host paths.
        sse_bodies = client.get(f"/api/v1/executions/{eid1}/events", params={"level": "bodies"}, headers=headers)
        assert sse_bodies.status_code == 200
        done_bodies = [ev for ev in _parse_sse(sse_bodies.text) if ev.get("type") == "done"]
        assert len(done_bodies) == 1
        assert set(done_bodies[0]["artifacts"]) >= {"response.json", "response.txt"}
        assert all(not a.startswith("/") and ".." not in a for a in done_bodies[0]["artifacts"])

        # SSE stream at level=names and level=usage MUST strip artifacts from done frame.
        for low_level in ("names", "usage"):
            sse_low = client.get(f"/api/v1/executions/{eid1}/events", params={"level": low_level}, headers=headers)
            assert sse_low.status_code == 200
            done_low = [ev for ev in _parse_sse(sse_low.text) if ev.get("type") == "done"]
            assert len(done_low) == 1
            assert "artifacts" not in done_low[0]

        # Sealed replay via GET /api/v1/runs/{run_id}/events also gates artifacts by level.
        rep_bodies = client.get(f"/api/v1/runs/{rid1}/events", params={"level": "bodies"}, headers=headers)
        assert rep_bodies.status_code == 200
        rep_done_bodies = [ev for ev in _parse_sse(rep_bodies.text) if ev.get("type") == "done"]
        assert rep_done_bodies and set(rep_done_bodies[0]["artifacts"]) >= {"response.json", "response.txt"}

        rep_usage = client.get(f"/api/v1/runs/{rid1}/events", params={"level": "usage"}, headers=headers)
        assert rep_usage.status_code == 200
        rep_done_usage = [ev for ev in _parse_sse(rep_usage.text) if ev.get("type") == "done"]
        assert rep_done_usage and "artifacts" not in rep_done_usage[0]

        # Synthesized done fallback (when stream.jsonl is removed) also gates artifacts by level.
        stream_file = Path(app.state.job_supervisor.get_execution(eid1).event_log_path)
        stream_file.unlink()
        synth_bodies = client.get(f"/api/v1/executions/{eid1}/events", params={"level": "bodies"}, headers=headers)
        assert synth_bodies.status_code == 200
        synth_done_b = [ev for ev in _parse_sse(synth_bodies.text) if ev.get("type") == "done"]
        assert synth_done_b and set(synth_done_b[0]["artifacts"]) >= {"response.json", "response.txt"}

        synth_usage = client.get(f"/api/v1/executions/{eid1}/events", params={"level": "usage"}, headers=headers)
        assert synth_usage.status_code == 200
        synth_done_u = [ev for ev in _parse_sse(synth_usage.text) if ev.get("type") == "done"]
        assert synth_done_u and "artifacts" not in synth_done_u[0]

        # Submit turn 2 chaining parent_run and session_id.
        turn2_payload = {
            "run": {"org": "acme", "domain": "benefits", "env": "dev"},
            "agent": {"name": "nav", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "turn 2"},
            "session_id": "sess-ui-001",
            "surface": "web/v2",
            "parent_run": rid1,
            "mock_response": "second",
        }
        sub2 = client.post("/api/v1/runs", json=turn2_payload, headers=headers)
        assert sub2.status_code == 202
        ex2 = _wait_exec(client, headers, sub2.json()["execution_id"])
        assert ex2["status"] == "completed", ex2
        rid2 = ex2["run_id"]
        assert rid2 is not None

        # GET /api/v1/sessions/{session_id}/runs returns chronological turns with session_id + parent_run.
        sess_resp = client.get("/api/v1/sessions/sess-ui-001/runs", headers=headers)
        assert sess_resp.status_code == 200
        sess_data = sess_resp.json()
        assert sess_data["configured"] is True
        assert sess_data["session_id"] == "sess-ui-001"
        assert [r["run_id"] for r in sess_data["runs"]] == [rid1, rid2]
        assert sess_data["runs"][1]["parent_run"] == rid1
        assert sess_data["runs"][1]["session_id"] == "sess-ui-001"

        # GET /api/v1/runs?session_id=... filters to the same two runs.
        runs_resp = client.get("/api/v1/runs", params={"session_id": "sess-ui-001"}, headers=headers)
        assert runs_resp.status_code == 200
        assert {r["run_id"] for r in runs_resp.json()["runs"]} == {rid1, rid2}

        # GET /api/v1/runs?surface=... filters by surface, and run/evidence endpoints expose surface.
        react_runs = client.get("/api/v1/runs", params={"surface": "react_app"}, headers=headers)
        assert react_runs.status_code == 200
        assert [r["run_id"] for r in react_runs.json()["runs"]] == [rid1]
        assert react_runs.json()["runs"][0]["surface"] == "react_app"

        web_v2_runs = client.get("/api/v1/runs", params={"surface": "web/v2"}, headers=headers)
        assert web_v2_runs.status_code == 200
        assert [r["run_id"] for r in web_v2_runs.json()["runs"]] == [rid2]
        assert web_v2_runs.json()["runs"][0]["surface"] == "web/v2"

        show_resp = client.get(f"/api/v1/runs/{rid1}", headers=headers)
        assert show_resp.status_code == 200
        assert show_resp.json()["run"]["surface"] == "react_app"

        ev_resp = client.get(f"/api/v1/evidence/runs/{rid1}", headers=headers)
        assert ev_resp.status_code == 200
        assert ev_resp.json()["run"]["surface"] == "react_app"


def test_sessions_endpoint_unconfigured_store_and_worker_helpers(tmp_path: Path) -> None:
    """Cover unconfigured sessions endpoint, in-process worker session_id + artifacts, and _run_output_artifacts."""
    import argparse
    import asyncio
    from types import SimpleNamespace

    from provrun import ExecutionHandle, SqliteExecutionStore
    from provui.jobs_api import _run_output_artifacts
    from provui.worker import _artifact_rel_paths, _execute_run_job

    stream = tmp_path / "stream.jsonl"
    _append_done_if_missing(stream, status="completed", run_id="run-1", exit_code=0, artifacts=["response.json"])
    lines = [json.loads(line) for line in stream.read_text(encoding="utf-8").splitlines()]
    assert len(lines) == 1
    assert lines[0]["artifacts"] == ["response.json"]

    # Unit-test _artifact_rel_paths with path-first resolution and lineage segment named "output".
    run_folder = tmp_path / "run_demo"
    (run_folder / "output").mkdir(parents=True)
    inside = run_folder / "output" / "a.txt"
    inside.write_text("hi", encoding="utf-8")
    outside = tmp_path / "outside.txt"
    outside.write_text("no", encoding="utf-8")
    fake_outcome = SimpleNamespace(
        run_id="run-123",
        folder=run_folder,
        artifacts=[
            SimpleNamespace(uri="run://acme/benefits/dev/output/exp1/run-123/output/response.json", path=outside),
            SimpleNamespace(uri="custom://no-output-segment", path=inside),
            SimpleNamespace(uri="custom://outside", path=outside),
        ],
    )
    assert _artifact_rel_paths(fake_outcome) == ["response.json", "a.txt"]

    # URI-only fallback without run_id splits on the LAST /output/ segment.
    fake_no_rid = SimpleNamespace(
        run_id=None,
        folder=None,
        artifacts=[
            SimpleNamespace(uri="run://acme/output/dev/p/e/r1/output/sub/result.json", path=None),
        ],
    )
    assert _artifact_rel_paths(fake_no_rid) == ["sub/result.json"]

    # Unit-test _run_output_artifacts with None store and corrupt event line.
    assert _run_output_artifacts(None, "run-1") == []
    ev_db = tmp_path / "ev_unit.db"
    ev_store = SqliteStore(ev_db, create=True)
    ev_dir = tmp_path / "run-corrupt-art" / "evidence"
    ev_dir.mkdir(parents=True)
    w = ev_store.open_run("run-corrupt-art", ev_dir)
    from provevi import EvidenceEvent

    w.append(
        EvidenceEvent(
            run_id="run-corrupt-art",
            seq=0,
            time="2026-12-10T00:00:00Z",
            type="run_created",
            component="Runner",
            actor="alice",
            data={"org": "acme", "domain": "d", "env": "dev", "mode": "lenient"},
            prev=None,
        ).line()
    )
    import sqlite3

    conn = sqlite3.connect(ev_db)
    try:
        conn.execute(
            "INSERT INTO provevi_events (run_id, seq, time, type, component, actor, confidence, data, line) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "run-corrupt-art",
                1,
                "2026-12-10T00:00:01Z",
                "output_artifact_created",
                "Out",
                "alice",
                "observed",
                "{}",
                "{bad",
            ),
        )
        conn.commit()
    finally:
        conn.close()
    assert _run_output_artifacts(ev_store, "run-corrupt-art") == []

    # Execute _execute_run_job in-process to verify session_id forwarding and done artifacts emission.
    cfg_path, cat = _make_catalog_yaml(tmp_path / "inproc")
    write_experiment(
        cat,
        "experiment://acme/benefits/dev/default/default",
        Experiment(kind="agent-eval", description="Default dev"),
        message="seed",
    )
    exec_store = SqliteExecutionStore(tmp_path / "inproc_exec.db")
    eid = "exec-20261210T000000Z-abcdef01"
    inproc_stream = tmp_path / "inproc_stream.jsonl"
    exec_store.upsert(
        ExecutionHandle(
            execution_id=eid,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            requested_by="alice",
            event_log_path=str(inproc_stream),
        )
    )
    spec_file = tmp_path / "inproc_spec.json"
    spec_file.write_text(
        json.dumps(
            {
                "run_file": {
                    "run": {"org": "acme", "domain": "benefits", "env": "dev", "actor": "alice"},
                    "agent": {
                        "name": "inproc-agent",
                        "backend": "litellm",
                        "model": "gpt-4o-mini",
                        "prompt": "hello",
                        "output_schema": {"type": "object", "required": ["ok"]},
                    },
                },
                "mock_response": '{"ok": true}',
                "session_id": "sess-inproc-99",
                "live_level": "bodies",
            }
        ),
        encoding="utf-8",
    )
    inproc_ev_db = tmp_path / "inproc_ev.db"
    SqliteStore(inproc_ev_db, create=True)
    rc = asyncio.run(
        _execute_run_job(
            argparse.Namespace(
                executions_db=str(tmp_path / "inproc_exec.db"),
                execution_id=eid,
                spec_file=str(spec_file),
                stream_file=str(inproc_stream),
                runs_root=str(tmp_path / "inproc_runs"),
                evidence_db=str(inproc_ev_db),
                catalog_config=str(cfg_path),
                catalog_cache=str(tmp_path / "inproc_cache"),
            )
        )
    )
    assert rc == 0
    done_lines = [json.loads(line) for line in inproc_stream.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert done_lines[-1]["type"] == "done"
    assert set(done_lines[-1]["artifacts"]) >= {"response.json", "response.txt"}
    assert len(SqliteStore(inproc_ev_db, create=False).runs_of_session("sess-inproc-99")) == 1

    # Also cover enqueue_run with credential_refs + session_id.
    from provui.jobs import JobSupervisor

    sup = JobSupervisor(exec_store, work_dir=tmp_path / "sup_work", catalog_config=str(cfg_path))
    h_cred = sup.enqueue_run(
        actor="alice",
        run_file_dict={
            "run": {"org": "acme", "domain": "benefits", "env": "dev", "actor": "alice"},
            "agent": {"name": "a", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "hi"},
        },
        session_id="sess-cred",
        credential_refs=("env:DUMMY_KEY",),
        dispatch_now=False,
    )
    assert h_cred.metadata["credential_refs"] == ["env:DUMMY_KEY"]
    assert h_cred.metadata["session_id"] == "sess-cred"

    # Verify provui preflight enforces ProfilePolicy against settings['workflow'] on workflow runs.
    prof_uri = "profile://acme/benefits/dev/wf-only"
    prof_pin, _ = write_profile(
        cat,
        prof_uri,
        {
            "execution": {
                "allowed_backends": ["workflow"],
                "allowed_models": ["workflow:approved_calc"],
                "denied_models": ["workflow:admin_audit"],
            },
        },
        message="seed workflow profile",
    )
    (tmp_path / "wf_users").mkdir(parents=True, exist_ok=True)
    wf_app = _build_app_from_config(
        AppConfig(
            catalog_config=str(cfg_path),
            catalog_writable=True,
            catalog_cache=tmp_path / "inproc_cache",
            evidence_db=inproc_ev_db,
            executions_db=tmp_path / "wf_exec.db",
            runs_root=tmp_path / "wf_runs",
            users_file=_make_users_file(tmp_path / "wf_users"),
            session_secret="phase-b-wf-preflight-secret-0123456789",
        )
    )
    with TestClient(wf_app) as wf_client:
        wf_tok = wf_client.post("/auth/token", json={"username": "alice", "password": "alice-pass-123"}).json()[
            "access_token"
        ]
        wf_headers = {"Authorization": f"Bearer {wf_tok}"}
        ok_pre = wf_client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "benefits", "env": "dev"},
                "agent": {
                    "name": "calc",
                    "backend": "workflow",
                    "model": "deterministic",
                    "prompt": "x",
                    "settings": {"workflow": "approved_calc"},
                },
                "profile_pin": prof_pin,
                "dry_run": True,
            },
            headers=wf_headers,
        )
        assert ok_pre.status_code == 200, ok_pre.text
        spoof_pre = wf_client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "benefits", "env": "dev"},
                "agent": {
                    "name": "calc",
                    "backend": "workflow",
                    "model": "workflow:approved_calc",
                    "prompt": "x",
                    "settings": {"workflow": "admin_audit"},
                },
                "profile_pin": prof_pin,
                "dry_run": True,
            },
            headers=wf_headers,
        )
        assert spoof_pre.status_code == 400
        denied_pre = wf_client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "benefits", "env": "dev"},
                "agent": {
                    "name": "calc",
                    "backend": "workflow",
                    "model": "deterministic",
                    "prompt": "x",
                    "settings": {"workflow": "admin_audit"},
                },
                "profile_pin": prof_pin,
                "dry_run": True,
            },
            headers=wf_headers,
        )
        assert denied_pre.status_code == 400

        # Unprofiled workflow preflight rejects invalid settings['workflow'] and model:// overrides.
        unprof_bad = wf_client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "benefits", "env": "dev"},
                "agent": {
                    "name": "calc",
                    "backend": "workflow",
                    "model": "deterministic",
                    "prompt": "x",
                    "settings": {"workflow": "bad;name"},
                },
                "dry_run": True,
            },
            headers=wf_headers,
        )
        assert unprof_bad.status_code == 400

        from provrun import write_model

        write_model(
            cat,
            "model://acme/benefits/dev/wf-ok",
            {
                "version": 1,
                "provider": "local",
                "pinned_model_id": "approved_calc",
                "backend": "workflow",
                "endpoint": {"kind": "direct"},
            },
            message="seed wf-ok model",
        )
        write_model(
            cat,
            "model://acme/benefits/dev/wf-deny",
            {
                "version": 1,
                "provider": "local",
                "pinned_model_id": "admin_audit",
                "backend": "workflow",
                "endpoint": {"kind": "direct"},
            },
            message="seed wf-deny model",
        )
        write_model(
            cat,
            "model://acme/benefits/dev/llm-wrong",
            {
                "version": 1,
                "provider": "local",
                "pinned_model_id": "approved_calc",
                "backend": "litellm",
                "endpoint": {"kind": "direct"},
            },
            message="seed llm-wrong model",
        )

        # settings['workflow'] cannot override model:// URI even without profile_pin.
        override_pre = wf_client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "benefits", "env": "dev"},
                "agent": {
                    "name": "calc",
                    "backend": "workflow",
                    "model": "model://acme/benefits/dev/wf-ok",
                    "prompt": "x",
                    "settings": {"workflow": "admin_audit"},
                },
                "dry_run": True,
            },
            headers=wf_headers,
        )
        assert override_pre.status_code == 400

        # Profiled model:// workflow preflight allows approved_calc and rejects admin_audit and litellm backend.
        model_ok_pre = wf_client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "benefits", "env": "dev"},
                "agent": {
                    "name": "calc",
                    "backend": "workflow",
                    "model": "model://acme/benefits/dev/wf-ok",
                    "prompt": "x",
                },
                "profile_pin": prof_pin,
                "dry_run": True,
            },
            headers=wf_headers,
        )
        assert model_ok_pre.status_code == 200, model_ok_pre.text

        model_deny_pre = wf_client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "benefits", "env": "dev"},
                "agent": {
                    "name": "calc",
                    "backend": "workflow",
                    "model": "model://acme/benefits/dev/wf-deny",
                    "prompt": "x",
                },
                "profile_pin": prof_pin,
                "dry_run": True,
            },
            headers=wf_headers,
        )
        assert model_deny_pre.status_code == 400

        model_wrong_be = wf_client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "benefits", "env": "dev"},
                "agent": {
                    "name": "calc",
                    "backend": "workflow",
                    "model": "model://acme/benefits/dev/llm-wrong",
                    "prompt": "x",
                },
                "profile_pin": prof_pin,
                "dry_run": True,
            },
            headers=wf_headers,
        )
        assert model_wrong_be.status_code == 400

    users_file = _make_users_file(tmp_path)
    app = _build_app_from_config(
        AppConfig(
            users_file=users_file,
            session_secret="phase-b-unconf-secret-0123456789abcdef",
        )
    )
    with TestClient(app) as client:
        tok = client.post("/auth/token", json={"username": "alice", "password": "alice-pass-123"}).json()[
            "access_token"
        ]
        resp = client.get("/api/v1/sessions/sess-empty/runs", headers={"Authorization": f"Bearer {tok}"})
        assert resp.status_code == 200
        assert resp.json()["configured"] is False
        assert resp.json()["runs"] == []
