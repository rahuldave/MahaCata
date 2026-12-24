"""Tests for PR 7 polish across provcat.fs, provui noun_api/worker, benefits_navigator, and code_mode --workspace."""

from __future__ import annotations

import http.client
import json
import sys
import threading
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from provcat import Catalog, YamlConfig, parse
from provevi import Experiment, SqliteStore, write_experiment
from provrun import AgentSpec, RunFile, WorkflowBackend, run_agent
from provui import create_app
from provui.auth import PasswordFileAuthProvider, UserRecord, hash_password, save_users_file
from provui.identity import Principal


def _make_provui_client(tmp_path: Path) -> tuple[TestClient, dict[str, str], SqliteStore]:
    """Create an authenticated provui TestClient backed by a local file catalog and SQLite evidence store."""
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        f"stores:\n"
        f"  local:\n"
        f"    driver: file\n"
        f"    root: {tmp_path / 'store'}\n"
        f"schemes:\n"
        f"  data:\n"
        f"    parts: [org, domain, env]\n"
        f"    rest: path\n"
        f"    target: 'local:///data/{{org}}/{{domain}}/{{env}}/{{path}}'\n"
        f"  run:\n"
        f"    parts: [org, domain, env]\n"
        f"    rest: path\n"
        f"    target: 'local:///runs/{{org}}/{{domain}}/{{env}}/{{path}}'\n",
        encoding="utf-8",
    )
    users_path = tmp_path / "users.yaml"
    save_users_file(
        users_path,
        {
            "op": UserRecord(
                principal=Principal(
                    id="op",
                    actor="op@acme.example",
                    display_name="Operator",
                    org="acme",
                    roles=("researcher", "systems", "compliance"),
                ),
                password_hash=hash_password("pass-123"),
            )
        },
    )
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    app = create_app(
        catalog_source=YamlConfig(cfg_path, writable=True),
        evidence_store=store,
        auth_provider=PasswordFileAuthProvider(users_path, session_secret="test-secret-key-0123456789abcdef"),
    )
    client = TestClient(app)
    tok = client.post("/auth/token", json={"username": "op", "password": "pass-123"}).json()["access_token"]
    return client, {"Authorization": f"Bearer {tok}"}, store


def test_provcat_fs_rm_accepts_uri_objects(tmp_path: Path) -> None:
    """CatalogFileSystem.rm accepts a single Uri instance and a list of Uri instances without TypeError."""
    cat = Catalog(
        {
            "stores": {"local": {"driver": "file", "root": str(tmp_path / "store")}},
            "schemes": {
                "data": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///data/{org}/{domain}/{env}/{path}",
                }
            },
        },
        cache_root=tmp_path / "cache",
    )
    u1 = "data://acme/demo/dev/a.txt"
    u2 = "data://acme/demo/dev/b.txt"
    cat.put(u1, b"alpha")
    cat.put(u2, b"beta")
    fs = cat.fs(register=False)
    fs.rm(parse(u1))
    assert not fs.exists(u1)
    assert fs.exists(u2)
    fs.rm([parse(u2)])
    assert not fs.exists(u2)


def test_noun_api_rejects_empty_session_id_and_surface_query_params(tmp_path: Path) -> None:
    """GET /api/v1/runs rejects empty string ?session_id= and ?surface= with HTTP 400."""
    client, headers, _ = _make_provui_client(tmp_path)
    r_sess = client.get("/api/v1/runs?session_id=", headers=headers)
    assert r_sess.status_code == 400
    r_surf = client.get("/api/v1/runs?surface=", headers=headers)
    assert r_surf.status_code == 400


def test_worker_judge_confinement_checks_candidate_experiment_and_spec_experiment_uri(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_execute_judge_job includes candidate experiment_id and spec experiment_uri in confinement checks."""
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        f"stores:\n"
        f"  local:\n"
        f"    driver: file\n"
        f"    root: {tmp_path / 'store'}\n"
        f"schemes:\n"
        f"  run:\n"
        f"    parts: [org, domain, env]\n"
        f"    rest: path\n"
        f"    target: 'local:///runs/{{org}}/{{domain}}/{{env}}/{{path}}'\n"
        f"  experiment:\n"
        f"    parts: [org, domain, env, project, name]\n"
        f"    rest: path\n"
        f"    target: 'local:///exps/{{org}}/{{domain}}/{{env}}/{{project}}/{{name}}/{{path}}'\n",
        encoding="utf-8",
    )
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    cat = Catalog.open(str(cfg_path))
    exp_uri = "experiment://acme/eval/dev/proj/exp1"
    write_experiment(cat, exp_uri, Experiment(kind="agent-eval", description="demo"), message="seed exp1")
    import asyncio

    out = asyncio.run(
        run_agent(
            AgentSpec(name="cand", backend="workflow", model="workflow:cand", prompt="hi"),
            catalog=cat,
            org="acme",
            domain="eval",
            env="dev",
            actor="alice@acme.example",
            runs_root=tmp_path / "runs",
            store=store,
            experiment=exp_uri,
            backend=WorkflowBackend(workflows={"cand": lambda _r: "ok"}),
        )
    )
    seen_experiments: list[str | None] = []
    seen_uris: list[str] = []

    import provui.worker as worker_mod

    orig_bundle = worker_mod._assert_bundle_scheme_confined
    orig_uri = worker_mod._assert_uri_confined

    def _spy_bundle(c: Catalog, rf: RunFile) -> None:
        seen_experiments.append(rf.experiment)
        orig_bundle(c, rf)

    def _spy_uri(c: Catalog, uri: str) -> None:
        seen_uris.append(uri)
        orig_uri(c, uri)

    monkeypatch.setattr(worker_mod, "_assert_bundle_scheme_confined", _spy_bundle)
    monkeypatch.setattr(worker_mod, "_assert_uri_confined", _spy_uri)

    # Use mode="llm" with mock_response so confinement checks run without external model calls.
    spec_path = tmp_path / "judge_spec.json"
    spec_path.write_text(
        json.dumps(
            {
                "mode": "llm",
                "metric_name": "quality",
                "run_ids": [out.run_id],
                "model": "openai/gpt-4o-mini",
                "mock_response": '{"score": 1.0, "rationale": "ok"}',
                "instructions": "Score 1",
                "bundle_scheme": "run",
                "experiment_uri": exp_uri,
            }
        ),
        encoding="utf-8",
    )
    from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore

    exec_store = SqliteExecutionStore(tmp_path / "executions.db")
    handle = ExecutionHandle(
        execution_id="exec-judge-pr7",
        orchestrator_name="local_process",
        topology="subprocess",
        kind="judge_pass",
        status="running",
        requested_by="alice@acme.example",
    )
    exec_store.upsert(handle)
    worker_mod.main(
        [
            "judge",
            "--executions-db",
            str(exec_store.path),
            "--execution-id",
            handle.execution_id,
            "--spec-file",
            str(spec_path),
            "--stream-file",
            str(tmp_path / "stream.jsonl"),
            "--runs-root",
            str(tmp_path / "runs"),
            "--evidence-db",
            str(tmp_path / "evidence.db"),
            "--catalog-config",
            str(cfg_path),
        ]
    )
    assert exp_uri in seen_uris
    assert any(e is not None and e.startswith(f"{exp_uri}?at=commit:") for e in seen_experiments)

    # Also verify candidate experiment_pin precedence and URI confinement when spec omits experiment_uri.
    seen_uris.clear()
    seen_experiments.clear()
    spec_path.write_text(
        json.dumps(
            {
                "mode": "llm",
                "metric_name": "quality",
                "run_ids": [out.run_id],
                "model": "openai/gpt-4o-mini",
                "mock_response": '{"score": 1.0, "rationale": "ok"}',
                "instructions": "Score 1",
                "bundle_scheme": "run",
            }
        ),
        encoding="utf-8",
    )
    handle2 = ExecutionHandle(
        execution_id="exec-judge-pr7-no-exp",
        orchestrator_name="local_process",
        topology="subprocess",
        kind="judge_pass",
        status="running",
        requested_by="alice@acme.example",
    )
    exec_store.upsert(handle2)
    worker_mod.main(
        [
            "judge",
            "--executions-db",
            str(exec_store.path),
            "--execution-id",
            handle2.execution_id,
            "--spec-file",
            str(spec_path),
            "--stream-file",
            str(tmp_path / "stream2.jsonl"),
            "--runs-root",
            str(tmp_path / "runs"),
            "--evidence-db",
            str(tmp_path / "evidence.db"),
            "--catalog-config",
            str(cfg_path),
        ]
    )
    assert any(u.startswith(exp_uri) for u in seen_uris)
    assert any(e is not None and e.startswith(exp_uri) for e in seen_experiments)

    # Verify a tampered candidate experiment_pin pointing at an unrooted file:// store is rejected.
    import sqlite3

    conn = sqlite3.connect(tmp_path / "evidence.db")
    try:
        conn.execute(
            "UPDATE provevi_runs SET experiment_pin = ? WHERE run_id = ?",
            ("file:///etc/passwd", out.run_id),
        )
        conn.commit()
    finally:
        conn.close()
    handle3 = ExecutionHandle(
        execution_id="exec-judge-pr7-unrooted-pin",
        orchestrator_name="local_process",
        topology="subprocess",
        kind="judge_pass",
        status="running",
        requested_by="alice@acme.example",
    )
    exec_store.upsert(handle3)
    rc_bad = worker_mod.main(
        [
            "judge",
            "--executions-db",
            str(exec_store.path),
            "--execution-id",
            handle3.execution_id,
            "--spec-file",
            str(spec_path),
            "--stream-file",
            str(tmp_path / "stream3.jsonl"),
            "--runs-root",
            str(tmp_path / "runs"),
            "--evidence-db",
            str(tmp_path / "evidence.db"),
            "--catalog-config",
            str(cfg_path),
        ]
    )
    assert rc_bad == 1
    assert exec_store.get(handle3.execution_id).status == "failed"


def test_benefits_navigator_web_and_clinic_mcp_polish() -> None:
    """Validate Benefits Navigator URL checks, password spaces, 502 errors, and duplicate CL."""
    bn_src = Path(__file__).resolve().parents[3] / "examples" / "benefits_navigator" / "src"
    if str(bn_src) not in sys.path:
        sys.path.insert(0, str(bn_src))

    from benefits_navigator.clinic_mcp import make_clinic_mcp_server
    from benefits_navigator.web.app import LoginRequest, create_app as create_bn_app, validate_provui_url

    for bad_url in (
        "http://127.0.0.1:0",
        "http://127.0.0.1:",
        "http://127.0.0.1\\evil",
        "http://127.0.0.1;evil",
        "http://127.0.0.1%20",
        "http://127.0.0.1\u00a0",
        "http://127.0.0.1\u0085",
    ):
        with pytest.raises(ValueError):
            validate_provui_url(bad_url)

    req = LoginRequest(username="  alice  ", password="  secret  ")
    assert req.username == "alice"
    assert req.password == "  secret  "

    # Non-JSON /auth/token -> 502
    def _non_json_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="<html>oops</html>", headers={"Content-Type": "text/html"})

    bn_client = TestClient(
        create_bn_app(provui_url="http://127.0.0.1:8765", transport=httpx.MockTransport(_non_json_handler))
    )
    r_non_json = bn_client.post("/api/login", json={"username": "alice", "password": "pw"})
    assert r_non_json.status_code == 502

    # Transport error -> 502 on /api/login, /api/check, and /api/sessions/{id}/runs
    def _error_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down", request=request)

    err_client = TestClient(
        create_bn_app(provui_url="http://127.0.0.1:8765", transport=httpx.MockTransport(_error_handler))
    )
    assert err_client.post("/api/login", json={"username": "alice", "password": "pw"}).status_code == 502
    assert err_client.get("/api/sessions/sess-1/runs", headers={"Authorization": "Bearer tok"}).status_code == 502
    assert (
        err_client.post(
            "/api/check",
            headers={"Authorization": "Bearer tok"},
            json={
                "question": "Covered?",
                "inputs": {
                    "member_id": "M001",
                    "provider_id": "P001",
                    "as_of_date": "2026-11-04",
                    "service_category": "Physical Therapy",
                },
            },
        ).status_code
        == 502
    )

    # Duplicate Content-Length rejected with HTTP 400 and received_headers bounded
    srv, received = make_clinic_mcp_server(host="127.0.0.1", port=0, expected_token="tok-1")
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.putrequest("POST", "/mcp")
        conn.putheader("Authorization", "Bearer tok-1")
        conn.putheader("Content-Length", "2")
        conn.putheader("Content-Length", "2")
        conn.endheaders(b"{}")
        resp = conn.getresponse()
        assert resp.status == 400
        conn.close()

        # Verify received_headers caps at 256 entries
        received.extend([{"dummy": str(i)} for i in range(260)])
        conn2 = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        body = b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
        conn2.request(
            "POST",
            "/mcp",
            body=body,
            headers={"Authorization": "Bearer tok-1", "Content-Length": str(len(body))},
        )
        resp2 = conn2.getresponse()
        assert resp2.status == 200
        assert len(received) == 256
        conn2.close()
    finally:
        srv.shutdown()
        srv.server_close()


def test_code_mode_examples_workspace_flag_seeds_provui_workspace(tmp_path: Path) -> None:
    """Code Mode examples accept workspace= and write provcat.yaml, users.yaml, and evidence.db."""
    cm_dir = Path(__file__).resolve().parents[3] / "examples" / "code_mode"
    if str(cm_dir) not in sys.path:
        sys.path.insert(0, str(cm_dir))

    import rlm_map_reduce
    import sql_composition

    ws = tmp_path / "cm-ws"
    assert sql_composition._parse_args(["--workspace", str(ws)]).workspace == ws
    assert rlm_map_reduce._parse_args(["--workspace", str(ws)]).workspace == ws

    rlm_res = rlm_map_reduce.run_demo(workspace=ws)
    (ws / "users.yaml").unlink()
    (ws / "orders.db").write_bytes(b"stale")
    sql_res = sql_composition.run_demo(workspace=ws)
    # Re-opening an existing workspace preserves provcat.yaml and users.yaml idempotently.
    rlm_map_reduce._ensure_provui_workspace(ws)

    assert sql_res["verified"] is True and sql_res["pinned_bundle"]
    assert rlm_res["verified"] is True and rlm_res["pinned_bundle"]
    assert (ws / "provcat.yaml").is_file()
    assert (ws / "users.yaml").is_file()
    store = SqliteStore(ws / "evidence.db")
    ids = set(store.list_runs())
    assert sql_res["run_id"] in ids
    assert rlm_res["run_id"] in ids
