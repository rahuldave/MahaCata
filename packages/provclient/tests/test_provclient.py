"""Tests for the thin httpx-only provclient SDK (sync, async, SSE, error mapping and import boundary)."""

from __future__ import annotations

import ast
import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import AppManifest, Experiment, ProjectManifest, SqliteStore, write_app, write_experiment, write_project
from provclient import (
    AppSummary,
    AsyncPlatformClient,
    AuthError,
    ExecutionError,
    NotFoundError,
    PlatformClient,
    PolicyDeniedError,
    ProvclientError,
    StreamEvent,
)
from provclient.client import _SSEParser, _validate_artifact_path, _validate_level, _validate_segment
from provui.app import AppConfig, _build_app_from_config
from provui.auth import hash_password


def test_provclient_has_zero_internal_package_imports() -> None:
    """Assert provclient source files never import provcat, provevi, provrun or provui."""
    forbidden = {"provcat", "provevi", "provrun", "provui"}
    src_dir = Path(__file__).resolve().parents[1] / "src" / "provclient"
    py_files = sorted(src_dir.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] not in forbidden, f"{py_file} imports {alias.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] not in forbidden, f"{py_file} imports from {node.module}"


def test_sse_parser_and_client_validation_helpers() -> None:
    """Exercise multi-line SSE parsing, comments, non-JSON fallback and client-side path validation."""
    parser = _SSEParser()
    assert parser.feed(": heartbeat\n") is None
    assert parser.feed("id: 7\n") is None
    assert parser.feed("data: {\n") is None
    assert parser.feed('data: "type": "event", "run_id": "run-1"}\n') is None
    ev = parser.feed("\n")
    assert ev == StreamEvent(type="event", data={"type": "event", "run_id": "run-1"}, event_id=7, run_id="run-1")

    # Non-JSON and non-dict data lines + EOF flush + invalid id line.
    assert parser.feed("id: bad-int\n") is None
    assert parser.feed("data: plain text\n") is None
    flushed = parser.flush()
    assert flushed is not None and flushed.type == "raw" and flushed.data["text"] == "plain text"

    assert parser.feed("data: [1, 2]\n") is None
    arr_ev = parser.flush()
    assert arr_ev is not None and arr_ev.data["value"] == [1, 2]
    assert parser.flush() is None

    # Identifier, artifact path and level validators.
    assert _validate_segment("exec-20260101T000000Z-abcdef01", "execution_id") == "exec-20260101T000000Z-abcdef01"
    for bad in ("", "../etc", "a/b", "a?b=1", "a#frag"):
        with pytest.raises(ValueError):
            _validate_segment(bad, "id")

    assert _validate_artifact_path("sub/response.json") == "sub/response.json"
    for bad_path in ("", "  ", "/etc/passwd", "a\\b", "a/../b", "a?x=1", "a#x", "a//b", "a\x00b"):
        with pytest.raises(ValueError):
            _validate_artifact_path(bad_path)

    assert _validate_level("bodies") == "bodies"
    with pytest.raises(ValueError):
        _validate_level("all")


def _mock_transport(routes: dict[tuple[str, str], Any]) -> httpx.MockTransport:
    """Create a synchronous httpx.MockTransport serving canned responses by (method, path)."""

    def _handler(request: httpx.Request) -> httpx.Response:
        key = (request.method, request.url.path)
        spec = routes.get(key)
        if spec is None:
            return httpx.Response(404, json={"detail": f"no route {key}"})
        if callable(spec):
            return spec(request)
        return spec

    return httpx.MockTransport(_handler)


def test_sync_platform_client_full_lifecycle_and_errors() -> None:
    """Exercise every PlatformClient method, error mapping, Last-Event-ID and token redaction."""
    seen_last_id: list[str | None] = []

    def _stream_ok(request: httpx.Request) -> httpx.Response:
        seen_last_id.append(request.headers.get("Last-Event-ID"))
        body = (
            'id: 1\ndata: {"n": 1, "type": "event", "run_id": "run-abc"}\n\n'
            'id: 2\ndata: {"n": 2, "type": "done", "status": "completed", '
            '"run_id": "run-abc", "artifacts": ["response.json", "response.txt"]}\n\n'
        )
        return httpx.Response(200, content=body.encode("utf-8"), headers={"content-type": "text/event-stream"})

    transport = _mock_transport(
        {
            ("POST", "/auth/token"): httpx.Response(
                200,
                json={
                    "access_token": "super-secret-bearer-xyz",
                    "token_type": "bearer",
                    "expires_in": 3600,
                    "principal": {"actor": "alice"},
                },
            ),
            ("GET", "/api/v1/projects/apps/show"): httpx.Response(
                200,
                json={
                    "app": {
                        "uri": "app://acme/benefits/staging/nav/web",
                        "name": "web",
                        "status": "active",
                        "profile_uri": "profile://acme/benefits/staging/nav-app",
                        "default_experiment": "experiment://acme/benefits/staging/nav/online",
                        "surfaces": ["react_app", "api"],
                    }
                },
            ),
            ("POST", "/api/v1/runs"): lambda req: (
                httpx.Response(200, json={"dry_run": True, "grants": []})
                if json.loads(req.content).get("dry_run")
                else httpx.Response(
                    202,
                    json={
                        "execution_id": "exec-20260101T000000Z-12345678",
                        "status": "queued",
                        "grant_id": "g-1",
                        "execution": {"execution_id": "exec-20260101T000000Z-12345678", "status": "queued"},
                    },
                )
            ),
            ("GET", "/api/v1/executions/exec-20260101T000000Z-12345678"): httpx.Response(
                200,
                json={"execution": {"execution_id": "exec-20260101T000000Z-12345678", "status": "completed"}},
            ),
            ("GET", "/api/v1/executions/exec-20260101T000000Z-12345678/events"): _stream_ok,
            ("GET", "/api/v1/evidence/runs/run-abc/outputs/response.json"): lambda req: (
                httpx.Response(200, content=b'{"answer": 42}')
                if req.url.params.get("download") == "true"
                else httpx.Response(200, json={"run_id": "run-abc", "path": "response.json", "text": '{"answer": 42}'})
            ),
            ("GET", "/api/v1/evidence/runs/run-abc/outputs/response.txt"): httpx.Response(200, content=b"answer is 42"),
            ("GET", "/api/v1/evidence/runs/run-abc/outputs/bad.json"): httpx.Response(200, content=b"{bad"),
            ("POST", "/api/v1/evidence/runs/run-abc/verify"): httpx.Response(
                200,
                json={
                    "run_id": "run-abc",
                    "ok": True,
                    "problems": [],
                    "pinned": "run://acme/benefits/staging/nav/online/run-abc?at=commit:abc",
                    "bundle": "run://acme/benefits/staging/nav/online/run-abc",
                    "require_bundle": True,
                },
            ),
            ("GET", "/api/v1/sessions/sess-1/runs"): httpx.Response(
                200,
                json={"session_id": "sess-1", "runs": [{"run_id": "run-abc", "session_id": "sess-1"}]},
            ),
            ("DELETE", "/api/v1/executions/exec-20260101T000000Z-12345678"): httpx.Response(
                200, json={"cancelled": True}
            ),
        }
    )

    with PlatformClient("http://provui.test", transport=transport) as client:
        assert "super-secret" not in repr(client)
        meta = client.login("alice", "pw")
        assert meta["principal"] == {"actor": "alice"}
        assert "super-secret" not in repr(client)

        app = client.get_app("app://acme/benefits/staging/nav/web")
        assert isinstance(app, AppSummary)
        assert app.status == "active"
        assert app.surfaces == ("react_app", "api")

        pre = client.preflight_run({"run": {}, "agent": {}})
        assert pre["dry_run"] is True

        seen_events: list[StreamEvent] = []
        done = client.submit_and_wait(
            {"run": {}, "agent": {}},
            on_event=seen_events.append,
            fetch_artifact="response.json",
        )
        assert done.run_id == "run-abc"
        assert done.artifacts == ("response.json", "response.txt")
        assert done.output == {"answer": 42}
        assert len(seen_events) == 2

        done_txt = client.submit_and_wait({"run": {}, "agent": {}}, fetch_artifact="response.txt")
        assert done_txt.output == "answer is 42"

        # Stream with Last-Event-ID header.
        ev_list = list(client.stream_events("exec-20260101T000000Z-12345678", last_event_id=1))
        assert len(ev_list) == 2
        assert seen_last_id[-1] == "1"

        assert client.get_execution("exec-20260101T000000Z-12345678")["execution"]["status"] == "completed"
        assert client.get_output("run-abc", "response.json")["path"] == "response.json"
        with pytest.raises(ProvclientError, match="not valid UTF-8 JSON"):
            client.get_output_json("run-abc", "bad.json")

        ver = client.verify_run("run-abc", require_bundle=True, bundle="run://acme/benefits/staging/nav/online/run-abc")
        assert ver.ok is True and ver.require_bundle is True
        assert client.list_session_runs("sess-1") == [{"run_id": "run-abc", "session_id": "sess-1"}]
        assert client.cancel_execution("exec-20260101T000000Z-12345678")["cancelled"] is True

    # Error mapping checks (401, 403, 404, 500, missing access_token, failed & incomplete streams).
    err_transport = _mock_transport(
        {
            ("POST", "/auth/token"): httpx.Response(200, json={"token_type": "bearer"}),
            ("GET", "/api/v1/projects/apps/show"): httpx.Response(401, json={"detail": "bad creds"}),
            ("POST", "/api/v1/runs"): lambda req: (
                httpx.Response(403, json={"detail": {"message": "policy blocked"}})
                if json.loads(req.content).get("deny")
                else httpx.Response(
                    202,
                    json={"execution_id": "exec-20260101T000000Z-deadbeef", "status": "queued"},
                )
            ),
            ("GET", "/api/v1/executions/exec-20260101T000000Z-deadbeef"): httpx.Response(500, text="server boom"),
            ("GET", "/api/v1/executions/exec-20260101T000000Z-deadbeef/events"): lambda req: (
                httpx.Response(403, json={"detail": "bodies denied"})
                if req.url.params.get("level") == "bodies"
                else (
                    httpx.Response(
                        200,
                        content=b'data: {"n": 1, "type": "done", "status": "failed", "run_id": "run-f"}\n\n',
                    )
                    if req.url.params.get("level") == "usage"
                    else httpx.Response(200, content=b'data: {"n": 1, "type": "event", "run_id": "run-inc"}\n\n')
                )
            ),
            ("GET", "/api/v1/sessions/missing/runs"): httpx.Response(404, json={"detail": "not found"}),
            ("GET", "/api/v1/evidence/runs/r1/outputs/a.txt"): httpx.Response(400, json=["raw-list-err"]),
            ("GET", "/api/v1/evidence/runs/r1/outputs/b.txt"): httpx.Response(400, json={"detail": {"code": "bad"}}),
            ("GET", "/api/v1/executions/exec-20260101T000000Z-feedface/events"): httpx.Response(
                200,
                content=b'data: {"n": 1, "type": "done", "status": "completed", "run_id": "run-tail"}',
            ),
        }
    )
    with PlatformClient("http://provui.test", transport=err_transport) as err_client:
        with pytest.raises(AuthError):
            err_client.login("alice", "pw")
        with pytest.raises(AuthError):
            err_client.get_app("app://acme/d/e/p/a")
        with pytest.raises(PolicyDeniedError, match="policy blocked"):
            err_client.submit_run({"deny": True})
        with pytest.raises(NotFoundError):
            err_client.list_session_runs("missing")
        with pytest.raises(ProvclientError) as exc_500:
            err_client.get_execution("exec-20260101T000000Z-deadbeef")
        assert exc_500.value.status_code == 500
        with pytest.raises(ProvclientError):
            err_client.get_output("r1", "a.txt")
        with pytest.raises(ProvclientError, match="bad"):
            err_client.get_output("r1", "b.txt")
        tail_sync = list(err_client.stream_events("exec-20260101T000000Z-feedface"))
        assert len(tail_sync) == 1 and tail_sync[0].run_id == "run-tail"
        with pytest.raises(PolicyDeniedError):
            list(err_client.stream_events("exec-20260101T000000Z-deadbeef", level="bodies"))
        with pytest.raises(ExecutionError) as exc_fail:
            err_client.submit_and_wait({}, level="usage")
        assert exc_fail.value.status == "failed" and exc_fail.value.run_id == "run-f"
        with pytest.raises(ExecutionError) as exc_inc:
            err_client.submit_and_wait({}, level="names")
        assert exc_inc.value.status == "incomplete"


def test_async_platform_client_against_live_in_process_provui_app(tmp_path: Path) -> None:
    """Drive a real provui FastAPI app end-to-end via AsyncPlatformClient over httpx.ASGITransport."""
    users_path = tmp_path / "users.yaml"
    users_path.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "alice",
                        "password_hash": hash_password("pass-secret-999"),
                        "actor": "alice@acme.example",
                        "org": "acme",
                        "roles": ["researcher", "systems"],
                    }
                ]
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root)}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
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
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
        },
    }
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    cat = Catalog.open(YamlConfig(cfg_path, writable=True), cache_root=tmp_path / "cache")
    proj_uri = "project://acme/benefits/staging/nav"
    exp_uri = "experiment://acme/benefits/staging/nav/online"
    app_uri = "app://acme/benefits/staging/nav/web"
    write_project(
        cat,
        proj_uri,
        ProjectManifest(kind="service", description="Benefits navigator", default_experiment=exp_uri),
    )
    write_experiment(
        cat,
        exp_uri,
        Experiment(kind="agent-eval", description="Online staging", project=proj_uri),
        message="seed exp",
    )
    write_app(
        cat,
        app_uri,
        AppManifest(
            name="web",
            description="Web surface",
            status="active",
            default_experiment=exp_uri,
            surfaces=("react_app", "api"),
        ),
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
            users_file=users_path,
            session_secret="async-client-test-secret-0123456789abcdef",
        )
    )

    async def _exercise() -> None:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with AsyncPlatformClient("http://provui.local", transport=transport) as client:
                assert "AsyncPlatformClient(" in repr(client)
                await client.login("alice", "pass-secret-999")
                summary = await client.get_app(app_uri)
                assert summary.uri == app_uri
                assert summary.status == "active"

                run_payload = {
                    "run": {
                        "org": "acme",
                        "domain": "benefits",
                        "env": "staging",
                        "bundle_scheme": "run",
                    },
                    "agent": {
                        "name": "nav-agent",
                        "backend": "litellm",
                        "model": "gpt-4o-mini",
                        "prompt": "Compare plans",
                        "output_schema": {"type": "object", "required": ["best"]},
                    },
                    "app": app_uri,
                    "surface": "react_app",
                    "session_id": "sess-e2e-async",
                    "mock_response": '{"best": "Gold"}',
                }
                pre = await client.preflight_run(run_payload)
                assert pre["dry_run"] is True
                assert pre["session_id"] == "sess-e2e-async"

                async_seen: list[StreamEvent] = []

                async def _record(ev: StreamEvent) -> None:
                    async_seen.append(ev)

                comp = await client.submit_and_wait(run_payload, on_event=_record, fetch_artifact="response.json")
                assert comp.status == "completed"
                assert comp.run_id is not None
                assert comp.output == {"best": "Gold"}
                assert "response.json" in comp.artifacts
                assert any(e.type == "done" for e in async_seen)

                ex_info = await client.get_execution(comp.execution_id)
                assert ex_info["execution"]["status"] == "completed"

                out_meta = await client.get_output(comp.run_id, "response.json")
                assert out_meta["path"] == "response.json"
                txt_bytes = await client.get_output_bytes(comp.run_id, "response.txt")
                assert b"Gold" in txt_bytes

                ver = await client.verify_run(comp.run_id, require_bundle=True)
                assert ver.ok is True, ver.problems
                assert ver.require_bundle is True

                runs = await client.list_session_runs("sess-e2e-async")
                assert [r["run_id"] for r in runs] == [comp.run_id]
                assert runs[0]["surface"] == "react_app"

                surf_runs = await client.list_runs(surface="react_app", session_id="sess-e2e-async")
                assert [r["run_id"] for r in surf_runs] == [comp.run_id]
                assert await client.list_runs(surface="cli") == []

                # Also exercise stream_events with Last-Event-ID resume and non-JSON fetch + cancel error path.
                resumed = [ev async for ev in client.stream_events(comp.execution_id, last_event_id=0)]
                assert any(e.type == "done" for e in resumed)

                # Cancelling a completed execution returns the public cancellation payload cleanly.
                cancel_res = await client.cancel_execution(comp.execution_id)
                assert cancel_res["cancelled"] is True

    asyncio.run(_exercise())


def test_async_platform_client_error_and_text_artifact_branches() -> None:
    """Cover AsyncPlatformClient error paths, missing token, text fetch and bad JSON decoding."""

    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/auth/token":
            return httpx.Response(200, json={"token_type": "bearer"})
        if path == "/api/v1/runs":
            return httpx.Response(202, json={"execution_id": "exec-20260101T000000Z-11112222", "status": "queued"})
        if path == "/api/v1/executions/exec-20260101T000000Z-11112222/events":
            if request.url.params.get("level") == "names":
                return httpx.Response(403, json={"detail": "forbidden"})
            return httpx.Response(
                200,
                content=b'data: {"n": 1, "type": "done", "status": "completed", "run_id": "run-a"}',
            )
        if path == "/api/v1/evidence/runs/run-a/outputs/summary.txt":
            return httpx.Response(200, content=b"plain summary")
        if path == "/api/v1/evidence/runs/run-a/outputs/corrupt.json":
            return httpx.Response(200, content=b"not-json")
        if path == "/api/v1/evidence/runs/run-a/verify":
            return httpx.Response(200, json={"run_id": "run-a", "ok": True, "problems": [], "bundle": "run://x"})
        return httpx.Response(404, json={"detail": "missing"})

    async def _run_err() -> None:
        transport = httpx.MockTransport(_handler)
        async with AsyncPlatformClient("http://provui.test", token="tok", transport=transport) as client:
            with pytest.raises(AuthError):
                await client.login("a", "b")
            comp = await client.submit_and_wait({}, fetch_artifact="summary.txt")
            assert comp.output == "plain summary"
            with pytest.raises(ProvclientError, match="not valid UTF-8 JSON"):
                await client.get_output_json("run-a", "corrupt.json")
            with pytest.raises(PolicyDeniedError):
                _ = [ev async for ev in client.stream_events("exec-20260101T000000Z-11112222", level="names")]
            ver = await client.verify_run("run-a", bundle="run://x")
            assert ver.bundle == "run://x"

    asyncio.run(_run_err())


def test_provclient_pr3_sdk_parity_sync_and_async() -> None:
    """Verify AppSummary.profile_pin, runtime/mode kwargs, and cancel/reconcile/rerun/sweep/judge methods."""
    recorded: list[tuple[str, str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        recorded.append((request.method, request.url.path, body))
        path = request.url.path
        if path == "/api/v1/projects/apps/show":
            return httpx.Response(
                200,
                json={
                    "app": {
                        "uri": "app://acme/fin/dev/proj/web",
                        "name": "web",
                        "status": "active",
                        "profile_uri": "profile://acme/fin/dev/base",
                        "profile_pin": "profile://acme/fin/dev/base?at=commit:abc1234",
                        "surfaces": ["react_app"],
                    }
                },
            )
        if path == "/api/v1/runs" and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "runs": [
                        {
                            "run_id": "run-1",
                            "surface": request.url.params.get("surface"),
                            "include_internal": request.url.params.get("include_internal"),
                        }
                    ]
                },
            )
        if path == "/api/v1/runs" and request.method == "POST":
            if body and body.get("dry_run"):
                return httpx.Response(
                    200, json={"dry_run": True, "runtime": body.get("runtime"), "mode": body.get("mode")}
                )
            return httpx.Response(202, json={"execution_id": "exec-pr3-1", "status": "queued"})
        if path == "/api/v1/executions/exec-pr3-1/events":
            return httpx.Response(
                200, content=b'data: {"n": 1, "type": "done", "status": "completed", "run_id": "run-1"}\n\n'
            )
        if path == "/api/v1/runs/run-1" and request.method == "DELETE":
            return httpx.Response(200, json={"cancelled": True, "run_id": "run-1"})
        if path == "/api/v1/executions/reconcile" and request.method == "POST":
            return httpx.Response(200, json={"reconciled_executions": []})
        if path == "/api/v1/runs/run-1/rerun-spec" and request.method == "GET":
            return httpx.Response(200, json={"run_id": "run-1", "yaml": "run:\n  org: acme\n"})
        if path == "/api/v1/evals/lint" and request.method == "POST":
            return httpx.Response(200, json={"ok": True, "issues": []})
        if path == "/api/v1/evals/sweeps" and request.method == "POST":
            return httpx.Response(202, json={"execution": {"execution_id": "exec-sw-1"}})
        if path == "/api/v1/evals/judges" and request.method == "POST":
            return httpx.Response(202, json={"execution": {"execution_id": "exec-jg-1"}})
        return httpx.Response(404, json={"detail": "not found"})

    with PlatformClient("http://provui.test", token="tok", transport=httpx.MockTransport(_handler)) as c:
        app = c.get_app("app://acme/fin/dev/proj/web")
        assert app.profile_pin == "profile://acme/fin/dev/base?at=commit:abc1234"
        listed = c.list_runs(
            project="project://a/b/c/p",
            app="app://a/b/c/p/w",
            experiment="experiment://a/b/c/p/e",
            agent="ag",
            session_id="sess-1",
            surface="react_app",
            status="completed",
            include_internal=True,
            limit=25,
        )
        assert listed == [{"run_id": "run-1", "surface": "react_app", "include_internal": "true"}]
        default_listed = c.list_runs(surface="react_app")
        assert default_listed == [{"run_id": "run-1", "surface": "react_app", "include_internal": "false"}]
        pre = c.preflight_run({"agent": {}}, runtime="bwrap", mode="strict")
        assert pre == {"dry_run": True, "runtime": "bwrap", "mode": "strict"}
        sub = c.submit_run({"agent": {}}, runtime="none", mode="lenient")
        assert sub.execution_id == "exec-pr3-1"
        comp = c.submit_and_wait({"agent": {}}, runtime="bwrap", mode="strict")
        assert comp.run_id == "run-1"
        assert c.cancel_run("run-1")["cancelled"] is True
        assert c.reconcile_executions()["reconciled_executions"] == []
        assert "org: acme" in c.get_rerun_spec("run-1")["yaml"]
        assert c.lint_sweep({"sweep": {}})["ok"] is True
        assert c.enqueue_sweep({"sweep": {}})["execution"]["execution_id"] == "exec-sw-1"
        assert c.enqueue_judge({"run_ids": ["run-1"]})["execution"]["execution_id"] == "exec-jg-1"
        with pytest.raises(ValueError, match="invalid run_id"):
            c.cancel_run("../escape")
        with pytest.raises(ValueError, match="invalid run_id"):
            c.get_rerun_spec("bad/id")

    async def _exercise_async() -> None:
        async with AsyncPlatformClient(
            "http://provui.test", token="tok", transport=httpx.MockTransport(_handler)
        ) as ac:
            app = await ac.get_app("app://acme/fin/dev/proj/web")
            assert app.profile_pin == "profile://acme/fin/dev/base?at=commit:abc1234"
            listed = await ac.list_runs(surface="cli", include_internal=True)
            assert listed == [{"run_id": "run-1", "surface": "cli", "include_internal": "true"}]
            default_listed = await ac.list_runs(surface="cli")
            assert default_listed == [{"run_id": "run-1", "surface": "cli", "include_internal": "false"}]
            pre = await ac.preflight_run({"agent": {}}, runtime="bwrap", mode="strict")
            assert pre == {"dry_run": True, "runtime": "bwrap", "mode": "strict"}
            sub = await ac.submit_run({"agent": {}}, runtime="none", mode="lenient")
            assert sub.execution_id == "exec-pr3-1"
            comp = await ac.submit_and_wait({"agent": {}}, runtime="bwrap", mode="strict")
            assert comp.run_id == "run-1"
            assert (await ac.cancel_run("run-1"))["cancelled"] is True
            assert (await ac.reconcile_executions())["reconciled_executions"] == []
            assert "org: acme" in (await ac.get_rerun_spec("run-1"))["yaml"]
            assert (await ac.lint_sweep({"sweep": {}}))["ok"] is True
            assert (await ac.enqueue_sweep({"sweep": {}}))["execution"]["execution_id"] == "exec-sw-1"
            assert (await ac.enqueue_judge({"run_ids": ["run-1"]}))["execution"]["execution_id"] == "exec-jg-1"
            with pytest.raises(ValueError, match="invalid run_id"):
                await ac.cancel_run("../escape")

    asyncio.run(_exercise_async())
