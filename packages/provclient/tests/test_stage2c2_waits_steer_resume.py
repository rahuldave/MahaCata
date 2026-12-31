"""Tests for Stage 2C-2 provclient HITL waits, numbered SSE, steer, resume, and submit_and_wait(on_wait)."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from provcat import Catalog, YamlConfig
from provclient import (
    AsyncPlatformClient,
    ConflictError,
    ExecutionError,
    PlatformClient,
    PolicyDeniedError,
    ProvclientError,
    RunCompletion,
    SteerRecord,
    StreamEvent,
    WaitDetail,
    WaitResolution,
    WaitSummary,
)
from provclient.client import _SSEParser
from provevi import AppManifest, Experiment, ProjectManifest, SqliteStore, write_app, write_experiment, write_project
from provrun.durability_store import WaitRecord
from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore
from provrun.ui_doc import compile_ui_doc
from provui.app import AppConfig, _build_app_from_config
from provui.auth import hash_password
from provui.broker import ActionRequest, AllowAllBroker


def _json_resp(status: int, payload: Any) -> httpx.Response:
    """Build an httpx.Response carrying JSON."""
    return httpx.Response(status, json=payload)


def _sse_resp(body: str, status: int = 200) -> httpx.Response:
    """Build an httpx.Response carrying text/event-stream bytes."""
    return httpx.Response(status, headers={"Content-Type": "text/event-stream"}, content=body.encode("utf-8"))


def test_provclient_eager_validation_and_sse_event_names() -> None:
    """New wait/steer/resume/on_wait methods validate arguments eagerly before sending HTTP requests."""
    calls: list[str] = []

    def _fail(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        raise AssertionError(f"unexpected HTTP call: {request.method} {request.url}")

    parser = _SSEParser()
    assert parser.feed("id: 11\n") is None
    assert parser.feed("event: wait_opened\n") is None
    assert parser.feed('data: {"wait_id":"w-1","execution_id":"exec-1"}\n') is None
    ev = parser.feed("\n")
    assert ev == StreamEvent(
        type="wait_opened",
        data={"wait_id": "w-1", "execution_id": "exec-1"},
        event_id=11,
        run_id=None,
        event_name="wait_opened",
    )

    with PlatformClient("http://127.0.0.1:8765", transport=httpx.MockTransport(_fail)) as cli:
        with pytest.raises(ValueError, match="limit"):
            cli.list_waits(limit=0)
        with pytest.raises(ValueError, match="status"):
            cli.list_waits(status="bad\nstatus")
        with pytest.raises(ValueError, match="execution_id"):
            cli.list_waits(execution_id="../bad")
        with pytest.raises(ValueError, match="session_id"):
            cli.list_waits(session_id="bad/session")
        with pytest.raises(ValueError, match="kind"):
            cli.list_waits(kind="   ")
        with pytest.raises(ValueError, match="required_role"):
            cli.list_waits(required_role="role\x00")
        with pytest.raises(ValueError, match="wait_id"):
            cli.get_wait("bad/id")
        with pytest.raises(ValueError, match="after"):
            cli.stream_waits(after=-1)
        with pytest.raises(ValueError, match="after"):
            cli.stream_waits(after=True)
        with pytest.raises(ValueError, match="last_event_id"):
            cli.stream_waits(last_event_id=-5)
        with pytest.raises(ValueError, match="execution_id"):
            cli.stream_waits(execution_id="bad..exec")
        with pytest.raises(ValueError, match="timeout_s"):
            cli.stream_waits(timeout_s=0.0)
        with pytest.raises(ValueError, match="decision"):
            cli.resolve_wait("w-1", {"approved": True}, decision="bogus")
        with pytest.raises(ValueError, match="finite UTF-8 JSON"):
            cli.resolve_wait("w-1", {"x": float("nan")})
        with pytest.raises(ValueError, match="finite UTF-8 JSON"):
            cli.resolve_wait("w-1", {"x": "hi\ud800"})
        with pytest.raises(ValueError, match="body_text must be a string"):
            cli.steer_execution("exec-1", 123)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="NUL"):
            cli.steer_execution("exec-1", "hi\x00there")
        with pytest.raises(ValueError, match="empty"):
            cli.steer_execution("exec-1", "   ")
        with pytest.raises(ValueError, match="surrogates"):
            cli.steer_execution("exec-1", "hi\ud800")
        with pytest.raises(ValueError, match="maximum size"):
            cli.steer_execution("exec-1", "a" * (16 * 1024 + 1))
        with pytest.raises(ValueError, match="idempotency_key"):
            cli.steer_execution("exec-1", "ok", idempotency_key="bad/key")
        with pytest.raises(ValueError, match="client_steer_id"):
            cli.steer_execution("exec-1", "ok", client_steer_id="bad..key")
        with pytest.raises(ValueError, match="execution_id"):
            cli.list_steer("bad/id")
        with pytest.raises(ValueError, match="execution_id"):
            cli.resume_execution("bad/id")
        with pytest.raises(ValueError, match="on_wait"):
            cli.submit_and_wait({"run_file": {}}, on_wait="ignore")  # type: ignore[arg-type]

    async def _check_async() -> None:
        async with AsyncPlatformClient("http://127.0.0.1:8765", transport=httpx.MockTransport(_fail)) as acli:
            with pytest.raises(ValueError, match="after"):
                acli.stream_waits(after=-1)
            with pytest.raises(ValueError, match="on_wait"):
                await acli.submit_and_wait({"run_file": {}}, on_wait="ignore")  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="decision"):
                await acli.resolve_wait("w-1", {}, decision="invalid")
            with pytest.raises(ValueError, match="empty"):
                await acli.steer_execution("exec-1", "  ")

    asyncio.run(_check_async())
    assert calls == []


def test_sync_and_async_waits_steer_resume_app_forms_and_on_wait() -> None:
    """Exercise sync and async list/get/stream/resolve waits, list/post steer, resume, AppSummary, and on_wait."""
    seen_requests: list[tuple[str, str, dict[str, str], str | None]] = []
    stream_mode = {"kind": "waiting_human"}

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(
            (
                request.method,
                str(request.url.path) + (f"?{request.url.query.decode()}" if request.url.query else ""),
                dict(request.headers),
                request.content.decode("utf-8", errors="replace") if request.content else None,
            )
        )
        path = request.url.path
        if request.method == "GET" and path == "/api/v1/projects/apps/show":
            return _json_resp(
                200,
                {
                    "app": {
                        "uri": "app://acme/ops/dev/vendor/portal",
                        "name": "Portal",
                        "status": "active",
                        "surfaces": ["react_app"],
                        "input_schema": {"type": "object", "properties": {"vendor": {"type": "string"}}},
                        "ui_doc": '<Field name="vendor" label="Vendor" />',
                        "ui_doc_ast": {
                            "version": 1,
                            "nodes": [{"type": "field", "name": "vendor", "label": "Vendor"}],
                        },
                    },
                },
            )
        if request.method == "GET" and path == "/api/v1/waits":
            return _json_resp(
                200,
                {
                    "waits": [
                        {
                            "wait_id": "w-1",
                            "execution_id": "exec-1",
                            "wait_key": "policy:k1",
                            "kind": "approval",
                            "status": "active",
                            "required_roles": ["compliance"],
                            "forbid_self_approval": True,
                            "quorum_policy": "first",
                            "prompt_text": "Approve export?",
                            "response_schema": {"type": "object", "properties": {"approved": {"type": "boolean"}}},
                            "bodies_redacted": False,
                        }
                    ]
                },
            )
        if request.method == "GET" and path == "/api/v1/waits/w-1":
            return _json_resp(
                200,
                {
                    "wait": {
                        "wait_id": "w-1",
                        "execution_id": "exec-1",
                        "kind": "approval",
                        "status": "active",
                        "required_roles": ["compliance"],
                        "ui_doc": '<Confirm name="approved" />',
                        "ui_doc_ast": {
                            "version": 1,
                            "nodes": [{"type": "confirm", "name": "approved", "label": "approved"}],
                        },
                    },
                    "execution": {"execution_id": "exec-1", "status": "waiting_human"},
                    "grant_id": "g-wait-1",
                },
            )
        if request.method == "GET" and path == "/api/v1/waits/events":
            if request.headers.get("last-event-id") == "999":
                return _json_resp(403, {"detail": "forbidden"})
            return _sse_resp(
                "id: 4\nevent: wait_opened\n"
                'data: {"seq":4,"event_type":"wait_opened","wait_id":"w-1","execution_id":"exec-1",'
                '"created_at":"2026-01-01T00:00:00Z","payload":{"kind":"approval","status":"active"}}\n\n'
                "id: 5\nevent: wait_resolved\n"
                'data: {"seq":5,"event_type":"wait_resolved","wait_id":"w-1","execution_id":"exec-1",'
                '"created_at":"2026-01-01T00:01:00Z","payload":{"kind":"approval","status":"approved",'
                '"decision":"approved"}}'
            )
        if request.method == "POST" and path == "/api/v1/waits/w-1/resolve":
            return _json_resp(
                200,
                {
                    "resolved": True,
                    "wait": {
                        "wait_id": "w-1",
                        "execution_id": "exec-1",
                        "kind": "approval",
                        "status": "approved",
                        "decision": "approved",
                        "resolved_by_actor": "bob@acme.test",
                    },
                    "event_seq": 5,
                    "resumed": True,
                    "execution": {"execution_id": "exec-1", "status": "queued"},
                    "grant_id": "g-res-1",
                },
            )
        if request.method == "POST" and path == "/api/v1/waits/w-conflict/resolve":
            return _json_resp(
                409,
                {
                    "detail": {
                        "wait_id": "w-conflict",
                        "status": "approved",
                        "decision": "approved",
                        "resolved_by_actor": "carol@acme.test",
                        "message": "wait 'w-conflict' is already approved",
                    }
                },
            )
        if request.method == "GET" and path == "/api/v1/executions/exec-1/steer":
            return _json_resp(
                200,
                {
                    "execution_id": "exec-1",
                    "messages": [
                        {
                            "steer_id": "st-1",
                            "execution_id": "exec-1",
                            "seq": 1,
                            "author_principal_id": "bob",
                            "author_actor": "bob@acme.test",
                            "body_text": "Focus on EMEA.",
                            "bodies_redacted": False,
                        }
                    ],
                    "grant_id": "g-st-list",
                },
            )
        if request.method == "POST" and path == "/api/v1/executions/exec-1/steer":
            idem = request.headers.get("idempotency-key")
            replay = idem == "idem-replay"
            return _json_resp(
                200 if replay else 201,
                {
                    "steer": {
                        "steer_id": "idem-abc",
                        "execution_id": "exec-1",
                        "seq": 2,
                        "author_principal_id": "bob",
                        "author_actor": "bob@acme.test",
                        "body_text": "Check totals.",
                    },
                    "idempotent_replay": replay,
                    "grant_id": "g-st-post",
                },
            )
        if request.method == "POST" and path == "/api/v1/executions/exec-1/resume":
            return _json_resp(202, {"execution": {"execution_id": "exec-1", "status": "queued"}, "grant_id": "g-resm"})
        if request.method == "POST" and path == "/api/v1/runs":
            return _json_resp(202, {"execution_id": "exec-park", "status": "queued", "grant_id": "g-run"})
        if request.method == "GET" and path == "/api/v1/executions/exec-park/events":
            if stream_mode["kind"] == "waiting_human":
                return _sse_resp(
                    'id: 1\ndata: {"type":"event","run_id":"run-p1","n":1}\n\n'
                    'id: 2\ndata: {"type":"waiting_human","status":"waiting_human",'
                    '"wait_id":"w-park","run_id":"run-p1","n":2}\n\n'
                )
            if stream_mode["kind"] == "paused_bad_status":
                return _sse_resp('id: 1\ndata: {"type":"paused","status":"other","run_id":"run-p2","n":1}\n\n')
            return _sse_resp(
                'id: 1\ndata: {"type":"done","status":"completed","run_id":"run-ok","artifacts":["out.json"],"n":1}\n\n'
            )
        if request.method == "GET" and path == "/api/v1/evidence/runs/run-ok/outputs/out.json":
            return _json_resp(200, {"ok": True})
        raise AssertionError(f"unhandled {request.method} {path}")

    with PlatformClient("http://127.0.0.1:8765", token="tok-1", transport=httpx.MockTransport(_handler)) as cli:
        app_s = cli.get_app("app://acme/ops/dev/vendor/portal")
        assert app_s.input_schema == {"type": "object", "properties": {"vendor": {"type": "string"}}}
        assert app_s.ui_doc == '<Field name="vendor" label="Vendor" />'
        assert app_s.ui_doc_ast == {"version": 1, "nodes": [{"type": "field", "name": "vendor", "label": "Vendor"}]}

        waits = cli.list_waits(
            status="active",
            execution_id="exec-1",
            session_id="sess-1",
            kind="approval",
            required_role="compliance",
            limit=25,
        )
        assert len(waits) == 1 and isinstance(waits[0], WaitSummary) and waits[0].wait_id == "w-1"

        detail = cli.get_wait("w-1")
        assert isinstance(detail, WaitDetail) and detail.wait.ui_doc_ast is not None and detail.grant_id == "g-wait-1"

        w_events = list(cli.stream_waits(after=3, last_event_id=3, execution_id="exec-1", once=True))
        assert [e.event_id for e in w_events] == [4, 5]
        assert [e.type for e in w_events] == ["wait_opened", "wait_resolved"]
        assert [e.event_name for e in w_events] == ["wait_opened", "wait_resolved"]

        with pytest.raises(PolicyDeniedError):
            list(cli.stream_waits(last_event_id=999, once=True))

        res = cli.resolve_wait("w-1", {"approved": True}, decision="approved", resume=True)
        assert isinstance(res, WaitResolution) and res.resolved is True and res.resumed is True and res.event_seq == 5
        res_nr = cli.resolve_wait("w-1", {"approved": True}, decision="approved", resume=False)
        assert res_nr.resolved is True

        with pytest.raises(ConflictError) as exc_info:
            cli.resolve_wait("w-conflict", {"approved": False})
        assert exc_info.value.status_code == 409
        assert isinstance(exc_info.value.detail, dict)
        assert exc_info.value.detail["resolved_by_actor"] == "carol@acme.test"

        steers = cli.list_steer("exec-1")
        assert len(steers) == 1 and isinstance(steers[0], SteerRecord) and steers[0].body_text == "Focus on EMEA."

        st_new = cli.steer_execution("exec-1", "Check totals.", idempotency_key="idem-1", client_steer_id="cs-1")
        assert st_new.idempotent_replay is False and st_new.seq == 2
        st_rep = cli.steer_execution("exec-1", "Check totals.", idempotency_key="idem-replay")
        assert st_rep.idempotent_replay is True

        resumed = cli.resume_execution("exec-1")
        assert resumed["execution"]["status"] == "queued"

        # submit_and_wait with on_wait="return" returns parked RunCompletion with wait_id and skips artifact fetch!
        parked = cli.submit_and_wait({"run_file": {}}, fetch_artifact="out.json", on_wait="return")
        assert isinstance(parked, RunCompletion)
        assert parked.status == "waiting_human" and parked.wait_id == "w-park" and parked.run_id == "run-p1"
        assert parked.output is None

        # submit_and_wait with on_wait="raise" raises ExecutionError with wait_id!
        with pytest.raises(ExecutionError) as wait_exc:
            cli.submit_and_wait({"run_file": {}}, on_wait="raise")
        assert wait_exc.value.status == "waiting_human" and wait_exc.value.wait_id == "w-park"

        # paused fallback when data.status is non-parked string normalizes to ev.type ("paused").
        stream_mode["kind"] = "paused_bad_status"
        parked_p = cli.submit_and_wait({"run_file": {}}, on_wait="return")
        assert parked_p.status == "paused" and parked_p.wait_id is None

        # completed still fetches artifact as before.
        stream_mode["kind"] = "completed"
        done = cli.submit_and_wait({"run_file": {}}, fetch_artifact="out.json", on_wait="return")
        assert done.status == "completed" and done.wait_id is None and done.output == {"ok": True}

        # stream_events(..., once=True) forwards once=true query parameter.
        once_evs = list(cli.stream_events("exec-park", level="bodies", after=0, once=True))
        assert [e.type for e in once_evs] == ["done"]

    sync_requests = list(seen_requests)
    seen_requests.clear()

    async def _run_async() -> None:
        stream_mode["kind"] = "waiting_human"
        async with AsyncPlatformClient(
            "http://127.0.0.1:8765", token="tok-1", transport=httpx.MockTransport(_handler)
        ) as acli:
            aw = await acli.list_waits(
                status="active",
                execution_id="exec-1",
                session_id="sess-1",
                kind="approval",
                required_role="compliance",
                limit=25,
            )
            assert len(aw) == 1 and aw[0].wait_id == "w-1"
            ad = await acli.get_wait("w-1")
            assert ad.wait.wait_id == "w-1"
            aevs = [e async for e in acli.stream_waits(after=3, last_event_id=3, execution_id="exec-1", once=True)]
            assert [e.event_id for e in aevs] == [4, 5]
            with pytest.raises(PolicyDeniedError):
                _ = [e async for e in acli.stream_waits(last_event_id=999, once=True)]
            ares = await acli.resolve_wait("w-1", {"approved": True}, decision="approved", resume=False)
            assert ares.resolved is True and ares.resumed is True
            with pytest.raises(ConflictError):
                await acli.resolve_wait("w-conflict", {"approved": False})
            asts = await acli.list_steer("exec-1")
            assert len(asts) == 1
            ast_new = await acli.steer_execution(
                "exec-1", "Check totals.", idempotency_key="idem-replay", client_steer_id="cs-async"
            )
            assert ast_new.idempotent_replay is True
            aresumed = await acli.resume_execution("exec-1")
            assert aresumed["execution"]["status"] == "queued"

            aparked = await acli.submit_and_wait({"run_file": {}}, fetch_artifact="out.json", on_wait="return")
            assert aparked.status == "waiting_human" and aparked.wait_id == "w-park" and aparked.output is None
            with pytest.raises(ExecutionError) as a_err:
                await acli.submit_and_wait({"run_file": {}}, on_wait="raise")
            assert a_err.value.wait_id == "w-park"

            stream_mode["kind"] = "completed"
            adone = await acli.submit_and_wait({"run_file": {}}, fetch_artifact="out.json", on_wait="return")
            assert adone.status == "completed" and adone.output == {"ok": True}
            aonce_evs = [e async for e in acli.stream_events("exec-park", level="bodies", after=0, once=True)]
            assert [e.type for e in aonce_evs] == ["done"]

    asyncio.run(_run_async())
    async_requests = list(seen_requests)

    # Verify wire parameters independently for BOTH sync and async clients so neither can mask the other.
    for reqs, expected_idem, expected_csid, expected_resumes in (
        (sync_requests, "idem-1", "cs-1", [True, False]),
        (async_requests, "idem-replay", "cs-async", [False]),
    ):
        assert reqs and all(hdrs.get("authorization") == "Bearer tok-1" for _, _, hdrs, _ in reqs)
        waits_list_reqs = [url for m, url, _, _ in reqs if m == "GET" and url.startswith("/api/v1/waits?")]
        assert any(
            "status=active" in u
            and "execution_id=exec-1" in u
            and "session_id=sess-1" in u
            and "kind=approval" in u
            and "required_role=compliance" in u
            and "limit=25" in u
            for u in waits_list_reqs
        )
        waits_sse_reqs = [
            (url, hdrs) for m, url, hdrs, _ in reqs if m == "GET" and url.startswith("/api/v1/waits/events")
        ]
        assert any(
            "after=3" in u and "execution_id=exec-1" in u and "once=true" in u and hdrs.get("last-event-id") == "3"
            for u, hdrs in waits_sse_reqs
        )
        resolve_bodies = [
            json.loads(body)
            for m, url, _, body in reqs
            if m == "POST" and url == "/api/v1/waits/w-1/resolve" and body is not None
        ]
        for exp_res in expected_resumes:
            assert {"decision": "approved", "response": {"approved": True}, "resume": exp_res} in resolve_bodies
        steer_posts = [
            (hdrs, json.loads(body))
            for m, url, hdrs, body in reqs
            if m == "POST" and url == "/api/v1/executions/exec-1/steer" and body is not None
        ]
        assert any(
            hdrs.get("idempotency-key") == expected_idem
            and payload.get("body_text") == "Check totals."
            and payload.get("client_steer_id") == expected_csid
            for hdrs, payload in steer_posts
        )
        exec_once_urls = [url for m, url, _, _ in reqs if m == "GET" and "/api/v1/executions/exec-park/events" in url]
        assert any("once=true" in u for u in exec_once_urls)


def test_stream_waits_transport_error_and_timeout() -> None:
    """Verify sync and async stream_waits wrap httpx transport errors and enforce timeout_s."""

    def _err_handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    with PlatformClient("http://127.0.0.1:8765", transport=httpx.MockTransport(_err_handler)) as cli:
        with pytest.raises(ProvclientError, match="wait SSE stream request failed"):
            list(cli.stream_waits(once=True))

    async def _check_async_err() -> None:
        async with AsyncPlatformClient("http://127.0.0.1:8765", transport=httpx.MockTransport(_err_handler)) as acli:
            with pytest.raises(ProvclientError, match="wait SSE stream request failed"):
                _ = [e async for e in acli.stream_waits(once=True)]

    asyncio.run(_check_async_err())

    class _SlowStream(httpx.SyncByteStream):
        def __iter__(self):
            import time

            yield b'id: 1\nevent: wait_opened\ndata: {"wait_id":"w-1"}\n\n'
            time.sleep(0.08)
            yield b'id: 2\nevent: wait_opened\ndata: {"wait_id":"w-2"}\n\n'

    class _SlowAsyncStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'id: 1\nevent: wait_opened\ndata: {"wait_id":"w-1"}\n\n'
            await asyncio.sleep(0.08)
            yield b'id: 2\nevent: wait_opened\ndata: {"wait_id":"w-2"}\n\n'

    with PlatformClient(
        "http://127.0.0.1:8765",
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, stream=_SlowStream())),
    ) as cli:
        with pytest.raises(ProvclientError, match="exceeded timeout_s"):
            list(cli.stream_waits(timeout_s=0.02))

    async def _check_async_timeout() -> None:
        async with AsyncPlatformClient(
            "http://127.0.0.1:8765",
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, stream=_SlowAsyncStream())),
        ) as acli:
            with pytest.raises(ProvclientError, match="exceeded timeout_s"):
                _ = [e async for e in acli.stream_waits(timeout_s=0.02)]

    asyncio.run(_check_async_timeout())


def test_stage2c2_async_client_end_to_end_against_real_provui_app(tmp_path: Path) -> None:
    """Exercise Stage 2C-2 provclient methods end-to-end against a real provui FastAPI app over ASGITransport."""
    users_path = tmp_path / "users.yaml"
    users_path.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "bob",
                        "password_hash": hash_password("bob-pass-secret-999"),
                        "actor": "bob@acme.example",
                        "org": "acme",
                        "roles": ["researcher", "systems", "compliance"],
                    },
                    {
                        "id": "exec_viewer",
                        "password_hash": hash_password("viewer-pass-secret-999"),
                        "actor": "viewer@acme.example",
                        "org": "acme",
                        "roles": ["executive"],
                    },
                ]
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(store_root)}},
                "schemes": {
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
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    cat = Catalog.open(YamlConfig(cfg_path, writable=True), cache_root=tmp_path / "cache")
    proj_uri = "project://acme/ops/staging/vendor"
    exp_uri = "experiment://acme/ops/staging/vendor/online"
    app_uri = "app://acme/ops/staging/vendor/portal"
    write_project(cat, proj_uri, ProjectManifest(kind="service", description="Vendor ops", default_experiment=exp_uri))
    write_experiment(
        cat,
        exp_uri,
        Experiment(kind="agent-eval", description="Online", project=proj_uri),
        message="seed exp",
    )
    app_schema = {
        "type": "object",
        "required": ["vendor"],
        "properties": {"vendor": {"type": "string", "title": "Vendor"}},
        "additionalProperties": False,
    }
    write_app(
        cat,
        app_uri,
        AppManifest(
            name="portal",
            description="Vendor portal",
            status="active",
            default_experiment=exp_uri,
            surfaces=("react_app", "api"),
            input_schema=app_schema,
            ui_doc='# Start Portal\n\n<Field name="vendor" label="Vendor Name" />',
        ),
    )

    ev_db = tmp_path / "evidence.db"
    SqliteStore(ev_db, create=True)
    exec_db = tmp_path / "executions.db"
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    exec_logs_dir = tmp_path / "executions"
    exec_logs_dir.mkdir()
    exec_store = SqliteExecutionStore(exec_db)

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ev_log = exec_logs_dir / "exec-e2e-live.stream.jsonl"
    ev_log.write_text(
        json.dumps({"n": 1, "type": "text", "text": "Evaluating invoice batch"}) + "\n",
        encoding="utf-8",
    )

    wait_schema = {
        "type": "object",
        "required": ["approved"],
        "properties": {
            "approved": {"type": "boolean", "title": "Approve?"},
            "comment": {"type": "string"},
        },
        "additionalProperties": False,
    }
    wait_ui_doc = '<Callout kind="warning">Check totals</Callout>\n<Confirm name="approved" />'
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-e2e-wait",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            run_ids=("run-e2e-wait",),
            requested_by="alice@acme.example",
            metadata={"session_id": "sess-e2e"},
            started_at=now_iso,
        )
    )
    exec_store.acquire_lease("exec-e2e-wait", attempt_id="att-2", worker_node_id="n1")
    exec_store.open_wait(
        WaitRecord(
            wait_id="w-e2e-1",
            execution_id="exec-e2e-wait",
            attempt_id="att-2",
            fencing_epoch=1,
            run_id="run-e2e-wait",
            step_seq=1,
            wait_key="policy:export",
            kind="approval",
            status="active",
            prompt_text="Approve invoice export?",
            response_schema_json=json.dumps(wait_schema),
            context_json=json.dumps({"rows": [{"vendor": "Acme", "amount": 99}]}),
            ui_doc_text=wait_ui_doc,
            ui_doc_ast_json=json.dumps(compile_ui_doc(wait_ui_doc, schema=wait_schema)),
            required_roles_json=json.dumps(["compliance"]),
            forbid_self_approval=True,
            requested_by_principal_id="alice",
            requested_by_actor="alice@acme.example",
            deadline_at=(datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
    )
    exec_store.park_execution(
        "exec-e2e-wait",
        target_status="waiting_human",
        active_wait_id="w-e2e-1",
        fencing_epoch=1,
    )

    app = _build_app_from_config(
        AppConfig(
            catalog_config=str(cfg_path),
            catalog_writable=True,
            catalog_cache=tmp_path / "cache",
            evidence_db=ev_db,
            executions_db=exec_db,
            runs_root=runs_root,
            users_file=users_path,
            session_secret="stage2c2-e2e-secret-0123456789abcdef",
        )
    )

    class _NoBodiesForViewerBroker(AllowAllBroker):
        def decide_action(self, req: ActionRequest) -> Any:
            grant = super().decide_action(req)
            if req.principal.id == "exec_viewer" and req.action == "evidence.bodies":
                from dataclasses import replace

                return replace(grant, decision="deny", reason="bodies restricted for executive viewer")
            return grant

    app.state.broker = _NoBodiesForViewerBroker()

    async def _exercise() -> None:
        async with app.router.lifespan_context(app):
            # Seed the live running execution after lifespan startup reconciliation.
            exec_store.upsert(
                ExecutionHandle(
                    execution_id="exec-e2e-live",
                    kind="single_run",
                    orchestrator_name="local_process",
                    topology="subprocess",
                    status="running",
                    run_ids=("run-e2e-live",),
                    requested_by="alice@acme.example",
                    event_log_path=str(ev_log),
                    metadata={"session_id": "sess-e2e"},
                    started_at=now_iso,
                )
            )
            exec_store.acquire_lease("exec-e2e-live", attempt_id="att-1", worker_node_id="n1")
            transport = httpx.ASGITransport(app=app)
            async with AsyncPlatformClient("http://provui.local", transport=transport) as bob:
                await bob.login("bob", "bob-pass-secret-999")
                summary = await bob.get_app(app_uri)
                assert summary.input_schema == app_schema
                assert summary.ui_doc is not None and '<Field name="vendor"' in summary.ui_doc
                assert summary.ui_doc_ast is not None and summary.ui_doc_ast["version"] == 1
                assert any(n.get("type") == "field" and n.get("name") == "vendor" for n in summary.ui_doc_ast["nodes"])

                waits = await bob.list_waits(status="active", required_role="compliance", session_id="sess-e2e")
                assert [w.wait_id for w in waits] == ["w-e2e-1"]

                detail = await bob.get_wait("w-e2e-1")
                assert detail.wait.wait_id == "w-e2e-1" and detail.wait.ui_doc_ast is not None
                assert detail.wait.bodies_redacted is False

                opened_evs = [e async for e in bob.stream_waits(after=0, execution_id="exec-e2e-wait", once=True)]
                assert len(opened_evs) == 1
                assert opened_evs[0].type == "wait_opened" and opened_evs[0].event_id is not None
                assert opened_evs[0].data["payload"]["kind"] == "approval"
                opened_seq = opened_evs[0].event_id

                # stream_events(..., once=True) on a live running execution returns current frames without hanging!
                live_snap = [e async for e in bob.stream_events("exec-e2e-live", level="bodies", once=True)]
                assert [e.type for e in live_snap] == ["text"]
                assert live_snap[0].data["text"] == "Evaluating invoice batch"

                # Resolve wait (resume=False), then verify 409 ConflictError + Last-Event-ID replay + resume_execution!
                resolved = await bob.resolve_wait(
                    "w-e2e-1",
                    {"approved": True, "comment": "Verified"},
                    decision="approved",
                    resume=False,
                )
                assert resolved.resolved is True and resolved.resumed is False and resolved.wait.status == "approved"

                with pytest.raises(ConflictError) as conflict_exc:
                    await bob.resolve_wait("w-e2e-1", {"approved": False}, decision="rejected")
                assert conflict_exc.value.status_code == 409
                assert isinstance(conflict_exc.value.detail, dict)
                assert conflict_exc.value.detail["status"] == "approved"

                replayed_evs = [
                    e async for e in bob.stream_waits(last_event_id=opened_seq, execution_id="exec-e2e-wait", once=True)
                ]
                assert [e.type for e in replayed_evs] == ["wait_resolved"]
                assert replayed_evs[0].data["payload"]["decision"] == "approved"

                resumed = await bob.resume_execution("exec-e2e-wait")
                assert resumed["execution"]["status"] in {"queued", "running"}

                # Steer: 201 create -> 200 idempotent replay -> 409 conflict -> list_steer.
                st1 = await bob.steer_execution("exec-e2e-live", "Check EMEA rows.", idempotency_key="idem-e2e-1")
                assert st1.idempotent_replay is False and st1.seq == 1
                st2 = await bob.steer_execution("exec-e2e-live", "Check EMEA rows.", idempotency_key="idem-e2e-1")
                assert st2.idempotent_replay is True and st2.steer_id == st1.steer_id
                with pytest.raises(ConflictError) as st_conf:
                    await bob.steer_execution("exec-e2e-live", "Different text.", idempotency_key="idem-e2e-1")
                assert st_conf.value.status_code == 409
                listed_steers = await bob.list_steer("exec-e2e-live")
                assert len(listed_steers) == 1 and listed_steers[0].body_text == "Check EMEA rows."

            # Executive viewer without evidence.bodies sees bodies_redacted=True on list_steer & get_wait!
            async with AsyncPlatformClient("http://provui.local", transport=transport) as viewer:
                await viewer.login("exec_viewer", "viewer-pass-secret-999")
                v_steers = await viewer.list_steer("exec-e2e-live")
                assert len(v_steers) == 1
                assert v_steers[0].bodies_redacted is True and v_steers[0].body_text is None
                v_wait = await viewer.get_wait("w-e2e-1")
                assert v_wait.wait.bodies_redacted is True and v_wait.wait.prompt_text is None

    asyncio.run(_exercise())
