"""Regression tests for PR 7 provclient client hardening."""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from provclient import AsyncPlatformClient, PlatformClient, ProvclientError


def test_provclient_bounds_malformed_json_nonlist_runs_and_transport_errors() -> None:
    """Verify sync/async bounds validation, JSON/transport error wrapping, non-list runs guard, and SSE timeout."""

    def _handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if path == "/api/v1/runs" and req.method == "GET":
            return httpx.Response(200, json={"runs": "not-a-list"})
        if path == "/api/v1/sessions/sess-1/runs":
            return httpx.Response(200, json={"runs": 42})
        if path == "/api/v1/executions/badjson":
            return httpx.Response(200, content=b"{not-json", headers={"content-type": "application/json"})
        if path == "/api/v1/executions/listjson":
            return httpx.Response(200, json=[1, 2, 3])
        if path == "/api/v1/executions/neterr":
            raise httpx.ConnectError("connection refused", request=req)
        if path == "/api/v1/executions/sse-err/events":
            raise httpx.ReadError("broken pipe", request=req)
        if path == "/api/v1/executions/sse-slow/events":
            body = (
                "id: 1\ndata: "
                + json.dumps({"type": "step", "n": 1})
                + "\n\n"
                + "id: 2\ndata: "
                + json.dumps({"type": "done", "n": 2, "status": "completed"})
                + "\n\n"
            )
            return httpx.Response(200, content=body.encode("utf-8"), headers={"content-type": "text/event-stream"})
        if path == "/api/v1/executions/reconcile":
            return httpx.Response(200, json={"reconciled": [], "count": 0})
        return httpx.Response(404, json={"detail": "not found"})

    with PlatformClient("http://test.local", transport=httpx.MockTransport(_handler)) as cli:
        assert cli.list_runs() == []
        assert cli.list_session_runs("sess-1") == []
        assert cli.reconcile_executions() == {"reconciled": [], "count": 0}

        # Client-side bounds validation for limit, max_bytes, and timeout_s
        for bad_limit in (0, 501, True, "10"):
            with pytest.raises(ValueError, match="limit"):
                cli.list_runs(limit=bad_limit)  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="limit"):
                cli.list_session_runs("sess-1", limit=bad_limit)  # type: ignore[arg-type]
        for bad_max in (63, 1_048_577, False):
            with pytest.raises(ValueError, match="max_bytes"):
                cli.get_output("run-20260101T000000Z-11111111", "response.txt", max_bytes=bad_max)
        for bad_to in (0, -1.0, float("nan"), float("inf"), True):
            with pytest.raises(ValueError, match="timeout_s"):
                list(cli.stream_events("sse-slow", timeout_s=bad_to))  # type: ignore[arg-type]

        # Malformed JSON, non-object JSON, transport errors, and SSE transport errors wrap as ProvclientError
        with pytest.raises(ProvclientError, match="invalid JSON"):
            cli.get_execution("badjson")
        with pytest.raises(ProvclientError, match="expected JSON object"):
            cli.get_execution("listjson")
        with pytest.raises(ProvclientError, match="HTTP request failed"):
            cli.get_execution("neterr")
        with pytest.raises(ProvclientError, match="SSE stream request failed"):
            list(cli.stream_events("sse-err"))

        # Wall-clock SSE timeout fires cleanly when deadline elapses during iteration
        import provclient.client as _cc

        ticks = iter([100.0, 100.5, 102.0])
        orig_mono = _cc.time.monotonic
        _cc.time.monotonic = lambda: next(ticks)
        try:
            with pytest.raises(ProvclientError, match="exceeded timeout_s"):
                list(cli.stream_events("sse-slow", timeout_s=1.0))
        finally:
            _cc.time.monotonic = orig_mono

    async def _check_async() -> None:
        async with AsyncPlatformClient("http://test.local", transport=httpx.MockTransport(_handler)) as acli:
            assert await acli.list_runs() == []
            assert await acli.list_session_runs("sess-1") == []
            assert await acli.reconcile_executions() == {"reconciled": [], "count": 0}
            with pytest.raises(ProvclientError, match="HTTP request failed"):
                await acli.get_execution("neterr")
            with pytest.raises(ProvclientError, match="SSE stream request failed"):
                async for _ in acli.stream_events("sse-err"):
                    pass
            ticks_a = iter([200.0, 200.5, 202.0])
            orig_mono_a = _cc.time.monotonic
            _cc.time.monotonic = lambda: next(ticks_a)
            try:
                with pytest.raises(ProvclientError, match="exceeded timeout_s"):
                    async for _ in acli.stream_events("sse-slow", timeout_s=1.0):
                        pass
            finally:
                _cc.time.monotonic = orig_mono_a

    asyncio.run(_check_async())
