"""Regression tests for PR 6 provclient eager validation on stream_events and submit_and_wait."""

from __future__ import annotations

import asyncio

import httpx
import pytest
from provclient import AsyncPlatformClient, PlatformClient


def test_sync_and_async_provclient_eager_validation() -> None:
    """stream_events and submit_and_wait validate args eagerly before sending any HTTP request."""
    calls: list[str] = []

    def _fail_transport(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        raise AssertionError(f"unexpected HTTP call: {request.method} {request.url}")

    sync_client = PlatformClient("http://127.0.0.1:8765", transport=httpx.MockTransport(_fail_transport))
    try:
        # stream_events raises on call (without calling next())
        with pytest.raises(ValueError):
            sync_client.stream_events("bad/exec-id")
        with pytest.raises(ValueError):
            sync_client.stream_events("exec-1", level="bogus")
        with pytest.raises(ValueError):
            sync_client.stream_events("exec-1", timeout_s=-1.0)

        # submit_and_wait validates level, timeout_s, fetch_artifact BEFORE submit_run
        with pytest.raises(ValueError):
            sync_client.submit_and_wait({"run_file": {}}, level="bogus")
        with pytest.raises(ValueError):
            sync_client.submit_and_wait({"run_file": {}}, timeout_s=0.0)
        with pytest.raises(ValueError):
            sync_client.submit_and_wait({"run_file": {}}, fetch_artifact="../escape.txt")
    finally:
        sync_client.close()

    async def _check_async() -> None:
        async_client = AsyncPlatformClient("http://127.0.0.1:8765", transport=httpx.MockTransport(_fail_transport))
        try:
            with pytest.raises(ValueError):
                async_client.stream_events("bad/exec-id")
            with pytest.raises(ValueError):
                async_client.stream_events("exec-1", level="bogus")
            with pytest.raises(ValueError):
                async_client.stream_events("exec-1", timeout_s=-1.0)

            with pytest.raises(ValueError):
                await async_client.submit_and_wait({"run_file": {}}, level="bogus")
            with pytest.raises(ValueError):
                await async_client.submit_and_wait({"run_file": {}}, timeout_s=0.0)
            with pytest.raises(ValueError):
                await async_client.submit_and_wait({"run_file": {}}, fetch_artifact="../escape.txt")
        finally:
            await async_client.aclose()

    asyncio.run(_check_async())
    assert calls == []
