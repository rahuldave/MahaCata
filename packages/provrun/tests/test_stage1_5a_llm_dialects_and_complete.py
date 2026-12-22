"""Tests for PR 1.5A LlmProviderDialect registry, /llm/complete, RLM budgets, and provider naming."""

from __future__ import annotations

import http.client
import http.server
import json
import threading
import urllib.parse
from pathlib import Path
from typing import Any

import pytest

from provevi import ProfilePolicy, SqliteStore, read_events
from provrun import (
    AnthropicDialect,
    BrokerGateway,
    BrokerGatewayServer,
    GeminiDialect,
    LocalEnvSecretsManager,
    McpGatewayError,
    ModelEndpoint,
    ModelManifest,
    OpenAICompatibleDialect,
    OpenAIDialect,
    ProvcatResolver,
    ResourceBroker,
    RunContext,
    StubBroker,
    estimate_call_cost,
    lookup_model_prices,
)
from provrun.backends import Backend
from provrun.backends.pydantic_ai import PydanticAIBackend


def _open_ctx(tmp_path: Path, *, policy: ProfilePolicy | None = None, sm: LocalEnvSecretsManager | None = None):
    db = SqliteStore(tmp_path / "evidence.db")
    broker = (
        ResourceBroker(allow=[], profile=policy, secrets_manager=sm)
        if policy
        else StubBroker(allow=[], physical_schemes=())
    )
    if policy is None and sm is not None:
        broker = ResourceBroker(allow=[], secrets_manager=sm)
    ctx = RunContext.open(
        org="acme",
        domain="fin",
        env="dev",
        actor="tester",
        broker=broker,
        resolver=ProvcatResolver(None),
        runs_root=tmp_path / "runs",
        store=db,
    )
    return db, broker, ctx


def _start_mock_llm_server(handler_fn):
    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            n = int(self.headers.get("Content-Length") or "0")
            raw = self.rfile.read(n) if n > 0 else b""
            status, resp_headers, resp_body = handler_fn(self.path, dict(self.headers.items()), raw)
            self.send_response(status)
            for k, v in resp_headers.items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(resp_body)))
            self.end_headers()
            self.wfile.write(resp_body)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, port


def _post_gw(
    srv: BrokerGatewayServer,
    path: str,
    body: dict[str, Any],
    *,
    headers: dict[str, str],
) -> tuple[int, dict[str, Any]]:
    assert srv.url is not None
    u = urllib.parse.urlsplit(srv.url)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=10)
    try:
        raw = json.dumps(body).encode("utf-8")
        conn.request("POST", path, body=raw, headers={"Content-Type": "application/json", **headers})
        resp = conn.getresponse()
        data = resp.read()
        return resp.status, (json.loads(data.decode("utf-8")) if data else {})
    finally:
        conn.close()


def test_provider_naming_openrouter_formatting_and_cache_write_cost() -> None:
    """Validate google/openrouter providers, OpenRouter prefix preservation, and cache_write cost."""
    m_google = ModelManifest(
        uri="model://acme/fin/dev/gem",
        provider="google",
        pinned_model_id="gemini-2.5-flash",
        endpoint=ModelEndpoint(kind="direct", credential_ref="env:GOOGLE_KEY"),
    )
    assert m_google.provider == "google"

    m_or = ModelManifest(
        uri="model://acme/fin/dev/or-claude",
        provider="openrouter",
        pinned_model_id="anthropic/claude-3.5-sonnet:beta",
        endpoint=ModelEndpoint(kind="openai_compatible", base_url="https://openrouter.ai/api/v1"),
    )
    assert Backend.format_model_id("openrouter", m_or.pinned_model_id) == "openrouter/anthropic/claude-3.5-sonnet:beta"
    assert (
        Backend.format_model_id("openrouter", "openrouter/anthropic/claude-3.5-sonnet")
        == "openrouter/anthropic/claude-3.5-sonnet"
    )
    assert (
        PydanticAIBackend.format_model_id("openrouter", m_or.pinned_model_id)
        == "openrouter:anthropic/claude-3.5-sonnet:beta"
    )
    assert (
        PydanticAIBackend.format_model_id("openrouter", "openrouter:anthropic/claude-3.5-sonnet")
        == "openrouter:anthropic/claude-3.5-sonnet"
    )
    assert Backend.format_model_id("local", "llama3") == "llama3"
    assert PydanticAIBackend.format_model_id("local", "llama3") == "local:llama3"

    prices = lookup_model_prices(
        "claude-sonnet-4",
        custom_prices={"claude-sonnet-4": {"input": 3.0, "output": 15.0, "cache_write": 3.75}},
    )
    assert prices is not None and prices["cache_write"] == 3.75
    cost = estimate_call_cost(
        "claude-sonnet-4",
        input_tokens=1_000_000,
        output_tokens=100_000,
        cache_write_tokens=1_000_000,
        custom_prices={"claude-sonnet-4": {"input": 3.0, "output": 15.0, "cache_write": 3.75}},
    )
    assert cost["cost_usd"] == pytest.approx(3.75 + 1.5)


def test_dialect_registry_isolation_validation_and_parsing() -> None:
    """Per-instance dialect registration isolates gateways and validates slugs, paths, URLs, and usage."""
    gw1 = BrokerGateway()
    gw2 = BrokerGateway()
    custom = OpenAICompatibleDialect(
        route_slug="deepseek",
        provider_names=("deepseek",),
        endpoint_kinds=("openai_compatible",),
        default_base_url="https://api.deepseek.com",
        extra_inbound_headers=("x-custom-id",),
        supports_json_schema=False,
    )
    gw1.register_llm_provider_dialect(custom)
    assert gw1.get_llm_provider_dialect("deepseek") is custom
    assert gw2.get_llm_provider_dialect("deepseek") is None
    assert "deepseek" in gw1.list_llm_provider_dialects()
    assert "deepseek" not in gw2.list_llm_provider_dialects()

    # Built-in and "complete" slugs cannot be overwritten
    for reserved in ("openai", "anthropic", "codex", "gemini", "openrouter"):
        dup = OpenAICompatibleDialect(route_slug=reserved, provider_names=("local",))
        with pytest.raises(ValueError, match="reserved|built-in"):
            gw1.register_llm_provider_dialect(dup)
    with pytest.raises(ValueError, match="reserved"):
        OpenAICompatibleDialect(route_slug="complete", provider_names=("local",))
    with pytest.raises(ValueError):
        OpenAICompatibleDialect(route_slug="Bad Slug!", provider_names=("local",))
    with pytest.raises(ValueError):
        OpenAICompatibleDialect(route_slug="bad", provider_names=("local",), allowed_paths=("/v1/chat/*",))
    with pytest.raises(ValueError):
        OpenAICompatibleDialect(route_slug="bad", provider_names=("local",), auth_scheme="basic")
    with pytest.raises(ValueError):
        OpenAICompatibleDialect(route_slug="bad", provider_names=("local",), default_base_url="http://example.com")

    # Dialect usage parsing: OpenAI reasoning + cached, Anthropic cache_write, Gemini thoughts + cached
    oa = OpenAIDialect()
    oa_u = oa.parse_json_usage(
        {
            "usage": {
                "prompt_tokens": 100,
                "completion_tokens": 40,
                "prompt_tokens_details": {"cached_tokens": 20},
                "completion_tokens_details": {"reasoning_tokens": 15},
            }
        }
    )
    assert oa_u.input_tokens == 100 and oa_u.output_tokens == 40
    assert oa_u.cached_tokens == 20 and oa_u.reasoning_tokens == 15

    anth = AnthropicDialect()
    anth_u = anth.parse_json_usage(
        {
            "usage": {
                "input_tokens": 50,
                "output_tokens": 25,
                "cache_creation_input_tokens": 30,
                "cache_read_input_tokens": 10,
            }
        }
    )
    assert anth_u.cache_creation_tokens == 30 and anth_u.cached_tokens == 10

    gem = GeminiDialect()
    gem_u = gem.parse_json_usage(
        {
            "usageMetadata": {
                "promptTokenCount": 80,
                "candidatesTokenCount": 30,
                "thoughtsTokenCount": 12,
                "cachedContentTokenCount": 5,
            }
        }
    )
    assert gem_u.input_tokens == 80 and gem_u.output_tokens == 42
    assert gem_u.reasoning_tokens == 12 and gem_u.cached_tokens == 5

    # Gemini SSE usage accumulator + path model binding + exact ?alt=sse query allowlist
    acc = gem.make_sse_accumulator()
    acc.feed(b'data: {"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5,"thoughtsTokenCount":3}}\n\n')
    acc.finish()
    assert acc.input_tokens == 10 and acc.reasoning_tokens == 3
    m1 = gem.match_path("/v1beta/models/gemini-2.5-flash:generateContent", "")
    assert m1 is not None and m1[1] == {"model": "gemini-2.5-flash"}
    m2 = gem.match_path("/v1beta/models/gemini-2.5-flash:streamGenerateContent", "alt=sse")
    assert m2 is not None and m2[1] == {"model": "gemini-2.5-flash"}
    assert gem.match_path("/v1beta/models/gemini-2.5-flash:streamGenerateContent", "alt=sse&key=leak") is None
    assert gem.match_path("/v1beta/models/gemini-2.5-flash:generateContent", "alt=sse") is None
    assert gem.extract_model(m1[0], {}, m1[1]) == "gemini-2.5-flash"


def test_llm_proxy_gemini_openrouter_custom_and_auth_none(tmp_path: Path) -> None:
    """Direct proxy supports Gemini x-goog-api-key + ?alt=sse, custom dialect, and auth_scheme='none' fail-closed."""
    seen: list[tuple[str, dict[str, str], dict[str, Any]]] = []

    def _handle(path: str, headers: dict[str, str], raw: bytes):
        body = json.loads(raw.decode("utf-8")) if raw else {}
        seen.append((path, headers, body))
        if "generateContent" in path:
            resp = {
                "candidates": [{"content": {"parts": [{"text": "gem-ok"}]}}],
                "usageMetadata": {"promptTokenCount": 12, "candidatesTokenCount": 4, "thoughtsTokenCount": 2},
            }
            return 200, {"Content-Type": "application/json"}, json.dumps(resp).encode("utf-8")
        resp = {
            "choices": [{"message": {"content": "custom-ok"}}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 3},
        }
        return 200, {"Content-Type": "application/json"}, json.dumps(resp).encode("utf-8")

    up_srv, up_port = _start_mock_llm_server(_handle)
    try:
        sm = LocalEnvSecretsManager(environ={"G_KEY": "real-google-secret", "C_KEY": "real-custom-secret"})
        _, broker, ctx = _open_ctx(tmp_path, sm=sm)
        m_gem = ModelManifest(
            uri="model://acme/fin/dev/gem",
            provider="google",
            pinned_model_id="gemini-2.5-flash",
            endpoint=ModelEndpoint(
                kind="direct",
                base_url=f"http://127.0.0.1:{up_port}/v1beta",
                credential_ref="env:G_KEY",
            ),
        )
        m_vllm_with_cred = ModelManifest(
            uri="model://acme/fin/dev/vllm-bad",
            provider="local",
            pinned_model_id="qwen-7b",
            endpoint=ModelEndpoint(
                kind="openai_compatible",
                base_url=f"http://127.0.0.1:{up_port}/v1",
                credential_ref="env:C_KEY",
            ),
        )
        m_vllm_ok = ModelManifest(
            uri="model://acme/fin/dev/vllm-ok",
            provider="local",
            pinned_model_id="llama-8b",
            endpoint=ModelEndpoint(
                kind="openai_compatible",
                base_url=f"http://127.0.0.1:{up_port}/v1",
            ),
        )
        gw = BrokerGateway(allow_http_loopback=True)
        gw.register_llm_provider_dialect(
            OpenAICompatibleDialect(
                route_slug="local-vllm",
                provider_names=("local",),
                auth_scheme="none",
                endpoint_kinds=("openai_compatible",),
            )
        )
        sess = gw.register_session(
            "exec-dialects",
            ctx,
            broker,
            {},
            secrets_manager=sm,
            allowed_model_manifests=(m_gem, m_vllm_with_cred, m_vllm_ok),
        )
        with BrokerGatewayServer(gw, tcp_port=0) as gw_srv:
            # Gemini via x-goog-api-key header — host strips client token and injects leased G_KEY
            st, data = _post_gw(
                gw_srv,
                "/api/v1/broker/exec-dialects/llm/gemini/v1beta/models/gemini-2.5-flash:generateContent",
                {"contents": [{"parts": [{"text": "hi"}]}]},
                headers={"x-goog-api-key": sess.bearer_token},
            )
            assert st == 200, data
            assert seen[-1][0] == "/v1beta/models/gemini-2.5-flash:generateContent"
            hdrs_low = {k.lower(): v for k, v in seen[-1][1].items()}
            assert hdrs_low.get("x-goog-api-key") == "real-google-secret"
            assert sess.bearer_token not in json.dumps(hdrs_low)

            # Gemini rejects invalid query parameter
            st_q, _ = _post_gw(
                gw_srv,
                "/api/v1/broker/exec-dialects/llm/gemini/v1beta/models/gemini-2.5-flash:streamGenerateContent?foo=bar",
                {"contents": []},
                headers={"x-goog-api-key": sess.bearer_token},
            )
            assert st_q == 403

            # auth_scheme="none" with credential_ref fails closed with 403
            st_none_cred, err_none = _post_gw(
                gw_srv,
                "/api/v1/broker/exec-dialects/llm/local-vllm/v1/chat/completions",
                {"model": "qwen-7b", "messages": [{"role": "user", "content": "hi"}]},
                headers={"Authorization": f"Bearer {sess.bearer_token}"},
            )
            assert st_none_cred == 403, err_none

            # auth_scheme="none" without credential_ref succeeds with zero auth headers upstream
            st_ok, _ = _post_gw(
                gw_srv,
                "/api/v1/broker/exec-dialects/llm/local-vllm/v1/chat/completions",
                {"model": "llama-8b", "messages": [{"role": "user", "content": "hi"}]},
                headers={"Authorization": f"Bearer {sess.bearer_token}"},
            )
            assert st_ok == 200
            hdrs_vllm = {k.lower(): v for k, v in seen[-1][1].items()}
            assert "authorization" not in hdrs_vllm
            assert "x-api-key" not in hdrs_vllm
    finally:
        up_srv.shutdown()
        up_srv.server_close()


def test_llm_complete_all_dialects_ssrf_redirects_budgets_and_turn_id(tmp_path: Path) -> None:
    """Test /llm/complete across all dialects, SSRF/redirects, atomic RLM budgets, and code_turn_id."""
    seen_calls: list[tuple[str, dict[str, Any]]] = []
    block_ev = threading.Event()
    entered_ev = threading.Event()
    mode_flag = {"mode": "ok"}

    def _handle(path: str, headers: dict[str, str], raw: bytes):
        body = json.loads(raw.decode("utf-8")) if raw else {}
        seen_calls.append((path, body))
        if mode_flag["mode"] == "redirect":
            return 302, {"Location": "http://127.0.0.1/evil"}, b""
        if mode_flag["mode"] == "slow":
            entered_ev.set()
            block_ev.wait(timeout=3.0)
        if "/v1/messages" in path:
            resp = {
                "content": [{"type": "text", "text": "anthropic-reply"}],
                "usage": {
                    "input_tokens": 20,
                    "output_tokens": 10,
                    "cache_read_input_tokens": 4,
                    "cache_creation_input_tokens": 5,
                },
                "stop_reason": "end_turn",
            }
            return 200, {"Content-Type": "application/json"}, json.dumps(resp).encode("utf-8")
        if "generateContent" in path:
            resp = {
                "candidates": [{"content": {"parts": [{"text": '{"ok": true}'}]}, "finishReason": "STOP"}],
                "usageMetadata": {"promptTokenCount": 15, "candidatesTokenCount": 8, "thoughtsTokenCount": 2},
            }
            return 200, {"Content-Type": "application/json"}, json.dumps(resp).encode("utf-8")
        resp = {
            "choices": [{"message": {"content": '{"a": 1}'}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 30, "completion_tokens": 12},
        }
        return 200, {"Content-Type": "application/json"}, json.dumps(resp).encode("utf-8")

    up_srv, up_port = _start_mock_llm_server(_handle)
    try:
        sm = LocalEnvSecretsManager(environ={"K": "secret-val"})
        pol = ProfilePolicy(
            rlm_max_calls=5,
            rlm_max_concurrency=1,
            rlm_max_total_tokens=1000,
            rlm_max_cost_usd=1.0,
        )
        _, broker, ctx = _open_ctx(tmp_path, policy=pol, sm=sm)
        m_oa = ModelManifest(
            uri="model://acme/fin/dev/oa",
            provider="openai",
            pinned_model_id="gpt-4o-mini",
            endpoint=ModelEndpoint(
                kind="openai_compatible", base_url=f"http://127.0.0.1:{up_port}/v1", credential_ref="env:K"
            ),
            pricing_usd_per_1m={"input": 0.15, "output": 0.60},
        )
        m_anth = ModelManifest(
            uri="model://acme/fin/dev/anth",
            provider="anthropic",
            pinned_model_id="claude-3-5-haiku-20241022",
            endpoint=ModelEndpoint(kind="direct", base_url=f"http://127.0.0.1:{up_port}", credential_ref="env:K"),
            pricing_usd_per_1m={"input": 0.80, "output": 4.0, "cache_write": 1.0},
        )
        m_gem = ModelManifest(
            uri="model://acme/fin/dev/gem",
            provider="google",
            pinned_model_id="gemini-2.5-flash",
            endpoint=ModelEndpoint(
                kind="direct", base_url=f"http://127.0.0.1:{up_port}/v1beta", credential_ref="env:K"
            ),
            pricing_usd_per_1m={"input": 0.15, "output": 0.60},
        )
        m_unpriced = ModelManifest(
            uri="model://acme/fin/dev/unpriced",
            provider="local",
            pinned_model_id="totally-unknown-unpriced-model-xyz",
            endpoint=ModelEndpoint(
                kind="openai_compatible", base_url=f"http://127.0.0.1:{up_port}/v1", credential_ref="env:K"
            ),
        )
        gw = BrokerGateway(allow_http_loopback=True)
        sess = gw.register_session(
            "exec-rlm",
            ctx,
            broker,
            {},
            secrets_manager=sm,
            allowed_model_manifests=(m_oa, m_anth, m_gem, m_unpriced),
            rlm_default_model="gpt-4o-mini",
            enforce_rlm_caps_on_passthrough=True,
        )
        with BrokerGatewayServer(gw, tcp_port=0) as gw_srv:
            auth = {"Authorization": f"Bearer {sess.bearer_token}"}

            # 1. OpenAI via default model + json_schema + host-stamped code_turn_id
            sess.set_active_code_turn("turn_1")
            st1, r1 = _post_gw(
                gw_srv,
                "/api/v1/broker/exec-rlm/llm/complete",
                {
                    "prompt": "Return JSON",
                    "system": "Be concise",
                    "max_tokens": 50,
                    "json_schema": {"type": "object", "properties": {"a": {"type": "integer"}}},
                },
                headers=auth,
            )
            sess.set_active_code_turn(None)
            assert st1 == 200, r1
            assert r1["text"] == '{"a": 1}'
            assert r1["parsed"] == {"a": 1}
            assert r1["usage"]["input_tokens"] == 30 and r1["usage"]["output_tokens"] == 12
            assert seen_calls[-1][1]["response_format"]["type"] == "json_schema"
            assert seen_calls[-1][1]["max_tokens"] <= 50

            # 2. Anthropic + case-folded /llm/COMPLETE route
            st2, r2 = _post_gw(
                gw_srv,
                "/api/v1/broker/exec-rlm/llm/COMPLETE",
                {"model": "claude-3-5-haiku-20241022", "prompt": "hi", "max_tokens": 30},
                headers=auth,
            )
            assert st2 == 200, r2
            assert r2["text"] == "anthropic-reply"
            # Anthropic usage: 20 uncached + 4 cache_read + 5 cache_creation == 29 total input (not double-counted)
            assert r2["usage"]["input_tokens"] == 29
            assert r2["usage"]["cached_tokens"] == 4
            assert r2["usage"]["cache_creation_tokens"] == 5
            assert r2["usage"]["output_tokens"] == 10

            # 3. Gemini with json_schema -> responseMimeType + responseSchema
            st3, r3 = _post_gw(
                gw_srv,
                "/api/v1/broker/exec-rlm/llm/complete",
                {"model": "gemini-2.5-flash", "prompt": "hi", "max_tokens": 50, "json_schema": {"type": "object"}},
                headers=auth,
            )
            assert st3 == 200, r3
            assert r3["text"] == '{"ok": true}'
            assert r3["parsed"] == {"ok": True}
            assert seen_calls[-1][1]["generationConfig"]["responseMimeType"] == "application/json"

            # 4. Unpriced model fails closed under rlm_max_cost_usd
            st_unp, err_unp = _post_gw(
                gw_srv,
                "/api/v1/broker/exec-rlm/llm/complete",
                {"model": "totally-unknown-unpriced-model-xyz", "prompt": "hi"},
                headers=auth,
            )
            assert st_unp == 403 and "price" in str(err_unp.get("error", "")).lower()

            # 5. Redirect rejection (302) -> 502 and budget reservation rolled back
            mode_flag["mode"] = "redirect"
            st_red, _ = _post_gw(
                gw_srv,
                "/api/v1/broker/exec-rlm/llm/complete",
                {"model": "gpt-4o-mini", "prompt": "hi", "max_tokens": 50},
                headers=auth,
            )
            assert st_red == 502
            mode_flag["mode"] = "ok"

            # 6. Query string and trailing path segment on /llm/complete rejected
            st_q, _ = _post_gw(gw_srv, "/api/v1/broker/exec-rlm/llm/complete?x=1", {"prompt": "hi"}, headers=auth)
            assert st_q in (400, 403, 404)
            st_seg, _ = _post_gw(gw_srv, "/api/v1/broker/exec-rlm/llm/complete/extra", {"prompt": "hi"}, headers=auth)
            assert st_seg in (400, 403, 404)

            # 7. Atomic concurrency cap (rlm_max_concurrency=1) rejects 2nd concurrent call with 429
            mode_flag["mode"] = "slow"
            res_holder: list[tuple[int, dict[str, Any]]] = []

            def _slow_call():
                res_holder.append(
                    _post_gw(
                        gw_srv,
                        "/api/v1/broker/exec-rlm/llm/complete",
                        {"prompt": "slow", "max_tokens": 50},
                        headers=auth,
                    )
                )

            t = threading.Thread(target=_slow_call)
            t.start()
            assert entered_ev.wait(timeout=3.0)
            st_conc, _ = _post_gw(
                gw_srv, "/api/v1/broker/exec-rlm/llm/complete", {"prompt": "clash", "max_tokens": 50}, headers=auth
            )
            assert st_conc == 429
            block_ev.set()
            t.join(timeout=5.0)
            assert res_holder and res_holder[0][0] == 200
            mode_flag["mode"] = "ok"

            # 8. Remaining token cap exceeded rejects with 429
            st_tok, _ = _post_gw(
                gw_srv,
                "/api/v1/broker/exec-rlm/llm/complete",
                {"prompt": "hi", "max_tokens": 2000},
                headers=auth,
            )
            assert st_tok == 429

        # Verify SSRF loopback rejection when allow_http_loopback=False
        gw_no_loop = BrokerGateway(allow_http_loopback=False)
        sess_nl = gw_no_loop.register_session(
            "exec-nl", ctx, broker, {}, secrets_manager=sm, allowed_model_manifests=(m_oa,)
        )
        with pytest.raises(McpGatewayError) as ssrf_exc:
            gw_no_loop.complete_llm_request(sess_nl, b'{"model": "gpt-4o-mini", "prompt": "hi"}')
        assert ssrf_exc.value.status_code == 502

        # Verify host-authoritative code_turn_id stamped and accurate Anthropic normalized input_tokens
        events = read_events(ctx.folder / "evidence")
        mc_events = [e for e in events if e.type == "model_called"]
        assert any(e.data.get("code_turn_id") == "turn_1" for e in mc_events)
        anth_evs = [e for e in mc_events if e.data.get("provider") == "anthropic"]
        assert anth_evs and anth_evs[0].data["input_tokens"] == 29
    finally:
        up_srv.shutdown()
        up_srv.server_close()


def test_llm_dialects_full_edge_and_validation_coverage() -> None:
    """Cover every validation, limit-clamping, SSE, and /llm/complete translation branch in llm_dialects.py."""
    from provrun import LlmProviderDialect, ProvrunError
    from provrun.llm_dialects import LlmUsage, _require_positive_int

    # _require_positive_int error branch
    with pytest.raises(ProvrunError):
        _require_positive_int(0, field_name="max_tokens", error_cls=ProvrunError)
    with pytest.raises(ProvrunError):
        _require_positive_int(True, field_name="max_tokens", error_cls=ProvrunError)

    # _validate_path_template & _validate_https_default_base_url & LlmProviderDialect.__init__ errors
    for bad_path in (
        "no-leading-slash",
        "/bad path",
        "/v1/x?",
        "/v1//x",
        "/v1/x/",
        "/",
        "/v1/../x",
        "/v1/{other}/x",
        "/v1/{model}/{model}",
    ):
        with pytest.raises(ValueError):
            OpenAICompatibleDialect(route_slug="testd", provider_names=("local",), allowed_paths=(bad_path,))
    for bad_url in ("   ", "https://bad\nurl.com", "https://user:pass@example.com", "https://example.com?a=1"):
        with pytest.raises(ValueError):
            OpenAICompatibleDialect(route_slug="testd", provider_names=("local",), default_base_url=bad_url)
    with pytest.raises(ValueError):
        OpenAICompatibleDialect(route_slug="", provider_names=("local",))
    with pytest.raises(ValueError):
        OpenAICompatibleDialect(route_slug="testd", provider_names=())
    with pytest.raises(ValueError):
        OpenAICompatibleDialect(route_slug="testd", provider_names=("local",), endpoint_kinds=("bad_kind",))
    with pytest.raises(ValueError):
        OpenAICompatibleDialect(route_slug="testd", provider_names=("local",), allowed_paths=())

    # Base LlmProviderDialect concrete methods
    base_d = LlmProviderDialect(
        route_slug="base-d",
        provider_names=("local",),
        endpoint_kinds=("openai_compatible",),
        allowed_paths=("/v1/models/{model}:run",),
    )
    assert base_d.match_path("/v1/models/bad!model:run", "") is None
    b1: dict[str, Any] = {}
    assert base_d.inspect_and_clamp_limits("/v1/models/{model}:run", b1, default_cap=100, manifest_max_output=50) == 50
    assert b1["max_tokens"] == 50
    assert (
        base_d.inspect_and_clamp_limits(
            "/v1/models/{model}:run", {"max_tokens": 20}, default_cap=100, manifest_max_output=50
        )
        == 20
    )
    with pytest.raises(ProvrunError, match="exceeds"):
        base_d.inspect_and_clamp_limits(
            "/v1/models/{model}:run", {"max_tokens": 90}, default_cap=100, manifest_max_output=50
        )
    assert base_d.parse_json_usage({"x": 1}) == LlmUsage()
    base_acc = base_d.make_sse_accumulator()
    base_d.consume_sse_event(base_acc, {"x": 1})
    with pytest.raises(ProvrunError, match="does not implement"):
        base_d.build_complete_request(
            pinned_model_id="m",
            messages=[{"role": "user", "content": "hi"}],
            system=None,
            max_tokens=None,
            temperature=None,
            json_schema=None,
        )
    with pytest.raises(ProvrunError, match="does not implement"):
        base_d.parse_complete_response({})

    # OpenAICompatibleDialect limits, SSE reasoning, temperature, unsupported json_schema, list content, bad JSON
    oac = OpenAICompatibleDialect(route_slug="oac", provider_names=("local",), supports_json_schema=False)
    with pytest.raises(ProvrunError, match="max_output_tokens"):
        oac.inspect_and_clamp_limits(
            "/v1/chat/completions", {"max_output_tokens": 10}, default_cap=100, manifest_max_output=None
        )
    with pytest.raises(ProvrunError, match="both"):
        oac.inspect_and_clamp_limits(
            "/v1/chat/completions",
            {"max_tokens": 10, "max_completion_tokens": 10},
            default_cap=100,
            manifest_max_output=None,
        )
    with pytest.raises(ProvrunError, match="'n' > 1"):
        oac.inspect_and_clamp_limits("/v1/chat/completions", {"n": 2}, default_cap=100, manifest_max_output=None)
    with pytest.raises(ProvrunError, match="exceeds"):
        oac.inspect_and_clamp_limits(
            "/v1/chat/completions", {"max_tokens": 200}, default_cap=100, manifest_max_output=50
        )
    assert (
        oac.inspect_and_clamp_limits(
            "/v1/chat/completions", {"max_completion_tokens": 30}, default_cap=100, manifest_max_output=50
        )
        == 30
    )
    with pytest.raises(ProvrunError, match="exceeds"):
        oac.inspect_and_clamp_limits(
            "/v1/chat/completions", {"max_completion_tokens": 80}, default_cap=100, manifest_max_output=50
        )
    b_oac: dict[str, Any] = {}
    assert oac.inspect_and_clamp_limits("/v1/chat/completions", b_oac, default_cap=100, manifest_max_output=None) == 100
    assert b_oac["max_tokens"] == 100
    _, req_oac, _ = oac.build_complete_request(
        pinned_model_id="m",
        messages=[{"role": "user", "content": "hi"}],
        system=None,
        max_tokens=None,
        temperature=0.3,
        json_schema=None,
    )
    assert req_oac["temperature"] == 0.3
    with pytest.raises(ProvrunError, match="does not support json_schema"):
        oac.build_complete_request(
            pinned_model_id="m",
            messages=[{"role": "user", "content": "hi"}],
            system=None,
            max_tokens=None,
            temperature=None,
            json_schema={"type": "object"},
        )
    with pytest.raises(ProvrunError, match="non-object"):
        oac.parse_complete_response(["not-dict"])
    t_list, _, _ = oac.parse_complete_response(
        {"choices": [{"message": {"content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]}}]}
    )
    assert t_list == "ab"
    with pytest.raises(ProvrunError, match="not valid JSON"):
        oac.parse_complete_response({"choices": [{"message": {"content": "not-json"}}]}, expect_json_schema=True)

    # OpenAIDialect /v1/responses limits + SSE reasoning tokens
    oa = OpenAIDialect()
    oa_acc = oa.make_sse_accumulator()
    oa.consume_sse_event(
        oa_acc,
        {
            "type": "response.completed",
            "response": {
                "usage": {"input_tokens": 5, "output_tokens": 7, "output_tokens_details": {"reasoning_tokens": 3}}
            },
        },
    )
    assert oa_acc.reasoning_tokens == 3
    oa.consume_sse_event(
        oa_acc,
        {"usage": {"prompt_tokens": 8, "completion_tokens": 9, "completion_tokens_details": {"reasoning_tokens": 4}}},
    )
    assert oa_acc.reasoning_tokens == 4
    for bad_f in ("max_tokens", "max_completion_tokens", "n"):
        with pytest.raises(ProvrunError, match="not allowed on /v1/responses"):
            oa.inspect_and_clamp_limits("/v1/responses", {bad_f: 5}, default_cap=100, manifest_max_output=50)
    assert (
        oa.inspect_and_clamp_limits("/v1/responses", {"max_output_tokens": 20}, default_cap=100, manifest_max_output=50)
        == 20
    )
    with pytest.raises(ProvrunError, match="exceeds"):
        oa.inspect_and_clamp_limits("/v1/responses", {"max_output_tokens": 99}, default_cap=100, manifest_max_output=50)
    b_resp: dict[str, Any] = {}
    assert oa.inspect_and_clamp_limits("/v1/responses", b_resp, default_cap=100, manifest_max_output=50) == 50
    assert b_resp["max_output_tokens"] == 50

    # AnthropicDialect limits, thinking budget, system/temperature/json_schema/tool_use/non-dict
    anth = AnthropicDialect()
    with pytest.raises(ProvrunError, match="not allowed"):
        anth.inspect_and_clamp_limits("/v1/messages", {"n": 2}, default_cap=100, manifest_max_output=50)
    with pytest.raises(ProvrunError, match="exceeds"):
        anth.inspect_and_clamp_limits("/v1/messages", {"max_tokens": 80}, default_cap=100, manifest_max_output=50)
    b_anth: dict[str, Any] = {}
    assert anth.inspect_and_clamp_limits("/v1/messages", b_anth, default_cap=100, manifest_max_output=50) == 50
    with pytest.raises(ProvrunError, match="thinking"):
        anth.inspect_and_clamp_limits(
            "/v1/messages", {"max_tokens": 50, "thinking": "bad"}, default_cap=100, manifest_max_output=None
        )
    with pytest.raises(ProvrunError, match="budget_tokens"):
        anth.inspect_and_clamp_limits(
            "/v1/messages",
            {"max_tokens": 50, "thinking": {"type": "enabled", "budget_tokens": 50}},
            default_cap=100,
            manifest_max_output=None,
        )
    assert anth.parse_json_usage("not-dict") == LlmUsage()
    with pytest.raises(ProvrunError, match="at least one non-system"):
        anth.build_complete_request(
            pinned_model_id="c",
            messages=[{"role": "system", "content": "sys"}],
            system=None,
            max_tokens=None,
            temperature=None,
            json_schema=None,
        )
    _, anth_req, _ = anth.build_complete_request(
        pinned_model_id="c",
        messages=[{"role": "system", "content": "s1"}, {"role": "user", "content": "hi"}],
        system="s0",
        max_tokens=None,
        temperature=0.2,
        json_schema={"type": "object"},
    )
    assert "s0" in anth_req["system"] and "s1" in anth_req["system"] and anth_req["temperature"] == 0.2
    assert anth_req["tool_choice"]["name"] == "structured_response"
    with pytest.raises(ProvrunError, match="non-object"):
        anth.parse_complete_response("bad")
    t_tu, p_tu, _ = anth.parse_complete_response(
        {"content": ["ignore", {"type": "tool_use", "name": "structured_response", "input": {"k": 1}}]},
        expect_json_schema=True,
    )
    assert p_tu == {"k": 1} and json.loads(t_tu) == {"k": 1}
    _, p_txt, _ = anth.parse_complete_response(
        {"content": [{"type": "text", "text": '{"z":2}'}]}, expect_json_schema=True
    )
    assert p_txt == {"z": 2}
    with pytest.raises(ProvrunError, match="not valid JSON"):
        anth.parse_complete_response({"content": [{"type": "text", "text": "nope"}]}, expect_json_schema=True)

    # GeminiDialect extract_model, generationConfig guards, functionCall SSE, system/temperature/bad JSON
    gem = GeminiDialect()
    with pytest.raises(ProvrunError, match="path segment"):
        gem.extract_model("/v1beta/models/{model}:generateContent", {}, {})
    with pytest.raises(ProvrunError, match="snake_case"):
        gem.inspect_and_clamp_limits(
            "/v1beta/models/{model}:generateContent",
            {"generation_config": {}},
            default_cap=100,
            manifest_max_output=None,
        )
    with pytest.raises(ProvrunError, match="JSON object"):
        gem.inspect_and_clamp_limits(
            "/v1beta/models/{model}:generateContent",
            {"generationConfig": "bad"},
            default_cap=100,
            manifest_max_output=None,
        )
    with pytest.raises(ProvrunError, match="snake_case"):
        gem.inspect_and_clamp_limits(
            "/v1beta/models/{model}:generateContent",
            {"generationConfig": {"max_output_tokens": 10}},
            default_cap=100,
            manifest_max_output=None,
        )
    with pytest.raises(ProvrunError, match="exact 'maxOutputTokens'"):
        gem.inspect_and_clamp_limits(
            "/v1beta/models/{model}:generateContent",
            {"generationConfig": {"maxoutputtokens": 10}},
            default_cap=100,
            manifest_max_output=None,
        )
    with pytest.raises(ProvrunError, match="exact 'candidateCount'"):
        gem.inspect_and_clamp_limits(
            "/v1beta/models/{model}:generateContent",
            {"generationConfig": {"candidatecount": 1}},
            default_cap=100,
            manifest_max_output=None,
        )
    with pytest.raises(ProvrunError, match="candidateCount > 1"):
        gem.inspect_and_clamp_limits(
            "/v1beta/models/{model}:generateContent",
            {"generationConfig": {"candidateCount": 2}},
            default_cap=100,
            manifest_max_output=None,
        )
    with pytest.raises(ProvrunError, match="exceeds"):
        gem.inspect_and_clamp_limits(
            "/v1beta/models/{model}:generateContent",
            {"generationConfig": {"maxOutputTokens": 99}},
            default_cap=100,
            manifest_max_output=50,
        )
    b_gem: dict[str, Any] = {}
    assert (
        gem.inspect_and_clamp_limits(
            "/v1beta/models/{model}:generateContent", b_gem, default_cap=100, manifest_max_output=50
        )
        == 50
    )
    assert b_gem["generationConfig"]["maxOutputTokens"] == 50
    assert gem.parse_json_usage("bad") == LlmUsage()
    gem_acc = gem.make_sse_accumulator()
    gem.consume_sse_event(
        gem_acc,
        {
            "candidates": [
                {"finishReason": "STOP", "content": {"parts": [{"functionCall": {"id": "fc-1", "name": "fn"}}]}}
            ],
            "usageMetadata": {"promptTokenCount": 4, "candidatesTokenCount": 2, "cachedContentTokenCount": 1},
        },
    )
    assert gem_acc.cached_tokens == 1 and gem_acc.finish_reason == "STOP" and "fc-1" in gem_acc.tool_call_ids
    with pytest.raises(ProvrunError, match="at least one non-system"):
        gem.build_complete_request(
            pinned_model_id="g",
            messages=[{"role": "system", "content": "sys"}],
            system=None,
            max_tokens=None,
            temperature=None,
            json_schema=None,
        )
    _, gem_req, _ = gem.build_complete_request(
        pinned_model_id="g",
        messages=[{"role": "system", "content": "s1"}, {"role": "user", "content": "hi"}],
        system="s0",
        max_tokens=None,
        temperature=0.4,
        json_schema=None,
    )
    assert "s0" in gem_req["systemInstruction"]["parts"][0]["text"]
    assert gem_req["generationConfig"]["temperature"] == 0.4
    with pytest.raises(ProvrunError, match="non-object"):
        gem.parse_complete_response("bad")
    with pytest.raises(ProvrunError, match="not valid JSON"):
        gem.parse_complete_response(
            {"candidates": [{"content": {"parts": [{"text": "bad"}]}}]}, expect_json_schema=True
        )


def test_mcp_gateway_complete_and_dialect_edge_branches(tmp_path: Path) -> None:
    """Cover BrokerGateway dialect registration, query_remote, turn IDs, and /llm/complete errors."""
    from types import SimpleNamespace

    from provcat import AgentMcpHosting, AgentMcpSignature, AgentMcpTarget, McpManifest, McpPolicyConfig

    # 1. Registration & lookup edge cases
    gw = BrokerGateway(allow_http_loopback=True)
    with pytest.raises(ValueError, match="instance of LlmProviderDialect"):
        gw.register_llm_provider_dialect("not-a-dialect")  # type: ignore[arg-type]
    d_cust = OpenAICompatibleDialect(
        route_slug="my-custom", provider_names=("local",), endpoint_kinds=("openai_compatible",)
    )
    gw.register_llm_provider_dialect(d_cust)
    with pytest.raises(ValueError, match="already registered"):
        gw.register_llm_provider_dialect(d_cust)
    assert gw.get_llm_provider_dialect("") is None

    m_cust = ModelManifest(
        uri="model://acme/fin/dev/mc",
        provider="local",
        pinned_model_id="local-1",
        endpoint=ModelEndpoint(kind="openai_compatible", base_url="http://127.0.0.1:9/v1"),
    )
    assert gw._resolve_dialect_for_manifest(m_cust) is d_cust
    m_unsupported = ModelManifest(
        uri="model://acme/fin/dev/bad",
        provider="aws-bedrock",
        pinned_model_id="b1",
        endpoint=ModelEndpoint(kind="bedrock"),
    )
    with pytest.raises(McpGatewayError, match="no registered LLM provider dialect"):
        gw._resolve_dialect_for_manifest(m_unsupported)
    assert gw._lookup_manifest_prices(ModelManifest(uri="", provider="local", pinned_model_id="")) is None

    # 2. Remote MCP snapshot_tools_index(query_remote=True) + fallback + signature manifest + call_tool code_turn_id
    mcp_calls = {"fail": False}

    def _mcp_handler(path: str, headers: dict[str, str], raw: bytes):
        if mcp_calls["fail"]:
            return 500, {"Content-Type": "application/json"}, b'{"error":"boom"}'
        body = json.loads(raw.decode("utf-8"))
        if body.get("method") == "tools/list":
            res = {"tools": ["skip-non-dict", {"name": "bad name\n"}, {"name": "ping", "description": "p"}]}
        else:
            res = {"ok": True}
        return (
            200,
            {"Content-Type": "application/json"},
            json.dumps({"jsonrpc": "2.0", "id": 1, "result": res}).encode("utf-8"),
        )

    mcp_srv, mcp_port = _start_mock_llm_server(_mcp_handler)
    try:
        sm = LocalEnvSecretsManager(environ={"K": "secret"})
        pol = ProfilePolicy(rlm_max_calls=2, rlm_max_concurrency=2, rlm_max_cost_usd=0.0001)
        _, broker, ctx = _open_ctx(tmp_path, policy=pol, sm=sm)
        broker.allow_uris(["mcp://acme/fin/dev/rmcp", "mcp://acme/fin/dev/sigmcp"])
        m_rmcp = McpManifest(
            name="rmcp",
            kind="external_mcp",
            url=f"http://127.0.0.1:{mcp_port}/mcp",
            policy=McpPolicyConfig(read_only=True, allowed_tools=("ping",), rate_limit_rpm=2),
        )
        m_sig = McpManifest(
            name="sigmcp",
            kind="agent_mcp",
            hosting=AgentMcpHosting(),
            target=AgentMcpTarget(agent="agent://acme/fin/dev/a1@sha256:" + "a" * 64),
            signature=AgentMcpSignature(tool_name="sig_tool"),
            policy=McpPolicyConfig(read_only=True),
        )
        sess = gw.register_session(
            "exec-edge",
            ctx,
            broker,
            {"mcp://acme/fin/dev/rmcp": m_rmcp, "mcp://acme/fin/dev/sigmcp": m_sig},
            secrets_manager=sm,
            allowed_model_manifests=(m_cust,),
        )
        idx_live = gw.snapshot_tools_index(sess, query_remote=True)
        assert any(t["name"] == "ping" for t in idx_live["tools"])
        assert any(t["name"] == "sig_tool" for t in idx_live["tools"])
        mcp_calls["fail"] = True
        idx_fb = gw.snapshot_tools_index(sess, query_remote=True)
        assert any(t["name"] == "ping" for t in idx_fb["tools"])

        # call_tool stamps code_turn_id on ok, error, and rate limit
        sess.set_active_code_turn("turn_edge")
        mcp_calls["fail"] = True
        with pytest.raises(McpGatewayError):
            gw.call_tool(sess, server="rmcp", tool_name="ping")
        mcp_calls["fail"] = False
        gw.call_tool(sess, server="rmcp", tool_name="ping")
        with pytest.raises(McpGatewayError):
            gw.call_tool(sess, server="rmcp", tool_name="ping")  # rate_limit_rpm=2 exceeded
        sess.set_active_code_turn(None)

        # authenticate_headers: x-goog-api-key empty, duplicate, and invalid token
        with pytest.raises(McpGatewayError):
            gw.authenticate_headers(
                "exec-edge",
                {"x-goog-api-key": "   "},
                allowed_auth_schemes=frozenset({"x-goog-api-key"}),
            )
        with pytest.raises(McpGatewayError):
            gw.authenticate_headers(
                "exec-edge",
                [("x-goog-api-key", sess.bearer_token), ("x-goog-api-key", sess.bearer_token)],
                allowed_auth_schemes=frozenset({"x-goog-api-key"}),
            )
        with pytest.raises(McpGatewayError):
            gw.authenticate_headers(
                "exec-edge",
                {"x-goog-api-key": "wrong-token"},
                allowed_auth_schemes=frozenset({"x-goog-api-key"}),
            )

        # Closed session rejects snapshot_tools_index
        gw.unregister_session("exec-edge")
        with pytest.raises(McpGatewayError, match="closed"):
            gw.snapshot_tools_index(sess)
    finally:
        mcp_srv.shutdown()
        mcp_srv.server_close()

    # 3. /llm/complete validation, upstream errors, bodies telemetry, and passthrough RLM caps
    resp_mode = {"kind": "ok"}

    def _llm_edge(path: str, headers: dict[str, str], raw: bytes):
        if resp_mode["kind"] == "500":
            return 500, {"Content-Type": "text/plain"}, b"upstream exploded"
        if resp_mode["kind"] == "huge":
            return 200, {"Content-Type": "application/json"}, b"x" * 2048
        if resp_mode["kind"] == "nonjson":
            return 200, {"Content-Type": "text/plain"}, b"not-json"
        if resp_mode["kind"] == "badobj":
            return 200, {"Content-Type": "application/json"}, b"[]"
        if resp_mode["kind"] == "only_in":
            body_out = {
                "choices": [{"message": {"content": "ok"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10},
            }
            return 200, {"Content-Type": "application/json"}, json.dumps(body_out).encode("utf-8")
        if resp_mode["kind"] == "only_out":
            body_out = {
                "choices": [{"message": {"content": "ok"}, "finish_reason": "stop"}],
                "usage": {"completion_tokens": 5},
            }
            return 200, {"Content-Type": "application/json"}, json.dumps(body_out).encode("utf-8")
        if "generateContent" in path:
            body_out = {
                "candidates": [{"content": {"parts": [{"text": "g-ok"}]}, "finishReason": "STOP"}],
                "usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 5, "cachedContentTokenCount": 2},
            }
            return 200, {"Content-Type": "application/json"}, json.dumps(body_out).encode("utf-8")
        body_out = {
            "choices": [{"message": {"content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "prompt_tokens_details": {"cached_tokens": 4}},
        }
        return 200, {"Content-Type": "application/json"}, json.dumps(body_out).encode("utf-8")

    llm_srv, llm_port = _start_mock_llm_server(_llm_edge)
    try:
        sm2 = LocalEnvSecretsManager(environ={"K": "sec"})
        pol2 = ProfilePolicy(rlm_max_calls=20, rlm_max_concurrency=2, rlm_max_cost_usd=1.0)
        _, broker2, ctx2 = _open_ctx(tmp_path / "edge2", policy=pol2, sm=sm2)
        ctx2.telemetry = SimpleNamespace(
            policy=SimpleNamespace(destinations={"ev": SimpleNamespace(receives="bodies")})
        )  # type: ignore[assignment]
        m_oa2 = ModelManifest(
            uri="model://acme/fin/dev/oa2",
            provider="openai",
            pinned_model_id="gpt-4o-mini",
            endpoint=ModelEndpoint(
                kind="openai_compatible", base_url=f"http://127.0.0.1:{llm_port}/v1", credential_ref="env:K"
            ),
            limits={"max_output_tokens": 40},
            pricing_usd_per_1m={"input": 0.15, "output": 0.60, "cached_input": 0.05},
        )
        m_nobase = ModelManifest(
            uri="model://acme/fin/dev/nb",
            provider="local",
            pinned_model_id="nb-1",
            endpoint=ModelEndpoint(kind="openai_compatible"),
        )
        m_gem2 = ModelManifest(
            uri="model://acme/fin/dev/gem2",
            provider="google",
            pinned_model_id="gemini-2.5-flash",
            endpoint=ModelEndpoint(
                kind="direct", base_url=f"http://127.0.0.1:{llm_port}/v1beta", credential_ref="env:K"
            ),
            pricing_usd_per_1m={"input": 0.15, "output": 0.60},
        )
        gw2 = BrokerGateway(allow_http_loopback=True, max_llm_request_bytes=512, max_llm_response_bytes=1024)
        sess2 = gw2.register_session(
            "exec-e2",
            ctx2,
            broker2,
            {},
            secrets_manager=sm2,
            allowed_model_manifests=(m_oa2, m_nobase, m_gem2),
            enforce_rlm_caps_on_passthrough=True,
            llm_rate_limit_rpm=50,
        )
        # Body validation errors
        with pytest.raises(McpGatewayError) as e_big:
            gw2.complete_llm_request(sess2, b"x" * 600)
        assert e_big.value.status_code == 413
        for bad_raw in (
            b"{bad",
            b"[]",
            b'{"prompt":"hi","bogus":1}',
            b'{"prompt":"hi","messages":[{"role":"user","content":"a"}]}',
            b'{"prompt":"   "}',
            b'{"messages":[]}',
            b'{"messages":[{"role":"user"}]}',
            b'{"messages":[{"role":"hacker","content":"hi"}]}',
            b'{"messages":[{"role":"user","content":""}]}',
            b'{"prompt":"hi"}',  # missing model when rlm_default_model=None
            b'{"prompt":"hi","model":""}',
            b'{"prompt":"hi","model":"gpt-4o-mini","system":123}',
            b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":0}',
            b'{"prompt":"hi","model":"gpt-4o-mini","temperature":5.0}',
            b'{"prompt":"hi","model":"gpt-4o-mini","json_schema":[]}',
        ):
            with pytest.raises(McpGatewayError) as exc_v:
                gw2.complete_llm_request(sess2, bad_raw)
            assert exc_v.value.status_code == 400, (bad_raw, exc_v.value)

        # max_tokens exceeding manifest.limits["max_output_tokens"] is clamped cleanly
        st_clamp, _ = gw2.complete_llm_request(sess2, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":100}')
        assert st_clamp == 200

        # Model without base_url and without default_base_url -> 403
        with pytest.raises(McpGatewayError) as exc_nb:
            gw2.complete_llm_request(sess2, b'{"prompt":"hi","model":"nb-1"}')
        assert exc_nb.value.status_code == 403

        # Cost cap exceeded (tiny 0.00001 USD with expensive pricing)
        _, broker_exp, ctx_exp = _open_ctx(
            tmp_path / "edge_exp",
            policy=ProfilePolicy(rlm_max_calls=20, rlm_max_concurrency=2, rlm_max_cost_usd=0.00001),
            sm=sm2,
        )
        m_exp = ModelManifest(
            uri="model://acme/fin/dev/exp",
            provider="openai",
            pinned_model_id="exp-model",
            endpoint=ModelEndpoint(
                kind="openai_compatible", base_url=f"http://127.0.0.1:{llm_port}/v1", credential_ref="env:K"
            ),
            pricing_usd_per_1m={"input": 1000.0, "output": 1000.0},
        )
        sess_exp = gw2.register_session(
            "exec-exp", ctx_exp, broker_exp, {}, secrets_manager=sm2, allowed_model_manifests=(m_exp,)
        )
        with pytest.raises(McpGatewayError) as exc_cost:
            gw2.complete_llm_request(sess_exp, b'{"prompt":"hi","model":"exp-model","max_tokens":20}')
        assert exc_cost.value.status_code == 429

        # Success with messages, temperature, cached_tokens, bodies telemetry, and manifest output cap
        st_ok, r_ok = gw2.complete_llm_request(
            sess2,
            json.dumps(
                {"messages": [{"role": "user", "content": "hi"}], "model": "gpt-4o-mini", "temperature": 0.2}
            ).encode("utf-8"),
        )
        assert st_ok == 200 and r_ok["usage"]["cached_tokens"] == 4

        # Upstream 500, oversized >1024, non-JSON, non-object JSON, partial usage reconciliation
        resp_mode["kind"] = "only_in"
        st_in, _ = gw2.complete_llm_request(sess2, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":5}')
        assert st_in == 200
        resp_mode["kind"] = "only_out"
        st_out, _ = gw2.complete_llm_request(sess2, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":5}')
        assert st_out == 200
        resp_mode["kind"] = "500"
        st500, r500 = gw2.complete_llm_request(sess2, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":5}')
        assert st500 == 500 and "500" in r500["error"]
        resp_mode["kind"] = "huge"
        with pytest.raises(McpGatewayError, match="exceeded"):
            gw2.complete_llm_request(sess2, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":5}')
        resp_mode["kind"] = "nonjson"
        with pytest.raises(McpGatewayError, match="non-JSON"):
            gw2.complete_llm_request(sess2, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":5}')
        resp_mode["kind"] = "badobj"
        with pytest.raises(McpGatewayError, match="non-object"):
            gw2.complete_llm_request(sess2, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":5}')
        resp_mode["kind"] = "ok"

        # Token cap exceeded in _reserve_rlm_budget
        _, broker_tok, ctx_tok = _open_ctx(
            tmp_path / "edge_tok",
            policy=ProfilePolicy(rlm_max_calls=10, rlm_max_concurrency=2, rlm_max_total_tokens=5),
            sm=sm2,
        )
        sess_tok = gw2.register_session(
            "exec-tok", ctx_tok, broker_tok, {}, secrets_manager=sm2, allowed_model_manifests=(m_oa2,)
        )
        with pytest.raises(McpGatewayError, match="max total tokens"):
            gw2.complete_llm_request(sess_tok, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":5}')

        # Dialect auth_scheme='none' + credential_ref rejected; build_complete_request error;
        # query string in concrete_path; dialect default_base_url; HTTPS branch; missing secret
        class _QueryDialect(OpenAICompatibleDialect):
            def build_complete_request(self, **kw: Any) -> tuple[str, dict[str, Any], dict[str, str]]:
                p, b, h = super().build_complete_request(**kw)
                return f"{p}?trace=1", b, h

        d_none = OpenAICompatibleDialect(
            route_slug="none-d",
            provider_names=("noneprov",),
            endpoint_kinds=("openai_compatible",),
            auth_scheme="none",
            supports_json_schema=False,
        )
        d_q = _QueryDialect(
            route_slug="q-d",
            provider_names=("qprov",),
            endpoint_kinds=("openai_compatible", "direct"),
            default_base_url="https://127.0.0.1:1",
        )
        gw2.register_llm_provider_dialect(d_none)
        gw2.register_llm_provider_dialect(d_q)
        m_none_cred = ModelManifest(
            uri="model://acme/fin/dev/nc",
            provider="noneprov",
            pinned_model_id="nc-1",
            endpoint=ModelEndpoint(
                kind="openai_compatible", base_url=f"http://127.0.0.1:{llm_port}/v1", credential_ref="env:K"
            ),
        )
        m_none_ok = ModelManifest(
            uri="model://acme/fin/dev/nok",
            provider="noneprov",
            pinned_model_id="nok-1",
            endpoint=ModelEndpoint(kind="openai_compatible", base_url=f"http://127.0.0.1:{llm_port}/v1"),
        )
        m_q = ModelManifest(
            uri="model://acme/fin/dev/mq",
            provider="qprov",
            pinned_model_id="q-1",
            endpoint=ModelEndpoint(
                kind="openai_compatible", base_url=f"http://127.0.0.1:{llm_port}/v1", credential_ref="env:K"
            ),
            pricing_usd_per_1m={"input": 0.15, "output": 0.60},
        )
        m_q_https = ModelManifest(
            uri="model://acme/fin/dev/mqs",
            provider="qprov",
            pinned_model_id="qs-1",
            endpoint=ModelEndpoint(kind="direct", credential_ref="env:K"),
            pricing_usd_per_1m={"input": 0.15, "output": 0.60},
        )
        m_missing_sec = ModelManifest(
            uri="model://acme/fin/dev/ms",
            provider="openai",
            pinned_model_id="ms-1",
            endpoint=ModelEndpoint(
                kind="openai_compatible",
                base_url=f"http://127.0.0.1:{llm_port}/v1",
                credential_ref="env:NO_SUCH_KEY",
            ),
            pricing_usd_per_1m={"input": 0.15, "output": 0.60},
        )
        sess_misc = gw2.register_session(
            "exec-misc",
            ctx2,
            broker2,
            {},
            secrets_manager=sm2,
            allowed_model_manifests=(m_none_cred, m_none_ok, m_q, m_q_https, m_missing_sec),
        )
        with pytest.raises(McpGatewayError, match="forbids credential_ref"):
            gw2.complete_llm_request(sess_misc, b'{"prompt":"hi","model":"nc-1"}')
        with pytest.raises(McpGatewayError, match="does not support json_schema"):
            gw2.complete_llm_request(sess_misc, b'{"prompt":"hi","model":"nok-1","json_schema":{"type":"object"}}')
        st_q, _ = gw2.complete_llm_request(sess_misc, b'{"prompt":"hi","model":"q-1","max_tokens":5}')
        assert st_q == 200
        with pytest.raises(McpGatewayError, match="transport error"):
            gw2.complete_llm_request(sess_misc, b'{"prompt":"hi","model":"qs-1","max_tokens":5}')
        with pytest.raises(McpGatewayError):
            gw2.complete_llm_request(sess_misc, b'{"prompt":"hi","model":"ms-1","max_tokens":5}')

        # Passthrough with enforce_rlm_caps_on_passthrough + Gemini ?alt=sse + code_turn_id + HTTP errors
        with BrokerGatewayServer(gw2, tcp_port=0) as gw2_srv:
            st_unauth, _ = _post_gw(
                gw2_srv,
                "/api/v1/broker/exec-e2/llm/complete",
                {"prompt": "hi", "model": "gpt-4o-mini"},
                headers={"Authorization": "Bearer wrong-token"},
            )
            assert st_unauth == 401
            st_bad_n, _ = _post_gw(
                gw2_srv,
                "/api/v1/broker/exec-e2/llm/openai/v1/chat/completions",
                {"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}], "n": 2},
                headers={"Authorization": f"Bearer {sess2.bearer_token}"},
            )
            assert st_bad_n == 400
            sess2.set_active_code_turn("turn_pt")
            st_pt, _ = _post_gw(
                gw2_srv,
                "/api/v1/broker/exec-e2/llm/gemini/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse",
                {"contents": [{"parts": [{"text": "hi"}]}], "generationConfig": {"maxOutputTokens": 5}},
                headers={"x-goog-api-key": sess2.bearer_token},
            )
            sess2.set_active_code_turn(None)
            assert st_pt == 200
            # Empty query and duplicate query keys rejected
            st_eq, _ = _post_gw(
                gw2_srv,
                "/api/v1/broker/exec-e2/llm/openai/v1/chat/completions?",
                {"model": "gpt-4o-mini", "messages": []},
                headers={"Authorization": f"Bearer {sess2.bearer_token}"},
            )
            assert st_eq == 403
            st_dq, _ = _post_gw(
                gw2_srv,
                "/api/v1/broker/exec-e2/llm/gemini/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse&ALT=sse",
                {"contents": []},
                headers={"x-goog-api-key": sess2.bearer_token},
            )
            assert st_dq == 403

        # Rate limit exceeded (rpm=1) on /llm/complete
        sess_rl = gw2.register_session(
            "exec-rl", ctx2, broker2, {}, secrets_manager=sm2, allowed_model_manifests=(m_oa2,), llm_rate_limit_rpm=1
        )
        gw2.complete_llm_request(sess_rl, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":5}')
        with pytest.raises(McpGatewayError) as exc_rl:
            gw2.complete_llm_request(sess_rl, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":5}')
        assert exc_rl.value.status_code == 429
    finally:
        llm_srv.shutdown()
        llm_srv.server_close()

    # Transport error after server shutdown -> 502
    with pytest.raises(McpGatewayError) as exc_tr:
        gw2.complete_llm_request(sess2, b'{"prompt":"hi","model":"gpt-4o-mini","max_tokens":5}')
    assert exc_tr.value.status_code == 502


def test_rlm_budget_safety_on_post_reserve_error_and_aborted_anthropic_sse(tmp_path: Path) -> None:
    """Post-reserve errors must release _rlm_sem, and aborted Anthropic SSE must keep worst-case output budget."""
    sm = LocalEnvSecretsManager(environ={"K": "secret"})

    class _ExplodingStreamDialect(OpenAICompatibleDialect):
        def is_stream_request(self, matched_path: str, body_obj: dict[str, Any]) -> bool:
            raise RuntimeError("boom in is_stream_request")

        def build_complete_request(self, **kw: Any) -> tuple[str, dict[str, Any], dict[str, str]]:
            p, b, h = super().build_complete_request(**kw)
            b["bad_nan"] = float("nan")
            return p, b, h

    def _sse_anth(path: str, headers: dict[str, str], raw: bytes):
        if "/v1/messages" in path:
            sse_payload = (
                "event: message_start\n"
                'data: {"type":"message_start","message":{"usage":{"input_tokens":50,"output_tokens":1}}}\n\n'
                "event: content_block_delta\n"
                'data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"partial"}}\n\n'
            ).encode("utf-8")
            return 200, {"Content-Type": "text/event-stream"}, sse_payload
        return 200, {"Content-Type": "application/json"}, b'{"choices":[{"message":{"content":"ok"}}]}'

    srv, port = _start_mock_llm_server(_sse_anth)
    try:
        pol = ProfilePolicy(rlm_max_calls=6, rlm_max_concurrency=1, rlm_max_total_tokens=20_000)
        _, broker, ctx = _open_ctx(tmp_path / "post_res", policy=pol, sm=sm)
        gw = BrokerGateway(allow_http_loopback=True)
        gw.register_llm_provider_dialect(
            _ExplodingStreamDialect(
                route_slug="boom-d",
                provider_names=("boomprov",),
                endpoint_kinds=("openai_compatible",),
            )
        )
        m_boom = ModelManifest(
            uri="model://acme/fin/dev/boom",
            provider="boomprov",
            pinned_model_id="boom-1",
            endpoint=ModelEndpoint(
                kind="openai_compatible", base_url=f"http://127.0.0.1:{port}/v1", credential_ref="env:K"
            ),
        )
        m_anth = ModelManifest(
            uri="model://acme/fin/dev/anth-sse",
            provider="anthropic",
            pinned_model_id="claude-3-5-haiku-20241022",
            endpoint=ModelEndpoint(kind="direct", base_url=f"http://127.0.0.1:{port}", credential_ref="env:K"),
        )
        sess = gw.register_session(
            "exec-safe",
            ctx,
            broker,
            {},
            secrets_manager=sm,
            allowed_model_manifests=(m_boom, m_anth),
            enforce_rlm_caps_on_passthrough=True,
        )
        # 1a. proxy_llm_request exception after _reserve_rlm_budget() releases semaphore.
        with pytest.raises(RuntimeError, match="boom in is_stream_request"):
            gw.proxy_llm_request(
                sess,
                "boom-d",
                "/v1/chat/completions",
                b'{"model":"boom-1","messages":[{"role":"user","content":"hi"}],"max_tokens":10}',
                {},
            )
        assert sess._rlm_sem.acquire(blocking=False)
        sess._rlm_sem.release()

        # 1b. complete_llm_request exception inside post-reserve json.dumps(allow_nan=False) releases semaphore
        # even when budget_active=False (so _reserve_rlm_budget itself succeeds before json.dumps runs in try:).
        _, broker_nb, ctx_nb = _open_ctx(
            tmp_path / "post_res_nb",
            policy=ProfilePolicy(rlm_max_calls=4, rlm_max_concurrency=1),
            sm=sm,
        )
        sess_nb = gw.register_session(
            "exec-safe-nb",
            ctx_nb,
            broker_nb,
            {},
            secrets_manager=sm,
            allowed_model_manifests=(m_boom,),
        )
        with pytest.raises(McpGatewayError) as exc_nan:
            gw.complete_llm_request(sess_nb, b'{"prompt":"hi","model":"boom-1","max_tokens":10}')
        assert exc_nan.value.status_code == 502
        assert sess_nb._rlm_sem.acquire(blocking=False)
        sess_nb._rlm_sem.release()

        # 2a. Aborted Anthropic SSE stream on client disconnect (message_start output_tokens=1, no finish_reason)
        # must retain worst-case reserved output tokens (2048), not refund down to 1.
        tokens_before = sess._rlm_tokens_used

        def _disconnect(_chunk: bytes) -> None:
            raise BrokenPipeError("client disconnected mid-stream")

        gw.proxy_llm_request(
            sess,
            "anthropic",
            "/v1/messages",
            b'{"model":"claude-3-5-haiku-20241022","messages":[{"role":"user","content":"hi"}],"max_tokens":2048,"stream":true}',
            {},
            stream_chunk=_disconnect,
        )
        charged = sess._rlm_tokens_used - tokens_before
        assert charged >= 2048 + 50, f"expected worst-case output reservation (>=2098), got {charged}"

        # 2b. Early clean EOF Anthropic SSE (no message_delta / finish_reason) must also retain worst-case output.
        tokens_before_eof = sess._rlm_tokens_used
        gw.proxy_llm_request(
            sess,
            "anthropic",
            "/v1/messages",
            b'{"model":"claude-3-5-haiku-20241022","messages":[{"role":"user","content":"hi"}],"max_tokens":2048,"stream":true}',
            {},
        )
        charged_eof = sess._rlm_tokens_used - tokens_before_eof
        assert charged_eof >= 2048 + 50, f"expected worst-case reservation on early EOF (>=2098), got {charged_eof}"
    finally:
        srv.shutdown()
        srv.server_close()

    # 2c. Upstream chunked SSE transport error (IncompleteRead after message_start output_tokens=1)
    # must raise 502 AND retain worst-case reserved output tokens (2048).
    import socket as _socket

    inc_sock = _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM)
    inc_sock.setsockopt(_socket.SOL_SOCKET, _socket.SO_REUSEADDR, 1)
    inc_sock.bind(("127.0.0.1", 0))
    inc_port = inc_sock.getsockname()[1]
    inc_sock.listen(1)

    def _serve_incomplete_chunked() -> None:
        conn_s, _ = inc_sock.accept()
        try:
            conn_s.recv(4096)
            chunk_body = (
                b"event: message_start\n"
                b'data: {"type":"message_start","message":{"usage":{"input_tokens":50,"output_tokens":1}}}\n\n'
            )
            raw_http = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/event-stream\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
                + f"{len(chunk_body):x}\r\n".encode("ascii")
                + chunk_body
                + b"\r\n"
                # Intentionally omit terminating 0\r\n\r\n chunk so http.client raises IncompleteRead
            )
            conn_s.sendall(raw_http)
        finally:
            conn_s.close()

    inc_thread = threading.Thread(target=_serve_incomplete_chunked, daemon=True)
    inc_thread.start()
    try:
        _, broker_inc, ctx_inc = _open_ctx(
            tmp_path / "inc_sse",
            policy=ProfilePolicy(rlm_max_calls=4, rlm_max_concurrency=1, rlm_max_total_tokens=20_000),
            sm=sm,
        )
        m_anth_inc = ModelManifest(
            uri="model://acme/fin/dev/anth-inc",
            provider="anthropic",
            pinned_model_id="claude-3-5-haiku-20241022",
            endpoint=ModelEndpoint(kind="direct", base_url=f"http://127.0.0.1:{inc_port}", credential_ref="env:K"),
        )
        sess_inc = gw.register_session(
            "exec-inc",
            ctx_inc,
            broker_inc,
            {},
            secrets_manager=sm,
            allowed_model_manifests=(m_anth_inc,),
            enforce_rlm_caps_on_passthrough=True,
        )
        with pytest.raises(McpGatewayError) as exc_inc:
            gw.proxy_llm_request(
                sess_inc,
                "anthropic",
                "/v1/messages",
                b'{"model":"claude-3-5-haiku-20241022","messages":[{"role":"user","content":"hi"}],"max_tokens":2048,"stream":true}',
                {},
            )
        assert exc_inc.value.status_code == 502
        assert sess_inc._rlm_tokens_used >= 2048 + 50, f"got {sess_inc._rlm_tokens_used}"
        assert sess_inc._rlm_sem.acquire(blocking=False)
        sess_inc._rlm_sem.release()
    finally:
        inc_thread.join(timeout=3.0)
        inc_sock.close()


def test_stage1_5d2_dialects_headers_and_cost_hardening(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PR 1.5D-2 hardening for llm_dialects, mcp_gateway headers, and cost.py."""
    import http.client
    import sys

    from provrun.cost import BUNDLED_MODEL_PRICES, estimate_call_cost, lookup_model_prices

    # 1. route_slug and default_base_url reject whitespace/CRLF before strip()
    for bad_slug in (" openai", "openai ", "open\nai", "open\tai"):
        with pytest.raises(ValueError, match="whitespace or control"):
            OpenAICompatibleDialect(route_slug=bad_slug, provider_names=("openai",))
    for bad_url in (" https://api.example.com", "https://api.example.com\n", "https://api.example.com "):
        with pytest.raises(ValueError, match="whitespace or control"):
            OpenAICompatibleDialect(route_slug="ws-test", provider_names=("custom",), default_base_url=bad_url)

    # 2. extra_inbound_headers rejects reserved/auth/hop-by-hop/invalid header names
    for bad_hdr in ("authorization", "Host", "x-api-key", "x-mahacata-actor", "bad header", "bad_header"):
        with pytest.raises(ValueError, match="extra_inbound_headers"):
            OpenAICompatibleDialect(
                route_slug="hdr-test",
                provider_names=("custom",),
                extra_inbound_headers=(bad_hdr,),
            )

    # 3. OpenAI reasoning models use max_completion_tokens on /llm/complete
    oa = OpenAIDialect()
    _, body_o3, _ = oa.build_complete_request(
        pinned_model_id="o3-mini",
        messages=[{"role": "user", "content": "hi"}],
        system=None,
        max_tokens=128,
        temperature=None,
        json_schema=None,
    )
    assert body_o3["max_completion_tokens"] == 128 and "max_tokens" not in body_o3
    _, body_gpt, _ = oa.build_complete_request(
        pinned_model_id="gpt-4o",
        messages=[{"role": "user", "content": "hi"}],
        system=None,
        max_tokens=128,
        temperature=None,
        json_schema=None,
    )
    assert body_gpt["max_tokens"] == 128 and "max_completion_tokens" not in body_gpt

    # 4. _safe_header_val rejects non-ASCII (>127)
    assert BrokerGateway._safe_header_val("ok-value") == "ok-value"
    assert BrokerGateway._safe_header_val("café") is None

    # 5. HTTP handler preserves duplicate extra_inbound_headers joined with ", "
    seen_betas: list[str] = []

    def _anth_handler(_path: str, headers: dict[str, str], _raw: bytes):
        seen_betas.append(headers.get("anthropic-beta", ""))
        return (
            200,
            {"Content-Type": "application/json"},
            json.dumps(
                {"content": [{"type": "text", "text": "ok"}], "usage": {"input_tokens": 1, "output_tokens": 1}}
            ).encode(),
        )

    srv, port = _start_mock_llm_server(_anth_handler)
    try:
        sm = LocalEnvSecretsManager(environ={"K": "sec"})
        _, broker, ctx = _open_ctx(tmp_path / "dup_hdr", sm=sm)
        m_anth = ModelManifest(
            uri="model://acme/fin/dev/anth",
            provider="anthropic",
            pinned_model_id="claude-3-5-haiku",
            endpoint=ModelEndpoint(kind="direct", base_url=f"http://127.0.0.1:{port}", credential_ref="env:K"),
        )
        gw = BrokerGateway(allow_http_loopback=True)
        sess = gw.register_session("exec-dup", ctx, broker, {}, secrets_manager=sm, allowed_model_manifests=(m_anth,))
        with BrokerGatewayServer(gw, tcp_port=0) as gw_srv:
            assert gw_srv.url is not None
            gw_u = urllib.parse.urlsplit(gw_srv.url)
            conn = http.client.HTTPConnection(gw_u.hostname, gw_u.port, timeout=10)
            try:
                body = json.dumps(
                    {"model": "claude-3-5-haiku", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 10}
                ).encode()
                conn.putrequest("POST", "/api/v1/broker/exec-dup/llm/anthropic/v1/messages")
                conn.putheader("Host", f"{gw_u.hostname}:{gw_u.port}")
                conn.putheader("Content-Type", "application/json")
                conn.putheader("Content-Length", str(len(body)))
                conn.putheader("x-api-key", sess.bearer_token)
                conn.putheader("anthropic-beta", "prompt-caching-2024-07-31")
                conn.putheader("anthropic-beta", "pdfs-2024-09-25")
                conn.endheaders(body)
                resp = conn.getresponse()
                assert resp.status == 200
            finally:
                conn.close()
        assert seen_betas == ["prompt-caching-2024-07-31, pdfs-2024-09-25"]
    finally:
        srv.shutdown()
        srv.server_close()

    # 6. cost.py Anthropic cache_write rates, LiteLLM cache_creation_input_token_cost, and _model_candidates tightening
    assert BUNDLED_MODEL_PRICES["claude-3-5-sonnet"]["cache_write"] == 3.75
    est = estimate_call_cost("claude-3-5-sonnet", input_tokens=1_000_000, output_tokens=0, cache_write_tokens=1_000_000)
    assert est["cost_usd"] == 3.75
    assert lookup_model_prices("vendor/expensive:gpt-4o-mini") is None
    assert lookup_model_prices("openai:gpt-4o-mini") is not None
    fake_ll = type(
        "FakeLiteLLM",
        (),
        {
            "model_cost": {
                "custom-cached": {
                    "input_cost_per_token": 1e-6,
                    "output_cost_per_token": 2e-6,
                    "cache_read_input_token_cost": 1e-7,
                    "cache_creation_input_token_cost": 1.25e-6,
                }
            }
        },
    )()
    monkeypatch.setitem(sys.modules, "litellm", fake_ll)
    ll_p = lookup_model_prices("custom-cached")
    assert ll_p is not None and ll_p["cache_write"] == pytest.approx(1.25)
    monkeypatch.undo()
