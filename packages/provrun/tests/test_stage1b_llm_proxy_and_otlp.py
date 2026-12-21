"""Stage 1 PR 1B tests: Host LLM Egress Proxy, OTLP trace ingest, SSRF IP pinning, and llm_models wiring."""

from __future__ import annotations

import asyncio
import http.client
import http.server
import ipaddress
import json
import shutil
import socket
import threading
import time
import urllib.parse
from pathlib import Path
from typing import Any

import pytest
import yaml
from provcat import Catalog, YamlConfig
from provevi import EvidenceEvent, ProveviError, SqliteStore, verify_run
from provevi.profiles import ProfilePolicy, compile_profile_policy, resolve_profile
from provevi.telemetry import TelemetryPolicy
from provrun import (
    AgentSpec,
    LocalEnvSecretsManager,
    ModelEndpoint,
    ModelManifest,
    ProvcatResolver,
    ResourceBroker,
    RunFile,
    RunSettingError,
    RunSettings,
    SweepSpec,
    build_rerun_spec,
    lint_sweep_spec,
    parse_agent_manifest,
    run_agent,
    run_sweep,
)
from provrun.code_pkg import (
    CodeManifest,
    CodeSource,
    LocalUvRuntime,
    parse_code_manifest,
    write_code_pkg,
)
from provrun.context import RunContext
from provrun.mcp_cli import render_relay_exec_script
from provrun.mcp_gateway import (
    BrokerGateway,
    BrokerGatewayServer,
    McpGatewayError,
    _is_forbidden_upstream_ip,
    _normalize_llm_upstream_url,
    _read_http_body,
)
from provrun.models import collect_model_credential_refs, write_agent, write_model
from provrun.runner import preflight_isolated_run, preflight_isolated_sweep
from provrun.telemetry import Telemetry


def _make_catalog(tmp_path: Path) -> tuple[Catalog, Path]:
    """Create a local file-backed catalog supporting data, model, agent, code+pkg, profile, and run schemes."""
    store_root = tmp_path / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cache_root = tmp_path / "cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "model": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///models/{org}/{domain}/{env}/{name}/{path}",
            },
            "agent": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///agents/{org}/{domain}/{env}/{name}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///code/{org}/{domain}/{env}/{name}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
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
    return Catalog.open(YamlConfig(cfg_path, writable=True)), cfg_path


class _MockLlmServer:
    """Local loopback HTTP mock LLM server supporting Anthropic/OpenAI JSON, SSE, redirects, and errors."""

    def __init__(self) -> None:
        self.received: list[dict[str, Any]] = []
        self.mode: str = "ok"  # ok | redirect | error | huge_json | huge_sse | slow_sse
        self.slow_chunk_delay: float = 0.05
        self._srv: http.server.ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def base_url(self) -> str:
        """Return http://127.0.0.1:<port>."""
        assert self._srv is not None
        host, port = self._srv.server_address[:2]
        return f"http://{host}:{port}"

    def start(self) -> _MockLlmServer:
        """Start mock server on an ephemeral loopback port."""
        parent = self

        class _H(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:  # noqa: N802
                cl = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(cl) if cl else b"{}"
                try:
                    body = json.loads(raw.decode("utf-8"))
                except ValueError:
                    body = {}
                parent.received.append(
                    {
                        "path": self.path,
                        "headers": {k.lower(): v for k, v in self.headers.items()},
                        "body": body,
                    }
                )
                if parent.mode == "redirect":
                    self.send_response(302)
                    self.send_header("Location", "http://127.0.0.1:1/evil")
                    self.send_header("Content-Length", "0")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    return
                if parent.mode == "error":
                    err_b = b'{"error":{"message":"INTERNAL_UPSTREAM_SECRET_LEAK_XYZ"}}'
                    self.send_response(500)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(err_b)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(err_b)
                    return
                if parent.mode == "huge_json":
                    big = b'{"x":"' + (b"a" * 2048) + b'"}'
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(big)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(big)
                    return
                if body.get("stream") is True:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    if parent.mode == "huge_sse":
                        chunk = b'data: {"choices":[{"delta":{"content":"' + (b"x" * 512) + b'"}}]}\n\n'
                        for _ in range(10):
                            try:
                                self.wfile.write(chunk)
                                self.wfile.flush()
                            except OSError:
                                return
                        return
                    if self.path == "/v1/messages":
                        frames = [
                            (
                                b'event: message_start\ndata: {"type":"message_start","message":{"id":"m1",'
                                b'"usage":{"input_tokens":120,"cache_read_input_tokens":20,"output_tokens":1}}}\n\n'
                            ),
                            (
                                b'event: content_block_start\ndata: {"type":"content_block_start","index":0,'
                                b'"content_block":{"type":"tool_use","id":"toolu_123","name":"lookup"}}\n\n'
                            ),
                            (
                                b'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,'
                                b'"delta":{"type":"text_delta","text":"hello"}}\n\n'
                            ),
                            (
                                b'event: message_delta\ndata: {"type":"message_delta",'
                                b'"delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":45}}\n\n'
                            ),
                            b'event: message_stop\ndata: {"type":"message_stop"}\n\n',
                        ]
                    elif self.path == "/v1/responses":
                        frames = [
                            (
                                b'data: {"type":"response.output_item.added",'
                                b'"item":{"type":"function_call","call_id":"call_rsp_1"}}\n\n'
                            ),
                            (
                                b'data: {"type":"response.completed","response":{"status":"completed",'
                                b'"usage":{"input_tokens":80,"output_tokens":30,'
                                b'"input_tokens_details":{"cached_tokens":10}}}}\n\n'
                            ),
                        ]
                    else:
                        frames = [
                            (
                                b'data: {"id":"cmpl-1","choices":[{"delta":{"content":"hi ",'
                                b'"tool_calls":[{"id":"call_oa_1"}]},"finish_reason":null}]}\n\n'
                            ),
                            (
                                b'data: {"id":"cmpl-1","choices":[{"delta":{"content":"there"},'
                                b'"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":50,'
                                b'"prompt_tokens_details":{"cached_tokens":25}}}\n\n'
                            ),
                            b"data: [DONE]\n\n",
                        ]
                    for idx, frame in enumerate(frames):
                        try:
                            self.wfile.write(frame)
                            self.wfile.flush()
                        except OSError:
                            return
                        if parent.mode == "slow_sse" and idx == 0:
                            time.sleep(parent.slow_chunk_delay)
                            # Write extra chunks after pause to observe client disconnect
                            for _ in range(15):
                                try:
                                    self.wfile.write(b'data: {"choices":[{"delta":{"content":"more"}}]}\n\n')
                                    self.wfile.flush()
                                    time.sleep(0.02)
                                except OSError:
                                    return
                    return

                # Non-streaming JSON responses
                if self.path == "/v1/messages":
                    resp_obj = {
                        "id": "msg_1",
                        "stop_reason": "end_turn",
                        "content": [
                            {"type": "text", "text": "anthropic-ok"},
                            {"type": "tool_use", "id": "toolu_json_1", "name": "ping"},
                        ],
                        "usage": {"input_tokens": 200, "output_tokens": 60, "cache_read_input_tokens": 40},
                    }
                elif self.path == "/v1/responses":
                    resp_obj = {
                        "id": "resp_1",
                        "status": "completed",
                        "output": [{"type": "function_call", "call_id": "call_resp_json"}],
                        "usage": {
                            "input_tokens": 90,
                            "output_tokens": 40,
                            "input_tokens_details": {"cached_tokens": 15},
                        },
                    }
                else:
                    resp_obj = {
                        "id": "chatcmpl_1",
                        "choices": [
                            {
                                "finish_reason": "stop",
                                "message": {
                                    "role": "assistant",
                                    "content": "openai-ok",
                                    "tool_calls": [{"id": "call_chat_json"}],
                                },
                            }
                        ],
                        "usage": {
                            "prompt_tokens": 150,
                            "completion_tokens": 75,
                            "prompt_tokens_details": {"cached_tokens": 30},
                        },
                    }
                raw_out = json.dumps(resp_obj).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw_out)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(raw_out)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                pass

        self._srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _H)
        self._thread = threading.Thread(target=self._srv.serve_forever, daemon=True)
        self._thread.start()
        return self

    def close(self) -> None:
        """Stop the mock LLM server."""
        if self._srv is not None:
            self._srv.shutdown()
            self._srv.server_close()
            self._srv = None
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    def __enter__(self) -> _MockLlmServer:
        return self.start()

    def __exit__(self, *_exc: object) -> None:
        self.close()


def _http_post_tcp(
    base_url: str,
    path: str,
    body: bytes,
    headers: dict[str, str],
    *,
    chunked: bool = False,
) -> tuple[int, dict[str, str], bytes]:
    """Send a raw HTTP POST to base_url+path (optionally using Transfer-Encoding: chunked)."""
    parsed = urllib.parse.urlsplit(base_url)
    conn = http.client.HTTPConnection(parsed.hostname or "127.0.0.1", parsed.port or 80, timeout=15.0)
    try:
        hdrs = dict(headers)
        if chunked:
            hdrs["Transfer-Encoding"] = "chunked"
            conn.putrequest("POST", path)
            for k, v in hdrs.items():
                conn.putheader(k, v)
            conn.endheaders()
            mid = max(1, len(body) // 2)
            for part in (body[:mid], body[mid:]):
                if part:
                    conn.send(f"{len(part):x}\r\n".encode("ascii") + part + b"\r\n")
            conn.send(b"0\r\n\r\n")
        else:
            conn.request("POST", path, body=body, headers=hdrs)
        resp = conn.getresponse()
        data = resp.read()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, data
    finally:
        conn.close()


def test_profile_policy_llm_proxy_controls_and_inheritance() -> None:
    """ProfilePolicy compiles llm_proxy_enabled and llm_proxy_allowed_hosts and blocks strict widening."""
    base_doc = {
        "metadata": {"name": "base"},
        "inheritance": {"override_policy": "additive"},
        "execution": {
            "llm_proxy_enabled": False,
            "llm_proxy_allowed_hosts": ["llm.corp.internal."],
        },
    }
    child_doc = {
        "metadata": {"name": "child"},
        "execution": {
            "llm_proxy_enabled": True,
            "llm_proxy_allowed_hosts": ["llm.corp.internal", "extra.vpc.local"],
        },
    }
    res = resolve_profile(child_doc, base_doc)
    assert any("execution.llm_proxy_enabled loosened" in w for w in res.warnings)
    assert any("execution.llm_proxy_allowed_hosts widened" in w for w in res.warnings)

    pol = compile_profile_policy(res)
    assert pol.llm_proxy_enabled is True
    assert pol.llm_proxy_allowed_hosts == ("llm.corp.internal", "extra.vpc.local")
    assert pol.allows_llm_proxy_host("LLM.CORP.INTERNAL.") is True
    assert pol.allows_llm_proxy_host("other.vpc.local") is False
    assert pol.allows_llm_proxy_host("") is False
    d = pol.as_dict()
    assert d["llm_proxy_enabled"] is True
    assert d["llm_proxy_allowed_hosts"] == ["llm.corp.internal", "extra.vpc.local"]

    # Strict parent forbids enabling llm_proxy_allowed_hosts (both when execution section missing or key missing)
    strict_parent_no_exec = {"metadata": {"name": "sp1"}, "inheritance": {"override_policy": "strict"}}
    with pytest.raises(ProveviError, match="llm_proxy_allowed_hosts"):
        resolve_profile(
            {"metadata": {"name": "c1"}, "execution": {"llm_proxy_allowed_hosts": ["vpc.local"]}},
            strict_parent_no_exec,
        )

    strict_parent_with_exec = {
        "metadata": {"name": "sp2"},
        "inheritance": {"override_policy": "strict"},
        "execution": {"allowed_backends": ["workflow"]},
    }
    with pytest.raises(ProveviError, match="llm_proxy_allowed_hosts"):
        resolve_profile(
            {"metadata": {"name": "c2"}, "execution": {"llm_proxy_allowed_hosts": ["vpc.local"]}},
            strict_parent_with_exec,
        )


def test_llm_models_and_otel_ingest_specs_manifests_and_rerun(tmp_path: Path) -> None:
    """Validate llm_models and otel_ingest across AgentSpec, AgentManifest, CodeManifest, SweepSetup, and rerun."""
    cat, _ = _make_catalog(tmp_path)
    m_uri = "model://acme/fin/dev/claude-sonnet"
    write_model(
        cat,
        m_uri,
        {
            "provider": "anthropic",
            "pinned_model_id": "claude-sonnet-4-20250514",
            "backend": "litellm",
            "endpoint": {"kind": "direct", "credential_ref": "env:ANTHROPIC_REAL_KEY"},
            "pricing_usd_per_1m": {"input": 3.0, "output": 15.0, "cached_input": 0.3},
        },
        message="seed model",
    )
    a_uri = "agent://acme/fin/dev/analyst"
    write_agent(
        cat,
        a_uri,
        {
            "model": m_uri,
            "llm_models": [m_uri],
        },
        message="seed agent",
    )
    ag_parsed = parse_agent_manifest(
        yaml.safe_dump({"model": "code+pkg://acme/fin/dev/w", "llm_models": [m_uri]}),
        uri=a_uri,
    )
    assert ag_parsed.llm_models == (m_uri,)
    assert ag_parsed.to_dict()["llm_models"] == [m_uri]
    with pytest.raises(RunSettingError, match="llm_models must be a list"):
        parse_agent_manifest(yaml.safe_dump({"model": "x", "llm_models": "bad"}), uri=a_uri)
    with pytest.raises(RunSettingError, match="invalid llm_models URI"):
        parse_agent_manifest(yaml.safe_dump({"model": "x", "llm_models": ["not a uri"]}), uri=a_uri)
    with pytest.raises(RunSettingError, match="must use the model:// scheme"):
        parse_agent_manifest(yaml.safe_dump({"model": "x", "llm_models": ["data://acme/fin/dev/x"]}), uri=a_uri)

    refs = collect_model_credential_refs(cat, agent_uris=[a_uri])
    assert refs == ["env:ANTHROPIC_REAL_KEY"]

    # AgentSpec validation & round-trip
    spec = AgentSpec.from_dict(
        {
            "name": "worker",
            "backend": "workflow",
            "model": "code+pkg://acme/fin/dev/w",
            "prompt": "hi",
            "llm_models": [m_uri],
            "otel_ingest": True,
        }
    )
    assert spec.llm_models == [m_uri]
    assert spec.otel_ingest is True
    assert spec.to_dict()["llm_models"] == [m_uri]
    assert spec.to_dict()["otel_ingest"] is True
    with pytest.raises(TypeError, match="llm_models"):
        AgentSpec.from_dict({"name": "w", "backend": "workflow", "model": "m", "prompt": "p", "llm_models": "x"})
    with pytest.raises(ValueError, match="model://"):
        AgentSpec(name="w", backend="workflow", model="m", prompt="p", llm_models=["data://acme/fin/dev/x"])
    with pytest.raises(TypeError, match="otel_ingest"):
        AgentSpec.from_dict({"name": "w", "backend": "workflow", "model": "m", "prompt": "p", "otel_ingest": "yes"})
    with pytest.raises(TypeError, match="otel_ingest"):
        AgentSpec(name="w", backend="workflow", model="m", prompt="p", otel_ingest="yes")  # type: ignore[arg-type]

    # CodeManifest validation & round-trip
    cm = parse_code_manifest(
        {
            "kind": "workflow",
            "name": "w",
            "source": {"repo": "code+pkg://acme/fin/dev/w", "commit": "a" * 40, "lockfile": ""},
            "runtime": {"local_uv": {"entrypoint": ["python", "w.py"], "sandbox": "none"}},
            "llm_models": [m_uri],
            "otel_ingest": True,
        }
    )
    assert cm.llm_models == (m_uri,)
    assert cm.otel_ingest is True
    assert cm.to_dict()["llm_models"] == [m_uri]
    assert cm.to_dict()["otel_ingest"] is True
    src = CodeSource(repo="code+pkg://acme/fin/dev/w", commit="a" * 40, lockfile="")
    lu = LocalUvRuntime(entrypoint=("python", "w.py"), sandbox="none")
    cm_list = CodeManifest(kind="workflow", name="w", source=src, local_uv=lu, llm_models=[m_uri])  # type: ignore[arg-type]
    assert cm_list.llm_models == (m_uri,)
    with pytest.raises(RunSettingError, match="llm_models"):
        CodeManifest(kind="workflow", name="w", source=src, local_uv=lu, llm_models="bad")  # type: ignore[arg-type]
    with pytest.raises(RunSettingError, match="non-empty model://"):
        CodeManifest(kind="workflow", name="w", source=src, local_uv=lu, llm_models=("",))
    with pytest.raises(RunSettingError, match="not a valid URI"):
        CodeManifest(kind="workflow", name="w", source=src, local_uv=lu, llm_models=("bad uri",))
    with pytest.raises(RunSettingError, match="model:// scheme"):
        CodeManifest(kind="workflow", name="w", source=src, local_uv=lu, llm_models=("data://acme/fin/dev/x",))
    with pytest.raises(RunSettingError, match="otel_ingest"):
        CodeManifest(kind="workflow", name="w", source=src, local_uv=lu, otel_ingest="yes")  # type: ignore[arg-type]
    with pytest.raises(RunSettingError, match="llm_models"):
        parse_code_manifest(
            {
                "kind": "workflow",
                "name": "w",
                "source": {"repo": "code+pkg://acme/fin/dev/w", "commit": "a" * 40, "lockfile": ""},
                "runtime": {"local_uv": {"entrypoint": ["python", "w.py"]}},
                "llm_models": "bad",
            }
        )
    with pytest.raises(RunSettingError, match="otel_ingest"):
        parse_code_manifest(
            {
                "kind": "workflow",
                "name": "w",
                "source": {"repo": "code+pkg://acme/fin/dev/w", "commit": "a" * 40, "lockfile": ""},
                "runtime": {"local_uv": {"entrypoint": ["python", "w.py"]}},
                "otel_ingest": "yes",
            }
        )

    # SweepSpec + lint_sweep_spec
    sw_doc = {
        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
        "setups": [
            {
                "name": "s1",
                "backend": "litellm",
                "model": "mock-m",
                "llm_models": [m_uri],
                "otel_ingest": True,
            }
        ],
        "questions": [{"id": "q1", "prompt": "hi"}],
    }
    sw = SweepSpec.from_dict(sw_doc)
    assert sw.setups[0].llm_models == (m_uri,)
    assert sw.setups[0].otel_ingest is True
    lint_ok = lint_sweep_spec(sw_doc, catalog=cat)
    assert lint_ok.ok, lint_ok.issues

    sw_missing_doc = {
        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
        "setups": [
            {"name": "s1", "backend": "litellm", "model": "mock-m", "llm_models": ["model://acme/fin/dev/nope"]}
        ],
        "questions": [{"id": "q1", "prompt": "hi"}],
    }
    assert not lint_sweep_spec(sw_missing_doc, catalog=cat).ok

    # cli._run_file_to_payload_dict preserves llm_models and otel_ingest
    from provrun.cli import _run_file_to_payload_dict

    rf = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        agent=spec,
    )
    payload_d = _run_file_to_payload_dict(rf)
    assert payload_d["agent"]["llm_models"] == [m_uri]
    assert payload_d["agent"]["otel_ingest"] is True

    # relay_exec script exports OTEL_EXPORTER_OTLP_TRACES_ENDPOINT and HEADERS
    script = render_relay_exec_script()
    assert "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" in script
    assert "OTEL_EXPORTER_OTLP_TRACES_HEADERS" in script
    assert "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL" in script


def test_ssrf_ip_hardening_localhost_tampering_and_private_allowlist(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify hardened _is_forbidden_upstream_ip, localhost /etc/hosts guard, and VPC HTTPS allowlist."""
    # Direct IP checks
    for blocked in (
        "10.0.0.1",
        "172.16.0.5",
        "192.168.1.10",
        "127.0.0.1",
        "::1",
        "169.254.169.254",
        "fe80::1",
        "0.0.0.0",
        "224.0.0.1",
        "fd00:ec2::254",
        "::ffff:10.0.0.1",
        "::ffff:169.254.169.254",
        "2002:0a00:0001::1",
        "2001:0000:0a00:0001::1",
    ):
        assert _is_forbidden_upstream_ip(ipaddress.ip_address(blocked)) is True, blocked

    # allow_loopback=True permits 127.0.0.1 and ::1 ONLY, still blocks RFC 1918 and IMDS
    assert _is_forbidden_upstream_ip(ipaddress.ip_address("127.0.0.1"), allow_loopback=True) is False
    assert _is_forbidden_upstream_ip(ipaddress.ip_address("::1"), allow_loopback=True) is False
    assert _is_forbidden_upstream_ip(ipaddress.ip_address("10.0.0.1"), allow_loopback=True) is True
    assert _is_forbidden_upstream_ip(ipaddress.ip_address("169.254.169.254"), allow_loopback=True) is True

    # allow_private=True permits RFC 1918 ONLY, still blocks loopback and IMDS
    assert _is_forbidden_upstream_ip(ipaddress.ip_address("10.0.0.1"), allow_private=True) is False
    assert _is_forbidden_upstream_ip(ipaddress.ip_address("127.0.0.1"), allow_private=True) is True
    assert _is_forbidden_upstream_ip(ipaddress.ip_address("169.254.169.254"), allow_private=True) is True

    gw_strict = BrokerGateway(allow_http_loopback=False)
    gw_loop = BrokerGateway(allow_http_loopback=True)

    # Loopback forbidden when allow_http_loopback=False
    with pytest.raises(McpGatewayError, match="forbidden"):
        gw_strict._resolve_and_validate_upstream_url("https://localhost/v1/messages")
    with pytest.raises(McpGatewayError, match="forbidden"):
        gw_strict._resolve_and_validate_upstream_url("https://127.0.0.1/v1/messages")

    # Tampered /etc/hosts mapping localhost -> IMDS fails closed even with allow_http_loopback=True
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.mcp_gateway.socket.getaddrinfo",
            lambda host, port, **kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", 80))],
        )
        with pytest.raises(McpGatewayError, match="non-loopback or forbidden"):
            gw_loop._resolve_and_validate_upstream_url("http://localhost:8080/v1/messages")

    # DNS-rebound external hostname resolving to 127.0.0.1 fails closed EVEN with allow_http_loopback=True
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.mcp_gateway.socket.getaddrinfo",
            lambda host, port, **kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443))],
        )
        with pytest.raises(McpGatewayError, match="forbidden IP"):
            gw_loop._resolve_and_validate_upstream_url("https://rebind.attacker.example/v1/messages")

    # Private VPC host rejected without allowlist, permitted over HTTPS when explicitly allowlisted
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.mcp_gateway.socket.getaddrinfo",
            lambda host, port, **kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.20.30.40", 443))],
        )
        with pytest.raises(McpGatewayError, match="forbidden IP"):
            gw_strict._resolve_and_validate_upstream_url("https://llm.vpc.internal/v1/messages", require_dns=True)
        u_ok, ips = gw_strict._resolve_and_validate_upstream_url(
            "https://llm.vpc.internal/v1/messages",
            allowed_private_hosts=("llm.vpc.internal",),
            require_dns=True,
        )
        assert u_ok == "https://llm.vpc.internal/v1/messages"
        assert ips == ("10.20.30.40",)
        # HTTP to allowlisted private host is still rejected
        with pytest.raises(McpGatewayError, match="requires HTTPS"):
            gw_strict._resolve_and_validate_upstream_url(
                "http://llm.vpc.internal/v1/messages",
                allowed_private_hosts=("llm.vpc.internal",),
                require_dns=True,
            )

    # URL /v1 normalization avoids /v1/v1 duplication
    assert _normalize_llm_upstream_url("https://api.openai.com/v1", "/v1/chat/completions") == (
        "https://api.openai.com/v1/chat/completions"
    )
    assert _normalize_llm_upstream_url("https://api.openai.com/v1/", "/v1/responses") == (
        "https://api.openai.com/v1/responses"
    )
    assert _normalize_llm_upstream_url("https://api.anthropic.com", "/v1/messages") == (
        "https://api.anthropic.com/v1/messages"
    )
    with pytest.raises(McpGatewayError, match="query or fragment"):
        _normalize_llm_upstream_url("https://api.openai.com/v1?x=1", "/v1/responses")


def test_llm_proxy_routes_streaming_disconnect_accounting_and_otlp(tmp_path: Path) -> None:
    """Test Anthropic/OpenAI/Codex JSON+SSE proxy, chunked POST, mid-stream disconnect, cost, and OTLP ingest."""
    store = SqliteStore(tmp_path / "ev.db", create=True)
    sm = LocalEnvSecretsManager(
        {
            "REAL_ANTHROPIC_KEY": "sk-ant-real-secret-999",
            "REAL_OPENAI_KEY": "sk-openai-real-secret-888",
        }
    )

    with _MockLlmServer() as mock_llm:
        ant_manifest = ModelManifest(
            uri="model://acme/fin/dev/claude-test",
            provider="anthropic",
            pinned_model_id="claude-sonnet-4-test",
            backend="litellm",
            endpoint=ModelEndpoint(kind="direct", base_url=mock_llm.base_url, credential_ref="env:REAL_ANTHROPIC_KEY"),
            pricing_usd_per_1m={"input": 3.0, "output": 15.0, "cached_input": 0.3},
            allowed_envs=("dev",),
            pinned_uri="model://acme/fin/dev/claude-test?at=commit:1111",
        )
        oa_manifest = ModelManifest(
            uri="model://acme/fin/dev/gpt-test",
            provider="openai",
            pinned_model_id="gpt-4o-test",
            backend="litellm",
            endpoint=ModelEndpoint(
                kind="direct",
                base_url=f"{mock_llm.base_url}/v1",  # trailing /v1 must normalize cleanly!
                credential_ref="env:REAL_OPENAI_KEY",
            ),
            pricing_usd_per_1m={"input": 2.5, "output": 10.0, "cached_input": 1.25},
            allowed_envs=("dev",),
            pinned_uri="model://acme/fin/dev/gpt-test?at=commit:2222",
        )

        # Open a real RunContext backed by SqliteStore so model_usage() / summary() work end-to-end
        run_dir = tmp_path / "runs" / "r1"
        run_dir.mkdir(parents=True)
        cat, _ = _make_catalog(tmp_path)
        broker = ResourceBroker([], physical_schemes=cat.stores.keys(), secrets_manager=sm)
        tel_policy = TelemetryPolicy.from_dict(
            {
                "version": 1,
                "libraries": {},
                "destinations": {"live": {"kind": "live", "receives": "usage"}},
                "hosts": [],
            }
        )
        tel = Telemetry(tel_policy, "lenient")
        ctx = RunContext.open(
            catalog=cat,
            store=store,
            runs_root=tmp_path / "runs",
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            broker=broker,
            resolver=ProvcatResolver(cat),
        )
        ctx.telemetry = tel
        gw = BrokerGateway(allow_http_loopback=True, max_otlp_spans_per_batch=3)
        session = gw.register_session(
            "exec-llm-1",
            ctx,
            broker,
            {},
            secrets_manager=sm,
            allowed_model_manifests=[ant_manifest, oa_manifest],
            llm_rate_limit_rpm=50,
            otlp_rate_limit_rpm=50,
        )
        tok = session.bearer_token

        with BrokerGatewayServer(gw, tcp_host="127.0.0.1", tcp_port=0) as srv:
            assert srv.url is not None

            # 1. Anthropic JSON via x-api-key + Transfer-Encoding: chunked request body
            st, _, raw = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/llm/anthropic/v1/messages",
                json.dumps({"model": "claude-sonnet-4-test", "messages": [{"role": "user", "content": "hi"}]}).encode(),
                {"x-api-key": tok, "anthropic-version": "2023-06-01", "anthropic-beta": "prompt-caching"},
                chunked=True,
            )
            assert st == 200, raw
            assert json.loads(raw)["id"] == "msg_1"
            last_req = mock_llm.received[-1]
            assert last_req["path"] == "/v1/messages"
            assert last_req["headers"]["x-api-key"] == "sk-ant-real-secret-999"
            assert last_req["headers"]["accept-encoding"] == "identity"
            assert tok not in json.dumps(last_req["headers"])

            # 2. Anthropic SSE streaming
            st, hdrs, raw = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/llm/anthropic/v1/messages",
                json.dumps({"model": "claude-sonnet-4-test", "stream": True, "messages": []}).encode(),
                {"x-api-key": tok},
            )
            assert st == 200
            assert "text/event-stream" in hdrs.get("content-type", "")
            assert b"message_stop" in raw

            # 3. OpenAI Chat Completions SSE streaming (verifies /v1/v1 normalization!)
            st, hdrs, raw = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/llm/openai/v1/chat/completions",
                json.dumps({"model": "gpt-4o-test", "stream": True, "messages": []}).encode(),
                {"Authorization": f"Bearer {tok}"},
            )
            assert st == 200
            assert mock_llm.received[-1]["path"] == "/v1/chat/completions"
            assert mock_llm.received[-1]["headers"]["authorization"] == "Bearer sk-openai-real-secret-888"
            assert b"[DONE]" in raw

            # 4. Codex alias -> /v1/responses authorized against provider: openai
            st, _, raw = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/llm/codex/v1/responses",
                json.dumps({"model": "gpt-4o-test", "stream": True, "input": "hello"}).encode(),
                {"Authorization": f"Bearer {tok}"},
            )
            assert st == 200
            assert mock_llm.received[-1]["path"] == "/v1/responses"
            assert b"response.completed" in raw

            # 5. OpenAI non-streaming /v1/responses using model:// URI rewritten to pinned_model_id
            st, _, raw = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/llm/openai/v1/responses",
                json.dumps({"model": oa_manifest.uri, "input": "hello"}).encode(),
                {"Authorization": f"Bearer {tok}"},
            )
            assert st == 200
            assert mock_llm.received[-1]["body"]["model"] == "gpt-4o-test"

            # 6. Mid-stream client disconnect still records observed model_called with disconnected=True
            mock_llm.mode = "slow_sse"
            parsed_srv = urllib.parse.urlsplit(srv.url)
            s_disc = socket.create_connection((parsed_srv.hostname or "127.0.0.1", parsed_srv.port or 80), timeout=5.0)
            req_b = json.dumps({"model": "gpt-4o-test", "stream": True, "messages": []}).encode()
            raw_http = (
                f"POST /api/v1/broker/exec-llm-1/llm/openai/v1/chat/completions HTTP/1.1\r\n"
                f"Host: 127.0.0.1\r\n"
                f"Authorization: Bearer {tok}\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(req_b)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("ascii") + req_b
            s_disc.sendall(raw_http)
            first_bytes = s_disc.recv(4096)
            assert b"200" in first_bytes
            s_disc.close()
            time.sleep(0.3)
            mock_llm.mode = "ok"

            # 7. Upstream error sanitization (zero upstream secret body leaked to worker)
            mock_llm.mode = "error"
            st, _, raw = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/llm/openai/v1/chat/completions",
                json.dumps({"model": "gpt-4o-test", "messages": []}).encode(),
                {"Authorization": f"Bearer {tok}"},
            )
            assert st == 500
            assert b"INTERNAL_UPSTREAM_SECRET_LEAK_XYZ" not in raw
            assert "upstream LLM provider returned HTTP 500" in json.loads(raw)["error"]

            # 8. Redirect rejected with 502
            mock_llm.mode = "redirect"
            st, _, raw = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/llm/openai/v1/chat/completions",
                json.dumps({"model": "gpt-4o-test", "messages": []}).encode(),
                {"Authorization": f"Bearer {tok}"},
            )
            assert st == 502
            mock_llm.mode = "ok"

            # 9. Path allowlist, traversal, query smuggling, wrong execution_id, wrong provider, unknown model
            for bad_path, expected_code in (
                ("/api/v1/broker/exec-llm-1/llm/openai/v1/files", 403),
                ("/api/v1/broker/exec-llm-1/llm/openai/v1/chat/completions?extra=1", 403),
                ("/api/v1/broker/exec-llm-1/llm/openai/v1/../v1/chat/completions", 403),
                ("/api/v1/broker/exec-llm-1/llm/openai/v1%2fchat/completions", 403),
                ("/api/v1/broker/exec-llm-1/llm/onlyone", 403),
                ("/api/v1/broker/exec-llm-1/otel/v1/metrics", 403),
                ("/api/v1/broker/exec-llm-1/otel/v1/traces?q=1", 403),
                ("/api/v1/broker/other-exec/llm/openai/v1/chat/completions", 401),
            ):
                st_b, _, _ = _http_post_tcp(
                    srv.url,
                    bad_path,
                    json.dumps({"model": "gpt-4o-test"}).encode(),
                    {"Authorization": f"Bearer {tok}"},
                )
                assert st_b == expected_code, (bad_path, st_b)

            # Wrong provider (anthropic model sent to openai route) -> 403
            st_wp, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/llm/openai/v1/chat/completions",
                json.dumps({"model": "claude-sonnet-4-test"}).encode(),
                {"Authorization": f"Bearer {tok}"},
            )
            assert st_wp == 403

            # Unauthorized model -> 403
            st_um, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/llm/openai/v1/chat/completions",
                json.dumps({"model": "gpt-unapproved"}).encode(),
                {"Authorization": f"Bearer {tok}"},
            )
            assert st_um == 403

            # Conflicting Authorization + x-api-key headers -> 401
            st_ch, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/llm/anthropic/v1/messages",
                json.dumps({"model": "claude-sonnet-4-test"}).encode(),
                {"Authorization": f"Bearer {tok}", "x-api-key": "wrong-key"},
            )
            assert st_ch == 401

            # 10. OTLP JSON ingest with secret scrubbing + TelemetryPolicy filtering + batch cap + 415
            otlp_batch = {
                "resourceSpans": [
                    {
                        "resource": {
                            "attributes": [
                                {"key": "service.name", "value": {"stringValue": "worker-svc"}},
                                {"key": "authorization", "value": {"stringValue": "Bearer SUPER_SECRET"}},
                            ]
                        },
                        "scopeSpans": [
                            {
                                "scope": {"name": "provrun.worker"},
                                "spans": [
                                    {
                                        "traceId": "01" * 16,
                                        "spanId": "02" * 8,
                                        "name": "agent.step",
                                        "startTimeUnixNano": "1000000",
                                        "endTimeUnixNano": "2000000",
                                        "status": {"code": "OK"},
                                        "attributes": [
                                            {"key": "gen_ai.request.model", "value": {"stringValue": "gpt-4o-test"}},
                                            {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "42"}},
                                            {"key": "http.header.x-api-key", "value": {"stringValue": "LEAK_API_KEY"}},
                                            {"key": "session_token", "value": {"stringValue": "LEAK_TOK"}},
                                            {
                                                "key": "user.prompt.body",
                                                "value": {"stringValue": "BODY_HIDDEN_AT_USAGE"},
                                            },
                                        ],
                                    }
                                ],
                            }
                        ],
                    }
                ]
            }
            st_o, _, raw_o = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/otel/v1/traces",
                json.dumps(otlp_batch).encode(),
                {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
                chunked=True,
            )
            assert st_o == 200, raw_o
            assert json.loads(raw_o)["accepted_spans"] == 1

            # Non-JSON content type -> 415
            st_415, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/otel/v1/traces",
                b"protobuf-bytes",
                {"Authorization": f"Bearer {tok}", "Content-Type": "application/x-protobuf"},
            )
            assert st_415 == 415

            # Batch exceeding max_otlp_spans_per_batch (3) -> 413
            too_many = {
                "resourceSpans": [
                    {"scopeSpans": [{"scope": {"name": "s"}, "spans": [{"name": f"sp-{i}"} for i in range(4)]}]}
                ]
            }
            st_413, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-llm-1/otel/v1/traces",
                json.dumps(too_many).encode(),
                {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
            )
            assert st_413 == 413

        gw.unregister_session("exec-llm-1")
        ctx.recorder.close()

    # Verify provevi events, model_usage(), summary(), disconnect capture, and OTLP scrubbing
    events = [EvidenceEvent.from_line(ln) for ln in store.read_run(ctx.run_id).lines()]
    model_evs = [e for e in events if e.type == "model_called"]
    assert len(model_evs) >= 7
    assert all(e.confidence == "observed" and e.component == "llm_proxy" for e in model_evs)
    assert all(e.data.get("source") == "llm_proxy" for e in model_evs)
    assert all(e.payload is None for e in model_evs)  # tier is "usage", never stores bodies!
    assert any(e.data.get("disconnected") is True for e in model_evs)
    assert any("toolu_123" in (e.data.get("tool_call_ids") or []) for e in model_evs)
    assert any("call_rsp_1" in (e.data.get("tool_call_ids") or []) for e in model_evs)

    usage_sum = store.model_usage([ctx.run_id])
    assert usage_sum["call_count"] >= 5
    assert usage_sum["input_tokens"] >= 200 + 120 + 100 + 80 + 90
    assert usage_sum["output_tokens"] >= 60 + 45 + 50 + 30 + 40
    assert usage_sum["cost_usd"] > 0.0

    span_evs = [e for e in events if e.type == "span_recorded"]
    assert len(span_evs) == 1
    sp = span_evs[0]
    assert sp.confidence == "parsed"
    assert sp.component == "otlp_ingest"
    assert sp.payload is None  # usage tier drops bodies
    sp_text = json.dumps(sp.data)
    assert "SUPER_SECRET" not in sp_text
    assert "LEAK_API_KEY" not in sp_text
    assert "LEAK_TOK" not in sp_text
    assert "BODY_HIDDEN_AT_USAGE" not in sp_text
    assert sp.data["attributes"].get("gen_ai.request.model") == "gpt-4o-test"
    assert sp.data["attributes"].get("gen_ai.usage.input_tokens") == 42


def test_e2e_isolated_worker_llm_proxy_otlp_verify_run_and_provui(tmp_path: Path) -> None:
    """End-to-end isolated code+pkg worker calls mock LLM + OTLP via relay with zero keys exposed + provui auth."""
    cat, cfg_path = _make_catalog(tmp_path)
    ev_store = SqliteStore(tmp_path / "e2e_ev.db", create=True)
    real_secret = "sk-e2e-host-only-secret-value-42"
    sm = LocalEnvSecretsManager({"E2E_OPENAI_KEY": real_secret})

    with _MockLlmServer() as mock_llm:
        m_uri = "model://acme/fin/dev/gpt-e2e"
        write_model(
            cat,
            m_uri,
            {
                "provider": "openai",
                "pinned_model_id": "gpt-4o-e2e",
                "backend": "litellm",
                "endpoint": {
                    "kind": "direct",
                    "base_url": f"{mock_llm.base_url}/v1",
                    "credential_ref": "env:E2E_OPENAI_KEY",
                },
                "pricing_usd_per_1m": {"input": 2.0, "output": 8.0, "cached_input": 1.0},
            },
            message="seed e2e model",
        )

        # Build a tiny code+pkg worker that uses OPENAI_BASE_URL/OPENAI_API_KEY + OTEL_EXPORTER_OTLP_TRACES_*
        worker_src = f"""
import json, os, pathlib, urllib.request, urllib.parse

# Verify host real API key is NEVER in environment or cmdline!
env_dump = json.dumps(dict(os.environ))
assert {real_secret!r} not in env_dump, "real API key leaked into worker env!"
cmdline_path = pathlib.Path("/proc/self/cmdline")
if cmdline_path.exists():
    assert {real_secret!r}.encode() not in cmdline_path.read_bytes(), "real API key leaked into cmdline!"

oa_base = os.environ["OPENAI_BASE_URL"].rstrip("/")
oa_key = os.environ["OPENAI_API_KEY"]
req_payload = json.dumps(
    {{"model": "gpt-4o-e2e", "stream": True, "messages": [{{"role": "user", "content": "hi"}}]}}
).encode()
req = urllib.request.Request(
    oa_base + "/chat/completions",
    data=req_payload,
    headers={{"Authorization": "Bearer " + oa_key, "Content-Type": "application/json"}},
    method="POST",
)
with urllib.request.urlopen(req, timeout=15) as resp:
    sse_text = resp.read().decode("utf-8")

otel_url = os.environ["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"]
otel_hdrs_raw = os.environ["OTEL_EXPORTER_OTLP_TRACES_HEADERS"]
k, _, v = otel_hdrs_raw.partition("=")
otel_hdr_val = urllib.parse.unquote(v)
otel_body = json.dumps({{
    "resourceSpans": [{{
        "scopeSpans": [{{
            "scope": {{"name": "e2e-worker"}},
            "spans": [{{
                "traceId": "aa" * 16,
                "spanId": "bb" * 8,
                "name": "worker.llm_call",
                "startTimeUnixNano": "100",
                "endTimeUnixNano": "200",
                "attributes": [
                    {{"key": "gen_ai.request.model", "value": {{"stringValue": "gpt-4o-e2e"}}}},
                    {{"key": "authorization", "value": {{"stringValue": "Bearer NEVER_STORE"}}}},
                ],
            }}],
        }}]
    }}]
}}).encode()
oreq = urllib.request.Request(
    otel_url,
    data=otel_body,
    headers={{k: otel_hdr_val, "Content-Type": "application/json"}},
    method="POST",
)
with urllib.request.urlopen(oreq, timeout=15) as oresp:
    otel_ack = json.loads(oresp.read().decode("utf-8"))

out_dir = pathlib.Path(os.environ["PROVRUN_OUTPUT_DIR"])
(out_dir / "response.json").write_text(
    json.dumps({{"sse_has_done": "[DONE]" in sse_text, "otel_accepted": otel_ack.get("accepted_spans")}}),
    encoding="utf-8",
)
"""
        cp_uri = "code+pkg://acme/fin/dev/llm-worker"
        fs = cat.fs(register=False)
        fs.pipe_file(f"{cp_uri}/source/worker.py", worker_src.encode("utf-8"))
        src_pin = str(fs.commit(f"{cp_uri}/source", message="seed worker"))
        src_sha = src_pin.split("?at=commit:", 1)[1]
        use_sandbox = "none"
        write_code_pkg(
            cat,
            cp_uri,
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "llm-worker",
                "source": {"repo": cp_uri, "commit": src_sha, "subdir": "source", "lockfile": ""},
                "runtime": {
                    "local_uv": {
                        "python": ">=3.11",
                        "entrypoint": ["python", "worker.py"],
                        "sandbox": use_sandbox,
                    }
                },
                "wire_protocol": "provrun-worker-v1",
            },
            message="seed code.yaml",
        )

        # Preflight validates llm_models and collects credential_refs without leasing
        seen_cb: list[str] = []
        rf = RunFile(
            settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
            agent=AgentSpec(
                name="llm-agent",
                backend="workflow",
                model=cp_uri,
                prompt="run llm",
                llm_models=[m_uri],
            ),
        )
        pf = preflight_isolated_run(cat, rf, on_llm_model_uri=seen_cb.append)
        assert pf.credential_refs == ("env:E2E_OPENAI_KEY",)

        # Run end-to-end via run_agent
        outcome = asyncio.run(
            run_agent(
                rf.agent,
                catalog=cat,
                store=ev_store,
                runs_root=tmp_path / "runs",
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                secrets_manager=sm,
                allow_http_loopback=True,
            )
        )
        assert outcome.status == "completed", outcome.error
        assert verify_run(outcome.folder).ok
        assert mock_llm.received
        assert mock_llm.received[-1]["headers"]["authorization"] == f"Bearer {real_secret}"

        # Verify model_usage() and OTLP span recorded in SqliteStore
        mu = ev_store.model_usage([outcome.run_id])
        assert mu["call_count"] == 1
        assert mu["input_tokens"] == 100
        assert mu["output_tokens"] == 50
        assert mu["cost_usd"] > 0.0
        evs = [EvidenceEvent.from_line(ln) for ln in ev_store.read_run(outcome.run_id).lines()]
        assert any(e.type == "model_called" and e.confidence == "observed" for e in evs)
        sp_evs = [e for e in evs if e.type == "span_recorded" and e.component == "otlp_ingest"]
        assert len(sp_evs) == 1
        assert sp_evs[0].confidence == "parsed"
        assert "NEVER_STORE" not in json.dumps(sp_evs[0].data)

        # code.yaml-declared llm_models fails closed if caller does not authorize it
        cp_decl_uri = "code+pkg://acme/fin/dev/llm-decl-worker"
        fs.pipe_file(f"{cp_decl_uri}/source/worker.py", worker_src.encode("utf-8"))
        d_pin = str(fs.commit(f"{cp_decl_uri}/source", message="seed decl worker"))
        d_sha = d_pin.split("?at=commit:", 1)[1]
        write_code_pkg(
            cat,
            cp_decl_uri,
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "llm-decl-worker",
                "source": {"repo": cp_decl_uri, "commit": d_sha, "subdir": "source", "lockfile": ""},
                "runtime": {
                    "local_uv": {
                        "python": ">=3.11",
                        "entrypoint": ["python", "worker.py"],
                        "sandbox": "none",
                    }
                },
                "llm_models": [m_uri],
                "wire_protocol": "provrun-worker-v1",
            },
            message="seed decl code.yaml",
        )
        cb_decl: list[str] = []
        rf_decl = RunFile(
            settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
            agent=AgentSpec(name="decl", backend="workflow", model=cp_decl_uri, prompt="hi"),
        )
        pf_decl = preflight_isolated_run(cat, rf_decl, on_llm_model_uri=cb_decl.append)
        assert cb_decl == [m_uri]
        assert pf_decl.credential_refs == ("env:E2E_OPENAI_KEY",)

        # Without allow=[m_uri], ResourceBroker denies code.yaml's unapproved llm_models!
        denied_out = asyncio.run(
            run_agent(
                rf_decl.agent,
                catalog=cat,
                store=ev_store,
                runs_root=tmp_path / "runs",
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                secrets_manager=sm,
                allow_http_loopback=True,
            )
        )
        assert denied_out.status == "failed"

        # With explicit allow=[m_uri], it succeeds!
        allowed_out = asyncio.run(
            run_agent(
                rf_decl.agent,
                catalog=cat,
                store=ev_store,
                runs_root=tmp_path / "runs",
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                allow=[m_uri],
                secrets_manager=sm,
                allow_http_loopback=True,
            )
        )
        assert allowed_out.status == "completed", allowed_out.error

        # provui confinement & broker checks for llm_models (runs + sweeps + code.yaml + agent://)
        from fastapi.testclient import TestClient
        from provrun.access import Grant
        from provrun.orchestrator import LocalProcessOrchestrator, SqliteExecutionStore
        from provui.app import create_app
        from provui.auth import PasswordFileAuthProvider, UserRecord, hash_password, save_users_file
        from provui.broker import ActionRequest, PermissionBroker
        from provui.identity import Principal
        from provui.jobs import JobSupervisor
        from provui.worker import _expand_agent_manifest_uris, _expand_code_pkg_uris

        assert m_uri in _expand_code_pkg_uris(cat, cp_decl_uri, settings={}, env="dev")
        ag_u = "agent://acme/fin/dev/ag-llm"
        write_agent(cat, ag_u, {"model": cp_uri, "llm_models": [m_uri]}, message="seed ag")
        assert m_uri in _expand_agent_manifest_uris(cat, ag_u)

        class _DenyModelBroker(PermissionBroker):
            name = "deny-model"

            def decide_action(self, request: ActionRequest) -> Any:
                if request.resource.startswith(m_uri):
                    return Grant(
                        id="g-deny-m",
                        uri=request.resource,
                        mode=request.action,
                        decision="deny",
                        reason="model denied",
                        expires_at=None,
                        policy="deny-model",
                    )
                return Grant(
                    id="g-allow",
                    uri=request.resource,
                    mode=request.action,
                    decision="grant",
                    reason="ok",
                    expires_at=None,
                    policy="deny-model",
                )

            def effective_permissions(self, resource: str, roles: Any, *, read_only: bool = False) -> list[Any]:
                return []

        users_f = tmp_path / "ui_users.yaml"
        save_users_file(
            users_f,
            {
                "alice": UserRecord(
                    principal=Principal(
                        id="alice",
                        actor="alice@acme.example",
                        display_name="Alice",
                        org="acme",
                        roles=("researcher", "systems"),
                    ),
                    password_hash=hash_password("pw-123456"),
                )
            },
        )
        ui_exec = SqliteExecutionStore(tmp_path / "ui_exec.db")
        ui_ev = SqliteStore(tmp_path / "ui_ev.db", create=True)
        ui_app = create_app(
            auth_provider=PasswordFileAuthProvider(
                users_file=users_f, session_secret="test-secret-key-0123456789abcdef"
            ),
            broker=_DenyModelBroker(),
            catalog_source=YamlConfig(cfg_path, writable=True),
            evidence_store=ui_ev,
            job_supervisor=JobSupervisor(
                ui_exec,
                work_dir=tmp_path / "ui_work",
                catalog_config=str(cfg_path),
                evidence_db=tmp_path / "ui_ev.db",
                runs_root=tmp_path / "ui_runs",
                orchestrator=LocalProcessOrchestrator(ui_exec, work_dir=tmp_path / "ui_cli"),
            ),
        )
        with TestClient(ui_app) as client:
            login = client.post("/auth/login", json={"username": "alice", "password": "pw-123456"})
            assert login.status_code == 200
            hdr = {"X-CSRF-Token": login.cookies.get("provui_csrf") or ""}
            # Direct llm_models on /api/v1/runs denied by broker
            r1 = client.post(
                "/api/v1/runs",
                headers=hdr,
                json={
                    "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                    "agent": {
                        "name": "a",
                        "backend": "workflow",
                        "model": cp_uri,
                        "prompt": "hi",
                        "llm_models": [m_uri],
                    },
                    "dry_run": True,
                },
            )
            assert r1.status_code == 403, r1.text
            # Transitive code.yaml llm_models on /api/v1/runs denied by on_llm_model_uri
            r2 = client.post(
                "/api/v1/runs",
                headers=hdr,
                json={
                    "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                    "agent": {"name": "a", "backend": "workflow", "model": cp_decl_uri, "prompt": "hi"},
                    "dry_run": True,
                },
            )
            assert r2.status_code == 403, r2.text
            # mock_response rejected when llm_models is set
            r3 = client.post(
                "/api/v1/runs",
                headers=hdr,
                json={
                    "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                    "agent": {
                        "name": "a",
                        "backend": "litellm",
                        "model": "mock-m",
                        "prompt": "hi",
                        "llm_models": [m_uri],
                    },
                    "mock_response": "nope",
                    "dry_run": True,
                },
            )
            assert r3.status_code == 400, r3.text
            # Sweep with direct llm_models denied by broker
            r4 = client.post(
                "/api/v1/evals/sweeps",
                headers=hdr,
                json={
                    "sweep": {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                        "setups": [{"name": "s1", "backend": "workflow", "model": cp_uri, "llm_models": [m_uri]}],
                        "questions": [{"id": "q1", "prompt": "hi"}],
                    }
                },
            )
            assert r4.status_code == 403, r4.text
            # Sweep with code.yaml llm_models denied by on_llm_model_uri
            r5 = client.post(
                "/api/v1/evals/sweeps",
                headers=hdr,
                json={
                    "sweep": {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                        "setups": [{"name": "s1", "backend": "workflow", "model": cp_decl_uri}],
                        "questions": [{"id": "q1", "prompt": "hi"}],
                    }
                },
            )
            assert r5.status_code == 403, r5.text

        # Sweep preflight + run_sweep with otel_ingest and llm_models
        sw_spec = SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                "setups": [
                    {
                        "name": "s1",
                        "backend": "workflow",
                        "model": cp_uri,
                        "llm_models": [m_uri],
                        "otel_ingest": True,
                    }
                ],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        )
        sw_pf = preflight_isolated_sweep(cat, sw_spec)
        assert sw_pf.credential_refs == ("env:E2E_OPENAI_KEY",)
        sw_out = asyncio.run(
            run_sweep(
                sw_spec,
                catalog=cat,
                store=ev_store,
                runs_root=tmp_path / "sw_runs",
                secrets_manager=sm,
                allow_http_loopback=True,
            )
        )
        assert sw_out.completed == 1 and sw_out.failed == 0


def test_llm_proxy_bodies_tier_truncation_rate_limits_and_edge_branches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise bodies telemetry tier, truncation, rate limits, chunked parser errors, and profile disabled."""
    cat, _ = _make_catalog(tmp_path)
    store = SqliteStore(tmp_path / "edge_ev.db", create=True)
    sm = LocalEnvSecretsManager({"K1": "secret-k1"})

    with _MockLlmServer() as mock_llm:
        oa_manifest = ModelManifest(
            uri="model://acme/fin/dev/m-edge",
            provider="openai",
            pinned_model_id="gpt-edge",
            backend="litellm",
            endpoint=ModelEndpoint(kind="direct", base_url=mock_llm.base_url, credential_ref="env:K1"),
            allowed_envs=("dev",),
        )
        run_dir = tmp_path / "runs" / "r_bodies"
        run_dir.mkdir(parents=True)
        pol_bodies = TelemetryPolicy.from_dict(
            {
                "version": 1,
                "libraries": {},
                "destinations": {"live": {"kind": "live", "receives": "bodies"}},
                "hosts": [],
            }
        )
        broker = ResourceBroker([], physical_schemes=cat.stores.keys(), secrets_manager=sm)
        ctx = RunContext.open(
            catalog=cat,
            store=store,
            runs_root=tmp_path / "runs",
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            broker=broker,
            resolver=ProvcatResolver(cat),
        )
        ctx.telemetry = Telemetry(pol_bodies, "lenient")
        gw = BrokerGateway(
            allow_http_loopback=True,
            max_llm_request_bytes=1024,
            max_llm_response_bytes=1024,
            max_otlp_request_bytes=2048,
        )
        sess = gw.register_session(
            "exec-edge",
            ctx,
            broker,
            {},
            secrets_manager=sm,
            allowed_model_manifests={"gpt-edge": oa_manifest},
            llm_rate_limit_rpm=5,
            otlp_rate_limit_rpm=2,
        )
        tok = sess.bearer_token
        with BrokerGatewayServer(gw, tcp_host="127.0.0.1", tcp_port=0) as srv:
            assert srv.url is not None
            # 1. Bodies tier stores request/response payload + OTLP events/links/body_attrs with secrets scrubbed
            st, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-edge/llm/openai/v1/chat/completions",
                json.dumps({"model": "gpt-edge", "messages": [{"role": "user", "content": "keep-body"}]}).encode(),
                {"Authorization": f"Bearer {tok}"},
            )
            assert st == 200

            # 2. Huge non-streaming JSON response exceeds max_llm_response_bytes -> 502 + truncated=True
            mock_llm.mode = "huge_json"
            st_hj, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-edge/llm/openai/v1/chat/completions",
                json.dumps({"model": "gpt-edge", "messages": []}).encode(),
                {"Authorization": f"Bearer {tok}"},
            )
            assert st_hj == 502

            # 3. Huge SSE response truncated cleanly at max_llm_response_bytes (omits final 0-chunk -> IncompleteRead)
            mock_llm.mode = "huge_sse"
            with pytest.raises(http.client.IncompleteRead) as inc_exc:
                _http_post_tcp(
                    srv.url,
                    "/api/v1/broker/exec-edge/llm/openai/v1/chat/completions",
                    json.dumps({"model": "gpt-edge", "stream": True, "messages": []}).encode(),
                    {"Authorization": f"Bearer {tok}"},
                )
            assert len(inc_exc.value.partial) == 1024
            mock_llm.mode = "ok"

            # 4. Oversized chunked request body -> 413
            st_big, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-edge/llm/openai/v1/chat/completions",
                b'{"model":"gpt-edge","pad":"' + (b"z" * 1200) + b'"}',
                {"Authorization": f"Bearer {tok}"},
                chunked=True,
            )
            assert st_big == 413

            # 5. OTLP bodies tier records events, links, and non-secret body attrs (scrubbing secrets)
            otlp_bodies = {
                "resourceSpans": [
                    {
                        "scopeSpans": [
                            {
                                "scope": {"name": "body-scope"},
                                "spans": [
                                    {
                                        "traceId": "11" * 16,
                                        "spanId": "22" * 8,
                                        "name": "s-body",
                                        "startTimeUnixNano": 10,
                                        "endTimeUnixNano": 20,
                                        "attributes": [
                                            {"key": "custom.prompt", "value": {"stringValue": "visible-at-bodies"}},
                                            {
                                                "key": "custom.arr",
                                                "value": {
                                                    "arrayValue": {
                                                        "values": [{"boolValue": True}, {"doubleValue": 1.5}]
                                                    }
                                                },
                                            },
                                            {
                                                "key": "custom.kv",
                                                "value": {
                                                    "kvlistValue": {
                                                        "values": [
                                                            {"key": "ok", "value": {"stringValue": "v"}},
                                                            {"key": "password", "value": {"stringValue": "NO"}},
                                                        ]
                                                    }
                                                },
                                            },
                                        ],
                                        "events": [
                                            {
                                                "name": "ev1",
                                                "timeUnixNano": "15",
                                                "attributes": [
                                                    {"key": "msg", "value": {"stringValue": "hi"}},
                                                    {"key": "cookie", "value": {"stringValue": "SECRET_COOKIE"}},
                                                ],
                                            }
                                        ],
                                        "links": [
                                            {
                                                "traceId": "33" * 16,
                                                "spanId": "44" * 8,
                                                "attributes": [
                                                    {"key": "bearer_tok", "value": {"stringValue": "NO_BEARER"}}
                                                ],
                                            }
                                        ],
                                    }
                                ],
                            }
                        ]
                    }
                ]
            }
            st_ob, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-edge/otel/v1/traces",
                json.dumps(otlp_bodies).encode(),
                {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
            )
            assert st_ob == 200
            # Second OTLP call OK, third hits rate limit (rpm=2) -> 429
            st_o2, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-edge/otel/v1/traces",
                b"{}",
                {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
            )
            assert st_o2 == 200
            st_o3, _, _ = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-edge/otel/v1/traces",
                b"{}",
                {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
            )
            assert st_o3 == 429

        gw.unregister_session("exec-edge")
        ctx.recorder.close()

    evs = [EvidenceEvent.from_line(ln) for ln in store.read_run(ctx.run_id).lines()]
    m_evs = [e for e in evs if e.type == "model_called"]
    assert any(e.payload is not None for e in m_evs)
    assert any(e.data.get("truncated") is True for e in m_evs)
    sp_evs = [e for e in evs if e.type == "span_recorded"]
    assert len(sp_evs) == 1 and sp_evs[0].payload is not None

    # Profile with llm_proxy_enabled=False denies LLM proxy calls
    pol_disabled = ProfilePolicy(llm_proxy_enabled=False)
    broker_dis = ResourceBroker([], physical_schemes=cat.stores.keys(), profile=pol_disabled, secrets_manager=sm)
    run_dir2 = tmp_path / "runs" / "r_dis"
    run_dir2.mkdir(parents=True)
    ctx2 = RunContext.open(
        catalog=cat,
        store=store,
        runs_root=tmp_path / "runs2",
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        broker=broker_dis,
        resolver=ProvcatResolver(cat),
    )
    gw2 = BrokerGateway(allow_http_loopback=True)
    s2 = gw2.register_session(
        "exec-dis", ctx2, broker_dis, {}, secrets_manager=sm, allowed_model_manifests=[oa_manifest]
    )
    with pytest.raises(McpGatewayError, match="disables Host LLM Egress Proxy"):
        gw2.proxy_llm_request(s2, "openai", "/v1/chat/completions", b'{"model":"gpt-edge"}', {})
    gw2.unregister_session("exec-dis")
    ctx2.recorder.close()

    # _read_http_body smuggling & error branches
    import io
    from email.message import Message

    m_both = Message()
    m_both["Transfer-Encoding"] = "chunked"
    m_both["Content-Length"] = "5"
    with pytest.raises(McpGatewayError, match="conflicting"):
        _read_http_body(m_both, io.BytesIO(b"hello"), max_bytes=100)

    m_gzip = Message()
    m_gzip["Transfer-Encoding"] = "gzip"
    with pytest.raises(McpGatewayError, match="only Transfer-Encoding: chunked"):
        _read_http_body(m_gzip, io.BytesIO(b""), max_bytes=100)

    m_bad_chunk = Message()
    m_bad_chunk["Transfer-Encoding"] = "chunked"
    with pytest.raises(McpGatewayError, match="invalid chunk size"):
        _read_http_body(m_bad_chunk, io.BytesIO(b"ZZZ\r\n"), max_bytes=100)

    # build_rerun_spec preserves llm_models and otel_ingest
    rerun_bundle = tmp_path / "runs" / "r_rerun"
    rerun_bundle.mkdir(parents=True)
    rr_agent = AgentSpec(
        name="rr",
        backend="workflow",
        model="code+pkg://acme/fin/dev/w",
        prompt="hi",
        llm_models=["model://acme/fin/dev/m1"],
        otel_ingest=True,
    )
    ctx_rr = RunContext.open(
        catalog=cat,
        store=store,
        runs_root=tmp_path / "runs_rr",
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        broker=broker,
        resolver=ProvcatResolver(cat),
        data={
            "agent": "rr",
            "backend": "workflow",
            "spec": rr_agent.to_dict(),
        },
    )
    ctx_rr.recorder.close()
    rr_doc = build_rerun_spec(store, ctx_rr.run_id)
    assert rr_doc["agent"]["llm_models"] == ["model://acme/fin/dev/m1"]
    assert rr_doc["agent"]["otel_ingest"] is True


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="bubblewrap (bwrap) not installed")
def test_live_bwrap_unshare_net_llm_proxy_and_otlp(tmp_path: Path) -> None:
    """Live air-gapped bwrap --unshare-net worker calls mock LLM + OTLP via relay with direct TCP blocked."""
    import subprocess

    probe = subprocess.run(["bwrap", "--ro-bind", "/", "/", "--unshare-net", "--", "true"], capture_output=True)
    if probe.returncode != 0:
        pytest.skip(f"bwrap --unshare-net unavailable in this environment: {probe.stderr.decode(errors='replace')}")

    cat, _ = _make_catalog(tmp_path)
    ev_store = SqliteStore(tmp_path / "bwrap_ev.db", create=True)
    real_secret = "sk-bwrap-host-only-secret-999"
    sm = LocalEnvSecretsManager({"BWRAP_OPENAI_KEY": real_secret})

    with _MockLlmServer() as mock_llm:
        m_uri = "model://acme/fin/dev/gpt-bwrap"
        write_model(
            cat,
            m_uri,
            {
                "provider": "openai",
                "pinned_model_id": "gpt-4o-bwrap",
                "backend": "litellm",
                "endpoint": {
                    "kind": "direct",
                    "base_url": f"{mock_llm.base_url}/v1",
                    "credential_ref": "env:BWRAP_OPENAI_KEY",
                },
                "pricing_usd_per_1m": {"input": 2.0, "output": 8.0},
            },
            message="seed bwrap model",
        )
        # Worker proves: (1) direct TCP to mock_llm port fails inside --unshare-net,
        # (2) OPENAI_BASE_URL streaming succeeds via loopback relay, (3) OTLP span succeeds,
        # (4) real secret is nowhere in env or cmdline.
        mock_port = urllib.parse.urlsplit(mock_llm.base_url).port
        worker_py = f"""
import json, os, pathlib, socket, urllib.request, urllib.parse

assert {real_secret!r} not in json.dumps(dict(os.environ))
assert {real_secret!r}.encode() not in pathlib.Path("/proc/self/cmdline").read_bytes()

# Direct connection to host mock_llm port MUST fail inside --unshare-net
direct_blocked = False
try:
    s = socket.create_connection(("127.0.0.1", {mock_port}), timeout=1.0)
    s.close()
except OSError:
    direct_blocked = True
assert direct_blocked, "direct TCP to host mock LLM should be blocked inside bwrap --unshare-net!"

oa_base = os.environ["OPENAI_BASE_URL"].rstrip("/")
oa_key = os.environ["OPENAI_API_KEY"]
req_payload = json.dumps(
    {{"model": "gpt-4o-bwrap", "stream": True, "messages": [{{"role": "user", "content": "hi"}}]}}
).encode()
req = urllib.request.Request(
    oa_base + "/chat/completions",
    data=req_payload,
    headers={{"Authorization": "Bearer " + oa_key, "Content-Type": "application/json"}},
    method="POST",
)
with urllib.request.urlopen(req, timeout=15) as resp:
    sse = resp.read().decode("utf-8")
assert "[DONE]" in sse

otel_url = os.environ["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"]
k, _, v = os.environ["OTEL_EXPORTER_OTLP_TRACES_HEADERS"].partition("=")
otel_payload = json.dumps(
    {{
        "resourceSpans": [
            {{
                "scopeSpans": [
                    {{
                        "scope": {{"name": "bwrap-w"}},
                        "spans": [{{"name": "bwrap.step", "traceId": "cc" * 16, "spanId": "dd" * 8}}],
                    }}
                ]
            }}
        ]
    }}
).encode()
oreq = urllib.request.Request(
    otel_url,
    data=otel_payload,
    headers={{k: urllib.parse.unquote(v), "Content-Type": "application/json"}},
    method="POST",
)
with urllib.request.urlopen(oreq, timeout=15) as oresp:
    assert json.loads(oresp.read().decode("utf-8"))["accepted_spans"] == 1

out_dir = pathlib.Path(os.environ["PROVRUN_OUTPUT_DIR"])
(out_dir / "response.json").write_text(json.dumps({{"ok": True, "direct_blocked": direct_blocked}}), encoding="utf-8")
"""
        cp_uri = "code+pkg://acme/fin/dev/bwrap-llm-w"
        fs = cat.fs(register=False)
        fs.pipe_file(f"{cp_uri}/source/worker.py", worker_py.encode("utf-8"))
        pin = str(fs.commit(f"{cp_uri}/source", message="seed bwrap worker"))
        sha = pin.split("?at=commit:", 1)[1]
        write_code_pkg(
            cat,
            cp_uri,
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "bwrap-llm-w",
                "source": {"repo": cp_uri, "commit": sha, "subdir": "source", "lockfile": ""},
                "runtime": {
                    "local_uv": {
                        "python": ">=3.11",
                        "entrypoint": ["python", "worker.py"],
                        "sandbox": "bwrap",
                    }
                },
                "wire_protocol": "provrun-worker-v1",
            },
            message="seed bwrap code.yaml",
        )
        outcome = asyncio.run(
            run_agent(
                AgentSpec(
                    name="bwrap-llm",
                    backend="workflow",
                    model=cp_uri,
                    prompt="go",
                    llm_models=[m_uri],
                ),
                catalog=cat,
                store=ev_store,
                runs_root=tmp_path / "runs",
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                secrets_manager=sm,
                allow_http_loopback=True,
            )
        )
        assert outcome.status == "completed", outcome.error
        assert verify_run(outcome.folder).ok
        assert ev_store.model_usage([outcome.run_id])["input_tokens"] == 100


def test_stage1b_r1_adversarial_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression tests for PR 1B Round 1 MUST-FIX findings (MF-1 through MF-7)."""
    # MF-2: CGNAT/Alibaba IMDS, 0.0.0.0/8, site-local, TEST-NET blocked; ULA allowed with allow_private (not AWS IMDS)
    for always_blocked in (
        "100.64.0.1",
        "100.100.100.200",
        "::ffff:100.100.100.200",
        "0.0.0.1",
        "fec0::1",
        "192.0.2.1",
        "198.18.0.1",
        "fd00:ec2::254",
    ):
        ip_o = ipaddress.ip_address(always_blocked)
        assert _is_forbidden_upstream_ip(ip_o, allow_loopback=True, allow_private=True) is True, always_blocked
    assert _is_forbidden_upstream_ip(ipaddress.ip_address("fc00::1"), allow_private=False) is True
    assert _is_forbidden_upstream_ip(ipaddress.ip_address("fc00::1"), allow_private=True) is False

    # MF-2: MCP _call_upstream_http fails closed on DNS failure & redirects via IP-pinned connection
    gw_mcp = BrokerGateway(allow_http_loopback=True)
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.mcp_gateway.socket.getaddrinfo",
            lambda *a, **kw: (_ for _ in ()).throw(OSError("dns down")),
        )
        with pytest.raises(McpGatewayError, match="DNS resolution failed"):
            gw_mcp._call_upstream_http("https://mcp.unreachable.example/mcp", {}, {}, 5.0, 4096)

    cat, cfg_path = _make_catalog(tmp_path)
    store = SqliteStore(tmp_path / "r1_ev.db", create=True)
    sm = LocalEnvSecretsManager({"K_ANT": "sk-ant-r1", "K_OA": "sk-oa-r1"})

    with _MockLlmServer() as mock_llm:
        # MF-2: MCP _call_upstream_http rejects 302 redirect via _PinnedHTTPConnection
        mock_llm.mode = "redirect"
        with pytest.raises(McpGatewayError, match="redirect"):
            gw_mcp._call_upstream_http(f"{mock_llm.base_url}/mcp", {}, {}, 5.0, 4096)
        mock_llm.mode = "ok"

        oa_m = ModelManifest(
            uri="model://acme/fin/dev/gpt-r1",
            provider="openai",
            pinned_model_id="gpt-4o-r1",
            backend="litellm",
            endpoint=ModelEndpoint(kind="direct", base_url=f"{mock_llm.base_url}/v1", credential_ref="env:K_OA"),
            pricing_usd_per_1m={"input": 2.0, "output": 8.0, "cached_input": 1.0},
            allowed_envs=("dev",),
            pinned_uri="model://acme/fin/dev/gpt-r1?at=commit:aaaa",
        )
        ant_m = ModelManifest(
            uri="model://acme/fin/dev/claude-r1",
            provider="anthropic",
            pinned_model_id="claude-sonnet-r1",
            backend="litellm",
            endpoint=ModelEndpoint(kind="direct", base_url=mock_llm.base_url, credential_ref="env:K_ANT"),
            pricing_usd_per_1m={"input": 3.0, "output": 15.0, "cached_input": 0.3},
            allowed_envs=("dev",),
            pinned_uri="model://acme/fin/dev/claude-r1?at=commit:bbbb",
        )

        # MF-1 + MF-4: Active ProfilePolicy with llm_proxy_enabled=True and provider-prefixed allowed/denied models
        pol_allow = ProfilePolicy(
            llm_proxy_enabled=True, allowed_models=("openai/gpt-4o-r1", "anthropic:claude-sonnet-r1")
        )
        broker_allow = ResourceBroker([], physical_schemes=cat.stores.keys(), profile=pol_allow, secrets_manager=sm)
        ctx_ok = RunContext.open(
            catalog=cat,
            store=store,
            runs_root=tmp_path / "runs_ok",
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            broker=broker_allow,
            resolver=ProvcatResolver(cat),
        )
        gw = BrokerGateway(allow_http_loopback=True)
        sess = gw.register_session(
            "exec-r1",
            ctx_ok,
            broker_allow,
            {},
            secrets_manager=sm,
            allowed_model_manifests=[oa_m, ant_m],
        )
        tok = sess.bearer_token

        with BrokerGatewayServer(gw, tcp_host="127.0.0.1", tcp_port=0) as srv:
            assert srv.url is not None
            # MF-1 + MF-4: HTTP 200 (not 500 TypeError!) under active ProfilePolicy
            st, _, raw = _http_post_tcp(
                srv.url,
                "/api/v1/broker/exec-r1/llm/openai/v1/chat/completions",
                json.dumps({"model": "gpt-4o-r1", "messages": []}).encode(),
                {"Authorization": f"Bearer {tok}"},
            )
            assert st == 200, raw

            # MF-3: Duplicate Authorization or x-api-key headers MUST be rejected with 401 across all routes
            parsed_s = urllib.parse.urlsplit(srv.url)
            for req_line, hdr_lines in (
                (
                    "POST /api/v1/broker/exec-r1/llm/openai/v1/chat/completions HTTP/1.1",
                    ["Authorization: Bearer EVIL", f"Authorization: Bearer {tok}"],
                ),
                (
                    "POST /api/v1/broker/exec-r1/llm/anthropic/v1/messages HTTP/1.1",
                    ["x-api-key: EVIL", f"x-api-key: {tok}"],
                ),
                (
                    "POST /api/v1/broker/exec-r1/otel/v1/traces HTTP/1.1",
                    [f"Authorization: Bearer {tok}", "Authorization: Bearer EVIL"],
                ),
                (
                    "GET /api/v1/broker/exec-r1/tools HTTP/1.1",
                    [f"Authorization: Bearer {tok}", "Authorization: Bearer EVIL"],
                ),
            ):
                s_dup = socket.create_connection((parsed_s.hostname or "127.0.0.1", parsed_s.port or 80), timeout=5.0)
                try:
                    raw_req = (
                        req_line
                        + "\r\nHost: 127.0.0.1\r\n"
                        + "\r\n".join(hdr_lines)
                        + "\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
                    ).encode("ascii")
                    s_dup.sendall(raw_req)
                    reply = s_dup.recv(4096)
                    assert reply.startswith(b"HTTP/1.1 401"), (req_line, reply[:80])
                finally:
                    s_dup.close()

            # MF-5: stream_start OSError marks disconnected=True cleanly without raising 502
            def _boom_start(_st: int, _ct: str) -> None:
                raise BrokenPipeError("client gone before headers")

            res_disc = gw.proxy_llm_request(
                sess,
                "openai",
                "/v1/chat/completions",
                json.dumps({"model": "gpt-4o-r1", "stream": True, "messages": []}).encode(),
                {},
                stream_start=_boom_start,
            )
            assert res_disc is None

            # MF-5: Mid-stream upstream OSError STILL flushes parsed SSE usage & tool_call_ids in finally
            class _FailingResp:
                status = 200

                def __init__(self) -> None:
                    self._calls = 0

                def getheader(self, name: str, default: str | None = None) -> str | None:
                    if name.lower() == "content-type":
                        return "text/event-stream"
                    return default

                def read1(self, _n: int) -> bytes:
                    self._calls += 1
                    if self._calls == 1:
                        return (
                            b'event: message_start\ndata: {"type":"message_start","message":{"usage":'
                            b'{"input_tokens":10,"cache_read_input_tokens":1000,"output_tokens":50}}}\n\n'
                            b'event: content_block_start\ndata: {"type":"content_block_start","index":0,'
                            b'"content_block":{"type":"tool_use","id":"toolu_mid_err"}}\n\n'
                        )
                    raise OSError("upstream reset mid-stream")

                read = read1

            class _FakeConn:
                def __init__(self, *_a: Any, **_kw: Any) -> None:
                    pass

                def request(self, *_a: Any, **_kw: Any) -> None:
                    pass

                def getresponse(self) -> _FailingResp:
                    return _FailingResp()

                def close(self) -> None:
                    pass

            with monkeypatch.context() as mp:
                mp.setattr("provrun.mcp_gateway._PinnedHTTPConnection", _FakeConn)
                with pytest.raises(McpGatewayError, match="upstream LLM transport error"):
                    gw.proxy_llm_request(
                        sess,
                        "anthropic",
                        "/v1/messages",
                        json.dumps({"model": "claude-sonnet-r1", "stream": True, "messages": []}).encode(),
                        {},
                    )

        gw.unregister_session("exec-r1")
        ctx_ok.recorder.close()

        evs_ok = [EvidenceEvent.from_line(ln) for ln in store.read_run(ctx_ok.run_id).lines()]
        m_evs_ok = [e for e in evs_ok if e.type == "model_called"]
        # MF-5: stream_start OSError recorded disconnected=True
        assert any(e.data.get("disconnected") is True for e in m_evs_ok)
        # MF-5 + MF-6: mid-stream upstream reset preserved toolu_mid_err AND computed exact Anthropic cached cost!
        mid_ev = next(e for e in m_evs_ok if "toolu_mid_err" in (e.data.get("tool_call_ids") or []))
        assert mid_ev.data["input_tokens"] == 1010  # 10 uncached + 1000 cached
        assert mid_ev.data["cached_tokens"] == 1000
        assert mid_ev.data["output_tokens"] == 50
        expected_cost = round(10 * 3.0 / 1_000_000 + 1000 * 0.3 / 1_000_000 + 50 * 15.0 / 1_000_000, 8)
        assert mid_ev.data["cost_usd"] == expected_cost

        # MF-4: denied_models with provider/id denies across proxy_llm_request AND preflight_isolated_run
        pol_deny = ProfilePolicy(llm_proxy_enabled=True, denied_models=("openai/gpt-4o-r1",))
        broker_deny = ResourceBroker([], physical_schemes=cat.stores.keys(), profile=pol_deny, secrets_manager=sm)
        ctx_deny = RunContext.open(
            catalog=cat,
            store=store,
            runs_root=tmp_path / "runs_deny",
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            broker=broker_deny,
            resolver=ProvcatResolver(cat),
        )
        gw_d = BrokerGateway(allow_http_loopback=True)
        sd = gw_d.register_session(
            "exec-d", ctx_deny, broker_deny, {}, secrets_manager=sm, allowed_model_manifests=[oa_m]
        )
        with pytest.raises(McpGatewayError, match="denies model"):
            gw_d.proxy_llm_request(sd, "openai", "/v1/chat/completions", b'{"model":"gpt-4o-r1"}', {})
        gw_d.unregister_session("exec-d")
        ctx_deny.recorder.close()

        # MF-4 in preflight_isolated_run
        from provevi import write_profile

        m_uri_r1 = "model://acme/fin/dev/gpt-r1"
        write_model(
            cat,
            m_uri_r1,
            {
                "provider": "openai",
                "pinned_model_id": "gpt-4o-r1",
                "backend": "litellm",
                "endpoint": {"kind": "direct", "base_url": f"{mock_llm.base_url}/v1", "credential_ref": "env:K_OA"},
            },
            message="seed r1 model",
        )
        prof_deny_uri = "profile://acme/fin/dev/deny-oa"
        write_profile(
            cat,
            prof_deny_uri,
            {"execution": {"denied_models": ["openai/gpt-4o-r1"]}},
            message="seed deny profile",
        )
        rf_deny = RunFile(
            settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice", profile_pin=prof_deny_uri),
            agent=AgentSpec(name="a", backend="litellm", model="mock-m", prompt="p", llm_models=[m_uri_r1]),
        )
        with pytest.raises(ProveviError, match="denies model"):
            preflight_isolated_run(cat, rf_deny)

        # MF-7: cli.cmd_run enables default_secrets_manager when llm_models is declared ONLY in code.yaml
        cp_r1 = "code+pkg://acme/fin/dev/cli-sm-worker"
        fs = cat.fs(register=False)
        fs.pipe_file(
            f"{cp_r1}/source/worker.py",
            (
                "import json, os, pathlib, urllib.request\n"
                "req = urllib.request.Request(os.environ['OPENAI_BASE_URL'].rstrip('/') + '/chat/completions', "
                "data=json.dumps({'model': 'gpt-4o-r1', 'messages': []}).encode(), "
                "headers={'Authorization': 'Bearer ' + os.environ['OPENAI_API_KEY'], "
                "'Content-Type': 'application/json'}, method='POST')\n"
                "with urllib.request.urlopen(req, timeout=15) as r:\n"
                "    resp = json.loads(r.read().decode())\n"
                "pathlib.Path(os.environ['PROVRUN_OUTPUT_DIR'], 'response.json').write_text(json.dumps(resp))\n"
            ).encode("utf-8"),
        )
        pin_r1 = str(fs.commit(f"{cp_r1}/source", message="seed cli worker"))
        sha_r1 = pin_r1.split("?at=commit:", 1)[1]
        write_code_pkg(
            cat,
            cp_r1,
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "cli-sm-worker",
                "source": {"repo": cp_r1, "commit": sha_r1, "subdir": "source", "lockfile": ""},
                "runtime": {"local_uv": {"python": ">=3.11", "entrypoint": ["python", "worker.py"], "sandbox": "none"}},
                "llm_models": [m_uri_r1],
                "wire_protocol": "provrun-worker-v1",
            },
            message="seed cli code.yaml",
        )
        run_yaml_p = tmp_path / "run_cli_r1.yaml"
        run_yaml_p.write_text(
            yaml.safe_dump(
                {
                    "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice", "allow": [m_uri_r1]},
                    "agent": {"name": "cli-a", "backend": "workflow", "model": cp_r1, "prompt": "go"},
                }
            ),
            encoding="utf-8",
        )
        from provrun.cli import main as provr_main

        with monkeypatch.context() as mp:
            mp.setenv("K_OA", "sk-cli-env-secret-777")
            rc = provr_main(
                [
                    "run",
                    str(run_yaml_p),
                    "--config",
                    str(cfg_path),
                    "--runs",
                    str(tmp_path / "cli_runs"),
                    "--store",
                    f"sqlite:///{tmp_path / 'cli_ev.db'}",
                    "--allow-loopback-mcp",
                ]
            )
            assert rc == 0
            assert mock_llm.received[-1]["headers"]["authorization"] == "Bearer sk-cli-env-secret-777"


def test_stage1b_r2_adversarial_regressions(tmp_path: Path) -> None:
    """Regression tests for PR 1B Round 2 MUST-FIX findings (R2 MF-1 and R2 MF-2)."""
    # R2 MF-2: NAT64 / IPv4-compatible / IPv4-translated IPv6 transition prefixes are unconditionally blocked
    gw_loop = BrokerGateway(allow_http_loopback=True)
    for trans_ip in (
        "64:ff9b::169.254.169.254",
        "64:ff9b::10.0.0.1",
        "64:ff9b::127.0.0.1",
        "64:ff9b:1::10.0.0.1",
        "::169.254.169.254",
        "::ffff:0:169.254.169.254",
    ):
        ip_o = ipaddress.ip_address(trans_ip)
        assert _is_forbidden_upstream_ip(ip_o, allow_loopback=True, allow_private=True) is True, trans_ip
        with pytest.raises(McpGatewayError, match="forbidden IP"):
            gw_loop._resolve_and_validate_upstream_url(f"https://[{trans_ip}]/v1/messages", require_dns=True)
    # Explicit ::1 still works when allow_loopback=True
    assert _is_forbidden_upstream_ip(ipaddress.ip_address("::1"), allow_loopback=True) is False

    # R2 MF-1: run_agent() accepts provider-prefixed allowed_models; nested broker denies inner denied_models
    cat, _ = _make_catalog(tmp_path)
    ev_store = SqliteStore(tmp_path / "r2_ev.db", create=True)
    sm = LocalEnvSecretsManager({"R2_OA_KEY": "sk-r2-secret"})

    with _MockLlmServer() as mock_llm:
        m_uri = "model://acme/fin/dev/gpt-r2"
        write_model(
            cat,
            m_uri,
            {
                "provider": "openai",
                "pinned_model_id": "gpt-4o-r2",
                "backend": "litellm",
                "endpoint": {
                    "kind": "direct",
                    "base_url": f"{mock_llm.base_url}/v1",
                    "credential_ref": "env:R2_OA_KEY",
                },
            },
            message="seed r2 model",
        )
        cp_uri = "code+pkg://acme/fin/dev/r2-worker"
        fs = cat.fs(register=False)
        fs.pipe_file(
            f"{cp_uri}/source/worker.py",
            (
                "import json, os, pathlib, urllib.request\n"
                "req = urllib.request.Request(os.environ['OPENAI_BASE_URL'].rstrip('/') + '/chat/completions', "
                "data=json.dumps({'model': 'gpt-4o-r2', 'messages': []}).encode(), "
                "headers={'Authorization': 'Bearer ' + os.environ['OPENAI_API_KEY'], "
                "'Content-Type': 'application/json'}, method='POST')\n"
                "with urllib.request.urlopen(req, timeout=15) as r:\n"
                "    resp = json.loads(r.read().decode())\n"
                "pathlib.Path(os.environ['PROVRUN_OUTPUT_DIR'], 'response.json').write_text(json.dumps(resp))\n"
            ).encode("utf-8"),
        )
        pin = str(fs.commit(f"{cp_uri}/source", message="seed r2 worker"))
        sha = pin.split("?at=commit:", 1)[1]
        write_code_pkg(
            cat,
            cp_uri,
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "r2-worker",
                "source": {"repo": cp_uri, "commit": sha, "subdir": "source", "lockfile": ""},
                "runtime": {"local_uv": {"python": ">=3.11", "entrypoint": ["python", "worker.py"], "sandbox": "none"}},
                "wire_protocol": "provrun-worker-v1",
            },
            message="seed r2 code.yaml",
        )

        # Provider-prefixed allowed_models succeeds end-to-end through run_agent()!
        pol_prefixed_allow = ProfilePolicy(llm_proxy_enabled=True, allowed_models=("openai/gpt-4o-r2",))
        out_ok = asyncio.run(
            run_agent(
                AgentSpec(name="r2-ok", backend="workflow", model=cp_uri, prompt="go", llm_models=[m_uri]),
                catalog=cat,
                store=ev_store,
                runs_root=tmp_path / "runs",
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                profile=pol_prefixed_allow,
                secrets_manager=sm,
                allow_http_loopback=True,
            )
        )
        assert out_ok.status == "completed", out_ok.error

        # Nested _ProfileBoundBroker denies when inner ResourceBroker profile denies provider-prefixed ID!
        from provrun.access import RunScope

        inner_deny = ResourceBroker(
            [m_uri, f"{m_uri}/model.yaml"],
            physical_schemes=cat.stores.keys(),
            profile=ProfilePolicy(denied_models=("openai/gpt-4o-r2",)),
            secrets_manager=sm,
        )
        wrapped = inner_deny.with_profile(ProfilePolicy(llm_proxy_enabled=True))
        scope = RunScope(run_id="r-nested", org="acme", domain="fin", env="dev", actor="alice")
        g_nested, _ = wrapped.authorize_model(
            scope,
            m_uri,
            credential_ref=None,
            resolved_model_id="gpt-4o-r2",
            pinned_model_uri=f"{m_uri}?at=commit:1111",
            extra_model_ids=("openai/gpt-4o-r2", "openai:gpt-4o-r2"),
        )
        assert not g_nested.granted and "denies model" in g_nested.reason


def test_stage1b_r3_duplicate_json_key_smuggling_rejected(tmp_path: Path) -> None:
    """Regression test for R3 MF-1: duplicate JSON keys (literal or escaped) return 400 with zero upstream calls."""
    cat, _ = _make_catalog(tmp_path)
    store = SqliteStore(tmp_path / "r3_ev.db", create=True)
    sm = LocalEnvSecretsManager({"K_R3": "sk-r3-secret"})

    with _MockLlmServer() as mock_llm:
        oa_m = ModelManifest(
            uri="model://acme/fin/dev/gpt-r3",
            provider="openai",
            pinned_model_id="gpt-4o-r3",
            backend="litellm",
            endpoint=ModelEndpoint(kind="direct", base_url=f"{mock_llm.base_url}/v1", credential_ref="env:K_R3"),
            allowed_envs=("dev",),
        )
        broker = ResourceBroker([], physical_schemes=cat.stores.keys(), secrets_manager=sm)
        ctx = RunContext.open(
            catalog=cat,
            store=store,
            runs_root=tmp_path / "runs",
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            broker=broker,
            resolver=ProvcatResolver(cat),
        )
        gw = BrokerGateway(allow_http_loopback=True)
        sess = gw.register_session("exec-r3", ctx, broker, {}, secrets_manager=sm, allowed_model_manifests=[oa_m])
        tok = sess.bearer_token
        with BrokerGatewayServer(gw, tcp_host="127.0.0.1", tcp_port=0) as srv:
            assert srv.url is not None
            for smuggled in (
                b'{"model":"claude-denied","model":"gpt-4o-r3","messages":[]}',
                b'{"\\u006dodel":"claude-denied","model":"gpt-4o-r3","messages":[]}',
                b'{"model":"gpt-4o-r3","Model":"claude-denied","messages":[]}',
                b'{"model":"gpt-4o-r3","MODEL":"claude-denied","messages":[]}',
                b'{"model":"gpt-4o-r3","\\u004dodel":"claude-denied","messages":[]}',
                b'{"model":"gpt-4o-r3","Stream":true,"messages":[]}',
            ):
                st, _, _ = _http_post_tcp(
                    srv.url,
                    "/api/v1/broker/exec-r3/llm/openai/v1/chat/completions",
                    smuggled,
                    {"Authorization": f"Bearer {tok}"},
                )
                assert st == 400
            assert mock_llm.received == []
        gw.unregister_session("exec-r3")
        ctx.recorder.close()


def test_stage1b_full_branch_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise all remaining defensive branches across PR 1B modules without modifying production code."""
    import email.message
    import io
    import ssl
    from types import SimpleNamespace

    from provrun.access import Grant
    from provrun.mcp_gateway import (
        AnthropicDialect,
        OpenAIDialect,
        _decode_otlp_any_value,
        _decode_otlp_kv_list,
        _effective_telemetry_level,
        _parse_int_ns,
        _PinnedHTTPSConnection,
    )
    from provrun.secrets import SecretError, SecretLease
    from provrun.sweep import RunFileError, SweepQuestion, SweepSetup, _parse_setup_entries
    from provui.eval_api import _extract_sweep_referenced_uris
    from provui.worker import _assert_run_file_confined, _assert_sweep_confined

    # 1. _is_forbidden_upstream_ip: reserved IPv4 (240.0.0.1)
    assert _is_forbidden_upstream_ip(ipaddress.IPv4Address("240.0.0.1"))

    # 2. _PinnedHTTPSConnection: connect success, empty pinned_ips, TCP error, and wrap_socket failure
    class _FakeRawSock:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    class _FakeSslCtx:
        def __init__(self, fail: bool = False) -> None:
            self.fail = fail
            self.seen_sni: str | None = None

        def wrap_socket(self, sock: Any, *, server_hostname: str) -> Any:
            self.seen_sni = server_hostname
            if self.fail:
                raise ssl.SSLError("bad cert")
            return ("wrapped", sock, server_hostname)

    raw_s1 = _FakeRawSock()
    fake_ctx_ok = _FakeSslCtx(fail=False)
    monkeypatch.setattr(socket, "create_connection", lambda addr, timeout: raw_s1)
    https_conn = _PinnedHTTPSConnection(
        "api.example.com",
        443,
        pinned_ips=("93.184.216.34",),
        timeout=2.0,
        context=fake_ctx_ok,  # type: ignore[arg-type]
    )
    https_conn.connect()
    assert fake_ctx_ok.seen_sni == "api.example.com"

    https_empty = _PinnedHTTPSConnection(
        "api.example.com",
        443,
        pinned_ips=(),
        timeout=2.0,
        context=fake_ctx_ok,  # type: ignore[arg-type]
    )
    with pytest.raises(OSError, match="no validated upstream IP"):
        https_empty.connect()

    def _fail_connect(addr: Any, timeout: Any) -> Any:
        raise OSError("refused")

    monkeypatch.setattr(socket, "create_connection", _fail_connect)
    https_err = _PinnedHTTPSConnection(
        "api.example.com",
        443,
        pinned_ips=("93.184.216.34",),
        timeout=2.0,
        context=fake_ctx_ok,  # type: ignore[arg-type]
    )
    with pytest.raises(OSError, match="refused"):
        https_err.connect()

    raw_s2 = _FakeRawSock()
    monkeypatch.setattr(socket, "create_connection", lambda addr, timeout: raw_s2)
    https_ssl_err = _PinnedHTTPSConnection(
        "api.example.com",
        443,
        pinned_ips=("93.184.216.34",),
        timeout=2.0,
        context=_FakeSslCtx(fail=True),  # type: ignore[arg-type]
    )
    with pytest.raises(ssl.SSLError):
        https_ssl_err.connect()
    assert raw_s2.closed
    monkeypatch.undo()

    # 3. _effective_telemetry_level: empty/invalid destinations -> "names"
    fake_ctx_empty = SimpleNamespace(
        telemetry=SimpleNamespace(policy=SimpleNamespace(destinations={"x": SimpleNamespace(receives="invalid")}))
    )
    assert _effective_telemetry_level(fake_ctx_empty) == "names"  # type: ignore[arg-type]

    # 4. parse_json_usage: non-dict payload
    empty_u = OpenAIDialect().parse_json_usage(["not-a-dict"])
    assert (
        empty_u.input_tokens,
        empty_u.output_tokens,
        empty_u.cached_tokens,
        empty_u.finish_reason,
        empty_u.tool_call_ids,
    ) == (
        None,
        None,
        None,
        None,
        [],
    )

    # 5. SseUsageAccumulator edge cases (1MiB cap, non-dict, message_delta, response.completed)
    acc_a = AnthropicDialect().make_sse_accumulator()
    acc_a.feed(b"a" * (1024 * 1024 + 8))
    acc_a.feed(b"data: [1, 2, 3]\n\n")
    acc_a.feed(
        b'data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},'
        b'"usage":{"input_tokens":7,"output_tokens":9,"cache_read_input_tokens":4}}\n\n'
    )
    acc_a.finish()
    assert (acc_a.input_tokens, acc_a.output_tokens, acc_a.cached_tokens) == (7, 9, 4)

    acc_o = OpenAIDialect().make_sse_accumulator()
    acc_o.feed(
        b'data: {"type":"response.completed","response":{"status":"completed",'
        b'"usage":{"input_tokens":11,"output_tokens":5},'
        b'"output":[{"type":"function_call","call_id":"call-99"}]}}\n\n'
    )
    acc_o.finish()
    assert acc_o.tool_call_ids == ["call-99"]

    # 6. _decode_otlp_any_value, _decode_otlp_kv_list, _parse_int_ns edge cases
    assert _decode_otlp_any_value({"stringValue": "x"}, _depth=13) is None
    assert _decode_otlp_any_value("raw-scalar") == "raw-scalar"
    assert _decode_otlp_any_value({"intValue": "not-an-int"}) is None
    assert _decode_otlp_any_value({"doubleValue": "not-a-float"}) is None
    assert _decode_otlp_any_value({"bytesValue": "YWJj"}) == "YWJj"
    assert _decode_otlp_any_value({"arrayValue": {"values": "not-a-list"}}) == []
    assert _decode_otlp_any_value({"kvlistValue": {"values": "not-a-list"}}) == {}
    assert _decode_otlp_any_value({"unknownValue": 1}) is None
    assert _decode_otlp_kv_list(["not-a-dict", {"key": "", "value": {"stringValue": "x"}}]) == {}
    assert _parse_int_ns("not-digits") is None

    # 7. _read_http_body chunked error branches
    def _hdrs(pairs: list[tuple[str, str]]) -> email.message.Message:
        m = email.message.Message()
        for k, v in pairs:
            m.add_header(k, v)
        return m

    with pytest.raises(McpGatewayError, match="multiple Transfer-Encoding"):
        _read_http_body(
            _hdrs([("Transfer-Encoding", "chunked"), ("Transfer-Encoding", "chunked")]), io.BytesIO(b""), max_bytes=64
        )
    with pytest.raises(McpGatewayError, match="invalid chunked transfer encoding"):
        _read_http_body(_hdrs([("Transfer-Encoding", "chunked")]), io.BytesIO(b"no-newline"), max_bytes=64)
    with pytest.raises(McpGatewayError, match="missing chunk size"):
        _read_http_body(_hdrs([("Transfer-Encoding", "chunked")]), io.BytesIO(b";ext=1\r\n"), max_bytes=64)
    with pytest.raises(McpGatewayError, match="invalid chunk size"):
        _read_http_body(_hdrs([("Transfer-Encoding", "chunked")]), io.BytesIO(b"-1\r\n"), max_bytes=64)
    with pytest.raises(McpGatewayError, match="invalid chunked trailer"):
        _read_http_body(_hdrs([("Transfer-Encoding", "chunked")]), io.BytesIO(b"0\r\n"), max_bytes=64)
    many_trailers = b"0\r\n" + (b"X-T: 1\r\n" * 66) + b"\r\n"
    with pytest.raises(McpGatewayError, match="too many chunked trailers"):
        _read_http_body(_hdrs([("Transfer-Encoding", "chunked")]), io.BytesIO(many_trailers), max_bytes=64)
    with pytest.raises(McpGatewayError, match="incomplete chunked request body"):
        _read_http_body(_hdrs([("Transfer-Encoding", "chunked")]), io.BytesIO(b"5\r\nab"), max_bytes=64)
    with pytest.raises(McpGatewayError, match="missing CRLF"):
        _read_http_body(_hdrs([("Transfer-Encoding", "chunked")]), io.BytesIO(b"2\r\nabXX"), max_bytes=64)

    # 8. Gateway session registration, authenticate_headers, _resolve_and_validate_upstream_url, _call_upstream_http
    cat, cfg_path = _make_catalog(tmp_path)
    store = SqliteStore(tmp_path / "cov_ev.db", create=True)
    sm = LocalEnvSecretsManager({"K_COV": "sk-cov"})
    broker = ResourceBroker([], physical_schemes=cat.stores.keys(), secrets_manager=sm)
    ctx = RunContext.open(
        catalog=cat,
        store=store,
        runs_root=tmp_path / "runs",
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        broker=broker,
        resolver=ProvcatResolver(cat),
    )
    gw = BrokerGateway(
        allow_http_loopback=True, max_llm_request_bytes=128, max_llm_response_bytes=128, max_otlp_request_bytes=256
    )
    m_base = ModelManifest(
        uri="model://acme/fin/dev/m1",
        provider="openai",
        pinned_model_id="gpt-cov",
        backend="litellm",
        endpoint=ModelEndpoint(kind="direct", base_url="http://127.0.0.1:9999/v1", credential_ref="env:K_COV"),
        allowed_envs=("prod",),
    )
    m_conflict = ModelManifest(
        uri="model://acme/fin/dev/m2",
        provider="openai",
        pinned_model_id="gpt-cov",
        backend="litellm",
        endpoint=ModelEndpoint(kind="direct", base_url="http://127.0.0.1:9998/v1", credential_ref="env:K_COV"),
        allowed_envs=("dev",),
    )
    with pytest.raises(McpGatewayError, match="ModelManifest instances"):
        gw.register_session("e-bad", ctx, broker, {}, allowed_model_manifests={"x": "nope"})  # type: ignore[dict-item]
    with pytest.raises(McpGatewayError, match="conflicting ModelManifest"):
        gw.register_session("e-conf", ctx, broker, {}, allowed_model_manifests=[m_base, m_conflict])

    sess = gw.register_session(
        "e-auth",
        ctx,
        broker,
        {},
        secrets_manager=sm,
        allowed_model_manifests={"   ": m_base, "gpt-cov": m_base},
        llm_rate_limit_rpm=50,
    )
    tok = sess.bearer_token
    # authenticate_headers: mapping, list-of-pairs, bad bearer, empty x-api-key
    assert gw.authenticate_headers("e-auth", {1: "skip", "x-api-key": tok}, allow_api_key=True) is sess
    assert (
        gw.authenticate_headers(
            "e-auth", [(1, "skip"), ("Authorization", f"Bearer {tok}"), ("x-api-key", tok)], allow_api_key=True
        )
        is sess
    )
    with pytest.raises(McpGatewayError, match="invalid broker bearer token"):
        gw.authenticate_headers("e-auth", {"Authorization": "Basic abc"}, allow_api_key=False)
    with pytest.raises(McpGatewayError, match="invalid broker bearer token"):
        gw.authenticate_headers("e-auth", {"x-api-key": "   "}, allow_api_key=True)

    # _resolve_and_validate_upstream_url: non-http, localhost DNS errors, empty IPs
    with pytest.raises(McpGatewayError, match="requires HTTPS"):
        gw._resolve_and_validate_upstream_url("ftp://example.com/v1")
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **kw: (_ for _ in ()).throw(OSError("dns down")))
    with pytest.raises(McpGatewayError, match="localhost DNS resolution failed"):
        gw._resolve_and_validate_upstream_url("http://localhost:8080/v1")
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **kw: [])
    with pytest.raises(McpGatewayError, match="localhost returned no IP"):
        gw._resolve_and_validate_upstream_url("http://localhost:8080/v1")
    with pytest.raises(McpGatewayError, match="returned no usable IP"):
        gw._resolve_and_validate_upstream_url("https://no-ips.example.com/v1", require_dns=True)
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda *a, **kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 8080))],
    )
    _, lh_ips = gw._resolve_and_validate_upstream_url("http://localhost:8080/v1")
    assert lh_ips == ("127.0.0.1",)
    monkeypatch.undo()

    # _call_upstream_http: query string + HTTPS branch (mocked _PinnedHTTPSConnection)
    class _StubHttpsConn:
        def __init__(self, host: str, port: int, *, pinned_ips: tuple[str, ...], timeout: float) -> None:
            self.path = ""

        def request(self, method: str, path: str, body: bytes, headers: dict[str, str]) -> None:
            self.path = path

        def getresponse(self) -> Any:
            return SimpleNamespace(
                status=200,
                getheader=lambda k: "application/json",
                read=lambda n=-1: b'{"jsonrpc":"2.0","id":1,"result":{}}' if n else b"",
            )

        def close(self) -> None:
            pass

    call_done = {"read": False}

    class _OnceHttpsConn(_StubHttpsConn):
        def getresponse(self) -> Any:
            def _rd(n: int = -1) -> bytes:
                if call_done["read"]:
                    return b""
                call_done["read"] = True
                return b'{"jsonrpc":"2.0","id":1,"result":{"ok":true}}'

            return SimpleNamespace(status=200, getheader=lambda k: "application/json", read=_rd)

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda *a, **kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )
    monkeypatch.setattr("provrun.mcp_gateway._PinnedHTTPSConnection", _OnceHttpsConn)
    res_mcp = gw._call_upstream_http("https://mcp.example.com/rpc?foo=1", {}, {"jsonrpc": "2.0", "id": 1}, 5.0, 4096)
    assert res_mcp == {"ok": True}
    monkeypatch.undo()

    # 9. proxy_llm_request defensive branches
    assert BrokerGateway._safe_header_val("bad\r\nval") is None
    with pytest.raises(McpGatewayError, match="not allowed"):
        gw.proxy_llm_request(sess, "openai", "/v1/files", b"{}", {})
    with pytest.raises(McpGatewayError, match="exceeds max_llm_request_bytes"):
        gw.proxy_llm_request(sess, "openai", "/v1/chat/completions", b"x" * 200, {})
    with pytest.raises(McpGatewayError, match="JSON object"):
        gw.proxy_llm_request(sess, "openai", "/v1/chat/completions", b"[1,2]", {})
    with pytest.raises(McpGatewayError, match="non-empty string 'model'"):
        gw.proxy_llm_request(sess, "openai", "/v1/chat/completions", b'{"model":""}', {})
    with pytest.raises(McpGatewayError, match="not permitted in env"):
        gw.proxy_llm_request(sess, "openai", "/v1/chat/completions", b'{"model":"gpt-cov"}', {})

    # Direct provider default base_url + HTTPS branch + non-JSON upstream response + mount_paths/bad/empty/error secrets
    m_direct = ModelManifest(
        uri="model://acme/fin/dev/m-dir",
        provider="openai",
        pinned_model_id="gpt-dir",
        backend="litellm",
        endpoint=ModelEndpoint(kind="direct", base_url=None, credential_ref="env:K_COV"),
        allowed_envs=("dev",),
    )
    m_custom_nobase = ModelManifest(
        uri="model://acme/fin/dev/m-nobase",
        provider="openai",
        pinned_model_id="gpt-nobase",
        backend="litellm",
        endpoint=ModelEndpoint(kind="openai_compatible", base_url=None, credential_ref=None),
        allowed_envs=("dev",),
    )
    sess_no_sm = gw.register_session(
        "e-nosm",
        ctx,
        broker,
        {},
        secrets_manager=None,
        allowed_model_manifests=[m_direct, m_custom_nobase],
        llm_rate_limit_rpm=1,
    )
    with pytest.raises(McpGatewayError, match="no base_url"):
        gw.proxy_llm_request(sess_no_sm, "openai", "/v1/chat/completions", b'{"model":"gpt-nobase"}', {})
    with pytest.raises(McpGatewayError, match="rate limit exceeded"):
        gw.proxy_llm_request(sess_no_sm, "openai", "/v1/chat/completions", b'{"model":"gpt-nobase"}', {})

    broker_no_sm = ResourceBroker([], physical_schemes=cat.stores.keys(), secrets_manager=None)
    sess_no_sm2 = gw.register_session(
        "e-nosm2",
        ctx,
        broker_no_sm,
        {},
        secrets_manager=None,
        allowed_model_manifests=[m_direct],
        llm_rate_limit_rpm=20,
    )
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda *a, **kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )
    with pytest.raises(McpGatewayError, match="no SecretsManager"):
        gw.proxy_llm_request(sess_no_sm2, "openai", "/v1/chat/completions", b'{"model":"gpt-dir"}', {})

    # SecretError, alternate env_vars key, mount_paths file, empty secret, CRLF secret
    class _CustomSM:
        def __init__(self, mode: str) -> None:
            self.mode = mode
            self.revoked = 0

        def resolve(self, ref: str, *, target_env: str = "", ttl_seconds: int = 60) -> SecretLease:
            if self.mode == "error":
                raise SecretError("vault down")
            if self.mode == "alt_env":
                return SecretLease(ref=ref, scheme="env", lease_id="l1", env_vars={"OTHER_KEY": "sk-alt"})
            if self.mode == "mount":
                p = tmp_path / "tok.txt"
                p.write_text("sk-from-file\n", encoding="utf-8")
                return SecretLease(
                    ref=ref, scheme="env", lease_id="l2", env_vars={}, mount_paths=((str(p), "/mnt/tok"),)
                )
            if self.mode == "empty":
                return SecretLease(ref=ref, scheme="env", lease_id="l3", env_vars={})
            return SecretLease(ref=ref, scheme="env", lease_id="l4", env_vars={"LLM_PROXY_API_KEY": "bad\r\nkey"})

        def revoke(self, lease: Any) -> None:
            self.revoked += 1

    for mode, err_pat in (
        ("error", "failed to resolve LLM credential"),
        ("empty", "yielded no secret value"),
        ("crlf", "forbidden header characters"),
    ):
        csm = _CustomSM(mode)
        s_tmp = gw.register_session(
            "e-sm-" + mode, ctx, broker, {}, secrets_manager=csm, allowed_model_manifests=[m_direct]
        )  # type: ignore[arg-type]
        with pytest.raises(McpGatewayError, match=err_pat):
            gw.proxy_llm_request(s_tmp, "openai", "/v1/chat/completions", b'{"model":"gpt-dir"}', {})
        if mode != "error":
            assert csm.revoked == 1

    # Direct HTTPS success with alt_env/mount_paths, 400 error, SSE return, and disconnect
    class _ScriptedHttpsConn:
        script_status = 200
        script_ct = "application/json"
        script_chunks: list[bytes] = [b"not-valid-json"]

        def __init__(self, host: str, port: int, *, pinned_ips: tuple[str, ...], timeout: float) -> None:
            self._idx = 0

        def request(self, method: str, path: str, body: bytes, headers: dict[str, str]) -> None:
            pass

        def getresponse(self) -> Any:
            chunks = list(self.script_chunks)

            def _read(n: int = -1) -> bytes:
                return chunks.pop(0) if chunks else b""

            return SimpleNamespace(
                status=self.script_status,
                getheader=lambda k: self.script_ct if k.lower() == "content-type" else None,
                read=_read,
                read1=_read,
            )

        def close(self) -> None:
            pass

    monkeypatch.setattr("provrun.mcp_gateway._PinnedHTTPSConnection", _ScriptedHttpsConn)
    pol_bodies = TelemetryPolicy.from_dict(
        {"version": 1, "libraries": {}, "destinations": {"live": {"kind": "live", "receives": "bodies"}}, "hosts": []}
    )
    ctx.telemetry = Telemetry(pol_bodies, "lenient")
    s_alt = gw.register_session(
        "e-alt", ctx, broker, {}, secrets_manager=_CustomSM("alt_env"), allowed_model_manifests=[m_direct]
    )  # type: ignore[arg-type]
    st_alt, _, body_alt = gw.proxy_llm_request(s_alt, "openai", "/v1/chat/completions", b'{"model":"gpt-dir"}', {})  # type: ignore[misc]
    assert st_alt == 200 and body_alt == b"not-valid-json"

    _ScriptedHttpsConn.script_status = 400
    _ScriptedHttpsConn.script_chunks = [b'{"error":"bad"}']
    s_mnt = gw.register_session(
        "e-mnt", ctx, broker, {}, secrets_manager=_CustomSM("mount"), allowed_model_manifests=[m_direct]
    )  # type: ignore[arg-type]
    st_400, _, _ = gw.proxy_llm_request(s_mnt, "openai", "/v1/chat/completions", b'{"model":"gpt-dir"}', {})  # type: ignore[misc]
    assert st_400 == 400

    # SSE without stream_start callback returns buffered bytes; SSE truncation disconnect hits stream_chunk OSError
    _ScriptedHttpsConn.script_status = 200
    _ScriptedHttpsConn.script_ct = "text/event-stream"
    _ScriptedHttpsConn.script_chunks = [b'data: {"choices":[{"finish_reason":"stop"}]}\n\n']
    st_sse, _, sse_bytes = gw.proxy_llm_request(
        s_mnt, "openai", "/v1/chat/completions", b'{"model":"gpt-dir","stream":true}', {}
    )  # type: ignore[misc]
    assert st_sse == 200 and b"finish_reason" in sse_bytes

    _ScriptedHttpsConn.script_chunks = [b"data: " + (b"x" * 200) + b"\n\n"]
    res_disc = gw.proxy_llm_request(
        s_mnt,
        "openai",
        "/v1/chat/completions",
        b'{"model":"gpt-dir","stream":true}',
        {},
        stream_start=lambda s, c: None,
        stream_chunk=lambda ch: (_ for _ in ()).throw(OSError("broken pipe")),
    )
    assert res_disc is None
    monkeypatch.undo()

    # 10. ingest_otlp_traces defensive branches
    with pytest.raises(McpGatewayError, match="exceeds max_otlp_request_bytes"):
        gw.ingest_otlp_traces(sess, b"x" * 300, content_type="application/json")
    with pytest.raises(McpGatewayError, match="valid JSON"):
        gw.ingest_otlp_traces(sess, b"{bad", content_type="application/json")
    with pytest.raises(McpGatewayError, match="JSON object"):
        gw.ingest_otlp_traces(sess, b"[1,2]", content_type="application/json")
    with pytest.raises(McpGatewayError, match="resourceSpans must be a list"):
        gw.ingest_otlp_traces(sess, b'{"resourceSpans":123}', content_type="application/json")
    st_skip, obj_skip = gw.ingest_otlp_traces(
        sess,
        json.dumps(
            {
                "resourceSpans": [
                    "bad-rs",
                    {"scopeSpans": "bad-ss"},
                    {"scopeSpans": ["bad-s", {"spans": "bad-sp"}, {"spans": ["bad-span"]}]},
                ]
            }
        ).encode(),
        content_type="application/json",
    )
    assert st_skip == 200 and obj_skip["accepted_spans"] == 0

    # 11. HTTP handler edge branches (GET forbidden, POST 404, OSError, 500, empty chunk)
    with BrokerGatewayServer(gw, tcp_host="127.0.0.1", tcp_port=0) as srv:
        assert srv.url is not None
        parsed_srv = urllib.parse.urlsplit(srv.url)
        conn_h = http.client.HTTPConnection(parsed_srv.hostname or "127.0.0.1", parsed_srv.port or 80, timeout=5.0)
        try:
            conn_h.request(
                "GET", "/api/v1/broker/e-auth/llm/openai/..%2Fv1/messages", headers={"Authorization": f"Bearer {tok}"}
            )
            r_forb = conn_h.getresponse()
            r_forb.read()
            assert r_forb.status == 403
        finally:
            conn_h.close()

        st_p404, _, _ = _http_post_tcp(
            srv.url, "/api/v1/broker/e-auth/tools", b"{}", {"Authorization": f"Bearer {tok}"}
        )
        assert st_p404 == 404

        # OTLP body read error -> 400
        st_oerr, _, _ = _http_post_tcp(
            srv.url,
            "/api/v1/broker/e-auth/otel/v1/traces",
            b"{}",
            {"Authorization": f"Bearer {tok}", "Content-Length": "abc"},
        )
        assert st_oerr == 400

        # Unexpected Exception in proxy_llm_request & ingest_otlp_traces -> 500
        orig_proxy = gw.proxy_llm_request
        orig_otlp = gw.ingest_otlp_traces

        def _boom_proxy(*a: Any, **kw: Any) -> Any:
            kw["stream_chunk"](b"")
            raise RuntimeError("boom-llm")

        def _boom_otlp(*a: Any, **kw: Any) -> Any:
            raise RuntimeError("boom-otlp")

        monkeypatch.setattr(gw, "proxy_llm_request", _boom_proxy)
        monkeypatch.setattr(gw, "ingest_otlp_traces", _boom_otlp)
        st_500_l, _, _ = _http_post_tcp(
            srv.url, "/api/v1/broker/e-auth/llm/openai/v1/chat/completions", b"{}", {"Authorization": f"Bearer {tok}"}
        )
        assert st_500_l == 500
        st_500_o, _, _ = _http_post_tcp(
            srv.url, "/api/v1/broker/e-auth/otel/v1/traces", b"{}", {"Authorization": f"Bearer {tok}"}
        )
        assert st_500_o == 500
        monkeypatch.setattr(gw, "proxy_llm_request", orig_proxy)
        monkeypatch.setattr(gw, "ingest_otlp_traces", orig_otlp)

        # Force _read_http_body OSError on both LLM and OTLP routes
        monkeypatch.setattr(
            "provrun.mcp_gateway._read_http_body", lambda *a, **kw: (_ for _ in ()).throw(OSError("eof"))
        )
        for path_eof in (
            "/api/v1/broker/e-auth/llm/openai/v1/chat/completions",
            "/api/v1/broker/e-auth/otel/v1/traces",
        ):
            with pytest.raises((http.client.HTTPException, OSError)):
                _http_post_tcp(srv.url, path_eof, b"{}", {"Authorization": f"Bearer {tok}"})
        monkeypatch.undo()

    # 12. spec.py, sweep.py, runner.py, provui/{worker,eval_api,jobs_api}.py defensive branches
    with pytest.raises(TypeError, match="llm_models must be a list"):
        AgentSpec(name="cov", backend="pydantic-ai", model="test", prompt="hi", llm_models="model://acme/fin/dev/m1")  # type: ignore[arg-type]
    with pytest.raises(RunFileError, match="llm_models must be a list"):
        _parse_setup_entries(
            [{"name": "s1", "backend": "pydantic-ai", "model": "test", "llm_models": "bad"}], [], "test"
        )
    with pytest.raises(RunFileError, match="otel_ingest must be true or false"):
        _parse_setup_entries(
            [{"name": "s1", "backend": "pydantic-ai", "model": "test", "otel_ingest": "yes"}], [], "test"
        )

    # runner.py: code_dir llm_models, llm_proxy_enabled=False, code_pkg profile, lm_grant deny
    m_uri = "model://acme/fin/dev/cov-mod"
    write_model(
        cat,
        m_uri,
        ModelManifest(
            uri=m_uri,
            provider="openai",
            pinned_model_id="gpt-cov-mod",
            backend="litellm",
            endpoint=ModelEndpoint(kind="direct", base_url="http://127.0.0.1:9999/v1", credential_ref="env:OPENAI_KEY"),
            allowed_envs=("dev",),
        ).to_dict(),
    )
    code_dir = tmp_path / "cov_code_dir"
    code_dir.mkdir()
    (code_dir / "w.py").write_text("print(1)\n", encoding="utf-8")
    cp_uri = "code+pkg://acme/fin/dev/cov_pkg"
    cm_cov = CodeManifest(
        kind="workflow",
        name="cov_code",
        source=CodeSource(repo=cp_uri, commit="a" * 40, lockfile=""),
        local_uv=LocalUvRuntime(entrypoint=("python", "w.py")),
        llm_models=(m_uri,),
    )
    (code_dir / "code.yaml").write_text(yaml.safe_dump(cm_cov.to_dict(), sort_keys=False), encoding="utf-8")
    rf_cd = RunFile(
        agent=AgentSpec(name="cov", backend="workflow", model="test", prompt="hi", settings={"runtime": "bwrap"}),
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
    )
    prof_allow_uri = "profile://acme/fin/dev/cov_allow"
    cat.put(
        f"{prof_allow_uri}/profile.yaml",
        b"execution:\n  llm_proxy_enabled: true\n  allow_dirty_code: true\n",
    )
    prof_deny_uri = "profile://acme/fin/dev/cov_deny"
    cat.put(
        f"{prof_deny_uri}/profile.yaml",
        b"execution:\n  llm_proxy_enabled: false\n  allow_dirty_code: true\n",
    )
    seen_lm: list[str] = []
    pf_cd = preflight_isolated_run(
        cat,
        rf_cd,
        code_dir=code_dir,
        mode="lenient",
        profile_pin=prof_allow_uri,
        on_llm_model_uri=seen_lm.append,
    )
    assert seen_lm == [m_uri] and "env:OPENAI_KEY" in pf_cd.credential_refs

    with pytest.raises(RunSettingError, match="disables Host LLM Egress Proxy"):
        preflight_isolated_run(
            cat,
            rf_cd,
            code_dir=code_dir,
            mode="lenient",
            profile_pin=prof_deny_uri,
        )

    # Put a code+pkg with llm_models and preflight with iso_profile to hit line 902
    write_code_pkg(cat, cp_uri, cm_cov.to_dict())
    rf_cp = RunFile(
        agent=AgentSpec(
            name="cov",
            backend="workflow",
            model="test",
            prompt="hi",
            settings={"runtime": "bwrap", "code_pkg": cp_uri},
        ),
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
    )
    preflight_isolated_run(
        cat,
        rf_cp,
        mode="lenient",
        profile_pin=prof_allow_uri,
    )

    # _run_agent: llm_proxy_enabled=False and lm_grant denied
    rf_lm = RunFile(
        agent=AgentSpec(
            name="cov",
            backend="pydantic-ai",
            model="test",
            prompt="hi",
            llm_models=[m_uri],
            settings={"mock_response": "ok"},
        ),
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice", allow=[m_uri, f"{m_uri}/model.yaml"]),
    )
    with pytest.raises(RunSettingError, match="disables Host LLM Egress Proxy"):
        asyncio.run(
            run_agent(
                rf_lm.agent,
                catalog=cat,
                store=store,
                runs_root=tmp_path / "runs",
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                mode="lenient",
                broker=ResourceBroker(
                    [m_uri, f"{m_uri}/model.yaml"],
                    physical_schemes=cat.stores.keys(),
                    profile=ProfilePolicy(llm_proxy_enabled=False),
                ),
            )
        )

    class _DenyModelBroker(ResourceBroker):
        def authorize_model(self, scope: Any, model_uri: str, **kwargs: Any) -> tuple[Grant, Any]:
            return (
                Grant(
                    id="grant-deny-cov",
                    uri=model_uri,
                    mode="model",
                    decision="deny",
                    reason="explicit deny for coverage",
                    expires_at=None,
                    policy="test",
                ),
                None,
            )

    res_deny = asyncio.run(
        run_agent(
            rf_lm.agent,
            catalog=cat,
            store=store,
            runs_root=tmp_path / "runs",
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            mode="lenient",
            broker=_DenyModelBroker([m_uri, f"{m_uri}/model.yaml"], physical_schemes=cat.stores.keys()),
        )
    )
    assert res_deny.status == "failed"

    # provui worker.py + eval_api.py confinement & sweep URI expansion with llm_models
    _assert_run_file_confined(cat, rf_lm)
    sw_spec = SweepSpec(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        setups=(SweepSetup(name="s1", backend="pydantic-ai", model="test", llm_models=(m_uri,)),),
        questions=(SweepQuestion(id="q1", prompt="hi"),),
    )
    _assert_sweep_confined(cat, sw_spec)
    refs = _extract_sweep_referenced_uris({"setups": [{"name": "s1", "model": "test", "llm_models": [m_uri]}]})
    assert m_uri in refs
    ag_uri = "agent://acme/fin/dev/cov_ag"
    cat.put(
        f"{ag_uri}/agent.yaml",
        f"kind: agent\nname: cov_ag\nmodel: test\nllm_models:\n  - {m_uri}\n".encode(),
    )

    # provui jobs_api & eval_api on_llm_model_uri confinement callbacks via HTTP TestClient
    from fastapi.testclient import TestClient
    from provrun.orchestrator import LocalProcessOrchestrator, SqliteExecutionStore
    from provui.app import create_app
    from provui.auth import AuthProvider, Principal
    from provui.jobs import JobSupervisor

    class _TestAuth(AuthProvider):
        name = "test"

        def authenticate_credentials(self, username: str, password: str) -> Principal | None:
            return None

        def issue_session(self, principal: Principal, response: Any) -> str:
            return "tok"

        def clear_session(self, response: Any) -> None:
            pass

        async def resolve_request(self, request: Any) -> Principal | None:
            return Principal(id="alice", actor="alice", display_name="Alice", org="acme", roles=("researcher",))

    exec_store = SqliteExecutionStore(tmp_path / "exec_cov.db")
    sup = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "exec_work",
        catalog_config=str(cfg_path),
        evidence_db=tmp_path / "cov_ev.db",
        runs_root=tmp_path / "runs",
        orchestrator=LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "exec_cli", secrets_manager=sm),
        secrets_manager=sm,
    )
    app = create_app(
        auth_provider=_TestAuth(),
        catalog_source=YamlConfig(cfg_path),
        evidence_store=store,
        job_supervisor=sup,
        secrets_manager=sm,
    )
    client = TestClient(app)
    r_job = client.post(
        "/api/v1/runs",
        json={
            "agent": {
                "name": "cov",
                "backend": "workflow",
                "model": "test",
                "prompt": "hi",
                "settings": {"runtime": "bwrap", "code_pkg": cp_uri},
            },
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
            "mode": "lenient",
            "dry_run": True,
        },
    )
    assert r_job.status_code == 200
    # Trigger confinement ProvuiError catch in jobs_api._check_code_llm_model_uri (lines 1313-1314)
    from provui.errors import ProvuiError
    from provui.jobs_api import _assert_uri_confined as _orig_confine

    def _fail_on_model(c: Any, u: str) -> None:
        if u.startswith("model://"):
            raise ProvuiError("escaped")
        _orig_confine(c, u)

    monkeypatch.setattr("provui.jobs_api._assert_uri_confined", _fail_on_model)
    r_job_esc = client.post(
        "/api/v1/runs",
        json={
            "agent": {
                "name": "cov",
                "backend": "workflow",
                "model": "test",
                "prompt": "hi",
                "settings": {"runtime": "bwrap", "code_pkg": cp_uri},
            },
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
            "mode": "lenient",
            "dry_run": True,
        },
    )
    assert r_job_esc.status_code == 403
    monkeypatch.undo()

    # Sweep endpoint: URI refs, agent+llm_models auth, and _check_sweep_llm_model_uri
    monkeypatch.setattr(sup, "enqueue_sweep", lambda **kw: SimpleNamespace(execution_id="sw-fake"))
    monkeypatch.setattr("provui.eval_api.execution_to_public_dict", lambda rec, **kw: {"execution_id": "sw-fake"})
    r_sw = client.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                "setups": [
                    {
                        "name": "s1",
                        "agent": ag_uri,
                        "backend": "workflow",
                        "model": "test",
                        "llm_models": [m_uri],
                        "settings": {"runtime": "bwrap", "code_pkg": cp_uri},
                    }
                ],
                "questions": [{"id": "q1", "prompt": "hi"}],
            },
            "mode": "lenient",
        },
    )
    assert r_sw.status_code in (200, 202, 400, 403)
    r_lint = client.post(
        "/api/v1/evals/lint",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                "setups": [
                    {
                        "name": "s1",
                        "agent": ag_uri,
                        "backend": "workflow",
                        "model": "test",
                        "llm_models": [m_uri],
                        "settings": {"runtime": "bwrap", "code_pkg": cp_uri},
                    }
                ],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r_lint.status_code in (200, 400, 403)
    sup.shutdown()

    gw.unregister_session("e-auth")
    ctx.recorder.close()
