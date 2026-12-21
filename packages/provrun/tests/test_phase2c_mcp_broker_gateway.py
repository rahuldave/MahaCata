"""Tests for Phase 2C: Broker Gateway (WebMCP), relays, provenance headers, and /tools/bin/mcp-call."""

from __future__ import annotations

import asyncio
import http.client
import http.server
import io
import json
import os
import stat
import subprocess
import sys
import threading
import urllib.request
from pathlib import Path
from typing import Any

import pytest

from provcat import Catalog, McpAuthConfig, McpManifest, McpPolicyConfig, NodeBlobCache
from provevi import ProfilePolicy, read_events
from provrun import (
    BrokerGateway,
    BrokerGatewayServer,
    BuiltinMcpHandler,
    LocalBindStager,
    LocalEnvSecretsManager,
    McpGatewayError,
    ProvcatResolver,
    ProvenanceContext,
    ResourceBroker,
    RunContext,
    Stager,
    TcpToUdsRelay,
    build_bwrap_command,
    build_docker_run_command,
    build_sandbox_exec_command,
    mcp_call_main,
    parse_cli_arguments,
    probe_bwrap,
    run_sandboxed_worker,
    sign_provenance_headers,
    stage_tools_bin,
    verify_provenance_headers,
)
from provrun.sandbox_uv import _build_unisolated_command
from provrun.worker_protocol import WorkerRequest


def _open_ctx(tmp_path: Path, *, profile: ProfilePolicy | None = None):
    """Create a RunContext with a ResourceBroker authorizing file:// and dev mcp:// URIs."""
    cache = NodeBlobCache(tmp_path / "cache")
    cat = Catalog(cache=cache)
    resolver = ProvcatResolver(cat)
    broker = ResourceBroker(allow=["file://", "mcp://acme/finance/dev/"], physical_schemes={"file"}, profile=profile)
    ctx = RunContext.open(
        runs_root=tmp_path / "runs",
        org="acme",
        domain="finance",
        env="dev",
        actor="tester",
        broker=broker,
        resolver=resolver,
    )
    return cat, broker, resolver, ctx


class _EchoBuiltin(BuiltinMcpHandler):
    """Minimal built-in handler for testing BrokerGateway builtin_mcp dispatch."""

    def list_tools(self, session, manifest):
        return [
            {"name": "ping", "description": "Echo payload"},
            {"name": "secret_admin", "description": "Hidden by allowed_tools"},
        ]

    def call_tool(self, session, manifest, tool_name, arguments):
        if tool_name == "ping":
            return {"content": [{"type": "text", "text": json.dumps({"echo": arguments})}]}
        raise McpGatewayError(f"unknown builtin tool {tool_name}", status_code=404)


def test_signed_provenance_headers_verify_expiry_and_replay() -> None:
    secret = b"0123456789abcdef-hmac-key"
    prov = ProvenanceContext(
        parent_run="run-parent-1",
        experiment_id="exp-1",
        experiment_pin="experiment://acme/finance/dev/p/e?at=commit:abc",
        app_uri="app://acme/finance/dev/p/web",
        project_uri="project://acme/finance/dev/p",
        profile_pin="profile://acme/finance/dev/std?at=commit:def",
        traceparent="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        tracestate="vendor=value",
    )
    hdrs = sign_provenance_headers(prov, grant_id="grant-123", secret=secret, ttl_seconds=60, now=1000.0, jti="nonce-1")
    seen: set[str] = set()
    verified = verify_provenance_headers(hdrs, secret, now=1010.0, seen_jtis=seen)
    assert verified["X-Mahacata-Parent-Run"] == "run-parent-1"
    assert verified["X-Mahacata-Grant-Id"] == "grant-123"
    assert verified["traceparent"] == prov.traceparent

    # Replay rejected
    with pytest.raises(McpGatewayError, match="replayed"):
        verify_provenance_headers(hdrs, secret, now=1010.0, seen_jtis=seen)
    # Expired rejected
    with pytest.raises(McpGatewayError, match="expired"):
        verify_provenance_headers(hdrs, secret, now=1060.0)
    # Tampered header rejected
    tampered = {**hdrs, "X-Mahacata-Parent-Run": "run-forged"}
    with pytest.raises(McpGatewayError, match="invalid provenance HMAC"):
        verify_provenance_headers(tampered, secret, now=1010.0)
    # Malformed signature / exp / jti / short secret / control chars rejected
    with pytest.raises(McpGatewayError, match="missing or malformed"):
        verify_provenance_headers({**hdrs, "X-Mahacata-Provenance-Sig": "bad"}, secret, now=1010.0)
    bad_exp_hdrs = sign_provenance_headers(prov, grant_id="g", secret=secret, now=1000.0, jti="n2")
    with pytest.raises(McpGatewayError, match="invalid X-Mahacata-Provenance-Exp"):
        bad = {**bad_exp_hdrs, "X-Mahacata-Provenance-Exp": "not-an-int"}
        # Sign the bad exp to test the int parse guard directly
        import hashlib
        import hmac as _hmac
        from provrun.mcp_gateway import _canonical_provenance_payload

        bad["X-Mahacata-Provenance-Sig"] = (
            "v1=" + _hmac.new(secret, _canonical_provenance_payload(bad), hashlib.sha256).hexdigest()
        )
        verify_provenance_headers(bad, secret, now=1010.0)
    with pytest.raises(McpGatewayError, match="missing X-Mahacata-Provenance-Jti"):
        no_jti = sign_provenance_headers(prov, grant_id="g", secret=secret, now=1000.0, jti="")
        verify_provenance_headers(no_jti, secret, now=1010.0)
    with pytest.raises(McpGatewayError, match="at least 16 bytes"):
        sign_provenance_headers(prov, grant_id="g", secret=b"short")
    with pytest.raises(McpGatewayError, match="positive integer"):
        sign_provenance_headers(prov, grant_id="g", secret=secret, ttl_seconds=0)
    with pytest.raises(McpGatewayError, match="control characters"):
        sign_provenance_headers(ProvenanceContext(parent_run="bad\r\ninject"), grant_id="g", secret=secret)


def test_broker_gateway_end_to_end_auth_caps_provenance_and_evidence(tmp_path: Path) -> None:
    received_headers: list[dict[str, str]] = []
    upstream_mode = {"behavior": "ok"}

    class _UpstreamMcp(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            received_headers.append({k.lower(): v for k, v in self.headers.items()})
            beh = upstream_mode["behavior"]
            if beh == "redirect":
                self.send_response(302)
                self.send_header("Location", "http://127.0.0.1:9/steal")
                self.end_headers()
                return
            if beh == "http500":
                self.send_response(500)
                self.end_headers()
                return
            if beh == "huge":
                big = json.dumps({"jsonrpc": "2.0", "id": 1, "result": {"data": "x" * 2048}}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Length", str(len(big)))
                self.end_headers()
                self.wfile.write(big)
                return
            if beh == "nonjson":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"not-json")
                return
            if beh == "nonobj":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"[1,2,3]")
                return
            if beh == "rpc_error":
                err = json.dumps({"jsonrpc": "2.0", "id": 1, "error": {"code": -1, "message": "boom"}}).encode("utf-8")
                self.send_response(200)
                self.end_headers()
                self.wfile.write(err)
                return
            if beh == "bad_result":
                bad = json.dumps({"jsonrpc": "2.0", "id": 1, "result": "not-a-dict"}).encode("utf-8")
                self.send_response(200)
                self.end_headers()
                self.wfile.write(bad)
                return

            method = body.get("method")
            if method == "tools/list":
                resp = {
                    "jsonrpc": "2.0",
                    "id": body.get("id"),
                    "result": {
                        "tools": [
                            {"name": "list_commits", "description": "List commits"},
                            {"name": "delete_repo", "description": "Forbidden write tool"},
                        ]
                    },
                }
            else:
                args = body.get("params", {}).get("arguments", {})
                if args.get("mode") == "text_list":
                    res: dict[str, Any] = {"content": [{"type": "text", "text": json.dumps([1, 2, 3, 4, 5])}]}
                elif args.get("mode") == "text_dict":
                    res = {"content": [{"type": "text", "text": json.dumps({"rows": [10, 20, 30, 40]})}]}
                else:
                    res = {"rows": [{"sha": f"c{i}"} for i in range(5)], "content": [{"type": "text", "text": "plain"}]}
                resp = {"jsonrpc": "2.0", "id": body.get("id"), "result": res}
            raw = json.dumps(resp).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

    upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _UpstreamMcp)
    up_port = upstream.server_address[1]
    up_thread = threading.Thread(target=upstream.serve_forever, daemon=True)
    up_thread.start()

    try:
        profile = ProfilePolicy(
            allowed_schemes=("file", "mcp"),
            allowed_mcp_servers=("github-readonly", "provcat-echo"),
            allowed_tools=("list_commits", "ping"),
        )
        _, broker, _, ctx = _open_ctx(tmp_path, profile=profile)
        secrets_mgr = LocalEnvSecretsManager({"GH_TOKEN": "ghp_host_secret_only"})
        prov_secret = b"mahacata-prov-hmac-secret-key-2026"

        gh_manifest = McpManifest(
            name="github-readonly",
            kind="external_mcp",
            url=f"http://127.0.0.1:{up_port}/mcp",
            auth=McpAuthConfig(credential_ref="env:GH_TOKEN"),
            policy=McpPolicyConfig(
                read_only=True,
                allowed_tools=("list_commits",),
                allowed_callers=("project://acme/finance/*",),
                max_rows=2,
                max_response_bytes=1024,
                rate_limit_rpm=5,
                timeout_seconds=10.0,
            ),
            propagate_provenance=True,
            uri="mcp://acme/finance/dev/github-readonly",
            pinned_uri="mcp://acme/finance/dev/github-readonly?at=commit:1111",
        )
        blocked_server = McpManifest(
            name="payroll-admin",
            kind="external_mcp",
            url=f"http://127.0.0.1:{up_port}/mcp",
            policy=McpPolicyConfig(read_only=False),
        )
        wrong_caller_server = McpManifest(
            name="github-readonly",
            kind="external_mcp",
            url=f"http://127.0.0.1:{up_port}/mcp",
            policy=McpPolicyConfig(allowed_callers=("app://other/org/*",)),
        )
        echo_manifest = McpManifest(
            name="provcat-echo",
            kind="builtin_mcp",
            builtin="echo",
            policy=McpPolicyConfig(allowed_tools=("ping",)),
        )

        gateway = BrokerGateway(allow_http_loopback=True)
        gateway.register_builtin("echo", _EchoBuiltin())
        prov = ProvenanceContext(
            parent_run=ctx.run_id,
            experiment_id="exp-42",
            project_uri="project://acme/finance/dev/reports",
            app_uri="app://acme/finance/dev/reports/workbench",
            traceparent="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        )
        session = gateway.register_session(
            "exec-2c-1",
            ctx,
            broker,
            {
                "mcp://acme/finance/dev/github-readonly": gh_manifest,
                "mcp://acme/finance/dev/payroll-admin": blocked_server,
                "mcp://acme/finance/dev/wrong-caller": wrong_caller_server,
                "mcp://acme/finance/dev/provcat-echo": echo_manifest,
            },
            secrets_manager=secrets_mgr,
            provenance=prov,
            provenance_secret=prov_secret,
        )
        # Repr must never expose bearer_token or provenance_secret
        assert session.bearer_token not in repr(session)
        # Unapproved servers are absent from the session namespace
        assert set(session.servers) == {
            "mcp://acme/finance/dev/github-readonly",
            "mcp://acme/finance/dev/provcat-echo",
        }

        # Serve over Unix domain socket AND test loopback TcpToUdsRelay + mcp-call CLI
        sock_path = tmp_path / "broker" / "broker.sock"
        with BrokerGatewayServer(gateway, unix_socket=sock_path) as srv, TcpToUdsRelay(sock_path) as relay:
            assert srv.url is None
            assert stat.S_IMODE(sock_path.stat().st_mode) == 0o600

            # 1. mcp_call_main list over direct UDS returns ONLY allowed tools
            out_buf = io.StringIO()
            err_buf = io.StringIO()
            uds_env = {
                "PROVRUN_EXECUTION_ID": "exec-2c-1",
                "PROVRUN_BROKER_SOCKET": str(sock_path),
                "PROVRUN_BROKER_TOKEN": session.bearer_token,
            }
            rc = mcp_call_main(["list"], env=uds_env, stdout=out_buf, stderr=err_buf)
            assert rc == 0, err_buf.getvalue()
            listed = json.loads(out_buf.getvalue())
            assert sorted(t["name"] for t in listed["tools"]) == ["list_commits", "ping"]

            # 2. mcp_call_main call over loopback TcpToUdsRelay injects host secret + signed provenance + max_rows=2
            tok_file = tmp_path / "broker.token"
            tok_file.write_text(session.bearer_token, encoding="utf-8")
            tcp_env = {
                "PROVRUN_EXECUTION_ID": "exec-2c-1",
                "PROVRUN_BROKER_URL": relay.url,
                "PROVRUN_BROKER_TOKEN_FILE": str(tok_file),
            }
            out2 = io.StringIO()
            err2 = io.StringIO()
            rc2 = mcp_call_main(
                ["github-readonly", "list_commits", "--arg", "since=2026-12-01", "--arg", "limit=10"],
                env=tcp_env,
                stdout=out2,
                stderr=err2,
            )
            assert rc2 == 0, err2.getvalue()
            result = json.loads(out2.getvalue())
            assert len(result["rows"]) == 2
            assert result["truncated"] is True
            assert result["total_rows"] == 5

            # Verify upstream received host secret (not sandbox bearer token!) AND valid signed provenance
            last_hdrs = received_headers[-1]
            assert last_hdrs["authorization"] == "Bearer ghp_host_secret_only"
            assert session.bearer_token not in last_hdrs["authorization"]
            verified_prov = verify_provenance_headers(last_hdrs, prov_secret)
            assert verified_prov["X-Mahacata-Parent-Run"] == ctx.run_id
            assert verified_prov["X-Mahacata-Experiment-Id"] == "exp-42"

            # 3. Also test JSON text_list & text_dict max_rows capping and builtin echo tool
            r_list = gateway.call_tool(
                session, tool_name="github-readonly/list_commits", arguments={"mode": "text_list"}
            )
            assert r_list["truncated"] is True
            assert json.loads(r_list["content"][0]["text"])["items"] == [1, 2]
            r_dict = gateway.call_tool(
                session, tool_name="list_commits", server="github-readonly", arguments={"mode": "text_dict"}
            )
            assert r_dict["truncated"] is True
            assert json.loads(r_dict["content"][0]["text"])["rows"] == [10, 20]

            # 4. Builtin tool call via real standalone staged /tools/bin/mcp-call subprocess!
            tools_dir = stage_tools_bin(tmp_path / "tools_bin", python_executable=sys.executable)
            proc = subprocess.run(
                [str(tools_dir / "mcp-call"), "provcat-echo", "ping", "--json", '{"x": 1}', "--arg", "y=2"],
                env={**os.environ, **uds_env},
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 0, proc.stderr
            echo_res = json.loads(proc.stdout)
            assert json.loads(echo_res["content"][0]["text"]) == {"echo": {"x": 1, "y": 2}}

            # 5. Forbidden tool and unknown server return 403
            err_forb = io.StringIO()
            assert (
                mcp_call_main(["github-readonly", "delete_repo"], env=uds_env, stdout=io.StringIO(), stderr=err_forb)
                == 1
            )
            assert "not allowed" in err_forb.getvalue()

            err_unk = io.StringIO()
            assert mcp_call_main(["payroll-admin", "read"], env=uds_env, stdout=io.StringIO(), stderr=err_unk) == 1
            assert "not in this run's namespace" in err_unk.getvalue()

            # 6. Rate limit (5 rpm: 1 list + 3 calls + 1 call = 5 allowed; 6th triggers 429)
            gateway.call_tool(session, tool_name="list_commits", server="github-readonly")
            with pytest.raises(McpGatewayError, match="rate limit") as rl_exc:
                gateway.call_tool(session, tool_name="list_commits", server="github-readonly")
            assert rl_exc.value.status_code == 429

            # 7. Upstream error modes: redirect, http500, huge, nonjson, nonobj, rpc_error, bad_result
            fresh_session = gateway.register_session(
                "exec-2c-err",
                ctx,
                broker,
                {"mcp://acme/finance/dev/github-readonly": gh_manifest},
                secrets_manager=secrets_mgr,
                provenance=prov,
                provenance_secret=prov_secret,
            )
            for beh, expected_msg in (
                ("redirect", "redirect"),
                ("http500", "HTTP 500"),
                ("huge", "max_response_bytes"),
                ("nonjson", "non-JSON"),
                ("nonobj", "JSON object"),
                ("rpc_error", "boom"),
                ("bad_result", "must be an object"),
            ):
                upstream_mode["behavior"] = beh
                # Reset rate bucket for clean testing
                fresh_session._call_times.clear()
                with pytest.raises(McpGatewayError, match=expected_msg):
                    gateway.call_tool(fresh_session, tool_name="list_commits")

            # Unregister invalidates bearer token
            gateway.unregister_session("exec-2c-err")
            with pytest.raises(McpGatewayError, match="unauthorized"):
                gateway.authenticate("exec-2c-err", f"Bearer {fresh_session.bearer_token}")

        ctx.finish()
        events = read_events(ctx.folder / "evidence")
        tool_events = [e for e in events if e.type == "tool_called"]
        assert len(tool_events) >= 5
        assert all(e.confidence == "observed" for e in tool_events)
        # Host upstream secret NEVER appears in evidence events or payload files!
        raw_evidence = (ctx.folder / "evidence" / "events.jsonl").read_text(encoding="utf-8")
        assert "ghp_host_secret_only" not in raw_evidence
        assert session.bearer_token not in raw_evidence
    finally:
        upstream.shutdown()
        upstream.server_close()


def test_broker_gateway_http_edge_cases_and_cli_parsing(tmp_path: Path) -> None:
    _, broker, _, ctx = _open_ctx(tmp_path)
    echo_manifest = McpManifest(name="echo", kind="builtin_mcp", builtin="echo")
    gateway = BrokerGateway(builtin_handlers={"echo": _EchoBuiltin()})
    session = gateway.register_session("exec-edge", ctx, broker, {"mcp://acme/finance/dev/echo": echo_manifest})

    # Direct TCP BrokerGatewayServer + JSON-RPC initialize / tools/list / tools/call / error codes
    with BrokerGatewayServer(gateway, tcp_host="127.0.0.1", tcp_port=0) as srv:
        assert srv.url is not None and srv.url.startswith("http://127.0.0.1:")

        # Missing auth -> 401
        req401 = urllib.request.Request(f"{srv.url}/api/v1/broker/exec-edge/tools", method="GET")
        with pytest.raises(urllib.error.HTTPError) as e401:
            urllib.request.urlopen(req401)
        assert e401.value.code == 401

        # 404 routes
        req404 = urllib.request.Request(f"{srv.url}/unknown", method="GET")
        with pytest.raises(urllib.error.HTTPError) as e404:
            urllib.request.urlopen(req404)
        assert e404.value.code == 404

        req404p = urllib.request.Request(f"{srv.url}/unknown", data=b"{}", method="POST")
        with pytest.raises(urllib.error.HTTPError) as e404p:
            urllib.request.urlopen(req404p)
        assert e404p.value.code == 404

        # initialize RPC
        hdrs = {"Authorization": f"Bearer {session.bearer_token}", "Content-Type": "application/json"}
        req_init = urllib.request.Request(
            f"{srv.url}/api/v1/broker/exec-edge/mcp",
            data=json.dumps({"jsonrpc": "2.0", "id": 7, "method": "initialize"}).encode("utf-8"),
            headers=hdrs,
            method="POST",
        )
        with urllib.request.urlopen(req_init) as r:
            init_doc = json.loads(r.read().decode("utf-8"))
        assert init_doc["id"] == 7
        assert init_doc["result"]["serverInfo"]["name"] == "mahacata-broker-gateway"

        # Invalid JSON body -> 400; invalid Content-Length -> 400; oversized body -> 413
        req_bad = urllib.request.Request(
            f"{srv.url}/api/v1/broker/exec-edge/mcp", data=b"{bad", headers=hdrs, method="POST"
        )
        with pytest.raises(urllib.error.HTTPError) as ebad:
            urllib.request.urlopen(req_bad)
        assert ebad.value.code == 400

        # Raw HTTP checks for bad Content-Length (400), oversized body (413), and POST 401
        parsed_srv = urllib.parse.urlsplit(srv.url)
        conn = http.client.HTTPConnection(parsed_srv.hostname, parsed_srv.port, timeout=5)
        try:
            conn.putrequest("POST", "/api/v1/broker/exec-edge/mcp")
            conn.putheader("Authorization", f"Bearer {session.bearer_token}")
            conn.putheader("Content-Length", "not-int")
            conn.endheaders()
            assert conn.getresponse().status == 400
        finally:
            conn.close()

        conn2 = http.client.HTTPConnection(parsed_srv.hostname, parsed_srv.port, timeout=5)
        try:
            conn2.putrequest("POST", "/api/v1/broker/exec-edge/mcp")
            conn2.putheader("Authorization", f"Bearer {session.bearer_token}")
            conn2.putheader("Content-Length", str(2 * 1024 * 1024))
            conn2.endheaders()
            assert conn2.getresponse().status == 413
        finally:
            conn2.close()

        req_p401 = urllib.request.Request(f"{srv.url}/api/v1/broker/exec-edge/mcp", data=b"{}", method="POST")
        with pytest.raises(urllib.error.HTTPError) as ep401:
            urllib.request.urlopen(req_p401)
        assert ep401.value.code == 401

        # list --server filter + mcp_call_main error branches
        out_f = io.StringIO()
        assert (
            mcp_call_main(
                ["list", "--server", "echo"],
                env={
                    "PROVRUN_EXECUTION_ID": "exec-edge",
                    "PROVRUN_BROKER_URL": srv.url,
                    "PROVRUN_BROKER_TOKEN": session.bearer_token,
                },
                stdout=out_f,
                stderr=io.StringIO(),
            )
            == 0
        )
        assert len(json.loads(out_f.getvalue())["tools"]) == 2
        assert (
            mcp_call_main(
                ["list"],
                env={
                    "PROVRUN_EXECUTION_ID": "exec-edge",
                    "PROVRUN_BROKER_URL": srv.url,
                    "PROVRUN_BROKER_TOKEN": "wrong",
                },
                stdout=io.StringIO(),
                stderr=io.StringIO(),
            )
            == 1
        )
        assert (
            mcp_call_main(
                ["echo", "ping", "--json", '{"k": "v"}'],
                env={
                    "PROVRUN_EXECUTION_ID": "exec-edge",
                    "PROVRUN_BROKER_URL": srv.url,
                    "PROVRUN_BROKER_TOKEN": session.bearer_token,
                },
                stdout=io.StringIO(),
                stderr=io.StringIO(),
            )
            == 0
        )

        # Unsupported RPC method & bad params
        st, resp = gateway.handle_jsonrpc(session, {"jsonrpc": "2.0", "id": 1, "method": "unknown"})
        assert st == 400 and resp["error"]["code"] == -32601
        st2, _ = gateway.handle_jsonrpc(
            session, {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": 123}}
        )
        assert st2 == 400
        st3, _ = gateway.handle_jsonrpc(
            session, {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "ping", "arguments": "bad"}}
        )
        assert st3 == 400
        st4, _ = gateway.handle_jsonrpc(session, "not-a-map")  # type: ignore[arg-type]
        assert st4 == 400
        st5, list_rpc = gateway.handle_jsonrpc(session, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        assert st5 == 200 and len(list_rpc["result"]["tools"]) == 2

    # Gateway unit edge cases: URL validation, ambiguous server, missing secrets/provenance/builtin, agent_mcp list
    from provcat import AgentMcpHosting, AgentMcpSignature, AgentMcpTarget
    from provrun.mcp_gateway import _apply_max_rows, _caller_matches
    from provrun.secrets import SecretLease, SecretsManager

    assert _caller_matches(("project://acme/*",), None) is False
    assert _apply_max_rows("plain", 2) == "plain"
    assert (
        _apply_max_rows(
            {"content": [{"type": "text", "text": '{"a": 1}'}, {"type": "text", "text": "42"}, {"type": "image"}]}, 2
        )["content"][0]["text"]
        == '{"a": 1}'
    )

    gw_strict = BrokerGateway(allow_http_loopback=False)
    assert gw_strict._validate_upstream_url("https://mcp.example.com/mcp").startswith("https://")
    with pytest.raises(McpGatewayError, match="control characters"):
        gw_strict._validate_upstream_url("https://mcp.example.com/bad url")
    with pytest.raises(McpGatewayError, match="missing hostname"):
        gw_strict._validate_upstream_url("https:///nohost")
    with pytest.raises(McpGatewayError, match="requires HTTPS"):
        gw_strict._validate_upstream_url("http://127.0.0.1:9999/mcp")

    # Multi-server ambiguous name / missing server / agent_mcp broker_gateway / unregistered builtin
    ag_manifest = McpManifest(
        name="dup",
        kind="agent_mcp",
        hosting=AgentMcpHosting(mode="broker_gateway"),
        target=AgentMcpTarget(agent="agent://acme/finance/dev/a"),
        signature=AgentMcpSignature(tool_name="score"),
    )
    unreg_builtin = McpManifest(name="dup", kind="builtin_mcp", builtin="missing_handler")
    ext_auth = McpManifest(
        name="ext_auth",
        kind="external_mcp",
        url="https://mcp.example.com/mcp",
        auth=McpAuthConfig(credential_ref="env:MISSING_KEY"),
        propagate_provenance=True,
    )
    multi_session = gw_strict.register_session(
        "exec-multi",
        ctx,
        broker,
        {
            "mcp://acme/finance/dev/ag": ag_manifest,
            "mcp://acme/finance/dev/bu": unreg_builtin,
            "mcp://acme/finance/dev/ea": ext_auth,
        },
    )
    with pytest.raises(McpGatewayError, match="server name or URI is required"):
        gw_strict._resolve_server(multi_session, None)
    with pytest.raises(McpGatewayError, match="ambiguous server name"):
        gw_strict._resolve_server(multi_session, "dup")
    assert gw_strict.list_tools(multi_session, server="mcp://acme/finance/dev/ag")[0]["name"] == "score"
    with pytest.raises(McpGatewayError, match="not registered"):
        gw_strict.list_tools(multi_session, server="mcp://acme/finance/dev/bu")
    with pytest.raises(McpGatewayError, match="not registered"):
        gw_strict.call_tool(multi_session, tool_name="x", server="mcp://acme/finance/dev/bu")
    with pytest.raises(McpGatewayError, match="no local handler or upstream URL"):
        gw_strict.call_tool(multi_session, tool_name="score", server="mcp://acme/finance/dev/ag")
    with pytest.raises(McpGatewayError, match="non-empty printable"):
        gw_strict.call_tool(multi_session, tool_name="", server="mcp://acme/finance/dev/ag")
    with pytest.raises(McpGatewayError, match="requires SecretsManager"):
        gw_strict._build_upstream_headers(multi_session, ext_auth, grant_id="g1")

    # Missing secret -> 502; empty lease -> 502; missing provenance_secret -> 500
    multi_session.secrets_manager = LocalEnvSecretsManager({})
    with pytest.raises(McpGatewayError, match="failed to resolve credential"):
        gw_strict._build_upstream_headers(multi_session, ext_auth, grant_id="g1")

    class _EmptyLeaseSecrets(SecretsManager):
        def supports(self, ref: str) -> bool:
            return True

        def resolve(self, ref: str, *, target_env=None, ttl_seconds=900) -> SecretLease:
            return SecretLease(ref=ref, scheme="env", env_vars={})

    multi_session.secrets_manager = _EmptyLeaseSecrets()
    with pytest.raises(McpGatewayError, match="yielded no secret value"):
        gw_strict._build_upstream_headers(multi_session, ext_auth, grant_id="g1")

    class _FallbackKeySecrets(SecretsManager):
        def supports(self, ref: str) -> bool:
            return True

        def resolve(self, ref: str, *, target_env=None, ttl_seconds=900) -> SecretLease:
            return SecretLease(ref=ref, scheme="env", env_vars={"OTHER_KEY": "val"})

    multi_session.secrets_manager = _FallbackKeySecrets()
    with pytest.raises(McpGatewayError, match="requires provenance_secret"):
        gw_strict._build_upstream_headers(multi_session, ext_auth, grant_id="g1")

    # Custom upstream_caller + response size cap on post-call encoded body + broker denial + tool_visible profile filter
    gw_custom = BrokerGateway(
        upstream_caller=lambda _u, _h, body, _t, _m: (
            {"tools": ["not-a-dict", {"name": "ok_tool"}, {"name": "blocked_by_profile"}]}
            if body["method"] == "tools/list"
            else {"big": "z" * 512}
        )
    )
    prof_strict = ProfilePolicy(allowed_schemes=("file", "mcp"), allowed_tools=("ok_tool",))
    _, prof_broker, _, prof_ctx = _open_ctx(tmp_path / "p2", profile=prof_strict)
    tiny_manifest = McpManifest(
        name="tiny",
        kind="external_mcp",
        url="https://mcp.example.com/mcp",
        policy=McpPolicyConfig(max_response_bytes=64),
    )
    s_tiny = gw_custom.register_session(
        "exec-tiny", prof_ctx, prof_broker, {"mcp://acme/finance/dev/tiny": tiny_manifest}
    )
    assert [t["name"] for t in gw_custom.list_tools(s_tiny)] == ["ok_tool"]
    with pytest.raises(McpGatewayError, match="access denied"):
        gw_custom.call_tool(s_tiny, tool_name="blocked_by_profile")
    with pytest.raises(McpGatewayError, match="exceeded max_response_bytes"):
        gw_custom.call_tool(s_tiny, tool_name="ok_tool")
    # Rolling rate limit window expiry
    assert s_tiny.check_rate_limit("mcp://acme/finance/dev/rl-test", 1, now=100.0) is True
    assert s_tiny.check_rate_limit("mcp://acme/finance/dev/rl-test", 1, now=110.0) is False
    assert s_tiny.check_rate_limit("mcp://acme/finance/dev/rl-test", 1, now=165.0) is True

    # Transport error (URLError) in _call_upstream_http raises sanitized 502 McpGatewayError
    with pytest.raises(McpGatewayError, match="upstream MCP transport error"):
        BrokerGateway(allow_http_loopback=True)._call_upstream_http(
            "http://127.0.0.1:1/mcp", {}, {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, 1.0, 1024
        )

    # mcp_cli edge cases: missing token, bad token file, missing URL/socket, bad URL, bad response, symlink guard
    assert mcp_call_main(["list"], env={"PROVRUN_EXECUTION_ID": "e"}, stdout=io.StringIO(), stderr=io.StringIO()) == 1
    assert (
        mcp_call_main(
            ["list"],
            env={"PROVRUN_EXECUTION_ID": "e", "PROVRUN_BROKER_TOKEN_FILE": str(tmp_path / "no-such-file")},
            stdout=io.StringIO(),
            stderr=io.StringIO(),
        )
        == 1
    )
    assert (
        mcp_call_main(
            ["list"],
            env={"PROVRUN_EXECUTION_ID": "e", "PROVRUN_BROKER_TOKEN": "tok"},
            stdout=io.StringIO(),
            stderr=io.StringIO(),
        )
        == 1
    )
    assert (
        mcp_call_main(
            ["list"],
            env={"PROVRUN_EXECUTION_ID": "e", "PROVRUN_BROKER_TOKEN": "tok", "PROVRUN_BROKER_URL": "ftp://bad"},
            stdout=io.StringIO(),
            stderr=io.StringIO(),
        )
        == 1
    )
    # Bad HTTPS / non-JSON / non-dict responses in _broker_request
    from provrun.mcp_cli import _broker_request

    with pytest.raises(Exception, match="broker transport error"):
        _broker_request("GET", "/x", env={"PROVRUN_BROKER_TOKEN": "t", "PROVRUN_BROKER_URL": "https://127.0.0.1:1"})

    class _WeirdHandler(http.server.BaseHTTPRequestHandler):
        mode = "nonjson"

        def do_GET(self) -> None:  # noqa: N802
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"not-json" if self.mode == "nonjson" else b"[1, 2]")

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

    weird_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _WeirdHandler)
    w_thread = threading.Thread(target=weird_srv.serve_forever, daemon=True)
    w_thread.start()
    try:
        w_url = f"http://127.0.0.1:{weird_srv.server_address[1]}"
        with pytest.raises(Exception, match="non-JSON"):
            _broker_request("GET", "/x", env={"PROVRUN_BROKER_TOKEN": "t", "PROVRUN_BROKER_URL": w_url})
        _WeirdHandler.mode = "list"
        with pytest.raises(Exception, match="unexpected JSON"):
            _broker_request("GET", "/x", env={"PROVRUN_BROKER_TOKEN": "t", "PROVRUN_BROKER_URL": w_url})
    finally:
        weird_srv.shutdown()
        weird_srv.server_close()

    # stage_tools_bin rejects symlinks
    sym_dir = tmp_path / "sym_tools"
    sym_dir.symlink_to(tmp_path)
    with pytest.raises(Exception, match="must not be a symlink"):
        stage_tools_bin(sym_dir)
    real_tools = tmp_path / "real_tools"
    real_tools.mkdir()
    (real_tools / "mcp-call").symlink_to(tmp_path / "nope")
    with pytest.raises(Exception, match="must not be a symlink"):
        stage_tools_bin(real_tools)

    # TcpToUdsRelay handles missing target socket gracefully without crashing server thread
    with TcpToUdsRelay(tmp_path / "missing.sock") as bad_relay:
        p_bad = urllib.parse.urlsplit(bad_relay.url)
        c_bad = http.client.HTTPConnection(p_bad.hostname, p_bad.port, timeout=2)
        try:
            c_bad.request("GET", "/")
            with pytest.raises((http.client.HTTPException, OSError)):
                c_bad.getresponse()
        finally:
            c_bad.close()

    # parse_cli_arguments and mcp_call_main error/help branches
    assert parse_cli_arguments(["a=1", "b=hello"], '{"c": true}') == {"a": 1, "b": "hello", "c": True}
    with pytest.raises(Exception, match="valid JSON"):
        parse_cli_arguments([], "{bad")
    with pytest.raises(Exception, match="JSON object"):
        parse_cli_arguments([], "[1, 2]")
    with pytest.raises(Exception, match="key=value"):
        parse_cli_arguments(["noequals"])

    assert mcp_call_main(["--help"], env={"PROVRUN_EXECUTION_ID": "e"}, stdout=io.StringIO(), stderr=io.StringIO()) == 0
    assert mcp_call_main(["list"], env={}, stdout=io.StringIO(), stderr=io.StringIO()) == 1
    assert (
        mcp_call_main(["only-one"], env={"PROVRUN_EXECUTION_ID": "e"}, stdout=io.StringIO(), stderr=io.StringIO()) == 1
    )
    assert (
        mcp_call_main(["list", "--bad"], env={"PROVRUN_EXECUTION_ID": "e"}, stdout=io.StringIO(), stderr=io.StringIO())
        == 1
    )
    assert (
        mcp_call_main(
            ["s", "t", "--bad"], env={"PROVRUN_EXECUTION_ID": "e"}, stdout=io.StringIO(), stderr=io.StringIO()
        )
        == 1
    )
    assert (
        mcp_call_main(
            ["list"],
            env={"PROVRUN_EXECUTION_ID": "e", "PROVRUN_BROKER_URL": "http://127.0.0.1:1"},
            stdout=io.StringIO(),
            stderr=io.StringIO(),
        )
        == 1
    )

    # Unstarted relay raises McpGatewayError on .url
    with pytest.raises(McpGatewayError, match="not been started"):
        _ = TcpToUdsRelay(tmp_path / "nope.sock").url


def test_sandbox_and_docker_wire_tools_bin_and_broker_socket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cat, broker, resolver, ctx = _open_ctx(tmp_path)
    doc = tmp_path / "doc.txt"
    doc.write_text("hi", encoding="utf-8")
    snap = resolver.snapshot(ctx, broker.request(ctx, f"file://{doc}", "mounted_snapshot"))
    stager = LocalBindStager()
    run = stager.stage(ctx, [("doc.txt", snap)])

    # Default Stager delegation & mount_specs include /tools/bin:ro
    class _MinStager(Stager):
        def stage(self, c, items):
            return LocalBindStager().stage(c, items)

    tools_dir = _MinStager().stage_tools_bin(ctx, run, python_executable=sys.executable)
    assert run.tools_bin_dir == tools_dir
    assert (tools_dir, "/tools/bin", True) in stager.mount_specs(run)

    sock_path = tmp_path / "broker.sock"
    sock_path.write_text("", encoding="utf-8")
    code_dir = tmp_path / "code"
    code_dir.mkdir()
    (code_dir / "main.py").write_text("print('ok')\n", encoding="utf-8")
    events_dir = tmp_path / "events"
    events_dir.mkdir()
    events_file = events_dir / "events.ndjson"
    events_file.write_text("", encoding="utf-8")

    # bwrap command binds /tools/bin:ro, /run/mahacata/broker.sock, and /run/mahacata/broker.token (never token on argv)
    tok_path = tmp_path / "broker.token"
    tok_path.write_text("tok-123-super-secret", encoding="utf-8")
    bwrap_cmd = build_bwrap_command(
        entrypoint=("python", "/code/main.py"),
        code_dir=code_dir,
        input_dir=run.input_dir,
        output_dir=run.output_dir,
        scratch_dir=run.scratch_dir,
        events_dir=events_dir,
        tools_bin_dir=tools_dir,
        broker_socket_path=sock_path,
        broker_url="http://127.0.0.1:9999",
        broker_token_file=tok_path,
        execution_id="exec-bwrap-1",
    )
    joined = " ".join(bwrap_cmd)
    assert f"--ro-bind {tools_dir.resolve()} /tools/bin" in joined
    assert f"--bind {sock_path.resolve()} /run/mahacata/broker.sock" in joined
    assert f"--ro-bind {tok_path.resolve()} /run/mahacata/broker.token" in joined
    assert "--setenv PROVRUN_BROKER_SOCKET /run/mahacata/broker.sock" in joined
    assert "--setenv PROVRUN_BROKER_TOKEN_FILE /run/mahacata/broker.token" in joined
    assert "--setenv PROVRUN_BROKER_URL http://127.0.0.1:9999" in joined
    assert "--setenv PROVRUN_EXECUTION_ID exec-bwrap-1" in joined
    assert "tok-123-super-secret" not in joined
    assert "PROVRUN_BROKER_TOKEN " not in joined

    # Symlink broker_socket_path and broker_token_file rejected
    sym_sock = tmp_path / "sym.sock"
    sym_sock.symlink_to(sock_path)
    with pytest.raises(Exception, match="must not be a symlink"):
        build_bwrap_command(
            entrypoint=("python", "/code/main.py"),
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            broker_socket_path=sym_sock,
        )
    sym_tok = tmp_path / "sym.token"
    sym_tok.symlink_to(tok_path)
    with pytest.raises(Exception, match="must not be a symlink"):
        build_bwrap_command(
            entrypoint=("python", "/code/main.py"),
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            broker_token_file=sym_tok,
        )

    # macOS sandbox-exec command uses 0o400 broker_token_file (never env token) + exact-port localhost TCP rule
    sb_cmd, sb_env = build_sandbox_exec_command(
        entrypoint=("python", "/code/main.py"),
        code_dir=code_dir,
        input_dir=run.input_dir,
        output_dir=run.output_dir,
        scratch_dir=run.scratch_dir,
        events_dir=events_dir,
        tools_bin_dir=tools_dir,
        broker_socket_path=sock_path,
        broker_url="http://127.0.0.1:9999",
        broker_token_file=tok_path,
        broker_tcp_port=9999,
        wrap_with_relay_exec=True,
        execution_id="exec-sb-1",
    )
    assert f'(remote unix-socket (path-literal "{sock_path.resolve()}"))' in sb_cmd[2]
    assert '(allow network-outbound (remote tcp "localhost:9999"))' in sb_cmd[2]
    assert f'(literal "{tok_path.resolve()}")' in sb_cmd[2]
    assert sb_env["PROVRUN_BROKER_SOCKET"] == str(sock_path.resolve())
    assert sb_env["PROVRUN_BROKER_TOKEN_FILE"] == str(tok_path.resolve())
    assert "PROVRUN_BROKER_TOKEN" not in sb_env
    assert "tok-123-super-secret" not in sb_cmd[2]
    assert sb_env["PROVRUN_TOOLS_BIN_DIR"] == str(tools_dir.resolve())
    assert str(tools_dir.resolve()) in sb_env["PATH"]
    assert str((tools_dir / "provrun-relay-exec").resolve()) in sb_cmd
    with pytest.raises(Exception, match="must not be a symlink"):
        build_sandbox_exec_command(
            entrypoint=("python", "/code/main.py"),
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            broker_socket_path=sym_sock,
        )

    # Unisolated dev command wires env vars
    _, uniso_env = _build_unisolated_command(
        entrypoint=("python", "/code/main.py"),
        code_dir=code_dir,
        input_dir=run.input_dir,
        output_dir=run.output_dir,
        scratch_dir=run.scratch_dir,
        events_dir=events_dir,
        skills_dir=None,
        tools_bin_dir=tools_dir,
        broker_socket_path=sock_path,
        broker_url="http://127.0.0.1:9999",
        broker_token="tok-123",
        execution_id="exec-dev-1",
        venv_dir=None,
        extra_env={"PROVRUN_BROKER_TOKEN": "spoofed"},
        python_executable=None,
    )
    assert uniso_env["PROVRUN_BROKER_TOKEN"] == "tok-123"
    assert uniso_env["PROVRUN_BROKER_SOCKET"] == str(sock_path.resolve())

    # Docker command mounts /tools/bin:ro, /run/mahacata/broker.token:ro, and NEVER passes -e PROVRUN_BROKER_TOKEN!
    docker_cmd = build_docker_run_command(
        image="ghcr.io/example/worker@sha256:" + "c" * 64,
        entrypoint=("python", "/code/main.py"),
        container_name="provrun-test-mcp",
        execution_id="exec-dk-1",
        run_id=ctx.run_id,
        input_dir=run.input_dir,
        output_dir=run.output_dir,
        scratch_dir=run.scratch_dir,
        events_file=events_file,
        tools_bin_dir=tools_dir,
        broker_socket_path=sock_path,
        broker_url="http://mahacata-broker:8090",
        broker_token_file=tok_path,
        wrap_with_relay_exec=True,
    )
    assert f"{tools_dir.resolve()}:/tools/bin:ro" in docker_cmd
    assert f"{sock_path.resolve()}:/run/mahacata/broker.sock:rw" in docker_cmd
    assert f"{tok_path.resolve()}:/run/mahacata/broker.token:ro" in docker_cmd
    assert "PROVRUN_BROKER_SOCKET=/run/mahacata/broker.sock" in docker_cmd
    assert "PROVRUN_BROKER_URL=http://mahacata-broker:8090" in docker_cmd
    assert "PROVRUN_BROKER_TOKEN_FILE=/run/mahacata/broker.token" in docker_cmd
    assert any(arg.startswith("PATH=/tools/bin:") for arg in docker_cmd)
    assert "PROVRUN_BROKER_TOKEN" not in docker_cmd
    assert not any(arg.startswith("PROVRUN_BROKER_TOKEN=") for arg in docker_cmd)
    assert "/tools/bin/provrun-relay-exec" in docker_cmd

    # run_container_worker mounts broker.token :ro (zero token in argv or subprocess env) and wraps with relay-exec
    from provrun.code_pkg import CodeManifest, CodeSource, ContainerRuntime
    from provrun.docker_orchestrator import DockerProbeResult, run_container_worker

    captured_env: list[dict[str, str] | None] = []
    captured_argv: list[list[str]] = []

    class _FakeDockerProc:
        returncode = 0

        async def communicate(self):
            (run.output_dir / "response.txt").write_text("ok", encoding="utf-8")
            return b"", b""

    async def _fake_docker_exec(*argv, **kwargs):
        captured_argv.append(list(argv))
        captured_env.append(kwargs.get("env"))
        return _FakeDockerProc()

    monkeypatch.setattr(
        "provrun.docker_orchestrator.probe_docker",
        lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
    )
    monkeypatch.setattr("provrun.docker_orchestrator.asyncio.create_subprocess_exec", _fake_docker_exec)
    run.broker_socket_path = sock_path
    run.broker_url = "http://mahacata-broker:8090"
    run.broker_token = "tok-docker-secret"
    run.execution_id = "exec-from-runspec"
    manifest = CodeManifest(
        name="demo",
        kind="workflow",
        source=CodeSource(repo="github://acme/demo", commit="a" * 40),
        container=ContainerRuntime(
            image="ghcr.io/example/demo@sha256:" + "d" * 64,
            entrypoint=("python", "/code/main.py"),
            user=f"{os.getuid()}:{os.getgid()}",
        ),
    )
    wres = asyncio.run(
        run_container_worker(
            ctx=ctx,
            run=run,
            manifest=manifest,
            request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
            code_dir=code_dir,
        )
    )
    assert wres.exit_code == 0
    assert captured_env[0] is None
    assert "tok-docker-secret" not in " ".join(captured_argv[0])
    assert "PROVRUN_BROKER_TOKEN" not in captured_argv[0]
    assert "PROVRUN_BROKER_TOKEN_FILE=/run/mahacata/broker.token" in captured_argv[0]
    assert "PROVRUN_EXECUTION_ID=exec-from-runspec" in captured_argv[0]
    assert "/tools/bin/provrun-relay-exec" in captured_argv[0]
    assert not (ctx.folder / "broker_tok").exists()


def test_live_bwrap_calls_broker_gateway_over_uds_with_unshare_net(tmp_path: Path) -> None:
    """Prove a --unshare-net bwrap sandbox calls host BrokerGateway through /run/mahacata/broker.sock."""
    if not probe_bwrap().ok:
        pytest.skip("bwrap not available on this host")

    _, broker, resolver, ctx = _open_ctx(tmp_path)
    doc = tmp_path / "doc.txt"
    doc.write_text("payload", encoding="utf-8")
    snap = resolver.snapshot(ctx, broker.request(ctx, f"file://{doc}", "mounted_snapshot"))
    stager = LocalBindStager()
    run = stager.stage(ctx, [("doc.txt", snap)])
    stager.stage_tools_bin(ctx, run)

    echo_manifest = McpManifest(
        name="provcat-echo",
        kind="builtin_mcp",
        builtin="echo",
        policy=McpPolicyConfig(allowed_tools=("ping",)),
    )
    gateway = BrokerGateway(builtin_handlers={"echo": _EchoBuiltin()})
    session = gateway.register_session(
        "exec-bwrap-uds",
        ctx,
        broker,
        {"mcp://acme/finance/dev/provcat-echo": echo_manifest},
    )
    sock_path = tmp_path / "broker" / "broker.sock"
    run.broker_socket_path = sock_path
    run.broker_token = session.bearer_token
    run.execution_id = "exec-bwrap-uds"

    code_dir = tmp_path / "worker"
    code_dir.mkdir()
    (code_dir / "worker.py").write_text(
        "import json, subprocess\n"
        "from pathlib import Path\n"
        "proc = subprocess.run(['/tools/bin/mcp-call', 'provcat-echo', 'ping', '--arg', 'msg=from_bwrap'], "
        "capture_output=True, text=True, check=True)\n"
        "Path('/output/response.json').write_text(proc.stdout, encoding='utf-8')\n"
        "Path('/output/response.txt').write_text('ok', encoding='utf-8')\n",
        encoding="utf-8",
    )

    req = WorkerRequest(run_id=ctx.run_id, execution_id="exec-bwrap-uds", prompt="call mcp")
    with BrokerGatewayServer(gateway, unix_socket=sock_path):
        res = asyncio.run(
            run_sandboxed_worker(
                ctx=ctx,
                run=run,
                code_dir=code_dir,
                entrypoint=("python", "/code/worker.py"),
                request=req,
                sandbox="bwrap",
            )
        )
    assert res.exit_code == 0
    assert res.runtime == "bwrap"
    out = json.loads((run.output_dir / "response.json").read_text(encoding="utf-8"))
    assert json.loads(out["content"][0]["text"]) == {"echo": {"msg": "from_bwrap"}}


def test_phase2c_adversarial_r1_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression coverage for every Round 1 adversarial MUST-FIX finding."""
    import socket as _socket
    import stat as _stat
    import subprocess as _subprocess

    from provevi import ProfilePolicy
    from provrun.access import _ProfileBoundBroker
    from provrun.mcp_gateway import BrokerGatewaySession, _apply_max_rows
    from provrun.sandbox_uv import BwrapProbeResult
    from provrun.secrets import SecretLease

    # --- MUST-FIX #4: ProfilePolicy.db_read_only & max_rows + nested _apply_max_rows ---
    cat, base_broker, _, ctx = _open_ctx(tmp_path)
    ro_profile = ProfilePolicy(
        db_read_only=True,
        max_rows=2,
        denied_tools=("delete_repo",),
    )
    policy_broker = _ProfileBoundBroker(base_broker, ro_profile)
    # Direct Broker.authorize_mcp and PolicyBroker.authorize_mcp deny mode="api" when db_read_only=True
    assert not policy_broker.authorize_mcp(ctx, "mcp://acme/finance/dev/rw-srv", mode="api").granted
    ro_direct_broker = ResourceBroker(allow=["file://", "mcp://acme/finance/dev/"], profile=ro_profile)
    assert not ro_direct_broker.authorize_mcp(ctx, "mcp://acme/finance/dev/rw-srv", mode="api").granted

    rw_manifest = McpManifest(
        name="rw-srv",
        kind="builtin_mcp",
        builtin="echo",
        policy=McpPolicyConfig(read_only=False, max_rows=50),
    )
    ro_manifest = McpManifest(
        name="ro-srv",
        kind="builtin_mcp",
        builtin="nested",
        policy=McpPolicyConfig(read_only=True, max_rows=50, rate_limit_rpm=5),
    )

    class _NestedRowsBuiltin(BuiltinMcpHandler):
        def list_tools(self, session, manifest):
            return [{"name": "query"}, {"name": "delete_repo"}, {"name": "huge"}]

        def call_tool(self, session, manifest, tool_name, arguments):
            if tool_name == "huge":
                return {"blob": "x" * 2048}
            return {"structuredContent": {"rows": [{"i": i} for i in range(6)]}}

    gw = BrokerGateway(builtin_handlers={"echo": _EchoBuiltin(), "nested": _NestedRowsBuiltin()})
    sess = gw.register_session(
        "exec-r1-1",
        ctx,
        policy_broker,
        {"mcp://acme/finance/dev/rw-srv": rw_manifest, "mcp://acme/finance/dev/ro-srv": ro_manifest},
    )
    # rw-srv denied due to db_read_only; ro-srv allowed
    assert "mcp://acme/finance/dev/rw-srv" not in sess.servers
    assert "mcp://acme/finance/dev/ro-srv" in sess.servers

    # ProfilePolicy.max_rows=2 wins over manifest.policy.max_rows=50 and caps nested structuredContent.rows
    res = gw.call_tool(sess, server="ro-srv", tool_name="query", arguments={})
    assert res["truncated"] is True
    assert res["max_rows"] == 2
    assert len(res["structuredContent"]["rows"]) == 2
    assert _apply_max_rows({"nested": {"rows": [1, 2, 3]}}, 2)["nested"]["rows"] == [1, 2]

    # Defense-in-depth db_read_only check inside BrokerGateway even if a custom Broker bypasses authorize_mcp
    class _LeakyBroker(ResourceBroker):
        def authorize_mcp(self, c, u, *, mode="api", tool_name=None, purpose="mcp"):
            from provrun.access import Grant

            return Grant("g-leak", u, mode, "grant", "bypass", None, "leaky")

    leaky = _LeakyBroker(allow=["mcp://acme/finance/dev/"], profile=ro_profile)
    sess_leaky = gw.register_session("exec-r1-leaky", ctx, leaky, {"mcp://acme/finance/dev/rw-srv": rw_manifest})
    assert "mcp://acme/finance/dev/rw-srv" not in sess_leaky.servers
    # Force-inject into session to exercise call_tool's defense-in-depth check
    sess_forced = BrokerGatewaySession(
        execution_id="exec-r1-forced",
        ctx=ctx,
        broker=leaky,
        servers={"mcp://acme/finance/dev/rw-srv": rw_manifest},
    )
    with pytest.raises(McpGatewayError, match="db_read_only"):
        gw.call_tool(sess_forced, server="rw-srv", tool_name="ping")

    # --- MUST-FIX #5: access_* provevi events, post-cap oversize tool_called(ok=False), list_tools audit/rate-limit ---
    ev_dir = ctx.folder / "evidence"
    ev_list = read_events(ev_dir)
    ev_kinds = [e.type for e in ev_list]
    assert "access_requested" in ev_kinds
    assert "access_granted" in ev_kinds
    assert "access_denied" in ev_kinds
    assert all(
        e.confidence == "observed"
        for e in ev_list
        if e.type in ("access_requested", "access_granted", "access_denied", "tool_called")
    )

    # list_tools records observed tool_called(tool="tools/list"), respects rate limit, uses real grant_id
    listed = gw.list_tools(sess, server="ro-srv")
    assert [t["name"] for t in listed] == ["query", "huge"]
    list_events = [e for e in read_events(ev_dir) if e.type == "tool_called" and e.data.get("tool") == "tools/list"]
    assert list_events and list_events[-1].data["ok"] is True
    assert list_events[-1].data["grant_id"] != "list"

    # Rate limit on list_tools + upstream error on list_tools emit observed tool_called(ok=False)
    tiny_manifest = McpManifest(
        name="tiny-srv",
        kind="builtin_mcp",
        builtin="nested",
        policy=McpPolicyConfig(max_response_bytes=128, rate_limit_rpm=1),
    )
    sess_tiny = gw.register_session(
        "exec-r1-tiny", ctx, policy_broker, {"mcp://acme/finance/dev/tiny-srv": tiny_manifest}
    )
    # Post-cap oversize in call_tool logs tool_called(ok=False)
    before_tc = len([e for e in read_events(ev_dir) if e.type == "tool_called"])
    with pytest.raises(McpGatewayError, match="max_response_bytes"):
        gw.call_tool(sess_tiny, server="tiny-srv", tool_name="huge")
    after_tc = [e for e in read_events(ev_dir) if e.type == "tool_called"]
    assert len(after_tc) == before_tc + 1
    assert after_tc[-1].data["ok"] is False
    assert "max_response_bytes" in after_tc[-1].data["error"]
    # Second call (list_tools) hits rate limit on tiny-srv and logs tool_called(ok=False)
    with pytest.raises(McpGatewayError, match="rate limit"):
        gw.list_tools(sess_tiny, server="tiny-srv")

    # list_tools failure branch (missing builtin handler) emits tool_called(ok=False)
    broken_list_m = McpManifest(name="broken-list", kind="builtin_mcp", builtin="missing-handler")
    sess_bl = gw.register_session(
        "exec-r1-bl", ctx, policy_broker, {"mcp://acme/finance/dev/broken-list": broken_list_m}
    )
    with pytest.raises(McpGatewayError, match="not registered"):
        gw.list_tools(sess_bl, server="broken-list")

    # --- MUST-FIX #6: selector rejection in _resolve_server & whitespace tool-name bypass ---
    with pytest.raises(McpGatewayError, match="not in this run's namespace"):
        gw.call_tool(sess, server="mcp://acme/finance/dev/ro-srv?at=branch:prod", tool_name="query")
    for bad_tool in ("   ", " query", "query ", "delete_repo ", "a b"):
        with pytest.raises(McpGatewayError, match="without whitespace"):
            gw.call_tool(sess, server="ro-srv", tool_name=bad_tool)

    # --- MUST-FIX #7: SecretLease cleanup on provenance signing failure, CRLF secret_val, forbidden auth.header ---
    revoked_leases: list[str] = []

    class _TrackingSecrets(LocalEnvSecretsManager):
        def __init__(self, values: dict[str, str]) -> None:
            super().__init__(environ=values)

        def revoke(self, lease: SecretLease) -> None:
            revoked_leases.append(lease.lease_id)
            super().revoke(lease)

    sm_crlf = _TrackingSecrets({"BAD_CRLF": "abc\r\nX-Injected: 1", "GOOD_TOK": "valid-token"})
    ext_crlf = McpManifest(
        name="ext-crlf",
        kind="external_mcp",
        url="https://mcp.example/v1",
        auth=McpAuthConfig(credential_ref="env:BAD_CRLF"),
    )
    ext_prov = McpManifest(
        name="ext-prov",
        kind="external_mcp",
        url="https://mcp.example/v1",
        auth=McpAuthConfig(credential_ref="env:GOOD_TOK"),
        propagate_provenance=True,
    )
    sess_sec = gw.register_session(
        "exec-r1-sec",
        ctx,
        base_broker,
        {"mcp://acme/finance/dev/ext-crlf": ext_crlf, "mcp://acme/finance/dev/ext-prov": ext_prov},
        secrets_manager=sm_crlf,
        provenance_secret=b"too-short",
    )
    with pytest.raises(McpGatewayError, match="forbidden header characters"):
        gw._build_upstream_headers(sess_sec, ext_crlf, grant_id="g1")
    assert len(revoked_leases) == 1
    with pytest.raises(McpGatewayError, match="at least 16 bytes"):
        gw._build_upstream_headers(sess_sec, ext_prov, grant_id="g2")
    assert len(revoked_leases) == 2

    # Bypassed McpAuthConfig with forbidden header still blocked in _build_upstream_headers
    bad_auth = object.__new__(McpAuthConfig)
    object.__setattr__(bad_auth, "credential_ref", "env:GOOD_TOK")
    object.__setattr__(bad_auth, "header", "X-Mahacata-Provenance-Sig")
    object.__setattr__(bad_auth, "prefix", "")
    ext_hdr = McpManifest(name="ext-hdr", kind="external_mcp", url="https://mcp.example/v1", auth=bad_auth)
    with pytest.raises(McpGatewayError, match="forbidden auth header"):
        gw._build_upstream_headers(sess_sec, ext_hdr, grant_id="g3")

    # --- MUST-FIX #8: empty/short bearer_token & verify_provenance_headers secret length + normalized headers ---
    for bad_tok in ("", "short", "has space 1234567890"):
        with pytest.raises(McpGatewayError, match="bearer_token"):
            gw.register_session("exec-bad-tok", ctx, base_broker, {}, bearer_token=bad_tok)
    prov_secret = b"0123456789abcdef0123"
    signed = sign_provenance_headers(
        ProvenanceContext(parent_run="run-1"), grant_id="g-1", secret=prov_secret, now=1000.0
    )
    with pytest.raises(McpGatewayError, match="at least 16 bytes"):
        verify_provenance_headers(signed, b"short", now=1001.0)
    assert verify_provenance_headers(signed, prov_secret, now=1001.0)["X-Mahacata-Grant-Id"] == "g-1"

    # --- MUST-FIX #9: HTTP handler hardening (chunked, negative CL, EOF, unquote exec_id, 500) ---
    sess_enc = gw.register_session("exec/enc 1", ctx, base_broker, {"mcp://acme/finance/dev/ro-srv": ro_manifest})
    with BrokerGatewayServer(gw, tcp_port=0, request_timeout=0.35) as srv:
        assert srv.url is not None
        p = urllib.parse.urlsplit(srv.url)
        # Double-start raises McpGatewayError
        with pytest.raises(McpGatewayError, match="already started"):
            srv.start()

        # URL-encoded exec_id works via mcp_call_main
        out_buf = io.StringIO()
        rc = mcp_call_main(
            ["list"],
            env={
                "PROVRUN_EXECUTION_ID": "exec/enc 1",
                "PROVRUN_BROKER_URL": srv.url,
                "PROVRUN_BROKER_TOKEN": sess_enc.bearer_token,
            },
            stdout=out_buf,
            stderr=io.StringIO(),
        )
        assert rc == 0

        # Control-char exec_id in path rejected with 404
        c0 = http.client.HTTPConnection(p.hostname, p.port, timeout=3)
        c0.request(
            "GET", "/api/v1/broker/exec%00bad/tools", headers={"Authorization": f"Bearer {sess_enc.bearer_token}"}
        )
        assert c0.getresponse().status == 404
        c0.close()

        # Transfer-Encoding: chunked -> 501
        c1 = http.client.HTTPConnection(p.hostname, p.port, timeout=3)
        c1.request(
            "POST",
            f"/api/v1/broker/{urllib.parse.quote('exec/enc 1', safe='')}/mcp",
            body=b"2\r\n{}\r\n0\r\n\r\n",
            headers={
                "Authorization": f"Bearer {sess_enc.bearer_token}",
                "Transfer-Encoding": "chunked",
            },
        )
        assert c1.getresponse().status == 501
        c1.close()

        # Negative Content-Length -> 400
        c2 = http.client.HTTPConnection(p.hostname, p.port, timeout=3)
        c2.request(
            "POST",
            f"/api/v1/broker/{urllib.parse.quote('exec/enc 1', safe='')}/mcp",
            headers={"Authorization": f"Bearer {sess_enc.bearer_token}", "Content-Length": "-5"},
        )
        assert c2.getresponse().status == 400
        c2.close()

        # Premature EOF -> 400
        raw_sock = _socket.create_connection((p.hostname, p.port), timeout=3)
        try:
            req_bytes = (
                f"POST /api/v1/broker/{urllib.parse.quote('exec/enc 1', safe='')}/mcp HTTP/1.1\r\n"
                f"Host: localhost\r\n"
                f"Authorization: Bearer {sess_enc.bearer_token}\r\n"
                f"Content-Length: 50\r\n\r\n"
                f"{{"
            ).encode()
            raw_sock.sendall(req_bytes)
            raw_sock.shutdown(_socket.SHUT_WR)
            resp_bytes = b""
            while True:
                piece = raw_sock.recv(4096)
                if not piece:
                    break
                resp_bytes += piece
            assert b"400" in resp_bytes and b"incomplete request body" in resp_bytes
        finally:
            raw_sock.close()

        # Slowloris stalled POST body hits request_timeout cleanly
        slow_sock = _socket.create_connection((p.hostname, p.port), timeout=2)
        try:
            slow_sock.sendall(
                (
                    f"POST /api/v1/broker/{urllib.parse.quote('exec/enc 1', safe='')}/mcp HTTP/1.1\r\n"
                    f"Host: localhost\r\n"
                    f"Authorization: Bearer {sess_enc.bearer_token}\r\n"
                    f"Content-Length: 50\r\n\r\n"
                    f"{{"
                ).encode()
            )
            slow_sock.settimeout(1.5)
            assert slow_sock.recv(16) == b""
        finally:
            slow_sock.close()

        # Unexpected internal exception returns sanitized 500 JSON (both GET and POST)
        orig_list = gw.list_tools
        orig_rpc = gw.handle_jsonrpc
        monkeypatch.setattr(gw, "list_tools", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("secret boom")))
        monkeypatch.setattr(gw, "handle_jsonrpc", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("secret boom")))
        c3 = http.client.HTTPConnection(p.hostname, p.port, timeout=3)
        c3.request(
            "GET",
            f"/api/v1/broker/{urllib.parse.quote('exec/enc 1', safe='')}/tools",
            headers={"Authorization": f"Bearer {sess_enc.bearer_token}"},
        )
        r3 = c3.getresponse()
        body3 = r3.read().decode("utf-8")
        assert r3.status == 500 and "secret boom" not in body3
        c3.close()
        c4 = http.client.HTTPConnection(p.hostname, p.port, timeout=3)
        c4.request(
            "POST",
            f"/api/v1/broker/{urllib.parse.quote('exec/enc 1', safe='')}/mcp",
            body=b"{}",
            headers={"Authorization": f"Bearer {sess_enc.bearer_token}", "Content-Length": "2"},
        )
        r4 = c4.getresponse()
        body4 = r4.read().decode("utf-8")
        assert r4.status == 500 and "secret boom" not in body4
        c4.close()
        monkeypatch.setattr(gw, "list_tools", orig_list)
        monkeypatch.setattr(gw, "handle_jsonrpc", orig_rpc)

    # --- MUST-FIX #10: UDS symlink checks, 0o600 creation, parent 0o700, chmod error cleanup ---
    sym_sock = tmp_path / "sym-gw.sock"
    sym_sock.symlink_to(tmp_path / "target.sock")
    with pytest.raises(McpGatewayError, match="must not be a symlink"):
        BrokerGatewayServer(gw, unix_socket=sym_sock).start()
    sym_parent = tmp_path / "sym-parent"
    sym_parent.symlink_to(tmp_path)
    with pytest.raises(McpGatewayError, match="parent must not be a symlink"):
        BrokerGatewayServer(gw, unix_socket=sym_parent / "b.sock").start()

    # chmod failure during UDS bind cleans up server & socket file
    bad_chmod_sock = tmp_path / "chmod-fail.sock"
    orig_chmod = os.chmod

    def _fail_sock_chmod(path, mode):
        if Path(path) == bad_chmod_sock:
            raise PermissionError("simulated chmod error")
        return orig_chmod(path, mode)

    monkeypatch.setattr("provrun.mcp_gateway.os.chmod", _fail_sock_chmod)
    with pytest.raises(PermissionError, match="simulated chmod error"):
        BrokerGatewayServer(gw, unix_socket=bad_chmod_sock).start()
    monkeypatch.setattr("provrun.mcp_gateway.os.chmod", orig_chmod)
    assert not bad_chmod_sock.exists()

    fresh_dir = tmp_path / "fresh-uds-dir"
    uds_path = fresh_dir / "broker.sock"
    with BrokerGatewayServer(gw, unix_socket=uds_path) as uds_srv:
        assert _stat.S_IMODE(fresh_dir.stat().st_mode) == 0o700
        assert _stat.S_IMODE(uds_path.stat().st_mode) == 0o600
        assert uds_srv.url is None

        # --- MUST-FIX #11: TcpToUdsRelay symlink check, double-start, no hang on half-open/idle client ---
        with pytest.raises(McpGatewayError, match="must not be a symlink"):
            TcpToUdsRelay(sym_sock).start()
        with TcpToUdsRelay(uds_path, idle_timeout=0.4) as relay:
            with pytest.raises(McpGatewayError, match="already started"):
                relay.start()
            rp = urllib.parse.urlsplit(relay.url)
            # Half-open client: reads full HTTP response while leaving TCP write half open -> relay exits cleanly
            s_ho = _socket.create_connection((rp.hostname, rp.port), timeout=2)
            try:
                q_exec = urllib.parse.quote("exec/enc 1", safe="")
                s_ho.sendall(
                    f"GET /api/v1/broker/{q_exec}/tools HTTP/1.1\r\n"
                    f"Host: localhost\r\n"
                    f"Authorization: Bearer {sess_enc.bearer_token}\r\n\r\n".encode()
                )
                resp_ho = b""
                while True:
                    chunk = s_ho.recv(4096)
                    if not chunk:
                        break
                    resp_ho += chunk
                assert b"200 OK" in resp_ho
            finally:
                s_ho.close()
            # Client half-closes SHUT_WR after sending request; relay finishes streaming upstream response
            s_cshut = _socket.create_connection((rp.hostname, rp.port), timeout=2)
            try:
                q_exec = urllib.parse.quote("exec/enc 1", safe="")
                s_cshut.sendall(
                    f"GET /api/v1/broker/{q_exec}/tools HTTP/1.1\r\n"
                    f"Host: localhost\r\n"
                    f"Authorization: Bearer {sess_enc.bearer_token}\r\n\r\n".encode()
                )
                s_cshut.shutdown(_socket.SHUT_WR)
                resp_cshut = b""
                while True:
                    chunk = s_cshut.recv(4096)
                    if not chunk:
                        break
                    resp_cshut += chunk
                assert b"200 OK" in resp_cshut
            finally:
                s_cshut.close()
            # Idle client hits idle_timeout without hanging close()
            s_idle = _socket.create_connection((rp.hostname, rp.port), timeout=2)
            try:
                s_idle.settimeout(1.5)
                assert s_idle.recv(16) == b""
            finally:
                s_idle.close()

        # Relay also rejects symlink swap after start()
        swap_sock = tmp_path / "swap.sock"
        with TcpToUdsRelay(swap_sock, idle_timeout=0.3) as swap_relay:
            swap_sock.symlink_to(uds_path)
            sp = urllib.parse.urlsplit(swap_relay.url)
            s_sw = _socket.create_connection((sp.hostname, sp.port), timeout=2)
            try:
                s_sw.settimeout(1.0)
                assert s_sw.recv(16) == b""
            finally:
                s_sw.close()

        # --- MUST-FIX #12: real staged /tools/bin/mcp-call subprocess parity checks ---
        tools_bin = stage_tools_bin(tmp_path / "cli_parity_bin", python_executable=sys.executable)
        bin_path = str(tools_bin / "mcp-call")
        base_env = {
            "PROVRUN_EXECUTION_ID": "exec/enc 1",
            "PROVRUN_BROKER_SOCKET": str(uds_path),
            "PROVRUN_BROKER_TOKEN": sess_enc.bearer_token,
        }
        # Encoded exec_id works in standalone script
        p_ok = _subprocess.run([bin_path, "list"], env=base_env, capture_output=True, text=True, check=False)
        assert p_ok.returncode == 0 and "ro-srv" in p_ok.stdout
        # Invalid list flags fail instead of returning all servers
        p_bad_list = _subprocess.run([bin_path, "list", "--bad"], env=base_env, capture_output=True, text=True)
        assert p_bad_list.returncode == 1
        # Single arg fails cleanly without IndexError traceback
        p_one = _subprocess.run([bin_path, "only-one"], env=base_env, capture_output=True, text=True)
        assert p_one.returncode == 1 and "Traceback" not in p_one.stderr
        # Non-object --json fails
        p_arr = _subprocess.run(
            [bin_path, "ro-srv", "query", "--json", "[1,2]"], env=base_env, capture_output=True, text=True
        )
        assert p_arr.returncode == 1 and "JSON object" in p_arr.stderr
        # Malformed --arg fails
        p_arg = _subprocess.run(
            [bin_path, "ro-srv", "query", "--arg", "noequals"], env=base_env, capture_output=True, text=True
        )
        assert p_arg.returncode == 1 and "key=value" in p_arg.stderr
        # --arg takes precedence over --json regardless of flag order
        p_prec = _subprocess.run(
            [bin_path, "ro-srv", "query", "--arg", "k=from_arg", "--json", '{"k": "from_json"}'],
            env=base_env,
            capture_output=True,
            text=True,
        )
        assert p_prec.returncode == 0
        # Bad URL scheme fails cleanly
        p_url = _subprocess.run(
            [bin_path, "list"],
            env={"PROVRUN_EXECUTION_ID": "e", "PROVRUN_BROKER_TOKEN": "t" * 20, "PROVRUN_BROKER_URL": "ftp://x"},
            capture_output=True,
            text=True,
        )
        assert p_url.returncode == 1 and "http://" in p_url.stderr

    # --- MUST-FIX #1: run_sandboxed_worker writes 0o400 token file for bwrap and removes it on exit ---
    stager = LocalBindStager()
    doc_f = tmp_path / "doc_r1.txt"
    doc_f.write_text("hi", encoding="utf-8")
    snap_r1 = ProvcatResolver(cat).snapshot(ctx, base_broker.request(ctx, f"file://{doc_f}", "mounted_snapshot"))
    run_r1 = stager.stage(ctx, [("doc.txt", snap_r1)])
    run_r1.broker_token = "bwrap-secret-token-value-1234"
    run_r1.execution_id = "exec-bwrap-tokfile"
    code_r1 = tmp_path / "code_r1"
    code_r1.mkdir()
    (code_r1 / "main.py").write_text("print('ok')\n", encoding="utf-8")

    observed_bwrap_argv: list[str] = []
    observed_tok_path: list[Path] = []
    observed_tok_mode: list[int] = []

    class _FakeBwrapProc:
        returncode = 0

        async def communicate(self):
            (run_r1.output_dir / "response.txt").write_text("done", encoding="utf-8")
            return b"", b""

    async def _fake_bwrap_exec(*argv, **kwargs):
        observed_bwrap_argv.extend(argv)
        for idx, item in enumerate(argv):
            if item == "/run/mahacata/broker.token" and idx >= 2 and argv[idx - 2] == "--ro-bind":
                tp = Path(argv[idx - 1])
                observed_tok_path.append(tp)
                observed_tok_mode.append(_stat.S_IMODE(tp.stat().st_mode))
        return _FakeBwrapProc()

    monkeypatch.setattr(
        "provrun.sandbox_uv.probe_bwrap",
        lambda **kw: BwrapProbeResult(ok=True, binary="/usr/bin/bwrap"),
    )
    monkeypatch.setattr("provrun.sandbox_uv.asyncio.create_subprocess_exec", _fake_bwrap_exec)
    wres_bw = asyncio.run(
        run_sandboxed_worker(
            ctx=ctx,
            run=run_r1,
            code_dir=code_r1,
            entrypoint=("python", "/code/main.py"),
            request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
            sandbox="bwrap",
        )
    )
    assert wres_bw.exit_code == 0
    assert "bwrap-secret-token-value-1234" not in " ".join(observed_bwrap_argv)
    assert observed_tok_path and observed_tok_mode == [0o400]
    assert not observed_tok_path[0].exists()  # cleaned up in finally!


def test_phase2c_adversarial_r2_regressions(tmp_path: Path) -> None:
    """Regression coverage for every Round 2 adversarial MUST-FIX finding."""
    import socket as _socket
    import time as _time

    from provevi import ProfilePolicy
    from provrun.access import AccessDenied

    _, base_broker, _, ctx = _open_ctx(tmp_path)

    # --- R2 MF1: Layered strict_inner.with_profile(lax_outer) preserves max_rows, db_read_only, and tool visibility ---
    strict_inner = ProfilePolicy(db_read_only=True, max_rows=2, denied_tools=("delete_repo",))
    lax_outer = ProfilePolicy(db_read_only=False, max_rows=100)
    layered_broker = ResourceBroker(allow=["file://", "mcp://acme/finance/dev/"], profile=strict_inner).with_profile(
        lax_outer
    )
    assert layered_broker.active_profile is lax_outer
    assert layered_broker.effective_profiles() == (lax_outer, strict_inner)

    class _MultiToolBuiltin(BuiltinMcpHandler):
        def list_tools(self, session, manifest):
            return [{"name": "query"}, {"name": "delete_repo"}]

        def call_tool(self, session, manifest, tool_name, arguments):
            return {"rows": [{"i": i} for i in range(10)]}

    gw = BrokerGateway(builtin_handlers={"multi": _MultiToolBuiltin()})
    ro_m = McpManifest(name="layered-ro", kind="builtin_mcp", builtin="multi", policy=McpPolicyConfig(max_rows=50))
    rw_m = McpManifest(
        name="layered-rw", kind="builtin_mcp", builtin="multi", policy=McpPolicyConfig(read_only=False, max_rows=50)
    )
    sess = gw.register_session(
        "exec-r2-layered",
        ctx,
        layered_broker,
        {"mcp://acme/finance/dev/layered-ro": ro_m, "mcp://acme/finance/dev/layered-rw": rw_m},
    )
    # Inner db_read_only blocks rw_m even though outer profile is lax
    assert "mcp://acme/finance/dev/layered-rw" not in sess.servers
    assert "mcp://acme/finance/dev/layered-ro" in sess.servers
    # Inner denied_tools hides delete_repo in tools/list even though outer profile is lax
    assert [t["name"] for t in gw.list_tools(sess, server="layered-ro")] == ["query"]
    # Inner max_rows=2 caps rows even though outer profile has max_rows=100
    res = gw.call_tool(sess, server="layered-ro", tool_name="query")
    assert res["truncated"] is True and res["max_rows"] == 2 and len(res["rows"]) == 2

    # --- R2 MF3: ResourceBroker.decide and _ProfileBoundBroker.decide enforce db_read_only on direct request() ---
    from provrun.access import _ProfileBoundBroker

    direct_ro = ResourceBroker(allow=["mcp://acme/finance/dev/"], profile=strict_inner)
    with pytest.raises(AccessDenied, match="db_read_only"):
        direct_ro.request(ctx, "mcp://acme/finance/dev/db", "api")
    wrapped_ro = _ProfileBoundBroker(base_broker, strict_inner)
    with pytest.raises(AccessDenied, match="db_read_only"):
        wrapped_ro.request(ctx, "mcp://acme/finance/dev/db", "api")
    assert direct_ro.request(ctx, "mcp://acme/finance/dev/db", "retrieval").granted

    # --- R2 MF2: single-timeout slowloris disconnect (close_connection=True) + invalid URL syntax returns 404 ---
    with BrokerGatewayServer(gw, tcp_port=0, request_timeout=0.25) as srv:
        assert srv.url is not None
        p = urllib.parse.urlsplit(srv.url)
        # Slowloris POST body closes after ONE timeout (~0.25s), NOT 2x timeout (~0.50s+)
        s_slow = _socket.create_connection((p.hostname, p.port), timeout=2)
        t0 = _time.monotonic()
        try:
            s_slow.sendall(
                (
                    f"POST /api/v1/broker/exec-r2-layered/mcp HTTP/1.1\r\n"
                    f"Host: localhost\r\n"
                    f"Authorization: Bearer {sess.bearer_token}\r\n"
                    f"Content-Length: 50\r\n\r\n"
                    f"{{"
                ).encode()
            )
            s_slow.settimeout(1.5)
            assert s_slow.recv(16) == b""
            elapsed = _time.monotonic() - t0
            assert elapsed < 0.45  # single timeout, not 2x
        finally:
            s_slow.close()

        # Malformed request target (ValueError in urlsplit) returns clean 404 JSON instead of dropping socket
        s_bad = _socket.create_connection((p.hostname, p.port), timeout=2)
        try:
            s_bad.sendall(b"GET http://[bad/api/v1/broker/e/tools HTTP/1.1\r\nHost: localhost\r\n\r\n")
            resp = b""
            while True:
                chunk = s_bad.recv(4096)
                if not chunk:
                    break
                resp += chunk
            assert b"404" in resp and b"not found" in resp
        finally:
            s_bad.close()

    # --- R3 MF1: stage_tools_bin resolves existing venv symlink interpreters for bwrap/sandbox-exec ---
    sym_py = tmp_path / "venv-python"
    sym_py.symlink_to(Path(sys.executable).resolve())
    tb_sym = stage_tools_bin(tmp_path / "tb_sym", python_executable=str(sym_py))
    first_line_sym = (tb_sym / "mcp-call").read_text(encoding="utf-8").splitlines()[0]
    assert first_line_sym == f"#!{Path(sys.executable).resolve()}"

    tb_container = stage_tools_bin(tmp_path / "tb_container", python_executable="/opt/container/bin/python3")
    first_line_container = (tb_container / "mcp-call").read_text(encoding="utf-8").splitlines()[0]
    assert first_line_container == "#!/opt/container/bin/python3"

    tb_default = stage_tools_bin(tmp_path / "tb_default")
    assert (tb_default / "mcp-call").read_text(encoding="utf-8").splitlines()[0] == "#!/usr/bin/env python3"


def test_live_sandbox_exec_calls_broker_gateway_over_uds(tmp_path: Path) -> None:
    """Prove a macOS sandbox-exec worker calls host BrokerGateway through its literal UDS rule."""
    from provrun.sandbox_uv import probe_sandbox_exec

    if not probe_sandbox_exec().ok:
        pytest.skip("sandbox-exec not available on this host")

    _, broker, resolver, ctx = _open_ctx(tmp_path)
    doc = tmp_path / "doc.txt"
    doc.write_text("payload", encoding="utf-8")
    snap = resolver.snapshot(ctx, broker.request(ctx, f"file://{doc}", "mounted_snapshot"))
    stager = LocalBindStager()
    run = stager.stage(ctx, [("doc.txt", snap)])
    stager.stage_tools_bin(ctx, run)

    echo_manifest = McpManifest(
        name="provcat-echo",
        kind="builtin_mcp",
        builtin="echo",
        policy=McpPolicyConfig(allowed_tools=("ping",)),
    )
    gateway = BrokerGateway(builtin_handlers={"echo": _EchoBuiltin()})
    session = gateway.register_session(
        "exec-sb-uds",
        ctx,
        broker,
        {"mcp://acme/finance/dev/provcat-echo": echo_manifest},
    )
    import tempfile as _tempfile

    code_dir = tmp_path / "worker"
    code_dir.mkdir()
    (code_dir / "worker.py").write_text(
        "import os, subprocess\n"
        "from pathlib import Path\n"
        "proc = subprocess.run([os.path.join(os.environ['PROVRUN_TOOLS_BIN_DIR'], 'mcp-call'), "
        "'provcat-echo', 'ping', '--arg', 'msg=from_sb'], capture_output=True, text=True, check=True)\n"
        "Path(os.environ['PROVRUN_OUTPUT_DIR'], 'response.json').write_text(proc.stdout, encoding='utf-8')\n"
        "Path(os.environ['PROVRUN_OUTPUT_DIR'], 'response.txt').write_text('ok', encoding='utf-8')\n",
        encoding="utf-8",
    )

    req = WorkerRequest(run_id=ctx.run_id, execution_id="exec-sb-uds", prompt="call mcp")
    with _tempfile.TemporaryDirectory(dir="/tmp", prefix="mc-sb-") as uds_dir:
        sock_path = Path(uds_dir) / "b.sock"
        run.broker_socket_path = sock_path
        run.broker_token = session.bearer_token
        run.execution_id = "exec-sb-uds"
        with BrokerGatewayServer(gateway, unix_socket=sock_path):
            res = asyncio.run(
                run_sandboxed_worker(
                    ctx=ctx,
                    run=run,
                    code_dir=code_dir,
                    entrypoint=("python", "worker.py"),
                    request=req,
                    sandbox="sandbox_exec",
                )
            )
    assert res.exit_code == 0
    assert res.runtime == "sandbox_exec"
    out = json.loads((run.output_dir / "response.json").read_text(encoding="utf-8"))
    assert json.loads(out["content"][0]["text"]) == {"echo": {"msg": "from_sb"}}


def test_phase2c_hardening_followups(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression tests for all 19 Phase 2C hardening follow-up tasks."""
    import socket as _socket

    from provevi import ProfilePolicy
    from provrun.access import AccessDenied, _ProfileBoundBroker
    from provrun.mcp_gateway import _apply_max_rows, _format_http_url

    cat, base_broker, resolver, ctx = _open_ctx(tmp_path)

    # tmowowsw: _ProfileBoundBroker.decide rejects non-api/retrieval modes on mcp://
    bound_broker = _ProfileBoundBroker(base_broker, ProfilePolicy())
    with pytest.raises(AccessDenied, match="require mode 'api' or 'retrieval'"):
        bound_broker.request(ctx, "mcp://acme/finance/dev/svc", "mounted_snapshot")

    # zzupxzzz: preserve pinned ?at= URI for runtime authorize_mcp + reject conflicting selectors
    pin_uri = "mcp://acme/finance/dev/pinned-srv?at=commit:" + "a" * 40
    pin_broker = ResourceBroker(allow=[pin_uri])
    pin_manifest = McpManifest(
        name="pinned-srv", kind="builtin_mcp", builtin="echo", policy=McpPolicyConfig(allowed_tools=("ping",))
    )
    gw = BrokerGateway(builtin_handlers={"echo": _EchoBuiltin()})
    sess_pin = gw.register_session("exec-pin-1", ctx, pin_broker, {pin_uri: pin_manifest})
    assert "mcp://acme/finance/dev/pinned-srv" in sess_pin.servers
    assert sess_pin.server_auth_uris["mcp://acme/finance/dev/pinned-srv"] == pin_uri
    assert [t["name"] for t in gw.list_tools(sess_pin, server="pinned-srv")] == ["ping"]
    pin_res = gw.call_tool(sess_pin, server="pinned-srv", tool_name="ping", arguments={"ok": True})
    assert "content" in pin_res
    with pytest.raises(McpGatewayError, match="conflicting MCP URIs"):
        gw.register_session(
            "exec-pin-conflict",
            ctx,
            base_broker,
            {
                "mcp://acme/finance/dev/pinned-srv?at=commit:" + "a" * 40: pin_manifest,
                "mcp://acme/finance/dev/pinned-srv?at=commit:" + "b" * 40: pin_manifest,
            },
        )

    # wkmyynro: validate AF_UNIX socket path byte length
    long_sock = tmp_path / ("a" * 110) / "broker.sock"
    with pytest.raises(McpGatewayError, match="exceeds AF_UNIX limit"):
        BrokerGatewayServer(gw, unix_socket=long_sock).start()

    # utyrsynq: _validate_upstream_url blocks userinfo & link-local/metadata IPs
    for bad_u in (
        "https://user:pass@mcp.example/v1",
        "https://169.254.169.254/latest/meta-data",
        "https://[fe80::1]/mcp",
        "https://0.0.0.0/mcp",
    ):
        with pytest.raises(McpGatewayError):
            gw._validate_upstream_url(bad_u)

    # sywvsukw: session closed flag blocks late calls; NaN/Inf rejected; max_seen_jtis bounds set
    gw.unregister_session("exec-pin-1")
    assert sess_pin.closed is True
    with pytest.raises(McpGatewayError, match="closed"):
        gw.list_tools(sess_pin)
    with pytest.raises(McpGatewayError, match="closed"):
        gw.call_tool(sess_pin, server="pinned-srv", tool_name="ping")

    class _BadFloatBuiltin(BuiltinMcpHandler):
        def list_tools(self, session, manifest):
            return [{"name": " bad_ws"}, {"name": "good_tool"}]

        def call_tool(self, session, manifest, tool_name, arguments):
            if tool_name == "good_tool":
                return {"score": float("nan")}
            return {"ok": True}

    gw.register_builtin("badfloat", _BadFloatBuiltin())
    bf_m = McpManifest(name="bf", kind="builtin_mcp", builtin="badfloat")
    sess_bf = gw.register_session("exec-bf", ctx, base_broker, {"mcp://acme/finance/dev/bf": bf_m})
    # vxwqpqqp: whitespace-padded upstream tool name skipped before _tool_visible
    assert [t["name"] for t in gw.list_tools(sess_bf, server="bf")] == ["good_tool"]
    # NaN in arguments and NaN in result both rejected
    with pytest.raises(McpGatewayError, match="non-standard float"):
        gw.call_tool(sess_bf, server="bf", tool_name="good_tool", arguments={"x": float("nan")})
    with pytest.raises(McpGatewayError, match="non-standard float"):
        gw.call_tool(sess_bf, server="bf", tool_name="good_tool", arguments={})
    # NaN in upstream HTTP request body rejected
    with pytest.raises(McpGatewayError, match="not valid JSON"):
        BrokerGateway(allow_http_loopback=True)._call_upstream_http(
            "http://127.0.0.1:9/mcp", {}, {"v": float("nan")}, 1.0, 1024
        )
    # Bounded seen_jtis prunes ONLY expired nonces; unexpired capacity overflow fails closed (503)
    seen: set[str] = set()
    p_sec = b"0123456789abcdef"
    h_exp = sign_provenance_headers(
        ProvenanceContext(parent_run="r"), grant_id="g", secret=p_sec, now=100.0, jti="n0", ttl_seconds=10
    )
    verify_provenance_headers(h_exp, p_sec, now=105.0, seen_jtis=seen, max_seen_jtis=1)
    # Still unexpired at t=106 -> second distinct jti fails closed with 503 and preserves n0!
    h_live = sign_provenance_headers(
        ProvenanceContext(parent_run="r"), grant_id="g", secret=p_sec, now=106.0, jti="n1", ttl_seconds=60
    )
    with pytest.raises(McpGatewayError, match="capacity exceeded") as cap_exc:
        verify_provenance_headers(h_live, p_sec, now=106.0, seen_jtis=seen, max_seen_jtis=1)
    assert cap_exc.value.status_code == 503
    assert "n0" in seen
    # Once n0 expires at t=115 -> n0 is evicted and n1 succeeds
    verify_provenance_headers(h_live, p_sec, now=115.0, seen_jtis=seen, max_seen_jtis=1)
    assert seen == {"n1"}

    # snvwkxkt: _apply_max_rows caps dicts nested inside lists & fails closed past depth 16
    nested_list = {"results": [{"rows": [1, 2, 3, 4]}, "plain"]}
    capped_list = _apply_max_rows(nested_list, 2)
    assert capped_list["truncated"] is True
    assert capped_list["results"][0]["rows"] == [1, 2]
    deep: dict[str, Any] = {"rows": [1, 2, 3]}
    for _ in range(18):
        deep = {"a": deep}
    with pytest.raises(McpGatewayError, match="maximum nesting depth"):
        _apply_max_rows(deep, 2)

    # kmlmlxoz: strict ASCII-digit Content-Length rejects +10 and 1_000; non-standard JSON NaN in POST rejected
    with BrokerGatewayServer(gw, tcp_port=0) as srv:
        assert srv.url is not None
        p = urllib.parse.urlsplit(srv.url)
        for bad_cl in ("+5", "1_0", ""):
            s_cl = _socket.create_connection((p.hostname, p.port), timeout=2)
            try:
                s_cl.sendall(
                    f"POST /api/v1/broker/exec-bf/mcp HTTP/1.1\r\n"
                    f"Host: localhost\r\n"
                    f"Authorization: Bearer {sess_bf.bearer_token}\r\n"
                    f"Content-Length: {bad_cl}\r\n\r\n".encode()
                )
                resp_cl = s_cl.recv(4096)
                assert b"400" in resp_cl
            finally:
                s_cl.close()
        # Missing Content-Length defaults to 0 cleanly; NaN JSON body returns 400
        c_nan = http.client.HTTPConnection(p.hostname, p.port, timeout=2)
        c_nan.request(
            "POST",
            "/api/v1/broker/exec-bf/mcp",
            body=b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"good_tool","arguments":{"x":NaN}}}',
            headers={"Authorization": f"Bearer {sess_bf.bearer_token}"},
        )
        assert c_nan.getresponse().status == 400
        c_nan.close()
        s_nocl = _socket.create_connection((p.hostname, p.port), timeout=2)
        try:
            s_nocl.sendall(
                f"POST /api/v1/broker/exec-bf/mcp HTTP/1.1\r\n"
                f"Host: localhost\r\n"
                f"Authorization: Bearer {sess_bf.bearer_token}\r\n\r\n".encode()
            )
            assert b"400" in s_nocl.recv(4096)
        finally:
            s_nocl.close()

    # spqtnlvr: IPv6 bracketing in _format_http_url
    assert _format_http_url("::1", 8080) == "http://[::1]:8080"
    assert _format_http_url("127.0.0.1", 8080) == "http://127.0.0.1:8080"

    # koozsxut: stage_tools_bin is idempotent on 0o555 dir and rejects CR/LF/NUL in python_executable
    tb_idem = stage_tools_bin(tmp_path / "tb_idem", python_executable=sys.executable)
    tb_idem_2 = stage_tools_bin(tb_idem, python_executable=sys.executable)
    assert tb_idem_2 == tb_idem
    with pytest.raises(Exception, match="CR, LF, or NUL"):
        stage_tools_bin(tmp_path / "tb_bad_py", python_executable="/usr/bin/python3\nid")

    # tzoyklxv: invalid port in PROVRUN_BROKER_URL caught cleanly by mcp_call_main
    err_port = io.StringIO()
    assert (
        mcp_call_main(
            ["list"],
            env={
                "PROVRUN_EXECUTION_ID": "e",
                "PROVRUN_BROKER_TOKEN": "t" * 20,
                "PROVRUN_BROKER_URL": "http://127.0.0.1:notaport",
            },
            stdout=io.StringIO(),
            stderr=err_port,
        )
        == 1
    )
    assert "invalid PROVRUN_BROKER_URL" in err_port.getvalue()

    # qtptzlyr: --arg k=NaN/Infinity stays literal string; --json with NaN rejected
    assert parse_cli_arguments(["a=NaN", "b=Infinity", "c=-Infinity"]) == {
        "a": "NaN",
        "b": "Infinity",
        "c": "-Infinity",
    }
    with pytest.raises(Exception, match="valid JSON"):
        parse_cli_arguments([], '{"a": NaN}')

    # tlookoyz + stxrtnyx: agent_tools_bin / agent_broker_socket, symlink guards, and custom Docker container_path
    doc = tmp_path / "h_doc.txt"
    doc.write_text("hi", encoding="utf-8")
    snap = resolver.snapshot(ctx, base_broker.request(ctx, f"file://{doc}", "mounted_snapshot"))
    run = LocalBindStager().stage(ctx, [("doc.txt", snap)])
    code_dir = tmp_path / "h_code"
    code_dir.mkdir()
    (code_dir / "main.py").write_text("print('ok')\n", encoding="utf-8")
    events_dir = tmp_path / "h_ev"
    events_dir.mkdir()
    (events_dir / "events.ndjson").write_text("", encoding="utf-8")
    sock_f = tmp_path / "h.sock"
    sock_f.write_text("", encoding="utf-8")

    # Symlink tools_bin_dir rejected in bwrap and sandbox_exec
    sym_tb = tmp_path / "sym_tb"
    sym_tb.symlink_to(tb_idem)
    with pytest.raises(Exception, match="tools_bin_dir must not be a symlink"):
        build_bwrap_command(
            entrypoint=("python", "/code/main.py"),
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            tools_bin_dir=sym_tb,
        )
    with pytest.raises(Exception, match="tools_bin_dir must not be a symlink"):
        build_sandbox_exec_command(
            entrypoint=("python", "/code/main.py"),
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            tools_bin_dir=sym_tb,
        )
    with pytest.raises(Exception, match="safe absolute POSIX path"):
        build_bwrap_command(
            entrypoint=("python", "/code/main.py"),
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            agent_tools_bin="../escape",
        )

    bw_custom = build_bwrap_command(
        entrypoint=("python", "/code/main.py"),
        code_dir=code_dir,
        input_dir=run.input_dir,
        output_dir=run.output_dir,
        scratch_dir=run.scratch_dir,
        events_dir=events_dir,
        tools_bin_dir=tb_idem,
        agent_tools_bin="/opt/tools/bin",
        broker_socket_path=sock_f,
        agent_broker_socket="/run/custom/gw.sock",
    )
    assert f"--ro-bind {tb_idem.resolve()} /opt/tools/bin" in " ".join(bw_custom)
    assert f"--bind {sock_f.resolve()} /run/custom/gw.sock" in " ".join(bw_custom)
    assert "--setenv PROVRUN_BROKER_SOCKET /run/custom/gw.sock" in " ".join(bw_custom)

    dk_custom = build_docker_run_command(
        image="ghcr.io/example/worker@sha256:" + "e" * 64,
        entrypoint=("python", "/code/main.py"),
        container_name="provrun-custom-path",
        execution_id="exec-dk-custom",
        run_id=ctx.run_id,
        input_dir=run.input_dir,
        output_dir=run.output_dir,
        scratch_dir=run.scratch_dir,
        events_file=events_dir / "events.ndjson",
        tools_bin_dir=tb_idem,
        agent_tools_bin="/opt/tools/bin",
        broker_socket_path=sock_f,
        agent_broker_socket="/run/custom/gw.sock",
        container_path="/opt/venv/bin:/usr/local/bin:/usr/bin:/bin",
    )
    assert f"{tb_idem.resolve()}:/opt/tools/bin:ro" in dk_custom
    assert f"{sock_f.resolve()}:/run/custom/gw.sock:rw" in dk_custom
    assert "PATH=/opt/tools/bin:/opt/venv/bin:/usr/local/bin:/usr/bin:/bin" in dk_custom


def test_phase2c_hardening_r1_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression tests for all 6 Hardening PR Round 1 MUST-FIX findings."""
    from provrun.mcp_gateway import _apply_max_rows

    _, base_broker, resolver, ctx = _open_ctx(tmp_path)
    gw = BrokerGateway()

    # MF1: SSRF alternate IPv4, IPv4-mapped IPv6, AWS IPv6 IMDS, metadata hosts, DNS rebind, bad bracket URL
    for bad_url in (
        "https://2852039166/latest/meta-data",
        "https://0xa9fea9fe/latest/meta-data",
        "https://0251.0376.0251.0376/latest/meta-data",
        "https://0/mcp",
        "https://[::ffff:169.254.169.254]/mcp",
        "https://[fd00:ec2::254]/latest/meta-data",
        "https://[fd00:ec2::254%1]/latest/meta-data",
        "https://metadata.google.internal/computeMetadata/v1/",
        "https://[::1/",
    ):
        with pytest.raises(McpGatewayError) as exc_info:
            gw._validate_upstream_url(bad_url)
        assert exc_info.value.status_code == 502

    monkeypatch.setattr(
        "provrun.mcp_gateway.socket.getaddrinfo",
        lambda host, *a, **k: [(2, 1, 6, "", ("169.254.169.254", 0))] if host == "rebind.example" else [],
    )
    with pytest.raises(McpGatewayError, match="resolves to forbidden"):
        gw._validate_upstream_url("https://rebind.example/mcp")
    monkeypatch.undo()

    # MF3: _send_json handles Path via default=str; list_tools NaN returns 502; 1e1000 float overflow returns 400
    class _PathAndBadListBuiltin(BuiltinMcpHandler):
        def list_tools(self, session, manifest):
            if manifest.name == "nan-list":
                return [{"name": "ok", "score": float("nan")}]
            return [{"name": "path_tool"}]

        def call_tool(self, session, manifest, tool_name, arguments):
            return {"artifact": Path("/output/report.json")}

    gw_http = BrokerGateway(builtin_handlers={"pbl": _PathAndBadListBuiltin()})
    m_path = McpManifest(name="path-srv", kind="builtin_mcp", builtin="pbl")
    m_nan_list = McpManifest(name="nan-list", kind="builtin_mcp", builtin="pbl")
    sess_http = gw_http.register_session(
        "exec-mf3",
        ctx,
        base_broker,
        {"mcp://acme/finance/dev/path-srv": m_path, "mcp://acme/finance/dev/nan-list": m_nan_list},
    )
    with BrokerGatewayServer(gw_http, tcp_port=0) as srv:
        assert srv.url is not None
        p = urllib.parse.urlsplit(srv.url)
        # Path object in call_tool result serializes cleanly over HTTP
        c1 = http.client.HTTPConnection(p.hostname, p.port, timeout=2)
        body1 = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "path_tool", "arguments": {"ratio": 1.5}, "_meta": {"server": "path-srv"}},
            }
        )
        c1.request(
            "POST",
            "/api/v1/broker/exec-mf3/mcp",
            body=body1,
            headers={"Authorization": f"Bearer {sess_http.bearer_token}"},
        )
        r1 = c1.getresponse()
        assert r1.status == 200
        assert json.loads(r1.read().decode("utf-8"))["result"]["artifact"] == "/output/report.json"
        c1.close()

        # list_tools returning NaN returns clean 502 JSON instead of dropping socket
        c2 = http.client.HTTPConnection(p.hostname, p.port, timeout=2)
        c2.request(
            "GET",
            "/api/v1/broker/exec-mf3/tools?server=nan-list",
            headers={"Authorization": f"Bearer {sess_http.bearer_token}"},
        )
        r2 = c2.getresponse()
        assert r2.status == 502
        assert "non-standard float" in r2.read().decode("utf-8")
        c2.close()

        # 1e1000 float overflow in JSON body rejected with 400
        c3 = http.client.HTTPConnection(p.hostname, p.port, timeout=2)
        c3.request(
            "POST",
            "/api/v1/broker/exec-mf3/mcp",
            body=b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"path_tool","arguments":{"x":1e1000}}}',
            headers={"Authorization": f"Bearer {sess_http.bearer_token}"},
        )
        assert c3.getresponse().status == 400
        c3.close()

        # _send_json defensive fallback if handler itself receives unserializable float
        orig_rpc = gw_http.handle_jsonrpc
        monkeypatch.setattr(gw_http, "handle_jsonrpc", lambda *a, **k: (200, {"bad": float("inf")}))
        c4 = http.client.HTTPConnection(p.hostname, p.port, timeout=2)
        c4.request(
            "POST",
            "/api/v1/broker/exec-mf3/mcp",
            body=b"{}",
            headers={"Authorization": f"Bearer {sess_http.bearer_token}"},
        )
        assert c4.getresponse().status == 500
        c4.close()
        monkeypatch.setattr(gw_http, "handle_jsonrpc", orig_rpc)

    # MF4: _apply_max_rows caps nested rows/items, lists-of-lists, deep lists, and content[].text JSON arrays
    r_inner = _apply_max_rows({"rows": [{"items": [1, 2, 3, 4]}]}, 2)
    assert r_inner["truncated"] is True and r_inner["rows"][0]["items"] == [1, 2]
    r_lol = _apply_max_rows({"results": [[{"rows": [1, 2, 3, 4]}]]}, 2)
    assert r_lol["truncated"] is True and r_lol["results"][0][0]["rows"] == [1, 2]
    r_txt_small = _apply_max_rows({"content": [{"type": "text", "text": json.dumps([{"rows": [1, 2, 3]}])}]}, 2)
    assert r_txt_small["truncated"] is True
    assert json.loads(r_txt_small["content"][0]["text"])[0]["rows"] == [1, 2]
    r_txt_noop = _apply_max_rows({"content": [{"type": "text", "text": json.dumps([{"rows": [1]}])}]}, 2)
    assert "truncated" not in r_txt_noop
    deep_list: Any = [1]
    for _ in range(18):
        deep_list = [deep_list]
    with pytest.raises(McpGatewayError, match="maximum nesting depth"):
        _apply_max_rows({"results": deep_list}, 2)

    # MF5: unregister_session mid-call raises 401 instead of returning unlogged result; closed recorder -> 401
    class _CloseMidCallBuiltin(BuiltinMcpHandler):
        def list_tools(self, session, manifest):
            return [{"name": "slow"}]

        def call_tool(self, session, manifest, tool_name, arguments):
            gw_mid.unregister_session(session.execution_id)
            return {"secret": "must-not-return-unlogged"}

    gw_mid = BrokerGateway(builtin_handlers={"mid": _CloseMidCallBuiltin()})
    m_mid = McpManifest(name="mid", kind="builtin_mcp", builtin="mid")
    sess_mid = gw_mid.register_session("exec-mid", ctx, base_broker, {"mcp://acme/finance/dev/mid": m_mid})
    with pytest.raises(McpGatewayError, match="closed") as mid_exc:
        gw_mid.call_tool(sess_mid, server="mid", tool_name="slow")
    assert mid_exc.value.status_code == 401

    # Closed recorder raises McpGatewayError(401) rather than ProveviError
    _, base_broker2, _, ctx2 = _open_ctx(tmp_path / "closed_rec")
    gw_cr = BrokerGateway(builtin_handlers={"echo": _EchoBuiltin()})
    m_cr = McpManifest(name="cr", kind="builtin_mcp", builtin="echo")
    sess_cr = gw_cr.register_session("exec-cr", ctx2, base_broker2, {"mcp://acme/finance/dev/cr": m_cr})
    ctx2.recorder.close()
    with pytest.raises(McpGatewayError, match="recorder is closed") as cr_exc:
        gw_cr.call_tool(sess_cr, server="cr", tool_name="ping")
    assert cr_exc.value.status_code == 401

    # MF6: _validate_sandbox_mount_target rejects root-equivalent & reserved paths; bwrap orders tmpfs shallow-to-deep
    doc = tmp_path / "mf6_doc.txt"
    doc.write_text("hi", encoding="utf-8")
    snap = resolver.snapshot(ctx, base_broker.request(ctx, f"file://{doc}", "mounted_snapshot"))
    run = LocalBindStager().stage(ctx, [("doc.txt", snap)])
    code_dir = tmp_path / "mf6_code"
    code_dir.mkdir()
    (code_dir / "main.py").write_text("print('ok')\n", encoding="utf-8")
    events_dir = tmp_path / "mf6_ev"
    events_dir.mkdir()
    (events_dir / "events.ndjson").write_text("", encoding="utf-8")
    sock_f = tmp_path / "mf6.sock"
    sock_f.write_text("", encoding="utf-8")
    tok_f = tmp_path / "mf6.tok"
    tok_f.write_text("tok-1234567890abcdef", encoding="utf-8")
    tb_dir = stage_tools_bin(tmp_path / "mf6_tb", python_executable=sys.executable)

    for bad_target in ("///", "/.", "/./", "//", "/scratch/broker.sock", "/code/tools", 123):
        with pytest.raises(Exception):
            build_bwrap_command(
                entrypoint=("python", "/code/main.py"),
                code_dir=code_dir,
                input_dir=run.input_dir,
                output_dir=run.output_dir,
                scratch_dir=run.scratch_dir,
                events_dir=events_dir,
                agent_tools_bin=bad_target,  # type: ignore[arg-type]
            )
    with pytest.raises(Exception, match="must not overlap"):
        build_bwrap_command(
            entrypoint=("python", "/code/main.py"),
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            tools_bin_dir=tb_dir,
            agent_tools_bin="/opt/shared",
            broker_socket_path=sock_f,
            agent_broker_socket="/opt/shared/broker.sock",
        )
    with pytest.raises(Exception, match="broker.token"):
        build_bwrap_command(
            entrypoint=("python", "/code/main.py"),
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            broker_socket_path=sock_f,
            agent_broker_socket="/run/mahacata/broker.token",
            broker_token_file=tok_f,
        )
    with pytest.raises(Exception, match="overlaps agent_tools_bin"):
        build_bwrap_command(
            entrypoint=("python", "/code/main.py"),
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            tools_bin_dir=tb_dir,
            agent_tools_bin="/run/custom/bin",
            broker_socket_path=sock_f,
            agent_broker_socket="/run/custom/broker.sock",
        )
    with pytest.raises(Exception, match="collides with reserved"):
        build_bwrap_command(
            entrypoint=("python", "/code/main.py"),
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            tools_bin_dir=tb_dir,
            agent_tools_bin="/run/mahacata/bin",
            broker_token_file=tok_f,
        )
    with pytest.raises(Exception, match="must not overlap"):
        build_docker_run_command(
            image="ghcr.io/example/worker@sha256:" + "e" * 64,
            entrypoint=("python", "/code/main.py"),
            container_name="provrun-overlap",
            execution_id="exec-ov",
            run_id=ctx.run_id,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_file=events_dir / "events.ndjson",
            tools_bin_dir=tb_dir,
            agent_tools_bin="/opt/shared",
            broker_socket_path=sock_f,
            agent_broker_socket="/opt/shared/broker.sock",
        )
    # Nested custom /run/custom/sub/broker.sock + broker_token_file mounts /run/mahacata BEFORE /run/custom/sub
    bw_nested = build_bwrap_command(
        entrypoint=("python", "/code/main.py"),
        code_dir=code_dir,
        input_dir=run.input_dir,
        output_dir=run.output_dir,
        scratch_dir=run.scratch_dir,
        events_dir=events_dir,
        broker_socket_path=sock_f,
        agent_broker_socket="/run/custom/sub/broker.sock",
        broker_token_file=tok_f,
    )
    i_parent = bw_nested.index("/run/mahacata")
    i_sub = bw_nested.index("/run/custom/sub")
    i_sock = bw_nested.index("/run/custom/sub/broker.sock")
    assert i_parent < i_sub < i_sock

    # R2 MF2 + MF3: sock_parent overlapping /run/provrun-events or OS mounts, and parent/subpath token collisions
    for bad_sock in ("/run/broker.sock", "/etc/broker.sock", "/usr/broker.sock"):
        with pytest.raises(Exception, match="reserved sandbox mount path"):
            build_bwrap_command(
                entrypoint=("python", "/code/main.py"),
                code_dir=code_dir,
                input_dir=run.input_dir,
                output_dir=run.output_dir,
                scratch_dir=run.scratch_dir,
                events_dir=events_dir,
                broker_socket_path=sock_f,
                agent_broker_socket=bad_sock,
            )
    for bad_tok_overlap in ("/run/mahacata", "/run/mahacata/broker.token/sock"):
        with pytest.raises(Exception, match="collides with reserved"):
            build_bwrap_command(
                entrypoint=("python", "/code/main.py"),
                code_dir=code_dir,
                input_dir=run.input_dir,
                output_dir=run.output_dir,
                scratch_dir=run.scratch_dir,
                events_dir=events_dir,
                broker_socket_path=sock_f,
                agent_broker_socket=bad_tok_overlap,
                broker_token_file=tok_f,
            )


def test_minor_hardening_pr_gateway_cli_and_docker_guards(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify minor hardening follow-ups across BrokerGateway, mcp_cli, and Docker orchestrator."""
    _, broker, _, ctx = _open_ctx(tmp_path)
    gw = BrokerGateway(builtin_handlers={"echo": _EchoBuiltin()})
    echo_m = McpManifest(
        name="echo",
        kind="builtin_mcp",
        builtin="echo",
        policy=McpPolicyConfig(allowed_tools=("ping",)),
    )
    sess = gw.register_session("exec-mh", ctx, broker, {"mcp://acme/finance/dev/echo": echo_m})

    # 1. yrkkvkxq: Non-ASCII Authorization header returns clean 401 (never TypeError)
    with pytest.raises(McpGatewayError) as exc_nonascii:
        gw.authenticate("exec-mh", "Bearer café-non-ascii")
    assert exc_nonascii.value.status_code == 401

    # 2. qxrxzvmx: Duplicate Content-Length headers rejected with 400
    import socket as _sock

    with BrokerGatewayServer(gw) as srv:
        assert srv.url is not None
        parsed_u = urllib.parse.urlsplit(srv.url)
        with _sock.create_connection((parsed_u.hostname, parsed_u.port), timeout=5) as s:
            raw_req = (
                f"POST /api/v1/broker/exec-mh/mcp HTTP/1.1\r\n"
                f"Host: {parsed_u.hostname}:{parsed_u.port}\r\n"
                f"Authorization: Bearer {sess.bearer_token}\r\n"
                f"Content-Length: 2\r\n"
                f"Content-Length: 2\r\n"
                f"Connection: close\r\n\r\n"
                "{}"
            ).encode("ascii")
            s.sendall(raw_req)
            chunks_r: list[bytes] = []
            while True:
                part = s.recv(4096)
                if not part:
                    break
                chunks_r.append(part)
            resp_bytes = b"".join(chunks_r)
        assert b"400" in resp_bytes and b"duplicate Content-Length" in resp_bytes

    # 3. uywtlrrs: unix_socket.is_symlink() checked BEFORE AF_UNIX length check
    deep_dir = tmp_path / ("a" * 50) / ("b" * 50)
    deep_dir.mkdir(parents=True)
    long_sym = deep_dir / "broker.sock"
    long_sym.symlink_to(tmp_path)
    assert len(str(long_sym).encode("utf-8")) > 103
    with pytest.raises(McpGatewayError, match="must not be a symlink"):
        BrokerGatewayServer(gw, unix_socket=long_sym).start()

    # 4. vwnpyqkt: max_seen_jtis <= 0 or bool rejected; _JTI_EXPIRIES reconciles stale keys & caps tracked sets
    secret = b"0123456789abcdef-hmac-key"
    prov = ProvenanceContext(parent_run=ctx.run_id)
    hdrs = sign_provenance_headers(prov, grant_id="g1", secret=secret, ttl_seconds=60, now=1000.0, jti="j1")
    seen_bad: set[str] = set()
    for bad_cap in (0, -5, True):
        with pytest.raises(McpGatewayError, match="max_seen_jtis must be a positive integer"):
            verify_provenance_headers(hdrs, secret, now=1005.0, seen_jtis=seen_bad, max_seen_jtis=bad_cap)  # type: ignore[arg-type]

    import provrun.mcp_gateway as gw_mod

    monkeypatch.setattr(gw_mod, "_MAX_TRACKED_JTI_SETS", 2)
    # R1 MUST-FIX #1 PoC: evicting a long-lived set's expiry metadata must fail closed (503) and NEVER allow replay!
    long_lived_seen: set[str] = set()
    h_ll0 = sign_provenance_headers(prov, grant_id="gll0", secret=secret, ttl_seconds=3600, now=1000.0, jti="n0")
    h_ll1 = sign_provenance_headers(prov, grant_id="gll1", secret=secret, ttl_seconds=3600, now=1000.0, jti="n1")
    h_ll2 = sign_provenance_headers(prov, grant_id="gll2", secret=secret, ttl_seconds=3600, now=1000.0, jti="n2")
    verify_provenance_headers(h_ll0, secret, now=1005.0, seen_jtis=long_lived_seen, max_seen_jtis=2)
    verify_provenance_headers(h_ll1, secret, now=1005.0, seen_jtis=long_lived_seen, max_seen_jtis=2)

    # First exercise expired-set purging before LRU eviction
    short_lived_seen: set[str] = set()
    h_short = sign_provenance_headers(prov, grant_id="gs", secret=secret, ttl_seconds=10, now=1000.0, jti="ns")
    verify_provenance_headers(h_short, secret, now=1005.0, seen_jtis=short_lived_seen, max_seen_jtis=2)
    # At now=1020, short_lived_seen is expired and purged first when a new set arrives
    sets = [set(), set(), set()]
    for idx, st in enumerate(sets):
        h_i = sign_provenance_headers(
            prov, grant_id=f"g{idx}", secret=secret, ttl_seconds=3600, now=1000.0, jti=f"ji-{idx}"
        )
        verify_provenance_headers(h_i, secret, now=1020.0, seen_jtis=st)
    assert len(gw_mod._JTI_EXPIRIES) <= 2
    # long_lived_seen was evicted from _JTI_EXPIRIES, so next call MUST fail closed 503 (never wipe n0/n1!)
    with pytest.raises(McpGatewayError, match="capacity exceeded") as exc_cap:
        verify_provenance_headers(h_ll2, secret, now=1025.0, seen_jtis=long_lived_seen, max_seen_jtis=2)
    assert exc_cap.value.status_code == 503
    # And immediate replay of h_ll0 is STILL rejected with 401!
    with pytest.raises(McpGatewayError, match="replayed"):
        verify_provenance_headers(h_ll0, secret, now=1025.0, seen_jtis=long_lived_seen, max_seen_jtis=2)

    # Simulate stale key in _JTI_EXPIRIES for an existing set id
    s_reuse: set[str] = set()
    gw_mod._JTI_EXPIRIES[id(s_reuse)] = {"ghost-jti": 999999}
    h_reuse = sign_provenance_headers(prov, grant_id="gr", secret=secret, ttl_seconds=60, now=1000.0, jti="j-fresh")
    verify_provenance_headers(h_reuse, secret, now=1005.0, seen_jtis=s_reuse)
    assert "ghost-jti" not in gw_mod._JTI_EXPIRIES[id(s_reuse)]

    # 5. vozputkv: JSON TypeError caught alongside ValueError in _sha256_json, list_tools, and call_tool
    from provrun.mcp_gateway import _apply_max_rows, _sha256_json

    with pytest.raises(McpGatewayError, match="non-standard float or unserializable"):
        _sha256_json({(1, 2): "bad-key"})

    class _BadJsonBuiltin(BuiltinMcpHandler):
        def list_tools(self, session, manifest):
            return [{"name": "t1", "schema": {(1, 2): "bad"}}]

        def call_tool(self, session, manifest, tool_name, arguments):
            return {"data": {(1, 2): "bad"}}

    gw_bj = BrokerGateway(builtin_handlers={"bj": _BadJsonBuiltin()})
    bj_m = McpManifest(name="bj", kind="builtin_mcp", builtin="bj")
    s_bj = gw_bj.register_session("exec-bj", ctx, broker, {"mcp://acme/finance/dev/bj": bj_m})
    with pytest.raises(McpGatewayError, match="non-standard float"):
        gw_bj.list_tools(s_bj)
    with pytest.raises(McpGatewayError, match="non-standard float"):
        gw_bj.call_tool(s_bj, server="bj", tool_name="t1", arguments={})

    # 6. _cap_value caps entries/matches and recurses into non-text content dicts, lists, and extra keys
    capped_payload = _apply_max_rows(
        {
            "entries": [1, 2, 3, 4],
            "matches": [1, 2, 3],
            "content": [
                {"type": "text", "text": '{"rows": [1, 2, 3]}', "extra": {"records": [1, 2, 3]}},
                {"type": "resource", "resource": {"items": [1, 2, 3]}},
                [{"rows": [1, 2, 3]}],
                "plain-str",
            ],
        },
        max_rows=2,
    )
    assert len(capped_payload["entries"]) == 2
    assert len(capped_payload["matches"]) == 2
    assert len(json.loads(capped_payload["content"][0]["text"])["rows"]) == 2
    assert len(capped_payload["content"][0]["extra"]["records"]) == 2
    assert len(capped_payload["content"][1]["resource"]["items"]) == 2
    assert len(capped_payload["content"][2][0]["rows"]) == 2
    assert capped_payload["content"][3] == "plain-str"

    # 7. uxywpuvp: BrokerGatewaySession.emit_observed / request_access reject closed sessions
    gw.unregister_session("exec-mh")
    with pytest.raises(McpGatewayError, match="session is closed"):
        sess.emit_observed("context_resolved", "test", refs=[], data={})
    with pytest.raises(McpGatewayError, match="session is closed"):
        sess.request_access("file:///tmp", "pinned_read", purpose="test")

    # 8. szqvspvx: mcp_cli guards 1e1000 overflow, allow_nan=False, and port 0 (both main and standalone)
    from provrun.mcp_cli import _broker_request, render_mcp_call_script

    with pytest.raises(Exception, match="valid JSON"):
        parse_cli_arguments([], '{"x": 1e1000}')
    assert parse_cli_arguments(["x=1e1000", "f=1.5"]) == {"x": "1e1000", "f": 1.5}
    with pytest.raises(Exception, match="valid finite JSON"):
        _broker_request(
            "POST",
            "/x",
            env={"PROVRUN_BROKER_TOKEN": "t", "PROVRUN_BROKER_URL": "http://127.0.0.1:8080"},
            body={"bad": float("nan")},
        )
    with pytest.raises(Exception, match="port must be between 1 and 65535"):
        _broker_request("GET", "/x", env={"PROVRUN_BROKER_TOKEN": "t", "PROVRUN_BROKER_URL": "http://127.0.0.1:0"})

    # Verify standalone script parity for 1e1000 and port 0
    script_path = tmp_path / "mcp-call-test"
    script_path.write_text(render_mcp_call_script(), encoding="utf-8")
    p_inf = subprocess.run(
        [sys.executable, str(script_path), "echo", "ping", "--json", '{"x": 1e1000}'],
        env={
            "PROVRUN_EXECUTION_ID": "e",
            "PROVRUN_BROKER_TOKEN": "t",
            "PROVRUN_BROKER_URL": "http://127.0.0.1:1",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_inf.returncode == 1 and "valid JSON" in p_inf.stderr
    p_port0 = subprocess.run(
        [sys.executable, str(script_path), "list"],
        env={
            "PROVRUN_EXECUTION_ID": "e",
            "PROVRUN_BROKER_TOKEN": "t",
            "PROVRUN_BROKER_URL": "http://127.0.0.1:0",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert p_port0.returncode == 1 and "port must be between 1 and 65535" in p_port0.stderr

    # 9. snopvvns: Docker container_path rejects CR, LF, and NUL
    tb_dir = tmp_path / "tb_cpath"
    tb_dir.mkdir()
    ev_f = tmp_path / "ev_cpath.ndjson"
    ev_f.write_text("", encoding="utf-8")
    for bad_path in ("/usr/bin\n/evil", "/usr/bin\r/evil", "/usr/bin\x00/evil"):
        with pytest.raises(Exception, match="container_path must not contain control characters"):
            build_docker_run_command(
                image="ghcr.io/example/w@sha256:" + "a" * 64,
                entrypoint=("python", "/code/main.py"),
                container_name="provrun-cpath-test",
                execution_id="exec-cp",
                run_id=ctx.run_id,
                input_dir=tmp_path,
                output_dir=tmp_path,
                scratch_dir=tmp_path,
                events_file=ev_f,
                tools_bin_dir=tb_dir,
                container_path=bad_path,
            )
