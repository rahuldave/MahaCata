"""Tests for Stage 1 PR 1A: sandbox relays, Docker proxy sidecar, writable /workspace CoW, and hardened /output."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest
import yaml

from provcat import Catalog, NodeBlobCache, YamlConfig, assert_distinct_inodes
from provcat.mcp import McpManifest, McpPolicyConfig
from provevi import FileStore, verify_run
from provrun import AgentSpec, build_rerun_spec, run_agent
from provrun.access import ResourceBroker, StubBroker
from provrun.code_pkg import CodeManifest, CodeSource, ContainerRuntime, parse_code_manifest
from provrun.context import RunContext
from provrun.docker_orchestrator import (
    DOCKER_LABEL_EXECUTION_ID,
    DOCKER_LABEL_MANAGED,
    DOCKER_LABEL_ROLE,
    DOCKER_ROLE_SIDECAR,
    DOCKER_ROLE_WORKER,
    DockerProbeResult,
    LocalDockerOrchestrator,
    build_docker_run_command,
    build_docker_sidecar_command,
    probe_docker,
    run_container_worker,
)
from provrun.errors import ProvrunError, RunSettingError
from provrun.mcp_cli import (
    MCP_CALL_BIN_NAME,
    RELAY_EXEC_BIN_NAME,
    broker_http_request,
    render_relay_exec_script,
    stage_tools_bin,
)
from provrun.mcp_gateway import (
    BrokerGateway,
    BrokerGatewayServer,
    BuiltinMcpHandler,
    TcpToUdsRelay,
)
from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore
from provrun.outputs import (
    Outputter,
    generate_workspace_patch,
    open_regular_file_nofollow,
    write_regular_file_nofollow,
)
from provrun.resolve import ProvcatResolver
from provrun.runner import preflight_isolated_run
from provrun.sandbox_uv import (
    build_bwrap_command,
    build_sandbox_exec_command,
    probe_bwrap,
    run_sandboxed_worker,
)
from provrun.spec import RunFile, RunSettings, RunSpec
from provrun.sweep import SweepSpec
from provrun.worker_protocol import WorkerRequest, collect_worker_output


class _EchoMcpHandler(BuiltinMcpHandler):
    """Minimal in-process built-in MCP handler for relay integration tests."""

    def list_tools(self, session: Any, manifest: Any) -> list[dict[str, Any]]:
        """Return one echo tool descriptor."""
        return [{"name": "echo", "description": "Echo a message", "inputSchema": {"type": "object"}}]

    def call_tool(self, session: Any, manifest: Any, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        """Return the echoed payload with execution_id."""
        return {"echo": arguments.get("msg", ""), "execution_id": session.execution_id, "tool": tool_name}


def _open_local_ctx(tmp_path: Path, *, allow: list[str] | None = None) -> tuple[Catalog, RunContext, FileStore]:
    """Open a rooted local catalog, FileStore, and RunContext for Stage 1A tests."""
    store_root = tmp_path / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cfg = tmp_path / "provcat.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
                "schemes": {
                    "data": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///data/{org}/{domain}/{env}/{path}",
                        "pass_selector": True,
                    },
                    "run": {
                        "parts": ["org", "domain", "env", "run_id"],
                        "rest": "path",
                        "target": "local:///runs/{org}/{domain}/{env}/{run_id}/{path}",
                    },
                    "code+pkg": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "local:///codepkg/{org}/{domain}/{env}/{name}/{path}",
                        "pass_selector": True,
                    },
                    "code": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "local:///code/{org}/{domain}/{env}/{name}/{path}",
                        "pass_selector": True,
                    },
                    "profile": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
                        "pass_selector": True,
                    },
                },
                "cache": {"root": str(tmp_path / "cache")},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    cat = Catalog.open(YamlConfig(cfg, writable=True))
    ev_store = FileStore(tmp_path / "evidence")
    broker = StubBroker(allow or ["data://acme/fin/dev/", "mcp://acme/fin/dev/"], physical_schemes=frozenset())
    resolver = ProvcatResolver(cat)
    ctx = RunContext.open(
        runs_root=tmp_path / "evidence",
        broker=broker,
        resolver=resolver,
        org="acme",
        domain="fin",
        env="dev",
        actor="tester",
    )
    return cat, ctx, ev_store


def _start_echo_gateway(
    tmp_path: Path, ctx: RunContext, exec_id: str
) -> tuple[BrokerGateway, BrokerGatewayServer, Any, Path]:
    """Start a real BrokerGatewayServer bound to a short Unix socket with an echo built-in server."""
    gw = BrokerGateway(builtin_handlers={"echo-srv": _EchoMcpHandler()})
    manifest = McpManifest(
        name="echo-srv",
        kind="builtin_mcp",
        description="Echo test server",
        transport="streamable_http",
        builtin="echo-srv",
        policy=McpPolicyConfig(read_only=True, allowed_tools=("echo",)),
    )
    broker = ResourceBroker(allow=["mcp://acme/fin/dev/"], physical_schemes=frozenset())
    session = gw.register_session(exec_id, ctx, broker, {"mcp://acme/fin/dev/echo-srv": manifest})
    sock_dir = Path("/tmp") / f"mc-1a-{os.getpid()}-{int(time.time() * 1000) % 100000}"
    sock_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(sock_dir, 0o700)
    sock_path = sock_dir / "broker.sock"
    server = BrokerGatewayServer(gw, unix_socket=sock_path)
    server.start()
    return gw, server, session, sock_path


def test_relay_exec_all_three_modes_and_security_checks(tmp_path: Path) -> None:
    """Verify provrun-relay-exec in-namespace relay, external-relay env injection, sidecar mode, and error guards."""
    tools_dir = stage_tools_bin(tmp_path / "tools_bin", python_executable=sys.executable)
    assert (tools_dir / MCP_CALL_BIN_NAME).is_file()
    relay_bin = tools_dir / RELAY_EXEC_BIN_NAME
    assert relay_bin.is_file()
    assert (relay_bin.stat().st_mode & 0o777) == 0o555
    assert "provrun-relay-exec" in render_relay_exec_script()

    # Symlink rejection for provrun-relay-exec destination
    bad_tools = tmp_path / "bad_tools"
    bad_tools.mkdir()
    (bad_tools / RELAY_EXEC_BIN_NAME).symlink_to(relay_bin)
    with pytest.raises(ProvrunError, match="must not be a symlink"):
        stage_tools_bin(bad_tools)

    _, ctx, _ = _open_local_ctx(tmp_path)
    exec_id = "exec-relay-1a"
    gw, server, session, sock_path = _start_echo_gateway(tmp_path, ctx, exec_id)
    tok_file = tmp_path / "broker.token"
    tok_file.write_text(session.bearer_token, encoding="utf-8")
    os.chmod(tok_file, 0o400)
    try:
        # 1. In-namespace loopback relay mode (PROVRUN_BROKER_SOCKET set, PROVRUN_BROKER_URL unset)
        probe_script = tmp_path / "probe_child.py"
        probe_script.write_text(
            "import json, os, subprocess, sys, urllib.request\n"
            "url = os.environ['PROVRUN_BROKER_URL']\n"
            "assert 'PROVRUN_BROKER_SOCKET' not in os.environ\n"
            "tok = os.environ['PROVRUN_BROKER_TOKEN']\n"
            "assert os.environ['ANTHROPIC_API_KEY'] == tok\n"
            "assert os.environ['OPENAI_API_KEY'] == tok\n"
            "assert os.environ['ANTHROPIC_BASE_URL'].endswith('/llm/anthropic')\n"
            "assert os.environ['OPENAI_BASE_URL'].endswith('/llm/openai/v1')\n"
            "req = urllib.request.Request(\n"
            "    f\"{url}/api/v1/broker/{os.environ['PROVRUN_EXECUTION_ID']}/tools\",\n"
            "    headers={'Authorization': f'Bearer {tok}'},\n"
            ")\n"
            "with urllib.request.urlopen(req, timeout=5) as resp:\n"
            "    data = json.loads(resp.read().decode('utf-8'))\n"
            "mcp_out = subprocess.check_output(\n"
            "    [os.path.join(os.environ['TOOLS_DIR'], 'mcp-call'), 'echo-srv', 'echo', '--arg', 'msg=hi'],\n"
            "    text=True,\n"
            ")\n"
            "print(json.dumps({'tools': data, 'mcp': json.loads(mcp_out)}))\n",
            encoding="utf-8",
        )
        env_in_ns = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "PROVRUN_BROKER_SOCKET": str(sock_path),
            "PROVRUN_BROKER_TOKEN_FILE": str(tok_file),
            "PROVRUN_EXECUTION_ID": exec_id,
            "PROVRUN_RELAY_IDLE_TIMEOUT": "30",
            "TOOLS_DIR": str(tools_dir),
        }
        proc = subprocess.run(
            [sys.executable, str(relay_bin), "--", sys.executable, str(probe_script)],
            env=env_in_ns,
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        parsed = json.loads(proc.stdout)
        assert parsed["mcp"]["echo"] == "hi"
        assert parsed["mcp"]["execution_id"] == exec_id

        # 2. External-relay env-injection mode (PROVRUN_BROKER_URL already set -> execs directly)
        with TcpToUdsRelay(sock_path, host="127.0.0.1", port=0, idle_timeout=30.0) as host_relay:
            assert 1 <= host_relay.bound_port <= 65535
            env_ext = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "PROVRUN_BROKER_URL": host_relay.url,
                "PROVRUN_BROKER_SOCKET": str(sock_path),  # must be unset for child
                "PROVRUN_BROKER_TOKEN_FILE": str(tok_file),
                "PROVRUN_EXECUTION_ID": exec_id,
                "TOOLS_DIR": str(tools_dir),
            }
            proc_ext = subprocess.run(
                [sys.executable, str(relay_bin), "--", sys.executable, str(probe_script)],
                env=env_ext,
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
            assert proc_ext.returncode == 0, proc_ext.stderr
            assert json.loads(proc_ext.stdout)["mcp"]["echo"] == "hi"

        # 3. Sidecar mode (--sidecar-listen 127.0.0.1:0 --socket ... --idle-timeout 15)
        sidecar_proc = subprocess.Popen(
            [
                sys.executable,
                str(relay_bin),
                "--sidecar-listen",
                "127.0.0.1:0",
                "--socket",
                str(sock_path),
                "--idle-timeout",
                "15",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert sidecar_proc.stdout is not None
            ready_line = sidecar_proc.stdout.readline().strip()
            assert ready_line.startswith("READY 127.0.0.1:"), ready_line
            sidecar_addr = ready_line.split(" ", 1)[1]
            status, body = broker_http_request(
                "GET",
                f"/api/v1/broker/{exec_id}/tools",
                token=session.bearer_token,
                broker_url=f"http://{sidecar_addr}",
            )
            assert status == 200 and body["tools"][0]["name"] == "echo"
        finally:
            sidecar_proc.send_signal(signal.SIGTERM)
            sidecar_proc.wait(timeout=10)
        assert sidecar_proc.returncode == 0

        # 4. Security / error guards: symlink token file, control char token, missing command
        sym_tok = tmp_path / "sym.token"
        sym_tok.symlink_to(tok_file)
        bad_p = subprocess.run(
            [sys.executable, str(relay_bin), "--", sys.executable, "-c", "print(1)"],
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PROVRUN_BROKER_TOKEN_FILE": str(sym_tok)},
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert bad_p.returncode == 1 and "cannot open broker token file" in bad_p.stderr

        no_cmd = subprocess.run(
            [sys.executable, str(relay_bin)],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert no_cmd.returncode == 2
    finally:
        server.close()
        gw.unregister_session(exec_id)
        if sock_path.parent.exists():
            import shutil

            shutil.rmtree(sock_path.parent, ignore_errors=True)
        ctx.finish(None)


def test_sandbox_uv_automatic_relays_bwrap_sandbox_exec_and_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify automatic TcpToUdsRelay + provrun-relay-exec wiring across bwrap, sandbox_exec, and none."""
    _, ctx, _ = _open_local_ctx(tmp_path)
    exec_id = "exec-sb-relay-1"
    gw, server, session, sock_path = _start_echo_gateway(tmp_path, ctx, exec_id)

    code_dir = tmp_path / "code"
    code_dir.mkdir()
    (code_dir / "worker.py").write_text(
        "import json, os, socket, urllib.request\n"
        "from pathlib import Path\n"
        "url = os.environ['PROVRUN_BROKER_URL']\n"
        "assert 'PROVRUN_BROKER_SOCKET' not in os.environ\n"
        "tok = os.environ['PROVRUN_BROKER_TOKEN']\n"
        "req = urllib.request.Request(\n"
        "    f\"{url}/api/v1/broker/{os.environ['PROVRUN_EXECUTION_ID']}/tools\",\n"
        "    headers={'Authorization': f'Bearer {tok}'},\n"
        ")\n"
        "with urllib.request.urlopen(req, timeout=5) as resp:\n"
        "    tools_data = json.loads(resp.read().decode('utf-8'))\n"
        "ext_blocked = False\n"
        "if os.environ.get('CHECK_EXT_BLOCKED') == '1':\n"
        "    try:\n"
        "        socket.create_connection(('1.1.1.1', 443), timeout=1).close()\n"
        "    except OSError:\n"
        "        ext_blocked = True\n"
        "cmd_p = Path('/proc/self/cmdline')\n"
        "cmdline = cmd_p.read_bytes().decode('utf-8', 'replace') if cmd_p.exists() else ''\n"
        "assert tok not in cmdline\n"
        "Path(os.environ['PROVRUN_OUTPUT_DIR'], 'response.json').write_text(\n"
        "    json.dumps({'tools': len(tools_data.get('tools', [])), 'ext_blocked': ext_blocked, 'url': url}),\n"
        "    encoding='utf-8',\n"
        ")\n",
        encoding="utf-8",
    )

    try:
        # Validation checks on build_bwrap_command / build_sandbox_exec_command
        ev_dir = tmp_path / "ev"
        ev_dir.mkdir()
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        scr_dir = tmp_path / "scr"
        scr_dir.mkdir()
        in_dir = tmp_path / "in"
        in_dir.mkdir()
        with pytest.raises(ProvrunError, match="enable_loopback_relay requires tools_bin_dir"):
            build_bwrap_command(
                entrypoint=("python", "/code/worker.py"),
                code_dir=code_dir,
                input_dir=in_dir,
                output_dir=out_dir,
                scratch_dir=scr_dir,
                events_dir=ev_dir,
                broker_socket_path=sock_path,
                enable_loopback_relay=True,
            )
        with pytest.raises(ProvrunError, match="relay_idle_timeout must be a positive finite"):
            build_bwrap_command(
                entrypoint=("python", "/code/worker.py"),
                code_dir=code_dir,
                input_dir=in_dir,
                output_dir=out_dir,
                scratch_dir=scr_dir,
                events_dir=ev_dir,
                tools_bin_dir=tmp_path,
                broker_socket_path=sock_path,
                enable_loopback_relay=True,
                relay_idle_timeout=-1.0,
            )
        with pytest.raises(ProvrunError, match="broker_tcp_port must be an integer"):
            build_sandbox_exec_command(
                entrypoint=("python", "/code/worker.py"),
                code_dir=code_dir,
                input_dir=in_dir,
                output_dir=out_dir,
                scratch_dir=scr_dir,
                events_dir=ev_dir,
                broker_tcp_port=0,
            )
        with pytest.raises(ProvrunError, match="wrap_with_relay_exec requires tools_bin_dir"):
            build_sandbox_exec_command(
                entrypoint=("python", "/code/worker.py"),
                code_dir=code_dir,
                input_dir=in_dir,
                output_dir=out_dir,
                scratch_dir=scr_dir,
                events_dir=ev_dir,
                wrap_with_relay_exec=True,
            )
        sym_tok = tmp_path / "sym_sb.token"
        sym_tok.symlink_to(code_dir / "worker.py")
        with pytest.raises(ProvrunError, match="broker_token_file must not be a symlink"):
            build_sandbox_exec_command(
                entrypoint=("python", "/code/worker.py"),
                code_dir=code_dir,
                input_dir=in_dir,
                output_dir=out_dir,
                scratch_dir=scr_dir,
                events_dir=ev_dir,
                broker_token_file=sym_tok,
            )

        # 1. Dev 'none' runtime automatically starts host TcpToUdsRelay and wraps with provrun-relay-exec
        run_none = RunSpec(
            run_id=ctx.run_id,
            inputs=[],
            input_dir=tmp_path / "none_in",
            output_dir=tmp_path / "none_out",
            scratch_dir=tmp_path / "none_scr",
            broker_socket_path=sock_path,
            broker_token=session.bearer_token,
            execution_id=exec_id,
        )
        run_none.input_dir.mkdir()
        run_none.output_dir.mkdir()
        run_none.scratch_dir.mkdir()
        res_none = asyncio.run(
            run_sandboxed_worker(
                ctx,
                run_none,
                WorkerRequest(run_id=ctx.run_id, prompt="hi", execution_id=exec_id),
                code_dir=code_dir,
                entrypoint=(sys.executable, str(code_dir / "worker.py")),
                sandbox="none",
                lockfile="",
            )
        )
        assert res_none.data["tools"] == 1
        assert res_none.data["url"].startswith("http://127.0.0.1:")

        # 2. Mocked macOS sandbox_exec: host relay, exact-port Seatbelt rule, 0o400 token file, cleanup
        from provrun.sandbox_uv import SandboxExecProbeResult

        captured_sb: list[tuple[list[str], dict[str, str]]] = []
        tok_file_seen: list[Path] = []
        relay_port_seen: list[int] = []

        class _FakeSbProc:
            returncode = 0

            async def communicate(self):
                (run_sb.output_dir / "response.txt").write_text("ok-sb", encoding="utf-8")
                return b"", b""

        async def _fake_sb_exec(*argv, **kwargs):
            env = kwargs.get("env") or {}
            captured_sb.append((list(argv), dict(env)))
            tf = Path(env["PROVRUN_BROKER_TOKEN_FILE"])
            tok_file_seen.append(tf)
            assert (tf.stat().st_mode & 0o777) == 0o400
            assert "PROVRUN_BROKER_TOKEN" not in env
            assert session.bearer_token not in " ".join(argv)
            # Confirm host relay is live while worker runs
            url = env["PROVRUN_BROKER_URL"]
            port = int(url.rsplit(":", 1)[1])
            relay_port_seen.append(port)
            st, _ = broker_http_request(
                "GET", f"/api/v1/broker/{exec_id}/tools", token=session.bearer_token, broker_url=url
            )
            assert st == 200
            return _FakeSbProc()

        run_sb = RunSpec(
            run_id=ctx.run_id,
            inputs=[],
            input_dir=tmp_path / "sb_in",
            output_dir=tmp_path / "sb_out",
            scratch_dir=tmp_path / "sb_scr",
            broker_socket_path=sock_path,
            broker_token=session.bearer_token,
            execution_id=exec_id,
        )
        run_sb.input_dir.mkdir()
        run_sb.output_dir.mkdir()
        run_sb.scratch_dir.mkdir()
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.sandbox_uv.probe_sandbox_exec",
                lambda: SandboxExecProbeResult(ok=True, binary="/usr/bin/sandbox-exec"),
            )
            mp.setattr("provrun.sandbox_uv.asyncio.create_subprocess_exec", _fake_sb_exec)
            res_sb = asyncio.run(
                run_sandboxed_worker(
                    ctx,
                    run_sb,
                    WorkerRequest(run_id=ctx.run_id, prompt="hi", execution_id=exec_id),
                    code_dir=code_dir,
                    entrypoint=(sys.executable, str(code_dir / "worker.py")),
                    sandbox="sandbox_exec",
                    lockfile="",
                    relay_idle_timeout=45.0,
                )
            )
        assert res_sb.text == "ok-sb"
        sb_argv, sb_env = captured_sb[0]
        sb_profile = sb_argv[2]
        assert f'(allow network-outbound (remote tcp "localhost:{relay_port_seen[0]}"))' in sb_profile
        assert f'(literal "{tok_file_seen[0]}")' in sb_profile
        assert "localhost:*" not in sb_profile
        assert not tok_file_seen[0].exists()
        # Host relay closed in finally:
        with pytest.raises(OSError):
            socket.create_connection(("127.0.0.1", relay_port_seen[0]), timeout=0.5).close()

        # 3. Live Linux bwrap --unshare-net automatic in-namespace relay (when bwrap works on this host)
        if probe_bwrap().ok:
            run_bw = RunSpec(
                run_id=ctx.run_id,
                inputs=[],
                input_dir=tmp_path / "bw_in",
                output_dir=tmp_path / "bw_out",
                scratch_dir=tmp_path / "bw_scr",
                broker_socket_path=sock_path,
                broker_token=session.bearer_token,
                execution_id=exec_id,
            )
            run_bw.input_dir.mkdir()
            run_bw.output_dir.mkdir()
            run_bw.scratch_dir.mkdir()
            res_bw = asyncio.run(
                run_sandboxed_worker(
                    ctx,
                    run_bw,
                    WorkerRequest(run_id=ctx.run_id, prompt="hi", execution_id=exec_id),
                    code_dir=code_dir,
                    entrypoint=("python", "/code/worker.py"),
                    sandbox="bwrap",
                    lockfile="",
                    extra_env={"CHECK_EXT_BLOCKED": "1"},
                )
            )
            assert res_bw.data["tools"] == 1
            assert res_bw.data["ext_blocked"] is True
            assert res_bw.data["url"].startswith("http://127.0.0.1:")
    finally:
        server.close()
        gw.unregister_session(exec_id)
        if sock_path.parent.exists():
            import shutil

            shutil.rmtree(sock_path.parent, ignore_errors=True)
        ctx.finish(None)


def test_docker_sidecar_command_lifecycle_cancel_and_reconcile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify hardened Docker proxy sidecar topology, token-file mount, crash cleanup, and sidecar reconcile filter."""
    _, ctx, _ = _open_local_ctx(tmp_path)
    tools_dir = stage_tools_bin(tmp_path / "tools_bin")
    sock_path = tmp_path / "broker.sock"
    sock_path.write_text("", encoding="utf-8")
    tok_path = tmp_path / "broker.token"
    tok_path.write_text("tok-secret-value", encoding="utf-8")
    in_dir = tmp_path / "in"
    in_dir.mkdir()
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    scr_dir = tmp_path / "scr"
    scr_dir.mkdir()
    ev_file = tmp_path / "events.ndjson"
    ev_file.write_text("", encoding="utf-8")
    img = "ghcr.io/example/worker@sha256:" + "a" * 64

    # 1. Sidecar command hardening & validation
    sc_cmd = build_docker_sidecar_command(
        image=img,
        container_name="mahacata-sidecar-exec1",
        execution_id="exec-dk-sidecar",
        run_id=ctx.run_id,
        internal_network_name="mahacata-net-123456789abc",
        broker_socket_path=sock_path,
        tools_bin_dir=tools_dir,
        pull_policy="never",
    )
    assert "-d" in sc_cmd and "--read-only" in sc_cmd and "--cap-drop=ALL" in sc_cmd
    assert "--security-opt=no-new-privileges:true" in sc_cmd
    assert f"{DOCKER_LABEL_ROLE}={DOCKER_ROLE_SIDECAR}" in sc_cmd
    assert f"{DOCKER_LABEL_MANAGED}=true" in sc_cmd
    assert f"{DOCKER_LABEL_EXECUTION_ID}=exec-dk-sidecar" in sc_cmd
    assert "--network-alias" in sc_cmd and "broker" in sc_cmd
    assert f"{os.getuid()}:{os.getgid()}" in sc_cmd
    assert "0.0.0.0:8080" in sc_cmd
    assert "broker.token" not in " ".join(sc_cmd)

    with pytest.raises(RunSettingError, match="must be resolved"):
        build_docker_sidecar_command(
            image="image://acme/fin/dev/w",
            container_name="sc",
            execution_id="e1",
            run_id="r1",
            internal_network_name="mahacata-net-1",
            broker_socket_path=sock_path,
            tools_bin_dir=tools_dir,
        )
    with pytest.raises(RunSettingError, match="pull_policy"):
        build_docker_sidecar_command(
            image=img,
            container_name="sc",
            execution_id="e1",
            run_id="r1",
            internal_network_name="mahacata-net-1",
            broker_socket_path=sock_path,
            tools_bin_dir=tools_dir,
            pull_policy="bad",
        )
    with pytest.raises(ProvrunError, match="must not overlap"):
        build_docker_sidecar_command(
            image=img,
            container_name="sc",
            execution_id="e1",
            run_id="r1",
            internal_network_name="mahacata-net-1",
            broker_socket_path=sock_path,
            tools_bin_dir=tools_dir,
            agent_tools_bin="/run/mahacata",
        )

    # Worker command validations for broker_token_file & wrap_with_relay_exec
    with pytest.raises(RunSettingError, match="regular file"):
        build_docker_run_command(
            image=img,
            entrypoint=("python", "w.py"),
            container_name="w1",
            execution_id="e1",
            run_id="r1",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=ev_file,
            broker_token_file=in_dir,
        )
    with pytest.raises(ProvrunError, match="wrap_with_relay_exec requires tools_bin_dir"):
        build_docker_run_command(
            image=img,
            entrypoint=("python", "w.py"),
            container_name="w1",
            execution_id="e1",
            run_id="r1",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=ev_file,
            wrap_with_relay_exec=True,
        )
    with pytest.raises(ProvrunError, match="must not overlap /run/mahacata/broker.token"):
        build_docker_run_command(
            image=img,
            entrypoint=("python", "w.py"),
            container_name="w1",
            execution_id="e1",
            run_id="r1",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=ev_file,
            tools_bin_dir=tools_dir,
            agent_tools_bin="/run/mahacata",
            broker_token_file=tok_path,
        )
    with pytest.raises(ProvrunError, match="must not collide with /run/mahacata/broker.token"):
        build_docker_run_command(
            image=img,
            entrypoint=("python", "w.py"),
            container_name="w1",
            execution_id="e1",
            run_id="r1",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=ev_file,
            broker_socket_path=sock_path,
            agent_broker_socket="/run/mahacata/broker.token",
            broker_token_file=tok_path,
        )

    # 2. run_container_worker launches sidecar on --internal network when broker_socket_path is set, cleans up
    docker_calls: list[list[str]] = []
    worker_argvs: list[list[str]] = []

    def _fake_subproc_run(argv, **kwargs):
        docker_calls.append(list(argv))
        if argv[1:3] == ["network", "create"]:
            return subprocess.CompletedProcess(argv, 0, stdout="net-id\n", stderr="")
        if argv[1:3] == ["run", "-d"]:
            return subprocess.CompletedProcess(argv, 0, stdout="sidecar-cid\n", stderr="")
        if argv[1] == "logs":
            return subprocess.CompletedProcess(argv, 0, stdout="READY 0.0.0.0:8080\n", stderr="")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    class _FakeWorkerProc:
        returncode = 0

        async def communicate(self):
            (out_dir / "response.txt").write_text("docker-ok", encoding="utf-8")
            return b"", b""

    async def _fake_async_exec(*argv, **kwargs):
        worker_argvs.append(list(argv))
        assert kwargs.get("env") is None
        return _FakeWorkerProc()

    manifest = CodeManifest(
        name="demo",
        kind="workflow",
        source=CodeSource(repo="github://acme/demo", commit="a" * 40),
        container=ContainerRuntime(image=img, entrypoint=("python", "/code/main.py"), user="1000:1000"),
    )
    code_dir = tmp_path / "code"
    code_dir.mkdir()
    (code_dir / "main.py").write_text("print('ok')\n", encoding="utf-8")
    run_spec = RunSpec(
        run_id=ctx.run_id,
        inputs=[],
        input_dir=in_dir,
        output_dir=out_dir,
        scratch_dir=scr_dir,
        broker_socket_path=sock_path,
        broker_token="tok-docker-1a-secret",
        execution_id="exec-sc-1",
    )
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.docker_orchestrator.probe_docker",
            lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
        )
        mp.setattr("provrun.docker_orchestrator.subprocess.run", _fake_subproc_run)
        mp.setattr("provrun.docker_orchestrator.asyncio.create_subprocess_exec", _fake_async_exec)
        res = asyncio.run(
            run_container_worker(
                ctx=ctx,
                run=run_spec,
                manifest=manifest,
                request=WorkerRequest(run_id=ctx.run_id, prompt="hi", execution_id="exec-sc-1"),
                code_dir=code_dir,
            )
        )
    assert res.text == "docker-ok"
    assert any(c[1:3] == ["network", "create"] and "--internal" in c for c in docker_calls)
    assert any(c[1:3] == ["run", "-d"] and f"{DOCKER_LABEL_ROLE}={DOCKER_ROLE_SIDECAR}" in c for c in docker_calls)
    assert any(c[1:3] == ["rm", "-f"] and "mahacata-sidecar-" in c[3] for c in docker_calls)
    assert any(c[1:3] == ["network", "rm"] for c in docker_calls)
    w_argv = worker_argvs[0]
    assert f"{DOCKER_LABEL_ROLE}={DOCKER_ROLE_WORKER}" in w_argv
    assert "PROVRUN_BROKER_URL=http://broker:8080" in w_argv
    assert "PROVRUN_BROKER_TOKEN_FILE=/run/mahacata/broker.token" in w_argv
    assert "PROVRUN_BROKER_SOCKET" not in " ".join(w_argv)
    assert "PROVRUN_BROKER_TOKEN=" not in " ".join(w_argv)
    assert "tok-docker-1a-secret" not in " ".join(w_argv)
    assert "/tools/bin/provrun-relay-exec" in w_argv
    assert not (ctx.folder / "broker_tok").exists()

    # Pure offline worker (no broker_socket_path) keeps --network none and skips sidecar/internal network
    docker_calls.clear()
    worker_argvs.clear()
    run_offline = RunSpec(
        run_id=ctx.run_id,
        inputs=[],
        input_dir=in_dir,
        output_dir=out_dir,
        scratch_dir=scr_dir,
        execution_id="exec-off-1",
    )
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.docker_orchestrator.probe_docker",
            lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
        )
        mp.setattr("provrun.docker_orchestrator.subprocess.run", _fake_subproc_run)
        mp.setattr("provrun.docker_orchestrator.asyncio.create_subprocess_exec", _fake_async_exec)
        asyncio.run(
            run_container_worker(
                ctx=ctx,
                run=run_offline,
                manifest=manifest,
                request=WorkerRequest(run_id=ctx.run_id, prompt="hi", execution_id="exec-off-1"),
                code_dir=code_dir,
            )
        )
    assert not any(c[1:3] == ["network", "create"] for c in docker_calls)
    assert not any(c[1:3] == ["run", "-d"] for c in docker_calls)
    assert "--network" in worker_argvs[0] and worker_argvs[0][worker_argvs[0].index("--network") + 1] == "none"

    # Sidecar startup failure cleans up internal network
    def _fail_sidecar_run(argv, **kwargs):
        docker_calls.append(list(argv))
        if argv[1:3] == ["network", "create"]:
            return subprocess.CompletedProcess(argv, 0, stdout="net-id\n", stderr="")
        if argv[1:3] == ["run", "-d"]:
            return subprocess.CompletedProcess(argv, 0, stdout="cid\n", stderr="")
        if argv[1] == "logs":
            return subprocess.CompletedProcess(argv, 0, stdout="", stderr="boom")
        if argv[1] == "inspect":
            return subprocess.CompletedProcess(argv, 0, stdout="false\n", stderr="")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    docker_calls.clear()
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.docker_orchestrator.probe_docker",
            lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
        )
        mp.setattr("provrun.docker_orchestrator.subprocess.run", _fail_sidecar_run)
        with pytest.raises(ProvrunError, match="exited before becoming ready"):
            asyncio.run(
                run_container_worker(
                    ctx=ctx,
                    run=run_spec,
                    manifest=manifest,
                    request=WorkerRequest(run_id=ctx.run_id, prompt="hi", execution_id="exec-sc-fail"),
                    code_dir=code_dir,
                )
            )
    assert any(c[1:3] == ["network", "rm"] for c in docker_calls)

    # 3. LocalDockerOrchestrator: _list_live_container_eids excludes sidecars; cancel & reconcile clean up nets
    db_path = tmp_path / "execs.db"
    ex_store = SqliteExecutionStore(db_path)
    ex_store.upsert(
        ExecutionHandle(
            execution_id="exec-live-w",
            kind="run",
            topology="single_container",
            status="running",
            orchestrator_name="local_docker",
            started_at="2026-01-01T00:00:00Z",
        )
    )
    ex_store.upsert(
        ExecutionHandle(
            execution_id="exec-dead-with-sidecar",
            kind="run",
            topology="single_container",
            status="running",
            orchestrator_name="local_docker",
            started_at="2026-01-01T00:00:00Z",
        )
    )
    orch = LocalDockerOrchestrator(store=ex_store, docker_bin="docker")
    orch_calls: list[list[str]] = []

    def _fake_orch_docker(argv, **kwargs):
        orch_calls.append(list(argv))
        if argv[1] == "ps" and "-aq" not in argv:
            # exec-live-w has a worker; exec-dead-with-sidecar has ONLY a lingering sidecar!
            return subprocess.CompletedProcess(
                argv,
                0,
                stdout=f"exec-live-w\t{DOCKER_ROLE_WORKER}\nexec-dead-with-sidecar\t{DOCKER_ROLE_SIDECAR}\n",
                stderr="",
            )
        if argv[1] == "ps" and "-aq" in argv:
            return subprocess.CompletedProcess(argv, 0, stdout="cid-sidecar-orphan\n", stderr="")
        if argv[1:3] == ["network", "ls"]:
            return subprocess.CompletedProcess(argv, 0, stdout="mahacata-net-orphan\n", stderr="")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    with monkeypatch.context() as mp:
        mp.setattr("provrun.docker_orchestrator.subprocess.run", _fake_orch_docker)
        live = orch._list_live_container_eids()
        assert live == {"exec-live-w"}
        reconciled = asyncio.run(orch.reconcile(grace_seconds=0.0))
        assert [h.execution_id for h in reconciled] == ["exec-dead-with-sidecar"]
        assert reconciled[0].status == "failed"
        assert any(c[1:3] == ["stop", "-t"] and "cid-sidecar-orphan" in c for c in orch_calls)
        assert any(c[1:3] == ["network", "rm"] and "mahacata-net-orphan" in c for c in orch_calls)

        # cancel() also removes labeled networks
        orch_calls.clear()
        cancelled = asyncio.run(orch.cancel("exec-live-w"))
        assert cancelled.status == "cancelled"
        assert any(c[1:3] == ["network", "rm"] and "mahacata-net-orphan" in c for c in orch_calls)
    ctx.finish(None)


def test_hardened_output_collection_and_workspace_patch_safety(tmp_path: Path) -> None:
    """Verify O_NOFOLLOW, S_ISREG, st_nlink == 1 in collect_worker_output, Outputter.collect, and workspace.patch."""
    _, ctx, _ = _open_local_ctx(tmp_path)
    secret_host = tmp_path / "host_secret.txt"
    secret_host.write_text("TOP_SECRET_HOST_BYTES\n", encoding="utf-8")

    # 1. Symlinked /output root rejected
    real_out = tmp_path / "real_out"
    real_out.mkdir()
    sym_out = tmp_path / "sym_out"
    sym_out.symlink_to(real_out)
    with pytest.raises(ProvrunError, match="plain directory"):
        collect_worker_output(sym_out)
    run_sym = RunSpec(ctx.run_id, [], tmp_path / "i", sym_out, tmp_path / "s")
    with pytest.raises(ValueError, match="plain directory"):
        Outputter().collect(ctx, run_sym)

    # 2. Hardlink in /output rejected by both collect_worker_output and Outputter.collect
    hl_out = tmp_path / "hl_out"
    hl_out.mkdir()
    os.link(secret_host, hl_out / "response.txt")
    with pytest.raises(ProvrunError, match="hardlink"):
        collect_worker_output(hl_out)
    run_hl = RunSpec(ctx.run_id, [], tmp_path / "i", hl_out, tmp_path / "s")
    with pytest.raises(ValueError, match="hard links"):
        Outputter().collect(ctx, run_hl)

    # 3. FIFO in /output rejected WITHOUT hanging by both collect_worker_output and Outputter.collect
    fifo_out = tmp_path / "fifo_out"
    fifo_out.mkdir()
    os.mkfifo(fifo_out / "response.txt")
    with pytest.raises(ProvrunError, match="special file"):
        collect_worker_output(fifo_out)
    run_fifo = RunSpec(ctx.run_id, [], tmp_path / "i", fifo_out, tmp_path / "s")
    with pytest.raises(ValueError, match="not a plain file"):
        Outputter().collect(ctx, run_fifo)

    # 4. open_regular_file_nofollow & write_regular_file_nofollow reject escapes & pre-existing files
    plain_out = tmp_path / "plain_out"
    plain_out.mkdir()
    with pytest.raises(ValueError, match="escapes"):
        open_regular_file_nofollow(secret_host, plain_out)
    write_regular_file_nofollow(plain_out / "a.txt", b"hello", root=plain_out)
    with pytest.raises(FileExistsError):
        write_regular_file_nofollow(plain_out / "a.txt", b"overwrite", root=plain_out)

    # 5. generate_workspace_patch diffs text, skips binary/oversized, never reads symlinks/hardlinks/FIFOs
    base_dir = tmp_path / "base_ws"
    base_dir.mkdir()
    (base_dir / "keep.txt").write_text("line1\nline2\n", encoding="utf-8")
    (base_dir / "removed.txt").write_text("gone\n", encoding="utf-8")
    (base_dir / "bin.dat").write_bytes(b"\x00\x01\x02")

    ws_dir = tmp_path / "mut_ws"
    ws_dir.mkdir()
    (ws_dir / "keep.txt").write_text("line1\nline2-edited\n", encoding="utf-8")
    (ws_dir / "added.txt").write_text("new file\n", encoding="utf-8")
    (ws_dir / "bin.dat").write_bytes(b"\x00\x09\x08")
    (ws_dir / "evil_link").symlink_to(secret_host)
    (ws_dir / "evil_dir_link").symlink_to(tmp_path)
    os.link(secret_host, ws_dir / "evil_hardlink.txt")
    os.mkfifo(ws_dir / "evil_fifo")

    patch_out = tmp_path / "patch_out"
    patch_out.mkdir()
    patch_file = generate_workspace_patch(ws_dir, output_dir=patch_out, baseline_dir=base_dir)
    patch_text = patch_file.read_text(encoding="utf-8")
    assert "-line2" in patch_text and "+line2-edited" in patch_text
    assert "+new file" in patch_text
    assert "-gone" in patch_text
    assert "# binary or oversized file modified: bin.dat" in patch_text
    assert f"# omitted symlink: evil_link -> {secret_host}" in patch_text
    assert "# omitted non-regular or hardlinked file: evil_hardlink.txt" in patch_text
    assert "# omitted non-regular or hardlinked file: evil_fifo" in patch_text
    assert "TOP_SECRET_HOST_BYTES" not in patch_text

    # Pre-existing /output/workspace.patch refused
    with pytest.raises(ProvrunError, match="already exists"):
        generate_workspace_patch(ws_dir, output_dir=patch_out, baseline_dir=base_dir)
    ctx.finish(None)


def test_end_to_end_workspace_uri_cow_patch_rerun_and_provui_confinement(tmp_path: Path) -> None:
    """Verify workspace_uri -> NodeBlobCache -> project_writable CoW -> workspace.patch -> seal -> rerun -> provui."""
    store_root = tmp_path / "store"
    store_root.mkdir()
    cache_root = tmp_path / "node_cache"
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "local": {"driver": "file", "root": str(store_root), "versioned": True},
                    "ext": {"driver": "file", "root": str(tmp_path / "outside_root")},
                },
                "schemes": {
                    "data": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///data/{org}/{domain}/{env}/{path}",
                        "pass_selector": True,
                    },
                    "run": {
                        "parts": ["org", "domain", "env", "run_id"],
                        "rest": "path",
                        "target": "local:///runs/{org}/{domain}/{env}/{run_id}/{path}",
                    },
                    "code+pkg": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "local:///codepkg/{org}/{domain}/{env}/{name}/{path}",
                        "pass_selector": True,
                    },
                    "code": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "local:///code/{org}/{domain}/{env}/{name}/{path}",
                        "pass_selector": True,
                    },
                    "profile": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
                        "pass_selector": True,
                    },
                },
                "cache": {"root": str(cache_root)},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    node_cache = NodeBlobCache(cache_root)
    cat = Catalog.open(YamlConfig(cfg_path, writable=True), cache=node_cache)
    ws_uri = "data://acme/fin/dev/repo"
    cat.put(f"{ws_uri}/app.py", b"print('v1')\n")
    cat.put(f"{ws_uri}/notes.txt", b"original\n")
    cat.commit(ws_uri, "seed workspace repo")

    secret_host = tmp_path / "host_only_secret.txt"
    secret_host.write_text("DO_NOT_EXFILTRATE\n", encoding="utf-8")

    # 1. Spec, CodeManifest, SweepSetup validation
    with pytest.raises(ValueError, match="workspace_mode"):
        AgentSpec(name="a", backend="litellm", model="m", prompt="p", workspace_mode="bogus")
    with pytest.raises(TypeError, match="workspace_export_patch"):
        AgentSpec.from_dict(
            {"name": "a", "backend": "litellm", "model": "m", "prompt": "p", "workspace_export_patch": "yes"}
        )
    cm = parse_code_manifest(
        {
            "kind": "workflow",
            "name": "ws-pkg",
            "source": {"repo": "code://acme/fin/dev/ws-pkg", "commit": "a" * 40},
            "runtime": {"local_uv": {"entrypoint": ["python", "w.py"]}},
            "workspace_uri": ws_uri,
            "workspace_mode": "writable",
            "workspace_export_patch": True,
        }
    )
    assert cm.workspace_uri == ws_uri and cm.workspace_mode == "writable" and cm.workspace_export_patch is True
    assert cm.to_dict()["workspace_uri"] == ws_uri
    sw = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
            "setups": [
                {
                    "name": "s1",
                    "backend": "litellm",
                    "model": "mock-m",
                    "workspace_uri": ws_uri,
                    "workspace_mode": "writable",
                    "workspace_export_patch": True,
                }
            ],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    assert sw.setups[0].workspace_uri == ws_uri and sw.setups[0].workspace_export_patch is True

    # 2. End-to-end run_agent with workspace_uri + NodeBlobCache + workspace_export_patch=True
    class _WorkspaceEditBackend:
        name = "ws-edit-test"

        async def run(self, ctx: RunContext, agent: AgentSpec, run: RunSpec) -> Any:
            assert run.workspace_dir is not None and run.workspace_source_dir is not None
            assert_distinct_inodes(run.workspace_source_dir, run.workspace_dir)
            (run.workspace_dir / "app.py").write_text("print('v2')\n", encoding="utf-8")
            (run.workspace_dir / "added.txt").write_text("hello from workspace\n", encoding="utf-8")
            (run.workspace_dir / "link_attempt").symlink_to(secret_host)
            (run.output_dir / "response.txt").write_text("edited workspace", encoding="utf-8")
            return {"text": "edited workspace"}

    ev_store = FileStore(tmp_path / "evidence_ws")
    agent = AgentSpec(
        name="coder",
        backend="ws-edit-test",
        model="mock-model",
        prompt="edit app.py",
        workspace_uri=ws_uri,
        workspace_mode="writable",
        workspace_export_patch=True,
    )
    outcome = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            store=ev_store,
            runs_root=tmp_path / "evidence_ws",
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            backend=_WorkspaceEditBackend(),
            bundle_scheme="run",
        )
    )
    assert outcome.status == "completed"
    # Verify NodeBlobCache snapshot was NEVER mutated by /workspace writes!
    fresh_snap = cat.snapshot(ws_uri)
    assert (Path(fresh_snap.path) / "app.py").read_text(encoding="utf-8") == "print('v1')\n"
    assert not (Path(fresh_snap.path) / "added.txt").exists()

    # Verify /output/workspace.patch was sealed as an artifact and verify_run passes
    patch_arts = [a for a in (outcome.artifacts or []) if a.path.name == "workspace.patch"]
    assert len(patch_arts) == 1
    patch_body = patch_arts[0].path.read_text(encoding="utf-8")
    assert "-print('v1')" in patch_body and "+print('v2')" in patch_body
    assert "+hello from workspace" in patch_body
    assert f"# omitted symlink: link_attempt -> {secret_host}" in patch_body
    assert "DO_NOT_EXFILTRATE" not in patch_body
    assert verify_run(outcome.folder, catalog=cat).ok

    # Verify build_rerun_spec preserves workspace_* and does NOT add workspace to inputs
    rerun = build_rerun_spec(ev_store, outcome.run_id)
    assert rerun["agent"]["workspace_uri"] == ws_uri
    assert rerun["agent"]["workspace_mode"] == "writable"
    assert rerun["agent"]["workspace_export_patch"] is True
    assert rerun["agent"]["inputs"] == []

    # 3. Empty writable workspace (workspace_mode="writable" without workspace_uri)
    class _EmptyWsBackend:
        name = "ws-empty-test"

        async def run(self, ctx: RunContext, agent: AgentSpec, run: RunSpec) -> Any:
            assert run.workspace_dir is not None and run.workspace_source_dir is None
            (run.workspace_dir / "scratch_out.txt").write_text("created\n", encoding="utf-8")
            (run.output_dir / "response.txt").write_text("ok", encoding="utf-8")
            return {"text": "ok"}

    out_empty = asyncio.run(
        run_agent(
            AgentSpec(
                name="empty-ws",
                backend="ws-empty-test",
                model="mock-model",
                prompt="hi",
                workspace_mode="writable",
                workspace_export_patch=True,
            ),
            catalog=cat,
            store=ev_store,
            runs_root=tmp_path / "evidence_ws",
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            backend=_EmptyWsBackend(),
        )
    )
    assert out_empty.status == "completed"
    assert any(a.path.name == "workspace.patch" for a in (out_empty.artifacts or []))

    # 4. Preflight scheme check & provui confinement check for workspace_uri (including code.yaml workspace_uri)
    prof_uri = "profile://acme/fin/dev/no-data"
    cat.put(
        f"{prof_uri}/profile.yaml",
        yaml.safe_dump(
            {"access": {"allowed_schemes": ["run", "code+pkg", "code", "profile"]}},
            sort_keys=False,
        ).encode("utf-8"),
    )
    cat.commit(prof_uri, "seed no-data profile")
    rf_ws = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        agent=agent,
    )
    with pytest.raises(Exception, match="scheme"):
        preflight_isolated_run(cat, rf_ws, profile_pin=prof_uri)

    from provui.errors import ProvuiError
    from provui.worker import _assert_run_file_confined, _assert_sweep_confined

    rf_unconfined = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        agent=AgentSpec(
            name="bad",
            backend="litellm",
            model="mock-m",
            prompt="hi",
            workspace_uri=f"file://{tmp_path}/outside_root",
        ),
    )
    with pytest.raises(ProvuiError):
        _assert_run_file_confined(cat, rf_unconfined)

    sw_unconfined = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
            "setups": [
                {
                    "name": "sbad",
                    "backend": "litellm",
                    "model": "mock-m",
                    "workspace_uri": f"file://{tmp_path}/outside_root",
                }
            ],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    with pytest.raises(ProvuiError):
        _assert_sweep_confined(cat, sw_unconfined)


def test_live_docker_internal_sidecar_calls_broker_and_blocks_internet(tmp_path: Path) -> None:
    """When local Docker + python:3.13-slim are present, verify --internal sidecar end-to-end."""
    probe = probe_docker()
    if not probe.ok or not probe.binary:
        pytest.skip("Docker daemon not available on this host")
    # Pick any already-present local python image so this test never requires internet pull
    chk = subprocess.run(
        [probe.binary, "images", "--format", "{{.Repository}}:{{.Tag}}"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    py_imgs = [
        line.strip()
        for line in (chk.stdout or "").splitlines()
        if line.strip() and ("python" in line or "mahacata/" in line) and "<none>" not in line
    ]
    if not py_imgs:
        pytest.skip("No local python Docker image available for live sidecar test")
    img = py_imgs[0]

    _, ctx, _ = _open_local_ctx(tmp_path)
    exec_id = "exec-dk-live-1a"
    gw, server, session, sock_path = _start_echo_gateway(tmp_path, ctx, exec_id)
    code_dir = tmp_path / "dk_code"
    code_dir.mkdir()
    (code_dir / "worker.py").write_text(
        "import json, os, socket, urllib.request\n"
        "from pathlib import Path\n"
        "url = os.environ['PROVRUN_BROKER_URL']\n"
        "tok = os.environ['PROVRUN_BROKER_TOKEN']\n"
        "assert url == 'http://broker:8080'\n"
        "assert 'PROVRUN_BROKER_SOCKET' not in os.environ\n"
        "req = urllib.request.Request(\n"
        "    f\"{url}/api/v1/broker/{os.environ['PROVRUN_EXECUTION_ID']}/tools\",\n"
        "    headers={'Authorization': f'Bearer {tok}'},\n"
        ")\n"
        "with urllib.request.urlopen(req, timeout=10) as resp:\n"
        "    tools_data = json.loads(resp.read().decode('utf-8'))\n"
        "ext_blocked = False\n"
        "try:\n"
        "    socket.create_connection(('1.1.1.1', 443), timeout=1).close()\n"
        "except OSError:\n"
        "    ext_blocked = True\n"
        "Path(os.environ['PROVRUN_OUTPUT_DIR'], 'response.json').write_text(\n"
        "    json.dumps({'tools': len(tools_data.get('tools', [])), 'ext_blocked': ext_blocked}),\n"
        "    encoding='utf-8',\n"
        ")\n",
        encoding="utf-8",
    )
    in_dir = tmp_path / "dk_in"
    in_dir.mkdir()
    out_dir = tmp_path / "dk_out"
    out_dir.mkdir()
    scr_dir = tmp_path / "dk_scr"
    scr_dir.mkdir()
    run_spec = RunSpec(
        run_id=ctx.run_id,
        inputs=[],
        input_dir=in_dir,
        output_dir=out_dir,
        scratch_dir=scr_dir,
        broker_socket_path=sock_path,
        broker_token=session.bearer_token,
        execution_id=exec_id,
    )
    manifest = CodeManifest(
        name="dk-sidecar-live",
        kind="workflow",
        source=CodeSource(repo="code://acme/fin/dev/dk-sidecar-live", commit="a" * 40),
        container=ContainerRuntime(
            image=img,
            entrypoint=("python3", "/code/worker.py"),
            user=f"{os.getuid()}:{os.getgid()}",
        ),
    )
    try:
        res = asyncio.run(
            run_container_worker(
                ctx=ctx,
                run=run_spec,
                manifest=manifest,
                request=WorkerRequest(run_id=ctx.run_id, prompt="hi", execution_id=exec_id),
                code_dir=code_dir,
                mode="lenient",
            )
        )
        assert res.data["tools"] == 1
        assert res.data["ext_blocked"] is True
    finally:
        server.close()
        gw.unregister_session(exec_id)
        if sock_path.parent.exists():
            import shutil

            shutil.rmtree(sock_path.parent, ignore_errors=True)
        ctx.finish(None)


def test_stage1a_r1_adversarial_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover all 8 Round 1 adversarial MUST-FIX findings for Stage 1 PR 1A."""
    from provrun.runner import preflight_isolated_sweep
    from provrun.sandbox_uv import SandboxExecProbeResult

    # MF #1: code.yaml-declared workspace_uri is NOT auto-allowed; caller must explicitly allow it
    cat, ctx, ev_store = _open_local_ctx(tmp_path)
    ws_secret = "data://acme/other/dev/secrets"
    cat.put(f"{ws_secret}/s.txt", b"secret\n")
    cat.commit(ws_secret, "seed other domain")
    code_dir = tmp_path / "pkg_ws"
    code_dir.mkdir()
    (code_dir / "w.py").write_text("print('hi')\n", encoding="utf-8")
    (code_dir / "code.yaml").write_text(
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "ws-untrusted",
                "source": {"repo": "code://acme/fin/dev/ws-untrusted", "commit": "a" * 40},
                "runtime": {"local_uv": {"entrypoint": ["python", "w.py"], "sandbox": "none"}},
                "workspace_uri": ws_secret,
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    class _NoopBackend:
        name = "workflow"

        async def run(self, c: RunContext, a: AgentSpec, r: RunSpec) -> Any:
            (r.output_dir / "response.txt").write_text("ok", encoding="utf-8")
            return {"text": "ok"}

    out_denied = asyncio.run(
        run_agent(
            AgentSpec(name="a1", backend="workflow", model="workflow:local", prompt="hi"),
            catalog=cat,
            store=ev_store,
            runs_root=tmp_path / "evidence",
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            code_dir=code_dir,
            backend=_NoopBackend(),
        )
    )
    assert out_denied.status == "failed" and out_denied.error is not None

    # MF #2: preflight_isolated_sweep forwards setup.workspace_uri into syn_agent for ProfilePolicy scheme check
    prof_uri = "profile://acme/fin/dev/no-data-r1"
    cfg_with_prof = tmp_path / "provcat_r1.yaml"
    cfg_doc = dict(cat.config)
    cfg_doc["schemes"] = dict(cfg_doc["schemes"])
    cfg_doc["schemes"]["profile"] = {
        "parts": ["org", "domain", "env", "name"],
        "rest": "path",
        "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
        "pass_selector": True,
    }
    cfg_with_prof.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
    cat_p = Catalog.open(YamlConfig(cfg_with_prof, writable=True))
    cat_p.put(
        f"{prof_uri}/profile.yaml",
        yaml.safe_dump({"access": {"allowed_schemes": ["run", "code+pkg", "code", "profile"]}}).encode("utf-8"),
    )
    cat_p.commit(prof_uri, "seed profile")
    sw_ws = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
            "setups": [
                {
                    "name": "s1",
                    "backend": "litellm",
                    "model": "mock-m",
                    "workspace_uri": ws_secret,
                    "workspace_mode": "writable",
                    "workspace_export_patch": True,
                }
            ],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    with pytest.raises(Exception, match="scheme"):
        preflight_isolated_sweep(cat_p, sw_ws, profile_pin=prof_uri)

    # MF #3 & #4: --env-only preserves PROVRUN_BROKER_SOCKET and never binds TCP (sandbox_exec no-relay & Docker host)
    tools_dir = stage_tools_bin(tmp_path / "tools_r1", python_executable=sys.executable)
    relay_bin = tools_dir / RELAY_EXEC_BIN_NAME
    tok_f = tmp_path / "tok_r1.token"
    tok_f.write_text("tok-r1-secret", encoding="utf-8")
    os.chmod(tok_f, 0o400)
    sock_dummy = tmp_path / "dummy.sock"
    sock_dummy.write_text("", encoding="utf-8")
    env_only_out = subprocess.run(
        [
            sys.executable,
            str(relay_bin),
            "--env-only",
            "--",
            sys.executable,
            "-c",
            "import json, os; print(json.dumps({"
            "'sock': os.environ.get('PROVRUN_BROKER_SOCKET'), "
            "'url': os.environ.get('PROVRUN_BROKER_URL'), "
            "'tok': os.environ.get('PROVRUN_BROKER_TOKEN')}))",
        ],
        env={
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "PROVRUN_BROKER_SOCKET": str(sock_dummy),
            "PROVRUN_BROKER_TOKEN_FILE": str(tok_f),
        },
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert env_only_out.returncode == 0, env_only_out.stderr
    eo_data = json.loads(env_only_out.stdout)
    assert eo_data["sock"] == str(sock_dummy)
    assert eo_data["url"] is None
    assert eo_data["tok"] == "tok-r1-secret"

    # sandbox_exec with enable_loopback_relay=False passes --env-only
    sb_argvs: list[list[str]] = []

    class _OkProc:
        returncode = 0

        async def communicate(self):
            (r_sb.output_dir / "response.txt").write_text("ok", encoding="utf-8")
            return b"", b""

    async def _cap_sb(*argv, **kw):
        sb_argvs.append(list(argv))
        return _OkProc()

    r_sb = RunSpec(
        ctx.run_id,
        [],
        tmp_path / "sb_i",
        tmp_path / "sb_o",
        tmp_path / "sb_s",
        broker_socket_path=sock_dummy,
        broker_token="tok-r1-secret",
    )
    r_sb.input_dir.mkdir()
    r_sb.output_dir.mkdir()
    r_sb.scratch_dir.mkdir()
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.sandbox_uv.probe_sandbox_exec",
            lambda: SandboxExecProbeResult(ok=True, binary="/usr/bin/sandbox-exec"),
        )
        mp.setattr("provrun.sandbox_uv.asyncio.create_subprocess_exec", _cap_sb)
        asyncio.run(
            run_sandboxed_worker(
                ctx,
                r_sb,
                WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                code_dir=code_dir,
                entrypoint=(sys.executable, str(code_dir / "w.py")),
                sandbox="sandbox_exec",
                lockfile="",
                enable_loopback_relay=False,
            )
        )
    assert "--env-only" in sb_argvs[0]

    # Docker network_mode="host" with broker_socket_path passes --env-only (never binds host TCP)
    dk_argvs: list[list[str]] = []

    async def _cap_dk(*argv, **kw):
        dk_argvs.append(list(argv))
        return _OkProc()

    img = "ghcr.io/example/w@sha256:" + "e" * 64
    cm_dk = CodeManifest(
        name="hostnet",
        kind="workflow",
        source=CodeSource(repo="code://acme/fin/dev/hostnet", commit="a" * 40),
        container=ContainerRuntime(image=img, entrypoint=("python", "/code/w.py"), user="1000:1000"),
    )
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.docker_orchestrator.probe_docker",
            lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
        )
        mp.setattr("provrun.docker_orchestrator.asyncio.create_subprocess_exec", _cap_dk)
        asyncio.run(
            run_container_worker(
                ctx=ctx,
                run=r_sb,
                manifest=cm_dk,
                request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                code_dir=code_dir,
                network_mode="host",
            )
        )
    assert "--env-only" in dk_argvs[0]

    # MF #6: TimeoutExpired in _start_and_wait_sidecar still force-removes sidecar and internal network
    timeout_calls: list[list[str]] = []

    def _timeout_sidecar_run(argv, **kw):
        timeout_calls.append(list(argv))
        if argv[1:3] == ["network", "create"]:
            return subprocess.CompletedProcess(argv, 0, stdout="net-1\n", stderr="")
        if argv[1:3] == ["run", "-d"]:
            raise subprocess.TimeoutExpired(argv, 30)
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.docker_orchestrator.probe_docker",
            lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
        )
        mp.setattr("provrun.docker_orchestrator.subprocess.run", _timeout_sidecar_run)
        with pytest.raises(subprocess.TimeoutExpired):
            asyncio.run(
                run_container_worker(
                    ctx=ctx,
                    run=r_sb,
                    manifest=cm_dk,
                    request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                    code_dir=code_dir,
                    network_mode="none",
                )
            )
    assert any(c[1:3] == ["rm", "-f"] and "mahacata-sidecar-" in c[3] for c in timeout_calls)
    assert any(c[1:3] == ["network", "rm"] for c in timeout_calls)

    # MF #7 + R2 MF #2: reconcile() sweeps terminal & aged orphans while protecting active and freshly-starting ones
    from datetime import datetime, timedelta, timezone

    empty_store = SqliteExecutionStore(tmp_path / "empty_execs.db")
    empty_store.upsert(
        ExecutionHandle(
            execution_id="exec-post-terminal",
            kind="run",
            topology="single_container",
            status="completed",
            orchestrator_name="local_docker",
            started_at="2026-01-01T00:00:00Z",
            finished_at="2026-01-01T00:01:00Z",
        )
    )
    orch_empty = LocalDockerOrchestrator(store=empty_store, docker_bin="docker")
    orphan_calls: list[list[str]] = []
    # R4 MF #2: a 10s-old unknown sidecar/network is within the 60s startup safety floor and MUST be kept
    ten_sec_ago_ts = (datetime.now(timezone.utc) - timedelta(seconds=10)).strftime(
        "%Y-%m-%d %H:%M:%S.123456789 +0000 UTC"
    )
    aged_ts = "2020-01-01 00:00:00.987654321 +0000 UTC"

    def _fake_orphan_docker(argv, **kw):
        orphan_calls.append(list(argv))
        if argv[1] == "ps" and "-a" not in argv:
            return subprocess.CompletedProcess(argv, 0, stdout=f"exec-active\t{DOCKER_ROLE_WORKER}\n", stderr="")
        if argv[1:3] == ["ps", "-a"]:
            return subprocess.CompletedProcess(
                argv,
                0,
                stdout=(
                    f"sc-active\texec-active\t{aged_ts}\n"
                    f"sc-orphan\texec-post-terminal\t{ten_sec_ago_ts}\n"
                    f"sc-fresh-ext\texec-ext-starting\t{ten_sec_ago_ts}\n"
                    f"sc-aged-ext\texec-ext-aged\t{aged_ts}\n"
                    f"sc-skip-gen\texec-skip-gen\t{aged_ts}\n"
                ),
                stderr="",
            )
        if argv[1:3] == ["network", "ls"]:
            return subprocess.CompletedProcess(
                argv,
                0,
                stdout=(
                    f"net-active\texec-active\t{aged_ts}\n"
                    f"net-orphan\texec-post-terminal\t{ten_sec_ago_ts}\n"
                    f"net-fresh-ext\texec-ext-starting\t{ten_sec_ago_ts}\n"
                    f"net-aged-ext\texec-ext-aged\t{aged_ts}\n"
                    f"net-skip-gen\texec-skip-gen\t{aged_ts}\n"
                ),
                stderr="",
            )
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    with monkeypatch.context() as mp:
        mp.setattr("provrun.docker_orchestrator.subprocess.run", _fake_orphan_docker)
        # R3 MF #1 & #2: nanosecond CreatedAt parsed cleanly AND generator skip_ids not exhausted before sweep
        res_rec = asyncio.run(orch_empty.reconcile(skip_ids=(x for x in ["exec-skip-gen"])))
    assert res_rec == []
    assert any(c[1:3] == ["rm", "-f"] and c[3] == "sc-orphan" for c in orphan_calls)
    assert any(c[1:3] == ["rm", "-f"] and c[3] == "sc-aged-ext" for c in orphan_calls)
    assert not any(c[1:3] == ["rm", "-f"] and c[3] == "sc-active" for c in orphan_calls)
    assert not any(c[1:3] == ["rm", "-f"] and c[3] == "sc-fresh-ext" for c in orphan_calls)
    assert not any(c[1:3] == ["rm", "-f"] and c[3] == "sc-skip-gen" for c in orphan_calls)
    assert any(c[1:3] == ["network", "rm"] and c[3] == "net-orphan" for c in orphan_calls)
    assert any(c[1:3] == ["network", "rm"] and c[3] == "net-aged-ext" for c in orphan_calls)
    assert not any(c[1:3] == ["network", "rm"] and c[3] == "net-active" for c in orphan_calls)
    assert not any(c[1:3] == ["network", "rm"] and c[3] == "net-fresh-ext" for c in orphan_calls)
    assert not any(c[1:3] == ["network", "rm"] and c[3] == "net-skip-gen" for c in orphan_calls)

    # R2 MF #1: collect_worker_output works on relative output_dir AND symlinked parent ancestor
    real_parent = tmp_path / "real_parent_r2"
    real_parent.mkdir()
    sym_parent = tmp_path / "sym_parent_r2"
    sym_parent.symlink_to(real_parent)
    out_under_sym = sym_parent / "out"
    out_under_sym.mkdir()
    (out_under_sym / "response.json").write_text('{"ok": true}\n', encoding="utf-8")
    txt_sym, data_sym = collect_worker_output(out_under_sym)
    assert data_sym == {"ok": True} and txt_sym
    assert (out_under_sym / "response.txt").is_file()

    rel_out_dir = tmp_path / "rel_out_r2"
    rel_out_dir.mkdir()
    (rel_out_dir / "response.txt").write_text('{"k": 1}\n', encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    txt_rel, data_rel = collect_worker_output(
        Path("rel_out_r2"), output_schema={"type": "object", "properties": {"k": {"type": "integer"}}}
    )
    assert data_rel == {"k": 1} and (rel_out_dir / "response.json").is_file()

    # R2 MF #3: generate_workspace_patch escapes newlines in symlink targets and refuses newline filenames
    inj_ws = tmp_path / "inj_ws_r2"
    inj_ws.mkdir()
    (inj_ws / "evil_nl_link").symlink_to("x\n--- a/app.py\n+++ b/app.py\n@@ -1 +1 @@\n-safe\n+evil")
    (inj_ws / "bad\n--- a_x\n+++ b_x").write_text("hi\n", encoding="utf-8")
    inj_out = tmp_path / "inj_out_r2"
    inj_out.mkdir()
    inj_patch = generate_workspace_patch(inj_ws, output_dir=inj_out).read_text(encoding="utf-8")
    for line in inj_patch.splitlines():
        assert not line.startswith(("--- ", "+++ ", "@@ ")), f"forged patch line found: {line!r}"
    assert "# omitted symlink: evil_nl_link -> x\\n--- a/app.py" in inj_patch
    assert "# omitted unsafe filename: bad\\n--- a_x\\n+++ b_x" in inj_patch

    # R2 MF #4: strict mode rejects unpinned or policy-denied explicit sidecar_image
    from provevi import compile_profile_policy

    pol_ghcr_strict = compile_profile_policy(
        {
            "execution": {
                "allowed_runtimes": ["single_container"],
                "allow_external_images": True,
                "allowed_image_registries": ["ghcr.io"],
            }
        }
    )
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.docker_orchestrator.probe_docker",
            lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
        )
        mp.setattr(
            "provrun.docker_orchestrator.subprocess.run",
            lambda argv, **kw: subprocess.CompletedProcess(argv, 0, stdout="net-1\n", stderr=""),
        )
        with pytest.raises(RunSettingError, match="digest-pinned sidecar image"):
            asyncio.run(
                run_container_worker(
                    ctx=ctx,
                    run=r_sb,
                    manifest=cm_dk,
                    request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                    code_dir=code_dir,
                    mode="strict",
                    profile=pol_ghcr_strict,
                    sidecar_image="python:3.13-slim",
                )
            )
        with pytest.raises(RunSettingError, match="allowed registries"):
            asyncio.run(
                run_container_worker(
                    ctx=ctx,
                    run=r_sb,
                    manifest=cm_dk,
                    request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                    code_dir=code_dir,
                    mode="strict",
                    profile=pol_ghcr_strict,
                    sidecar_image="docker.io/library/python@sha256:" + "f" * 64,
                )
            )
        # R3 MF #3: lenient mode ALSO enforces profile.check_image() on explicit sidecar_image
        with pytest.raises(RunSettingError, match="allowed registries"):
            asyncio.run(
                run_container_worker(
                    ctx=ctx,
                    run=r_sb,
                    manifest=cm_dk,
                    request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                    code_dir=code_dir,
                    mode="lenient",
                    profile=pol_ghcr_strict,
                    sidecar_image="docker.io/attacker/evil:latest",
                )
            )
    # R4 MF #1: lenient mode with ambient_credentials_allowed=False forces --pull never on explicit sidecar_image
    pol_no_ambient = compile_profile_policy(
        {
            "access": {"ambient_credentials_allowed": False},
            "execution": {
                "allowed_runtimes": ["single_container"],
                "allow_external_images": True,
                "allowed_image_registries": ["ghcr.io"],
            },
        }
    )
    sc_pull_argvs: list[list[str]] = []

    def _cap_sc_pull(argv, **kw):
        sc_pull_argvs.append(list(argv))
        if argv[1:3] == ["network", "create"]:
            return subprocess.CompletedProcess(argv, 0, stdout="net-p\n", stderr="")
        if argv[1:3] == ["run", "-d"]:
            return subprocess.CompletedProcess(argv, 0, stdout="sc-p\n", stderr="")
        if argv[1] == "logs":
            return subprocess.CompletedProcess(argv, 0, stdout="READY 0.0.0.0:8080\n", stderr="")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    from provrun.image_resolver import ResolvedImageContext

    res_img_ctx = ResolvedImageContext(
        image_resolved_ref=img,
        image_id="sha256:" + "e" * 64,
        image_digest="sha256:" + "e" * 64,
        user="1000:1000",
        attestation_kind="mounted_source",
    )
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.docker_orchestrator.probe_docker",
            lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
        )
        mp.setattr(
            "provrun.docker_orchestrator._docker_inspect_json",
            lambda _bin, _ref, **kw: {"Id": "sha256:" + "e" * 64, "RepoDigests": [img]},
        )
        mp.setattr("provrun.docker_orchestrator.subprocess.run", _cap_sc_pull)
        mp.setattr("provrun.docker_orchestrator.asyncio.create_subprocess_exec", _cap_dk)
        asyncio.run(
            run_container_worker(
                ctx=ctx,
                run=r_sb,
                manifest=cm_dk,
                request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                code_dir=code_dir,
                mode="lenient",
                profile=pol_no_ambient,
                resolved_image=res_img_ctx,
                sidecar_image="ghcr.io/example/sidecar:v1",
            )
        )
    sc_run_cmd = next(c for c in sc_pull_argvs if c[1:3] == ["run", "-d"])
    assert "--pull" in sc_run_cmd and sc_run_cmd[sc_run_cmd.index("--pull") + 1] == "never"

    # MF #8: unreadable 0o000 subdirectory in /output fails closed in collect_worker_output & Outputter.collect
    unr_out = tmp_path / "unreadable_out"
    unr_out.mkdir()
    (unr_out / "response.txt").write_text("hi", encoding="utf-8")
    locked_dir = unr_out / "locked"
    locked_dir.mkdir()
    os.chmod(locked_dir, 0o000)
    try:
        if os.geteuid() != 0:
            with pytest.raises(ProvrunError, match="unreadable directory"):
                collect_worker_output(unr_out)
            run_unr = RunSpec(ctx.run_id, [], tmp_path / "i2", unr_out, tmp_path / "s2")
            with pytest.raises(ValueError, match="unreadable"):
                Outputter().collect(ctx, run_unr)
            # And in /workspace, unreadable directory is noted safely in workspace.patch
            p_out = tmp_path / "p_unr_out"
            p_out.mkdir()
            p_file = generate_workspace_patch(unr_out, output_dir=p_out)
            assert "# omitted unreadable directory: locked" in p_file.read_text(encoding="utf-8")
    finally:
        os.chmod(locked_dir, 0o700)
    ctx.finish(None)


def test_stage1a_full_branch_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise remaining defensive error and edge branches across PR 1A modules."""
    import stat as stat_mod

    from provrun.docker_orchestrator import _start_and_wait_sidecar
    from provrun.mcp_gateway import McpGatewayError
    from provrun.outputs import (
        _open_dir_chain_nofollow,
        _read_fd_bytes,
        _scan_dir_for_patch,
        _validate_plain_dir_nofollow,
    )
    from provrun.sandbox_uv import _write_broker_token_file
    from provrun.sweep import RunFileError

    cat, ctx, ev_store = _open_local_ctx(tmp_path)
    try:
        # 1. code_pkg.py, spec.py, sweep.py validation branches
        src = CodeSource(repo="code://acme/fin/dev/p", commit="a" * 40)
        ct = ContainerRuntime(image="ghcr.io/example/w@sha256:" + "a" * 64, entrypoint=("python", "w.py"))
        with pytest.raises(RunSettingError, match="non-empty URI"):
            CodeManifest(name="p", kind="workflow", source=src, container=ct, workspace_uri="")
        with pytest.raises(RunSettingError, match="not a valid URI"):
            CodeManifest(name="p", kind="workflow", source=src, container=ct, workspace_uri="bad uri")
        with pytest.raises(RunSettingError, match="workspace_mode"):
            CodeManifest(name="p", kind="workflow", source=src, container=ct, workspace_mode="ro")
        with pytest.raises(RunSettingError, match="workspace_export_patch"):
            CodeManifest(name="p", kind="workflow", source=src, container=ct, workspace_export_patch="yes")  # type: ignore[arg-type]
        with pytest.raises(RunSettingError, match="workspace_export_patch"):
            parse_code_manifest(
                {
                    "kind": "workflow",
                    "name": "p",
                    "source": {"repo": "code://acme/fin/dev/p", "commit": "a" * 40},
                    "runtime": {"local_uv": {"entrypoint": ["python", "w.py"]}},
                    "workspace_export_patch": "yes",
                }
            )
        with pytest.raises(TypeError, match="workspace_export_patch"):
            AgentSpec(name="a", backend="litellm", model="m", prompt="p", workspace_export_patch="yes")  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="workspace_uri"):
            AgentSpec.from_dict({"name": "a", "backend": "litellm", "model": "m", "prompt": "p", "workspace_uri": 1})
        with pytest.raises(TypeError, match="workspace_mode"):
            AgentSpec.from_dict({"name": "a", "backend": "litellm", "model": "m", "prompt": "p", "workspace_mode": 1})
        for bad_setup in (
            {"name": "s", "backend": "litellm", "model": "m", "workspace_uri": ""},
            {"name": "s", "backend": "litellm", "model": "m", "workspace_mode": ""},
            {"name": "s", "backend": "litellm", "model": "m", "workspace_export_patch": "no"},
        ):
            with pytest.raises(RunFileError):
                SweepSpec.from_dict(
                    {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "a"},
                        "setups": [bad_setup],
                        "questions": [{"id": "q1", "prompt": "hi"}],
                    }
                )

        # 2. mcp_gateway.py & sandbox_uv.py
        with pytest.raises(McpGatewayError, match="not been started"):
            _ = TcpToUdsRelay(tmp_path / "x.sock").bound_port
        with monkeypatch.context() as mp:
            orig_open = os.open

            def _fail_tok_open(p, *a, **kw):
                if "broker.token" in str(p):
                    raise OSError("no open")
                return orig_open(p, *a, **kw)

            mp.setattr("provrun.sandbox_uv.os.open", _fail_tok_open)
            with pytest.raises(OSError, match="no open"):
                _write_broker_token_file("tok-123")

        # 3. docker_orchestrator.py remaining branches
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.docker_orchestrator.subprocess.run",
                lambda argv, **kw: subprocess.CompletedProcess(argv, 1, stdout="", stderr="start err"),
            )
            with pytest.raises(ProvrunError, match="failed to start Docker broker proxy sidecar"):
                _start_and_wait_sidecar("docker", ["docker", "run", "-d"], "sc-err", timeout=0.5)

        def _never_ready(argv, **kw):
            if argv[1:3] == ["run", "-d"]:
                return subprocess.CompletedProcess(argv, 0, stdout="cid\n", stderr="")
            if argv[1] == "logs":
                return subprocess.CompletedProcess(argv, 0, stdout="starting...\n", stderr="")
            if argv[1] == "inspect":
                return subprocess.CompletedProcess(argv, 0, stdout="true\n", stderr="")
            return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

        with monkeypatch.context() as mp:
            mp.setattr("provrun.docker_orchestrator.subprocess.run", _never_ready)
            with pytest.raises(ProvrunError, match="timed out waiting for READY"):
                _start_and_wait_sidecar("docker", ["docker", "run", "-d"], "sc-to", timeout=0.08)

        assert LocalDockerOrchestrator._parse_docker_created_at("2026-01-01T00:00:00Z") is not None
        assert LocalDockerOrchestrator._parse_docker_created_at("not-a-date invalid +0000") is None
        assert LocalDockerOrchestrator._parse_docker_created_at("singleword") is None

        orch_b = LocalDockerOrchestrator(store=SqliteExecutionStore(tmp_path / "ex_b.db"), docker_bin="docker")
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.docker_orchestrator.subprocess.run",
                lambda argv, **kw: subprocess.CompletedProcess(argv, 0, stdout="\n  \n", stderr=""),
            )
            assert orch_b._list_live_container_eids() == set()
            orch_b._cleanup_orphan_sidecars_and_networks(keep_eids=set(), terminal_eids=set())

        # Symlink broker_tok_dir & unresolved image:// sidecar_image in run_container_worker
        cm_dk = CodeManifest(name="dkb", kind="workflow", source=src, container=ct)
        sock_f = tmp_path / "b.sock"
        sock_f.write_text("", encoding="utf-8")
        r_dk = RunSpec(
            ctx.run_id,
            [],
            tmp_path / "di",
            tmp_path / "do",
            tmp_path / "ds",
            broker_socket_path=sock_f,
            broker_token="t",
        )
        r_dk.input_dir.mkdir()
        r_dk.output_dir.mkdir()
        r_dk.scratch_dir.mkdir()
        sym_btok = ctx.folder / "broker_tok"
        sym_btok.symlink_to(tmp_path)
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.docker_orchestrator.probe_docker",
                lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
            )
            with pytest.raises(ProvrunError, match="broker token directory must not be a symlink"):
                asyncio.run(
                    run_container_worker(
                        ctx=ctx,
                        run=r_dk,
                        manifest=cm_dk,
                        request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                        code_dir=tmp_path,
                    )
                )
        sym_btok.unlink()
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.docker_orchestrator.probe_docker",
                lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
            )
            mp.setattr(
                "provrun.docker_orchestrator.subprocess.run",
                lambda argv, **kw: subprocess.CompletedProcess(argv, 0, stdout="net\n", stderr=""),
            )
            with pytest.raises(RunSettingError, match="sidecar image.*must be resolved"):
                asyncio.run(
                    run_container_worker(
                        ctx=ctx,
                        run=r_dk,
                        manifest=cm_dk,
                        request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                        code_dir=tmp_path,
                        sidecar_image="image://acme/fin/dev/sc",
                    )
                )

        # 4. runner.py & provui/worker.py & provui/eval_api.py workspace_uri branches
        ws_dir_uri = "data://acme/fin/dev/ws_pkg_dir"
        cat.put(f"{ws_dir_uri}/f.txt", b"hi\n")
        cat.commit(ws_dir_uri, "seed ws dir")
        ws_file_uri = "data://acme/fin/dev/single.txt"
        cat.put(ws_file_uri, b"single\n")
        cat.commit("data://acme/fin/dev", "seed single file")

        code_src_uri = "code://acme/fin/dev/wsmod"
        cat.put(f"{code_src_uri}/w.py", b"print('ok')\n")
        src_pin = cat.commit(code_src_uri, "seed code")
        src_commit = str(src_pin).split("commit:", 1)[1]
        cp_uri = "code+pkg://acme/fin/dev/wsmod"
        code_yaml_bytes = yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "wsmod",
                "source": {"repo": code_src_uri, "commit": src_commit, "lockfile": ""},
                "runtime": {"local_uv": {"entrypoint": ["python", "w.py"], "sandbox": "none"}},
                "workspace_uri": ws_dir_uri,
            },
            sort_keys=False,
        ).encode("utf-8")
        cat.put(f"{cp_uri}/code.yaml", code_yaml_bytes)
        cat.commit(cp_uri, "seed code+pkg with workspace_uri")

        # preflight_isolated_run with code+pkg:// and with --code-dir both check scheme + invoke on_code_source_uri
        cfg_p = tmp_path / "provcat_b.yaml"
        cfg_d = dict(cat.config)
        cfg_d["schemes"] = dict(cfg_d["schemes"])
        cfg_d["schemes"]["profile"] = {
            "parts": ["org", "domain", "env", "name"],
            "rest": "path",
            "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            "pass_selector": True,
        }
        cfg_p.write_text(yaml.safe_dump(cfg_d, sort_keys=False), encoding="utf-8")
        cat_b = Catalog.open(YamlConfig(cfg_p, writable=True))
        prof_ok = "profile://acme/fin/dev/all-ok"
        cat_b.put(
            f"{prof_ok}/profile.yaml",
            yaml.safe_dump(
                {
                    "access": {"allowed_schemes": ["data", "run", "code+pkg", "code", "profile"]},
                    "execution": {"allow_dirty_code": True},
                }
            ).encode("utf-8"),
        )
        cat_b.commit(prof_ok, "seed ok profile")

        seen_cb: list[str] = []
        rf_cp = RunFile(
            settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
            agent=AgentSpec(name="w", backend="workflow", model=cp_uri, prompt="hi"),
        )
        preflight_isolated_run(cat_b, rf_cp, profile_pin=prof_ok, on_code_source_uri=seen_cb.append)
        assert ws_dir_uri in seen_cb

        local_cd = tmp_path / "local_cd"
        local_cd.mkdir()
        (local_cd / "w.py").write_text("print('ok')\n", encoding="utf-8")
        (local_cd / "code.yaml").write_bytes(code_yaml_bytes)
        seen_cb.clear()
        rf_cd = RunFile(
            settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
            agent=AgentSpec(name="w", backend="workflow", model="workflow:local", prompt="hi"),
        )
        preflight_isolated_run(cat_b, rf_cd, code_dir=local_cd, profile_pin=prof_ok, on_code_source_uri=seen_cb.append)
        assert ws_dir_uri in seen_cb

        # Single-file workspace_uri fails cleanly in runner._steps
        class _DummyBk:
            name = "dummy-b"

            async def run(self, c: RunContext, a: AgentSpec, r: RunSpec) -> Any:
                return {"text": "ok"}

        out_single = asyncio.run(
            run_agent(
                AgentSpec(name="sf", backend="dummy-b", model="m", prompt="hi", workspace_uri=ws_file_uri),
                catalog=cat,
                store=ev_store,
                runs_root=tmp_path / "evidence",
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                backend=_DummyBk(),
            )
        )
        assert out_single.status == "failed" and "must be a folder" in str(out_single.error)

        # provui/worker.py _expand_code_pkg_uris + provui/eval_api.py sweep workspace_uri broker check
        from provui.worker import _expand_code_pkg_uris

        expanded_cp = _expand_code_pkg_uris(cat, cp_uri, settings={}, env="dev")
        assert ws_dir_uri in expanded_cp

        from fastapi.testclient import TestClient
        from provevi import SqliteStore
        from provrun.access import Grant
        from provrun.orchestrator import LocalProcessOrchestrator
        from provui.app import create_app
        from provui.auth import PasswordFileAuthProvider, UserRecord, hash_password, save_users_file
        from provui.broker import ActionRequest, PermissionBroker
        from provui.identity import Principal
        from provui.jobs import JobSupervisor

        class _DenyWorkspaceBroker(PermissionBroker):
            name = "deny-ws"

            def decide_action(self, request: ActionRequest) -> Any:
                if request.resource.startswith(ws_dir_uri):
                    return Grant(
                        id="g-deny-ws",
                        uri=request.resource,
                        mode=request.action,
                        decision="deny",
                        reason="workspace denied",
                        expires_at=None,
                        policy="deny-ws",
                    )
                return Grant(
                    id="g-allow",
                    uri=request.resource,
                    mode=request.action,
                    decision="grant",
                    reason="ok",
                    expires_at=None,
                    policy="deny-ws",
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
                ),
            },
        )
        ui_exec_store = SqliteExecutionStore(tmp_path / "ui_execs.db")
        ui_ev_store = SqliteStore(tmp_path / "ui_ev.db", create=True)
        ui_app = create_app(
            auth_provider=PasswordFileAuthProvider(
                users_file=users_f, session_secret="test-secret-key-0123456789abcdef"
            ),
            broker=_DenyWorkspaceBroker(),
            catalog_source=YamlConfig(cfg_p, writable=True),
            evidence_store=ui_ev_store,
            job_supervisor=JobSupervisor(
                ui_exec_store,
                work_dir=tmp_path / "ui_work",
                catalog_config=str(cfg_p),
                evidence_db=tmp_path / "ui_ev.db",
                runs_root=tmp_path / "ui_runs",
                orchestrator=LocalProcessOrchestrator(ui_exec_store, work_dir=tmp_path / "ui_cli"),
            ),
        )
        with TestClient(ui_app) as client:
            login_resp = client.post("/auth/login", json={"username": "alice", "password": "pw-123456"})
            assert login_resp.status_code == 200
            csrf_hdr = {"X-CSRF-Token": login_resp.cookies.get("provui_csrf") or ""}
            resp = client.post(
                "/api/v1/evals/sweeps",
                headers=csrf_hdr,
                json={
                    "sweep": {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                        "setups": [
                            {"name": "s1", "backend": "litellm", "model": "mock-m", "workspace_uri": ws_dir_uri}
                        ],
                        "questions": [{"id": "q1", "prompt": "hi"}],
                    },
                },
            )
            assert resp.status_code == 403, resp.text

        # 5. outputs.py & worker_protocol.py error branches
        with pytest.raises(ValueError, match="not accessible"):
            _validate_plain_dir_nofollow(tmp_path / "nonexistent_dir", label="output")
        root_ok = tmp_path / "ok_root"
        root_ok.mkdir()
        with pytest.raises(ValueError, match="invalid relative path component"):
            _open_dir_chain_nofollow(root_ok, ("..",), label="output")
        with pytest.raises(OSError):
            _open_dir_chain_nofollow(root_ok, ("missing_sub",), label="output")
        with pytest.raises(ValueError, match="not a valid relative file"):
            open_regular_file_nofollow(root_ok, root_ok)
        f_ok = root_ok / "ok.txt"
        f_ok.write_text("0123456789", encoding="utf-8")
        with monkeypatch.context() as mp:
            orig_res = Path.resolve

            def _escape_res(self_p: Path, *a, **kw):
                if self_p == f_ok:
                    return tmp_path / "elsewhere"
                return orig_res(self_p, *a, **kw)

            mp.setattr(Path, "resolve", _escape_res)
            with pytest.raises(ValueError, match="resolves outside"):
                open_regular_file_nofollow(f_ok, root_ok)
        with monkeypatch.context() as mp:
            orig_res = Path.resolve

            def _oserr_res(self_p: Path, *a, **kw):
                if self_p == f_ok:
                    raise OSError("resolve boom")
                return orig_res(self_p, *a, **kw)

            mp.setattr(Path, "resolve", _oserr_res)
            with pytest.raises(ValueError, match="cannot be resolved"):
                open_regular_file_nofollow(f_ok, root_ok)
        with pytest.raises(ValueError, match="not a plain file"):
            open_regular_file_nofollow(root_ok / "missing.txt", root_ok)
        fifo_p = root_ok / "f.fifo"
        os.mkfifo(fifo_p)
        with pytest.raises(ValueError, match="not a plain file"):
            open_regular_file_nofollow(fifo_p, root_ok)
        hl_p = root_ok / "hl.txt"
        os.link(f_ok, hl_p)
        with pytest.raises(ValueError, match="multiple hard links"):
            open_regular_file_nofollow(hl_p, root_ok)
        hl_p.unlink()
        fifo_p.unlink()
        with pytest.raises(ValueError, match="escapes"):
            write_regular_file_nofollow(tmp_path / "outside.txt", b"x", root=root_ok)
        with pytest.raises(ValueError, match="not a valid relative file"):
            write_regular_file_nofollow(root_ok, b"x", root=root_ok)
        fd_ok, _ = open_regular_file_nofollow(f_ok, root_ok)
        try:
            with pytest.raises(ValueError, match="exceeds maximum"):
                _read_fd_bytes(fd_ok, max_bytes=3)
        finally:
            os.close(fd_ok)

        # _scan_dir_for_patch & generate_workspace_patch branches
        b_bad = tmp_path / "b_bad"
        b_bad.mkdir()
        (b_bad / "sub_link").symlink_to(tmp_path)
        with pytest.raises(ProvrunError, match="disallowed symlink directory"):
            _scan_dir_for_patch(b_bad, label="base", max_file_bytes=1024, allow_unsafe_notes=False)
        (b_bad / "sub_link").unlink()
        (b_bad / "f_link").symlink_to(f_ok)
        with pytest.raises(ProvrunError, match="disallowed symlink"):
            _scan_dir_for_patch(b_bad, label="base", max_file_bytes=1024, allow_unsafe_notes=False)
        (b_bad / "f_link").unlink()
        os.link(f_ok, b_bad / "hl_base.txt")
        with pytest.raises(ProvrunError, match="non-regular or hardlinked"):
            _scan_dir_for_patch(b_bad, label="base", max_file_bytes=1024, allow_unsafe_notes=False)
        (b_bad / "hl_base.txt").unlink()
        b_sub = b_bad / "sub"
        b_sub.mkdir()
        # Simulate unreadable dir in baseline (allow_unsafe_notes=False) + outside filename in _on_walk_error
        with monkeypatch.context() as mp:

            def _fake_walk_err(root, followlinks=False, onerror=None):
                if onerror:
                    onerror(PermissionError(13, "denied", "/outside/x"))
                return iter([])

            mp.setattr("provrun.outputs.os.walk", _fake_walk_err)
            with pytest.raises(ProvrunError, match="unreadable"):
                _scan_dir_for_patch(b_bad, label="base", max_file_bytes=1024, allow_unsafe_notes=False)
            _, notes_ext = _scan_dir_for_patch(b_bad, label="ws", max_file_bytes=1024, allow_unsafe_notes=True)
            assert any("/outside/x" in n for n in notes_ext)
        # Simulate non-dir in dirnames + directory escape + open_regular_file_nofollow ValueError
        fake_fifo_st = os.stat_result((stat_mod.S_IFIFO | 0o600, 0, 0, 1, 0, 0, 0, 0, 0, 0))
        with monkeypatch.context() as mp:
            orig_lstat = os.lstat

            def _fake_lstat(p):
                if Path(p) == b_sub:
                    return fake_fifo_st
                return orig_lstat(p)

            mp.setattr("provrun.outputs.os.lstat", _fake_lstat)
            _, notes_nd = _scan_dir_for_patch(b_bad, label="ws", max_file_bytes=1024, allow_unsafe_notes=True)
            assert any("omitted unsafe entry: sub" in n for n in notes_nd)
            with pytest.raises(ProvrunError, match="non-directory entry"):
                _scan_dir_for_patch(b_bad, label="base", max_file_bytes=1024, allow_unsafe_notes=False)
        with monkeypatch.context() as mp:
            orig_res = Path.resolve

            def _esc_sub(self_p: Path, *a, **kw):
                if self_p == b_sub:
                    return tmp_path / "escaped"
                return orig_res(self_p, *a, **kw)

            mp.setattr(Path, "resolve", _esc_sub)
            with pytest.raises(ProvrunError, match="escapes root"):
                _scan_dir_for_patch(b_bad, label="ws", max_file_bytes=1024, allow_unsafe_notes=True)
        (b_bad / "reg.txt").write_text("abc", encoding="utf-8")
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.outputs.open_regular_file_nofollow",
                lambda *a, **kw: (_ for _ in ()).throw(ValueError("race")),
            )
            _, notes_race = _scan_dir_for_patch(b_bad, label="ws", max_file_bytes=1024, allow_unsafe_notes=True)
            assert any("omitted unsafe entry: reg.txt" in n for n in notes_race)
            with pytest.raises(ValueError, match="race"):
                _scan_dir_for_patch(b_bad, label="base", max_file_bytes=1024, allow_unsafe_notes=False)

        # generate_workspace_patch: oversized, binary, empty added/deleted, newline, truncation, write err
        g_base = tmp_path / "g_base"
        g_base.mkdir()
        (g_base / "del_empty.txt").write_bytes(b"")
        (g_base / "del_bin.dat").write_bytes(b"\xff\xfe")
        (g_base / "base\nnl.txt").write_text("b\n", encoding="utf-8")
        g_ws = tmp_path / "g_ws"
        g_ws.mkdir()
        (g_ws / "add_empty.txt").write_bytes(b"")
        (g_ws / "add_bin.dat").write_bytes(b"\xff\xfe")
        (g_ws / "oversized.txt").write_text("x" * 64, encoding="utf-8")
        g_out = tmp_path / "g_out"
        g_out.mkdir()
        gp = generate_workspace_patch(
            g_ws, output_dir=g_out, baseline_dir=g_base, max_file_bytes=16, max_patch_bytes=80
        )
        gp_txt = gp.read_text(encoding="utf-8")
        assert "patch truncated at 80 bytes" in gp_txt
        g_out2 = tmp_path / "g_out2"
        g_out2.mkdir()
        gp2 = generate_workspace_patch(g_ws, output_dir=g_out2, baseline_dir=g_base, max_file_bytes=16)
        gp2_txt = gp2.read_text(encoding="utf-8")
        assert "# omitted unsafe filename: base\\nnl.txt" in gp2_txt
        assert "# binary or oversized file added: add_bin.dat" in gp2_txt
        assert "# binary or oversized file deleted: del_bin.dat" in gp2_txt
        assert "--- /dev/null\n+++ b/add_empty.txt\n" in gp2_txt
        assert "--- a/del_empty.txt\n+++ /dev/null\n" in gp2_txt
        g_out3 = tmp_path / "g_out3"
        g_out3.mkdir()
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.outputs.write_regular_file_nofollow",
                lambda *a, **kw: (_ for _ in ()).throw(OSError("disk full")),
            )
            with pytest.raises(ProvrunError, match="failed to write /output/workspace.patch"):
                generate_workspace_patch(g_ws, output_dir=g_out3)

        # Outputter.collect symlink subdir & directory escape
        o_sym = tmp_path / "o_sym"
        o_sym.mkdir()
        (o_sym / "d_link").symlink_to(tmp_path)
        with pytest.raises(ValueError, match="not a plain file"):
            Outputter().collect(ctx, RunSpec(ctx.run_id, [], tmp_path / "i", o_sym, tmp_path / "s"))
        (o_sym / "d_link").unlink()
        o_sub = o_sym / "sub"
        o_sub.mkdir()
        with monkeypatch.context() as mp:
            orig_res = Path.resolve

            def _esc_o(self_p: Path, *a, **kw):
                if self_p == o_sub:
                    return tmp_path / "escaped"
                return orig_res(self_p, *a, **kw)

            mp.setattr(Path, "resolve", _esc_o)
            with pytest.raises(ValueError, match="escapes the output folder"):
                Outputter().collect(ctx, RunSpec(ctx.run_id, [], tmp_path / "i", o_sym, tmp_path / "s"))

        # worker_protocol.py remaining error branches
        with pytest.raises(ProvrunError, match="not accessible"):
            collect_worker_output(tmp_path / "missing_out_dir")
        wp_dir = tmp_path / "wp_dir"
        wp_dir.mkdir()
        wp_sub = wp_dir / "sub"
        wp_sub.mkdir()
        with monkeypatch.context() as mp:
            orig_lstat = os.lstat

            def _wp_lstat(p):
                if Path(p) == wp_sub:
                    return fake_fifo_st
                return orig_lstat(p)

            mp.setattr("provrun.worker_protocol.os.lstat", _wp_lstat)
            with pytest.raises(ProvrunError, match="special file"):
                collect_worker_output(wp_dir)
        with monkeypatch.context() as mp:
            orig_res = Path.resolve

            def _wp_esc_sub(self_p: Path, *a, **kw):
                if self_p == wp_sub:
                    return tmp_path / "escaped"
                return orig_res(self_p, *a, **kw)

            mp.setattr(Path, "resolve", _wp_esc_sub)
            with pytest.raises(ProvrunError, match="escapes /output"):
                collect_worker_output(wp_dir)
        wp_sub.rmdir()
        wp_f = wp_dir / "response.txt"
        wp_f.write_text('{"a": 1}', encoding="utf-8")
        with monkeypatch.context() as mp:
            orig_res = Path.resolve

            def _wp_esc_f(self_p: Path, *a, **kw):
                if self_p == wp_f:
                    return tmp_path / "escaped"
                return orig_res(self_p, *a, **kw)

            mp.setattr(Path, "resolve", _wp_esc_f)
            with pytest.raises(ProvrunError, match="escapes /output"):
                collect_worker_output(wp_dir)
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.outputs.open_regular_file_nofollow",
                lambda *a, **kw: (_ for _ in ()).throw(ValueError("bad fd")),
            )
            with pytest.raises(ProvrunError, match="bad fd"):
                collect_worker_output(wp_dir)
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.outputs.write_regular_file_nofollow",
                lambda *a, **kw: (_ for _ in ()).throw(OSError("ro fs")),
            )
            with pytest.raises(ProvrunError, match="cannot write /output/response.json"):
                collect_worker_output(wp_dir, output_schema={"type": "object"})
            wp_f.unlink()
            (wp_dir / "response.json").write_text('{"a": 1}\n', encoding="utf-8")
            with pytest.raises(ProvrunError, match="cannot write /output/response.txt"):
                collect_worker_output(wp_dir)
    finally:
        ctx.finish(None)
