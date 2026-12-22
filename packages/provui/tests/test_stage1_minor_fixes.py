"""Regression and branch-coverage tests for Stage 1 hardening and minor follow-up fixes."""

from __future__ import annotations

import asyncio
import email.message
import io
import json
import os
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from fastapi.testclient import TestClient
from provcat import Catalog, YamlConfig
from provevi import ProveviError, SqliteStore, compile_profile_policy
from provrun import (
    AgentSpec,
    BrokerGateway,
    BrokerGatewayServer,
    CodeManifest,
    CodeSource,
    ContainerRuntime,
    ExecutionHandle,
    HttpExecutionClient,
    LocalDockerOrchestrator,
    McpGatewayError,
    ModelManifest,
    ProvcatResolver,
    ProvrunError,
    ResourceBroker,
    RunContext,
    RunFileError,
    RunSettingError,
    RuntimeConfig,
    SecretError,
    SecretLease,
    SecretsManager,
    SqliteExecutionReporter,
    SqliteExecutionStore,
    SweepSpec,
    build_bwrap_command,
    build_docker_run_command,
    build_rerun_spec,
    build_sandbox_exec_command,
    build_worker_env,
    run_agent,
    stage_tools_bin,
)
from provrun.code_pkg import parse_code_manifest
from provrun.docker_orchestrator import (
    DockerProbeResult,
    _chmod_tree_no_symlinks,
    _create_internal_network,
    _start_and_wait_sidecar,
    build_docker_sidecar_command,
    run_container_worker,
)
from provrun.http_execution_client import (
    _MAX_STREAM_SEQ,
    _validate_control_base_url,
    bound_result_payload,
)
from provrun.llm_dialects import AnthropicDialect
from provrun.mcp_cli import render_relay_exec_script
from provrun.mcp_gateway import (
    _is_secret_attr_key,
    _read_http_body,
)
from provrun.outputs import (
    Outputter,
    _escape_patch_text,
    _has_patch_control_chars,
    _read_text_lines_for_diff,
    generate_workspace_patch,
    open_regular_file_nofollow,
    write_regular_file_nofollow,
)
from provrun.sandbox_uv import _build_unisolated_command, _is_blocked_extra_env, _write_broker_token_file
from provrun.spec import RunSpec
from provrun.worker_protocol import WorkerRequest
from provui import JobSupervisor, create_app
from provui.auth import AuthProvider
from provui.identity import Principal
from provui.jobs import _append_done_if_missing


class _StaticAuth(AuthProvider):
    """Test auth provider returning an operator principal."""

    def resolve_request(self, _request: Any) -> Principal | None:
        return Principal(subject="alice", display_name="Alice", roles=("operator",), org="acme")

    def authenticate_credentials(self, _username: str, _password: str) -> Principal | None:
        return None

    def issue_session(self, _response: Any, _principal: Principal) -> None:
        return None

    def clear_session(self, _response: Any) -> None:
        return None


def _make_catalog(tmp_path: Path) -> tuple[Catalog, Path]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    root = tmp_path / "cat"
    root.mkdir(exist_ok=True)
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(root)}},
        "schemes": {
            s: {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": f"local:///{s}/{{org}}/{{domain}}/{{env}}/{{path}}",
                "pass_selector": True,
            }
            for s in ("data", "model", "code", "code+pkg", "mcp", "profile", "run", "image", "skill", "prompt")
        },
    }
    cfg_path = tmp_path / "catalog.yaml"
    cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
    return Catalog(cfg), cfg_path


def _load_relay_module() -> dict[str, Any]:
    ns: dict[str, Any] = {"__name__": "provrun_relay_test"}
    exec(compile(render_relay_exec_script(), "provrun-relay-exec", "exec"), ns)
    return ns


def test_mcp_cli_relay_hardening_tokens_timeout_semaphore_and_signals(tmp_path: Path) -> None:
    """Verify mcp_cli token/nlink/empty checks, strict idle_timeout, connection semaphore, and signal handling."""
    mod = _load_relay_module()

    # 1. _read_token_file: hardlink, empty, and control-char rejections
    tok_f = tmp_path / "tok.txt"
    tok_f.write_text("good-token\n", encoding="utf-8")
    assert mod["_read_token_file"](str(tok_f)) == "good-token"

    hl_f = tmp_path / "tok_hl.txt"
    os.link(tok_f, hl_f)
    with pytest.raises(RuntimeError, match="hardlinked"):
        mod["_read_token_file"](str(tok_f))
    hl_f.unlink()

    empty_f = tmp_path / "empty.txt"
    empty_f.write_text("   \n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="empty"):
        mod["_read_token_file"](str(empty_f))

    ctrl_f = tmp_path / "ctrl.txt"
    ctrl_f.write_text("bad token\tspace", encoding="utf-8")
    with pytest.raises(RuntimeError, match="forbidden control"):
        mod["_read_token_file"](str(ctrl_f))

    # 2. _parse_idle_timeout: blank defaults to 300.0; bad values raise
    assert mod["_parse_idle_timeout"](None) == 300.0
    assert mod["_parse_idle_timeout"]("   ") == 300.0
    assert mod["_parse_idle_timeout"]("12.5") == 12.5
    for bad in ("abc", "nan", "inf", "0", "-5"):
        with pytest.raises(RuntimeError, match="invalid relay idle timeout"):
            mod["_parse_idle_timeout"](bad)

    # 3. _RelayServer connection semaphore rejects excess concurrent sockets
    entered = threading.Event()
    release = threading.Event()

    class _SlowHandler(mod["socketserver"].BaseRequestHandler):
        def handle(self) -> None:
            entered.set()
            release.wait(timeout=5.0)
            self.request.sendall(b"ok")

    srv = mod["_RelayServer"](("127.0.0.1", 0), _SlowHandler, max_connections=1)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        port = srv.server_address[1]
        s1 = socket.create_connection(("127.0.0.1", port), timeout=2.0)
        assert entered.wait(timeout=2.0)
        s2 = socket.create_connection(("127.0.0.1", port), timeout=2.0)
        s2.settimeout(2.0)
        # Second connection is dropped immediately without hanging because semaphore is saturated
        assert s2.recv(16) == b""
        s2.close()
        release.set()
        s1.settimeout(2.0)
        assert s1.recv(16) == b"ok"
        s1.close()
    finally:
        srv.shutdown()
        srv.server_close()
        t.join(timeout=2.0)

    # 4. Env fallback token control-char rejection in main()
    with patch.dict(os.environ, {"PROVRUN_BROKER_TOKEN": "bad tok", "PROVRUN_BROKER_TOKEN_FILE": ""}):
        assert mod["main"](["--env-only", "--", "echo", "hi"]) == 1

    # 5. Subprocess execution of rendered relay script verifying signal forwarding and idle_timeout validation
    relay_script = tmp_path / "provrun-relay-exec"
    relay_script.write_text(render_relay_exec_script(), encoding="utf-8")
    os.chmod(relay_script, 0o755)

    # Sidecar with invalid idle timeout fails fast
    bad_side = subprocess.run(
        [sys.executable, str(relay_script), "--sidecar-listen", "127.0.0.1:0", "--idle-timeout", "bogus"],
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
    )
    assert bad_side.returncode == 1 and "invalid relay idle timeout" in bad_side.stderr

    # Relay main() with UDS echo server forwards SIGTERM cleanly
    uds_path = tmp_path / "echo.sock"
    usock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    usock.bind(str(uds_path))
    usock.listen(4)
    try:
        env = dict(os.environ)
        env["PROVRUN_BROKER_SOCKET"] = str(uds_path)
        env.pop("PROVRUN_BROKER_URL", None)
        env.pop("PROVRUN_BROKER_TOKEN_FILE", None)
        env.pop("PROVRUN_BROKER_TOKEN", None)
        child = subprocess.Popen(
            [sys.executable, str(relay_script), "--", sys.executable, "-c", "import time; time.sleep(30)"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        time.sleep(0.3)
        child.send_signal(signal.SIGTERM)
        rc = child.wait(timeout=5)
        assert rc == 143
    finally:
        usock.close()


def test_outputs_patch_streaming_escaping_permissions_and_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify outputs.py escaping, unlink-on-error, streaming hash, unchanged oversized skip, and error notes."""
    # 1. Extended control-char escaping
    for ch in ("\t", "\u0085", "\u2028", "\u2029", "\r", "\n", "\x00"):
        assert _has_patch_control_chars(f"a{ch}b") is True
    esc = _escape_patch_text("a\tb\u0085c\u2028d\u2029e")
    assert esc == r"a\tb\u0085c\u2028d\u2029e"

    # 2. write_regular_file_nofollow unlinks partial file on write error or short write
    out_dir = tmp_path / "out_err"
    out_dir.mkdir()
    target = out_dir / "partial.txt"
    with monkeypatch.context() as mp:
        mp.setattr("provrun.outputs.os.write", lambda _fd, _buf: 0)
        with pytest.raises(OSError, match="short write"):
            write_regular_file_nofollow(target, b"hello", root=out_dir)
    assert not target.exists()

    # 3. Symlink loop raises ValueError (not unhandled RuntimeError) in open_regular_file_nofollow & Outputter
    loop_dir = tmp_path / "loop_dir"
    loop_dir.mkdir()
    a_link = loop_dir / "a"
    b_link = loop_dir / "b"
    a_link.symlink_to(b_link)
    b_link.symlink_to(a_link)
    with pytest.raises(ValueError, match="Too many levels of symbolic links|cannot be resolved"):
        open_regular_file_nofollow(a_link, loop_dir, label="output")
    with monkeypatch.context() as mp:
        orig_res = Path.resolve
        mp.setattr(
            Path,
            "resolve",
            lambda self, *a, **k: (
                (_ for _ in ()).throw(RuntimeError("loop")) if self.name == "a" else orig_res(self, *a, **k)
            ),
        )
        with pytest.raises(ValueError, match="cannot be resolved"):
            open_regular_file_nofollow(a_link, loop_dir, label="output")

    # Outputter.collect catches RuntimeError on dpath.resolve()
    out_loop = tmp_path / "out_loop"
    out_loop.mkdir()
    (out_loop / "sub").mkdir()
    fake_run = RunSpec("r-1", [], tmp_path, out_loop, tmp_path)
    orig_resolve = Path.resolve

    def _boom_resolve(self: Path, *a: Any, **k: Any) -> Path:
        if self.name == "sub":
            raise RuntimeError("symlink loop")
        return orig_resolve(self, *a, **k)

    with monkeypatch.context() as mp:
        mp.setattr(Path, "resolve", _boom_resolve)
        with pytest.raises(ValueError, match="cannot be resolved"):
            Outputter().collect(SimpleNamespace(run_uri="run://x"), fake_run)  # type: ignore[arg-type]

    # 4. Streaming patch generation: unchanged oversized/binary skipped, missing trailing newline,
    # unreadable 0o000 file omitted as note, invalid UTF-8 binary added, tiny max_patch_bytes, max_patch_bytes=0
    base = tmp_path / "base"
    ws = tmp_path / "ws"
    out1 = tmp_path / "out1"
    base.mkdir()
    ws.mkdir()
    out1.mkdir()

    # Unchanged oversized file (max_file_bytes=64) -> must NOT appear in patch
    (base / "big_same.txt").write_bytes(b"Z" * 128)
    (ws / "big_same.txt").write_bytes(b"Z" * 128)
    # Changed oversized file -> appears as modified note
    (base / "big_chg.txt").write_bytes(b"A" * 128)
    (ws / "big_chg.txt").write_bytes(b"B" * 128)
    # Text file without trailing newline -> preserves "\ No newline at end of file"
    (base / "nonl.txt").write_text("old", encoding="utf-8")
    (ws / "nonl.txt").write_text("new", encoding="utf-8")
    # Added invalid UTF-8 binary file (exercises incremental decoder final/chunk UnicodeDecodeError)
    (ws / "bad_utf8.bin").write_bytes(b"hello\xff\xfe")
    (ws / "trunc_utf8.bin").write_bytes(b"\xe2\x82")
    # Added text without trailing newline + deleted empty text file
    (ws / "add_nonl.txt").write_text("added", encoding="utf-8")
    (base / "del_empty.txt").write_text("", encoding="utf-8")
    (base / "del_nonl.txt").write_text("gone", encoding="utf-8")
    (base / "del_bin.bin").write_bytes(b"\x00\x01")
    # Unreadable 0o000 file in untrusted workspace
    secret_000 = ws / "unreadable.txt"
    secret_000.write_text("cant read", encoding="utf-8")
    os.chmod(secret_000, 0o000)
    try:
        p1 = generate_workspace_patch(ws, output_dir=out1, baseline_dir=base, max_file_bytes=64, max_patch_bytes=16384)
        body1 = p1.read_text(encoding="utf-8")
        assert "big_same.txt" not in body1
        assert "# binary or oversized file modified: big_chg.txt" in body1
        assert "\\ No newline at end of file" in body1
        assert "# binary or oversized file added: bad_utf8.bin" in body1
        assert "# binary or oversized file added: trunc_utf8.bin" in body1
        assert "# binary or oversized file deleted: del_bin.bin" in body1
        assert "--- a/del_empty.txt\n+++ /dev/null\n" in body1
        if os.geteuid() != 0:
            assert "# omitted unsafe entry: unreadable.txt" in body1
    finally:
        os.chmod(secret_000, 0o644)

    # 5. max_patch_bytes=0 and max_patch_bytes < len(note) never exceed max_patch_bytes
    out_zero = tmp_path / "out_zero"
    out_zero.mkdir()
    pz = generate_workspace_patch(ws, output_dir=out_zero, baseline_dir=base, max_file_bytes=64, max_patch_bytes=0)
    assert pz.read_bytes() == b""

    out_tiny = tmp_path / "out_tiny"
    out_tiny.mkdir()
    pt = generate_workspace_patch(ws, output_dir=out_tiny, baseline_dir=base, max_file_bytes=64, max_patch_bytes=10)
    assert len(pt.read_bytes()) <= 10

    # 6. _read_text_lines_for_diff handles oversized / NUL / invalid UTF-8 / missing files gracefully
    rd = tmp_path / "rd"
    rd.mkdir()
    (rd / "big.txt").write_bytes(b"x" * 100)
    (rd / "nul.txt").write_bytes(b"a\x00b")
    (rd / "bad.txt").write_bytes(b"\xff")
    assert _read_text_lines_for_diff(rd, "missing.txt", label="ws", max_file_bytes=32) is None
    assert _read_text_lines_for_diff(rd, "big.txt", label="ws", max_file_bytes=32) is None
    assert _read_text_lines_for_diff(rd, "nul.txt", label="ws", max_file_bytes=32) is None
    assert _read_text_lines_for_diff(rd, "bad.txt", label="ws", max_file_bytes=32) is None

    # 7. Mid-read growth past max_file_bytes during _read_text_lines_for_diff
    (rd / "grow.txt").write_bytes(b"short")
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.outputs._read_fd_bytes", lambda _fd, max_bytes=None: (_ for _ in ()).throw(ValueError("big"))
        )
        assert _read_text_lines_for_diff(rd, "grow.txt", label="ws", max_file_bytes=32) is None


def test_docker_and_sandbox_uv_minor_hardening(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify docker_orchestrator and sandbox_uv minor hardening fixes."""
    # 1. _create_internal_network validates execution_id
    with pytest.raises(RunSettingError, match="execution_id"):
        _create_internal_network("docker", "bad id; rm -rf /")

    # 2. Missing provrun-relay-exec in tools_bin_dir rejected by sidecar, docker, bwrap, sandbox_exec, unisolated
    empty_tools = tmp_path / "empty_tools"
    empty_tools.mkdir()
    sock_f = tmp_path / "b.sock"
    sock_f.write_text("", encoding="utf-8")
    in_d = tmp_path / "in"
    out_d = tmp_path / "out"
    scr_d = tmp_path / "scr"
    ev_d = tmp_path / "ev"
    code_d = tmp_path / "code"
    for d in (in_d, out_d, scr_d, ev_d, code_d):
        d.mkdir()
    ev_f = ev_d / "events.ndjson"
    ev_f.write_text("", encoding="utf-8")

    with pytest.raises(ProvrunError, match="provrun-relay-exec"):
        build_docker_sidecar_command(
            image="python:3.12-slim",
            container_name="sc-1",
            execution_id="exec-1",
            run_id="run-1",
            internal_network_name="mahacata-net-1",
            broker_socket_path=sock_f,
            tools_bin_dir=empty_tools,
        )
    with pytest.raises(ProvrunError, match="provrun-relay-exec"):
        build_docker_run_command(
            image="python:3.12-slim",
            entrypoint=("python", "w.py"),
            container_name="wk-1",
            execution_id="exec-1",
            run_id="run-1",
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_file=ev_f,
            tools_bin_dir=empty_tools,
            wrap_with_relay_exec=True,
            extra_env=None,
        )
    with pytest.raises(ProvrunError, match="provrun-relay-exec"):
        build_bwrap_command(
            entrypoint=("python", "w.py"),
            code_dir=code_d,
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_dir=ev_d,
            tools_bin_dir=empty_tools,
            broker_socket_path=sock_f,
            enable_loopback_relay=True,
        )
    with pytest.raises(ProvrunError, match="provrun-relay-exec"):
        build_sandbox_exec_command(
            entrypoint=("python", "w.py"),
            code_dir=code_d,
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_dir=ev_d,
            tools_bin_dir=empty_tools,
            wrap_with_relay_exec=True,
            extra_env=None,
        )
    with pytest.raises(ProvrunError, match="provrun-relay-exec"):
        _build_unisolated_command(
            code_dir=code_d,
            venv_dir=None,
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_dir=ev_d,
            skills_dir=None,
            python_executable=None,
            entrypoint=("python", "w.py"),
            tools_bin_dir=empty_tools,
            wrap_with_relay_exec=True,
            extra_env=None,
        )

    # Non-file broker_token_file (directory) rejected by bwrap & sandbox_exec
    dir_tok = tmp_path / "dir_tok"
    dir_tok.mkdir()
    with pytest.raises(ProvrunError, match="regular file"):
        build_bwrap_command(
            entrypoint=("python", "w.py"),
            code_dir=code_d,
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_dir=ev_d,
            broker_token_file=dir_tok,
        )
    with pytest.raises(ProvrunError, match="regular file"):
        build_sandbox_exec_command(
            entrypoint=("python", "w.py"),
            code_dir=code_d,
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_dir=ev_d,
            broker_token_file=dir_tok,
        )

    # _is_blocked_extra_env blocks PROVRUN_CONTROL case-insensitively
    assert _is_blocked_extra_env("provrun_control_custom") is True
    assert _is_blocked_extra_env("PROVRUN_CONTROL") is True

    # _write_broker_token_file short write raises OSError and cleans temp dir
    with monkeypatch.context() as mp:
        mp.setattr("provrun.sandbox_uv.os.write", lambda _fd, _buf: 0)
        with pytest.raises(OSError, match="short write"):
            _write_broker_token_file("tok-val")

    # 3. _start_and_wait_sidecar requires line-start READY on stdout (not stderr or mid-line)
    calls = {"n": 0}

    def _fake_subproc_run(cmd: list[str], **_kw: Any) -> Any:
        if cmd[1] == "run":
            return SimpleNamespace(returncode=0, stdout="cid\n", stderr="")
        if cmd[1] == "logs":
            calls["n"] += 1
            if calls["n"] == 1:
                return SimpleNamespace(returncode=0, stdout="not READY yet\n", stderr="READY 0.0.0.0:8080\n")
            return SimpleNamespace(returncode=0, stdout="booting\nREADY 0.0.0.0:8080\n", stderr="")
        if cmd[1] == "inspect":
            return SimpleNamespace(returncode=0, stdout="true\n", stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    with monkeypatch.context() as mp:
        mp.setattr("provrun.docker_orchestrator.subprocess.run", _fake_subproc_run)
        _start_and_wait_sidecar("docker", ["docker", "run"], "sc-1", timeout=2.0)
    assert calls["n"] == 2

    # 4. _chmod_tree_no_symlinks skips symlinks, FIFOs, and missing roots
    ws_tree = tmp_path / "ws_tree"
    ws_tree.mkdir()
    sub_d = ws_tree / "sub"
    sub_d.mkdir()
    reg_f = sub_d / "f.sh"
    reg_f.write_text("#!/bin/sh\n", encoding="utf-8")
    os.chmod(reg_f, 0o700)
    fifo_p = ws_tree / "pipe"
    os.mkfifo(fifo_p, 0o600)
    sym_d = ws_tree / "sym_dir"
    sym_d.symlink_to(tmp_path)
    _chmod_tree_no_symlinks(ws_tree, dir_mode=0o755, file_mode=0o644, exec_file_mode=0o755)
    assert stat.S_IMODE(reg_f.lstat().st_mode) == 0o755
    assert stat.S_IMODE(fifo_p.lstat().st_mode) == 0o600
    _chmod_tree_no_symlinks(tmp_path / "does_not_exist", dir_mode=0o755, file_mode=0o644)

    # 5. _remove_networks_by_label suppresses OSError & _is_orphan_safe_to_sweep / _sweep_orphan_resources handle NaN
    orch = LocalDockerOrchestrator(SqliteExecutionStore(tmp_path / "dk_exec.db"), docker_bin="docker")
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.docker_orchestrator.subprocess.run",
            lambda *_a, **_k: (_ for _ in ()).throw(OSError("no docker")),
        )
        orch._remove_networks_by_label("exec-1")

    from datetime import datetime, timezone

    now_utc = datetime.now(timezone.utc)
    assert (
        orch._is_orphan_safe_to_sweep(
            "exec-old",
            "2020-01-01T00:00:00Z",
            keep_eids=set(),
            terminal_eids=set(),
            min_orphan_age_seconds=float("nan"),
            now_utc=now_utc,
        )
        is True
    )
    seen_min_age: list[float] = []
    with monkeypatch.context() as mp:
        mp.setattr(orch, "_list_live_container_eids", lambda: set())
        mp.setattr(
            orch,
            "_cleanup_orphan_sidecars_and_networks",
            lambda **kw: seen_min_age.append(kw["min_orphan_age_seconds"]),
        )
        orch._sweep_orphan_resources(skip_ids=(), grace_seconds=float("nan"))
    assert seen_min_age and seen_min_age[0] >= 60.0

    # 6. run_container_worker clears eff_worker_sock when broker_url is set and normalizes mode
    seen_cmd: list[list[str]] = []

    class _FakeProc:
        returncode = 0

        async def communicate(self) -> tuple[bytes, bytes]:
            return b"", b""

    async def _fake_exec(*argv: str, **_kw: Any) -> Any:
        seen_cmd.append(list(argv))
        (out_d / "response.txt").write_text("ok", encoding="utf-8")
        return _FakeProc()

    tools_ok = stage_tools_bin(tmp_path / "tools_ok")
    cm = CodeManifest(
        kind="workflow",
        name="w",
        source=CodeSource(repo="code://acme/fin/dev/w", commit="a" * 40),
        container=ContainerRuntime(image="python:3.12-slim", entrypoint=("python", "w.py")),
    )
    run_sp = RunSpec(
        "r-url",
        [],
        in_d,
        out_d,
        scr_d,
        tools_bin_dir=tools_ok,
        broker_socket_path=sock_f,
        broker_url="http://127.0.0.1:9999",
        broker_token="tok-123",
    )
    cat_dk, _ = _make_catalog(tmp_path / "dk_cat_root")
    ev_store = SqliteStore(tmp_path / "dk_ev.db", create=True)
    ctx = RunContext.open(
        catalog=cat_dk,
        store=ev_store,
        runs_root=tmp_path / "dk_runs",
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        broker=ResourceBroker([], physical_schemes=cat_dk.stores.keys()),
        resolver=ProvcatResolver(cat_dk),
    )
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.docker_orchestrator.probe_docker",
            lambda **_k: DockerProbeResult(ok=True, binary="docker", version="27.0"),
        )
        mp.setattr("provrun.docker_orchestrator.asyncio.create_subprocess_exec", _fake_exec)
        asyncio.run(
            run_container_worker(
                ctx=ctx,
                run=run_sp,
                manifest=cm,
                request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                code_dir=code_d,
                mode=" LENIENT ",
            )
        )
    assert seen_cmd and not any("broker.sock" in arg for arg in seen_cmd[0])


def test_code_pkg_spec_sweep_runner_and_profiles_minor_fixes(tmp_path: Path) -> None:
    """Verify code_pkg, spec, sweep, runner, and profiles minor fixes."""
    # 1. code_pkg rejects non-string workspace_uri / workspace_mode
    base_doc = {
        "api_version": "provrun.code/v1",
        "kind": "workflow",
        "name": "w",
        "source": {"repo": "code://acme/fin/dev/w", "commit": "a" * 40},
        "runtime": {"local_uv": {"entrypoint": ["python", "w.py"], "sandbox": "none"}},
    }
    with pytest.raises(RunSettingError, match="workspace_uri must be a string"):
        parse_code_manifest({**base_doc, "workspace_uri": 123})
    with pytest.raises(RunSettingError, match="workspace_mode must be a string"):
        parse_code_manifest({**base_doc, "workspace_mode": ["writable"]})

    # 2. AgentSpec strips llm_models and supports tri-state workspace_export_patch
    spec = AgentSpec(
        name="a",
        backend="litellm",
        model="gpt-4o-mini",
        prompt="hi",
        llm_models=["  model://acme/fin/dev/m1  "],
        workspace_export_patch=False,
    )
    assert spec.llm_models == ["model://acme/fin/dev/m1"]
    d = spec.to_dict()
    assert d["workspace_export_patch"] is False
    assert "workspace_export_patch" not in AgentSpec(name="a", backend="litellm", model="m", prompt="p").to_dict()

    # SweepSpec accepts workspace_export_patch=False and omits default None
    sw = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
            "setups": [
                {"name": "s1", "backend": "litellm", "model": "gpt-4o-mini", "workspace_export_patch": False},
                {"name": "s2", "backend": "litellm", "model": "gpt-4o-mini"},
            ],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    assert sw.setups[0].workspace_export_patch is False
    assert sw.setups[1].workspace_export_patch is None
    with pytest.raises(RunFileError, match="workspace_export_patch"):
        SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                "setups": [
                    {"name": "s1", "backend": "litellm", "model": "gpt-4o-mini", "workspace_export_patch": "yes"}
                ],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        )

    # 3. build_rerun_spec: /workspace_extra is NOT filtered, dev logical-pinned workspace_uri is used, False preserved
    ev_store = SqliteStore(tmp_path / "rr_ev.db", create=True)
    rid = "run-rerun-ws-1"
    w = ev_store.open_run(rid, tmp_path / "rr_runs" / rid)
    w.append(
        json.dumps(
            {
                "run_id": rid,
                "seq": 0,
                "time": "2026-12-18T00:00:00Z",
                "type": "run_created",
                "component": "test",
                "actor": "alice",
                "data": {
                    "org": "acme",
                    "domain": "fin",
                    "env": "dev",
                    "agent": "a",
                    "backend": "litellm",
                    "spec": {
                        "name": "a",
                        "backend": "litellm",
                        "model": "gpt-4o-mini",
                        "prompt": "hi",
                        "workspace_uri": "data://acme/fin/dev/ws",
                        "workspace_export_patch": False,
                    },
                },
            }
        )
    )
    w.append(
        json.dumps(
            {
                "run_id": rid,
                "seq": 1,
                "time": "2026-12-18T00:00:01Z",
                "type": "input_staged",
                "component": "test",
                "actor": "alice",
                "refs": ["data://acme/fin/dev/ws", "data://acme/fin/dev/ws?at=commit:abc"],
                "data": {"agent_path": "/workspace", "role": "workspace", "sha256": "1" * 64},
            }
        )
    )
    w.append(
        json.dumps(
            {
                "run_id": rid,
                "seq": 2,
                "time": "2026-12-18T00:00:02Z",
                "type": "input_staged",
                "component": "test",
                "actor": "alice",
                "refs": ["data://acme/fin/dev/extra", "data://acme/fin/dev/extra?at=commit:def"],
                "data": {"agent_path": "/workspace_extra/file.txt", "sha256": "2" * 64},
            }
        )
    )
    w.close()
    rerun = build_rerun_spec(ev_store, rid)
    assert rerun["agent"]["workspace_uri"] == "data://acme/fin/dev/ws?at=commit:abc"
    assert rerun["agent"]["workspace_export_patch"] is False
    assert [i["uri"] for i in rerun["agent"]["inputs"]] == ["data://acme/fin/dev/extra?at=commit:def"]

    # 4. runner.py guards catalog=None on llm_models and workspace_uri
    with pytest.raises(RunSettingError, match="catalog"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="a",
                    backend="litellm",
                    model="gpt-4o-mini",
                    prompt="hi",
                    llm_models=["model://acme/fin/dev/m1"],
                    settings={"mock_response": "ok"},
                ),
                catalog=None,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "no_cat_runs",
                store=ev_store,
            )
        )

    out_ws = asyncio.run(
        run_agent(
            AgentSpec(
                name="a",
                backend="litellm",
                model="gpt-4o-mini",
                prompt="hi",
                workspace_uri="data://acme/fin/dev/ws",
                settings={"mock_response": "ok"},
            ),
            catalog=None,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "no_cat_runs",
            store=ev_store,
        )
    )
    assert out_ws.status == "failed" and "catalog" in str(out_ws.error or "")

    # 5. profiles.py rejects execution.llm_proxy_enabled: null
    with pytest.raises(ProveviError, match="llm_proxy_enabled"):
        compile_profile_policy({"execution": {"llm_proxy_enabled": None}})


def test_mcp_gateway_minor_fixes(tmp_path: Path) -> None:
    """Verify mcp_gateway chunked hex/CRLF/timeout, route parsing, secret scrubbing, OTLP, Anthropic cache, and auth."""
    # 1. _is_secret_attr_key catches unseparated secret names while preserving usage token counts
    for bad in ("privatekey", "authtoken", "accesstoken", "dbpassword", "jwt", "x_csrf", "my_secret_val"):
        assert _is_secret_attr_key(bad) is True, bad
    assert _is_secret_attr_key("gen_ai.usage.input_tokens") is False
    assert _is_secret_attr_key("gen_ai.usage.output_tokens") is False

    # 2. Anthropic cache_creation_input_tokens in JSON & SSE
    anth_d = AnthropicDialect()
    u_anth = anth_d.parse_json_usage(
        {
            "usage": {
                "input_tokens": 10,
                "cache_creation_input_tokens": 5,
                "cache_read_input_tokens": 3,
                "output_tokens": 4,
            }
        }
    )
    assert (u_anth.input_tokens, u_anth.cache_creation_tokens, u_anth.output_tokens, u_anth.cached_tokens) == (
        10,
        5,
        4,
        3,
    )
    u_norm = anth_d.normalize_usage_totals(u_anth)
    assert u_norm.input_tokens == 18

    acc = anth_d.make_sse_accumulator()
    # Oversized line without newline discards until newline, and trailing discard on finish
    acc.feed(b"x" * (1024 * 1024 + 5))
    acc.feed(b"still-discarded\n")
    acc.feed(
        b'data: {"type":"message_start","message":{"usage":'
        b'{"input_tokens":10,"cache_creation_input_tokens":6,"output_tokens":1}}}\n\n'
    )
    acc.feed(
        b'data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},'
        b'"usage":{"output_tokens":8,"cache_creation_input_tokens":6}}\n\n'
    )
    acc.feed(b"y" * (1024 * 1024 + 5))
    acc.finish()
    assert acc.input_tokens == 10 and acc.cache_creation_tokens == 6 and acc.output_tokens == 8

    # 3. _read_http_body strict hex, CRLF, and wall-clock timeout
    def _hdrs(pairs: list[tuple[str, str]]) -> email.message.Message:
        m = email.message.Message()
        for k, v in pairs:
            m.add_header(k, v)
        return m

    for bad_chunk in (b"0x5\r\nhello\r\n0\r\n\r\n", b"+5\r\nhello\r\n0\r\n\r\n", b"5_0\r\n", b"5\nhello\r\n0\r\n\r\n"):
        with pytest.raises(McpGatewayError):
            _read_http_body(_hdrs([("Transfer-Encoding", "chunked")]), io.BytesIO(bad_chunk), max_bytes=64)
    # Bare LF trailer rejected
    with pytest.raises(McpGatewayError, match="trailer"):
        _read_http_body(_hdrs([("Transfer-Encoding", "chunked")]), io.BytesIO(b"0\r\n\n"), max_bytes=64)
    # Wall-clock timeout raises 408
    with pytest.raises(McpGatewayError) as exc_to:
        _read_http_body(_hdrs([("Content-Length", "5")]), io.BytesIO(b"hello"), max_bytes=64, timeout=-1.0)
    assert exc_to.value.status_code == 408

    # 4. Live BrokerGatewayServer checks: route slashes/fragments/bare ?, x-api-key on openai, OTLP gzip 415 & types,
    # SecretError sanitization, auth-file O_NOFOLLOW + byte cap, and mismatched ?at= selector
    cat, _ = _make_catalog(tmp_path)
    ev_store = SqliteStore(tmp_path / "gw_ev.db", create=True)

    class _FailingSecrets(SecretsManager):
        def supports(self, ref: str) -> bool:
            return True

        def resolve(self, ref: str, *, target_env: str | None = None, ttl_seconds: int = 300) -> SecretLease:
            if ref == "env:FAIL_KEY":
                raise SecretError("VAULT_INTERNAL_PATH_/etc/secret_leak")
            if ref == "auth-file:SYM_KEY":
                return SecretLease(
                    lease_id="l1",
                    ref=ref,
                    scheme="auth-file",
                    mount_paths=((tmp_path / "sym_auth", "/x"),),
                )
            if ref == "auth-file:BIG_KEY":
                return SecretLease(
                    lease_id="l2",
                    ref=ref,
                    scheme="auth-file",
                    mount_paths=((tmp_path / "big_auth", "/x"),),
                )
            return SecretLease(lease_id="l3", ref=ref, scheme="env", env_vars={"LLM_PROXY_API_KEY": "sk-ok"})

        def revoke(self, lease: SecretLease) -> None:
            return None

    (tmp_path / "real_auth").write_text("sk-file", encoding="utf-8")
    (tmp_path / "sym_auth").symlink_to(tmp_path / "real_auth")
    (tmp_path / "big_auth").write_text("x" * 70_000, encoding="utf-8")

    from provrun.models import ModelEndpoint

    m_oa = ModelManifest(
        provider="openai",
        pinned_model_id="gpt-4o-mini",
        backend="litellm",
        endpoint=ModelEndpoint(kind="direct", base_url="http://127.0.0.1:9/v1", credential_ref="env:FAIL_KEY"),
        uri="model://acme/fin/dev/oa",
        pinned_uri="model://acme/fin/dev/oa?at=commit:aaa",
    )
    m_sym = ModelManifest(
        provider="openai",
        pinned_model_id="gpt-sym",
        backend="litellm",
        endpoint=ModelEndpoint(kind="direct", base_url="http://127.0.0.1:9/v1", credential_ref="auth-file:SYM_KEY"),
        uri="model://acme/fin/dev/sym",
    )
    m_big = ModelManifest(
        provider="openai",
        pinned_model_id="gpt-big",
        backend="litellm",
        endpoint=ModelEndpoint(kind="direct", base_url="http://127.0.0.1:9/v1", credential_ref="auth-file:BIG_KEY"),
        uri="model://acme/fin/dev/big",
    )
    ctx = RunContext.open(
        catalog=cat,
        store=ev_store,
        runs_root=tmp_path / "gw_runs",
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
        resolver=ProvcatResolver(cat),
    )
    gw = BrokerGateway(allow_http_loopback=True)
    broker = ResourceBroker([], physical_schemes=cat.stores.keys(), secrets_manager=_FailingSecrets())
    sess = gw.register_session(
        "exec-gw",
        ctx=ctx,
        broker=broker,
        servers={},
        allowed_model_manifests=[m_oa, m_sym, m_big],
        secrets_manager=_FailingSecrets(),
    )
    sock_path = tmp_path / "gw.sock"
    srv = BrokerGatewayServer(gw, unix_socket=sock_path)
    srv.start()
    try:
        transport = httpx.HTTPTransport(uds=str(sock_path))
        with httpx.Client(transport=transport, base_url="http://broker") as client:
            h_bearer = {"Authorization": f"Bearer {sess.bearer_token}"}
            # Route hygiene: //, trailing /, fragment, bare ?
            assert client.get("/api/v1/broker/exec-gw//tools", headers=h_bearer).status_code == 404
            assert client.get("/api/v1/broker/exec-gw/tools/", headers=h_bearer).status_code == 404
            assert (
                client.post("/api/v1/broker/exec-gw/otel/v1/traces?", content=b"{}", headers=h_bearer).status_code
                == 403
            )

            # x-api-key rejected on OpenAI route
            r_xak = client.post(
                "/api/v1/broker/exec-gw/llm/openai/v1/chat/completions",
                json={"model": "gpt-4o-mini", "messages": []},
                headers={"x-api-key": sess.bearer_token},
            )
            assert r_xak.status_code == 401

            # Mismatched ?at= selector rejected (403)
            r_sel = client.post(
                "/api/v1/broker/exec-gw/llm/openai/v1/chat/completions",
                json={"model": "model://acme/fin/dev/oa?at=commit:WRONG", "messages": []},
                headers=h_bearer,
            )
            assert r_sel.status_code == 403

            # SecretError sanitized (does not leak VAULT_INTERNAL_PATH)
            r_sec = client.post(
                "/api/v1/broker/exec-gw/llm/openai/v1/chat/completions",
                json={"model": "model://acme/fin/dev/oa?at=commit:aaa", "messages": []},
                headers=h_bearer,
            )
            assert r_sec.status_code == 502 and "VAULT_INTERNAL_PATH" not in r_sec.text

            # Auth file symlink & >64KiB rejected
            r_sym = client.post(
                "/api/v1/broker/exec-gw/llm/openai/v1/chat/completions",
                json={"model": "gpt-sym", "messages": []},
                headers=h_bearer,
            )
            assert r_sym.status_code == 502
            r_big = client.post(
                "/api/v1/broker/exec-gw/llm/openai/v1/chat/completions",
                json={"model": "gpt-big", "messages": []},
                headers=h_bearer,
            )
            assert r_big.status_code == 502

            # OTLP Content-Encoding: gzip -> 415
            r_gz = client.post(
                "/api/v1/broker/exec-gw/otel/v1/traces",
                content=b"{}",
                headers={**h_bearer, "Content-Type": "application/json", "Content-Encoding": "gzip"},
            )
            assert r_gz.status_code == 415

            # OTLP non-string traceId/spanId/name handled cleanly
            r_ot = client.post(
                "/api/v1/broker/exec-gw/otel/v1/traces",
                json={
                    "resourceSpans": [
                        {
                            "scopeSpans": [
                                {
                                    "spans": [
                                        {
                                            "name": 123,
                                            "traceId": ["bad"],
                                            "spanId": {"bad": 1},
                                            "parentSpanId": 99,
                                        }
                                    ]
                                }
                            ]
                        }
                    ]
                },
                headers=h_bearer,
            )
            assert r_ot.status_code == 200 and r_ot.json()["accepted_spans"] == 1
    finally:
        srv.close()


def test_stage1c_control_plane_minor_fixes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Stage 1C minor hardening fixes across provrun and provui control-plane modules."""
    # 1. bound_result_payload tiny max_bytes on non-serializable
    assert bound_result_payload(object(), max_bytes=30) == {"truncated": True}

    # 2. _validate_control_base_url port 0, invalid port, // and .. path segments
    with pytest.raises(RunSettingError, match="port 0"):
        _validate_control_base_url("http://127.0.0.1:0")
    with pytest.raises(RunSettingError, match="invalid port"):
        _validate_control_base_url("http://127.0.0.1:99999")
    with pytest.raises(RunSettingError, match="disallowed segments"):
        _validate_control_base_url("http://127.0.0.1:8000/a//b")
    with pytest.raises(RunSettingError, match="disallowed segments"):
        _validate_control_base_url("http://127.0.0.1:8000/a/../b")

    # 3. _exec_path allows '..' inside valid IDs and rejects traversal; _next_seq int64 bounds
    cli = HttpExecutionClient(
        "http://127.0.0.1:8000",
        "tok",
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"accepted": 1})),
    )
    try:
        assert cli._exec_path("exec-v1..2") == "/api/v1/internal/executions/exec-v1..2"
        with pytest.raises(RunSettingError, match="invalid execution_id"):
            cli._exec_path("..")
        with pytest.raises(RunSettingError, match="int64 range"):
            cli.append_events("exec-1", [{"type": "x", "stream_seq": _MAX_STREAM_SEQ + 1}])
        with pytest.raises(RunSettingError, match="int64 range"):
            cli.append_events("exec-1", [{"type": "x", "seq": -1}])
        cli._next_seq = _MAX_STREAM_SEQ + 1
        with pytest.raises(RunSettingError, match="int64 range"):
            cli.append_events("exec-1", [{"type": "x"}])
    finally:
        cli.close()

    # 4. SqliteExecutionReporter int64 bounds + orchestrator legacy DB OperationalError + heartbeat pid_start_ticks
    # + transition_status(respect_cancel_requested=True) + build_worker_env PROVRUN_CONTROL* prefix
    exec_db = tmp_path / "c_exec.db"
    exec_store = SqliteExecutionStore(exec_db)
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-m1",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "m1.jsonl"),
        )
    )
    rep = SqliteExecutionReporter(exec_store, event_log_path=tmp_path / "m1.jsonl")
    with pytest.raises(RunSettingError, match="int64 range"):
        rep.append_events("exec-m1", [{"type": "x", "stream_seq": _MAX_STREAM_SEQ + 1}])
    with pytest.raises(RunSettingError, match="int64 range"):
        rep.append_events("exec-m1", [{"type": "x", "seq": -1}])
    rep._next_seq = _MAX_STREAM_SEQ + 1
    with pytest.raises(RunSettingError, match="int64 range"):
        rep.append_events("exec-m1", [{"type": "x"}])

    # Heartbeat external_ref: default (HTTP-safe) ignores arbitrary host pid: spoofing;
    # explicit allow_host_pid_update=True syncs pid_start_ticks (and non-pid clears it)
    h_spoof, ok_spoof, _ = exec_store.heartbeat("exec-m1", external_ref=f"pid:{os.getpid()}")
    assert ok_spoof and h_spoof is not None and h_spoof.external_ref is None
    assert "pid_start_ticks" not in h_spoof.metadata

    h_hb, ok_hb, _ = exec_store.heartbeat("exec-m1", external_ref=f"pid:{os.getpid()}", allow_host_pid_update=True)
    assert ok_hb and h_hb is not None and h_hb.external_ref == f"pid:{os.getpid()}"
    if Path(f"/proc/{os.getpid()}/stat").is_file():
        assert isinstance(h_hb.metadata.get("pid_start_ticks"), int)
    h_hb2, ok_hb2, _ = exec_store.heartbeat("exec-m1", external_ref="remote:job-1", allow_host_pid_update=True)
    assert ok_hb2 and h_hb2 is not None and "pid_start_ticks" not in h_hb2.metadata

    # Atomic respect_cancel_requested overrides completed -> cancelled
    exec_store.mark_cancel_requested("exec-m1")
    upd, changed = exec_store.transition_status("exec-m1", "completed", respect_cancel_requested=True)
    assert changed and upd is not None and upd.status == "cancelled"

    # Legacy DB without shim_token_sha256 column returns "unauthorized" instead of OperationalError
    legacy_db = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(legacy_db))
    conn.execute("CREATE TABLE provrun_executions (execution_id TEXT PRIMARY KEY)")
    conn.commit()
    conn.close()
    legacy_store = SqliteExecutionStore.__new__(SqliteExecutionStore)
    legacy_store.path = legacy_db
    assert legacy_store.authenticate_worker_token("exec-1", "tok") == "unauthorized"

    # build_worker_env scrubs PROVRUN_CONTROL* prefix case-insensitively
    rc = RuntimeConfig(topology="subprocess", env_allowlist=("PROVRUN_CONTROL_CUSTOM", "provrun_control_x", "SAFE_OK"))
    w_env = build_worker_env(
        rc,
        [],
        base_environ={"PROVRUN_CONTROL_CUSTOM": "1", "provrun_control_x": "2", "SAFE_OK": "3"},
    )
    assert w_env.get("SAFE_OK") == "3"
    assert "PROVRUN_CONTROL_CUSTOM" not in w_env and "provrun_control_x" not in w_env

    # 5. guard.py Sec-Fetch-* rejection, internal_executions_api run_ids/error_summary length caps
    _, cfg_path = _make_catalog(tmp_path)
    ev_db = tmp_path / "c_ev.db"
    ev_store = SqliteStore(ev_db, create=True)
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-api-caps",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "caps.jsonl"),
        )
    )
    tok = exec_store.mint_worker_token("exec-api-caps")
    sup = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "sup_w",
        catalog_config=str(cfg_path),
        evidence_db=ev_db,
        runs_root=tmp_path / "sup_runs",
    )
    app = create_app(
        auth_provider=_StaticAuth(),
        catalog_source=YamlConfig(cfg_path),
        evidence_store=ev_store,
        job_supervisor=sup,
    )
    tc = TestClient(app)
    h_tok = {"Authorization": f"Bearer {tok}"}
    assert (
        tc.get(
            "/api/v1/internal/executions/exec-api-caps",
            headers={**h_tok, "Sec-Fetch-Site": "same-origin"},
        ).status_code
        == 403
    )
    assert (
        tc.post(
            "/api/v1/internal/executions/exec-api-caps/status",
            json={"status": "completed", "run_ids": [f"r-{i}" for i in range(1025)]},
            headers=h_tok,
        ).status_code
        == 400
    )
    assert (
        tc.post(
            "/api/v1/internal/executions/exec-api-caps/status",
            json={"status": "failed", "error_summary": "x" * 16_385},
            headers=h_tok,
        ).status_code
        == 400
    )

    # 6. provu serve host case-insensitivity and port=0 guard
    from provui.cli import main as provu_main

    users_f = tmp_path / "users.json"
    users_f.write_text('{"users": {}}', encoding="utf-8")
    seen_urls: list[str | None] = []
    with monkeypatch.context() as mp:
        mp.setenv("PROVUI_USERS_FILE", str(users_f))
        mp.setenv("PROVUI_SESSION_SECRET", "s" * 40)
        mp.delenv("PROVUI_CONTROL_PLANE_URL", raising=False)
        mp.setattr(
            "provui.cli._build_app_from_config",
            lambda cfg: (seen_urls.append(cfg.control_plane_url), app)[1],
        )
        mp.setattr("uvicorn.run", lambda *_a, **_k: None)
        assert provu_main(["serve", "--host", "LOCALHOST", "--port", "0"]) == 1
        assert provu_main(["serve", "--host", "LOCALHOST", "--port", "8089"]) == 0
        assert provu_main(["serve", "--host", "[::1]", "--port", "8090"]) == 0
    assert seen_urls == ["http://127.0.0.1:8089", "http://[::1]:8090"]

    # 7. _append_done_if_missing creates stream file with mode 0o600
    done_p = tmp_path / "done_600.jsonl"
    _append_done_if_missing(done_p, status="completed", exit_code=0)
    assert stat.S_IMODE(done_p.stat().st_mode) == 0o600

    # 8. worker._finish_execution(suppress_done_run_id=True) omits run_id from done frame
    from provui.worker import _finish_execution

    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-jp-done",
            kind="judge_pass",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            run_ids=("run-target-1",),
            event_log_path=str(tmp_path / "jp.jsonl"),
        )
    )
    jp_stream = tmp_path / "jp.jsonl"
    jp_rep = SqliteExecutionReporter(exec_store, event_log_path=jp_stream)
    assert _finish_execution(
        jp_rep,
        "exec-jp-done",
        stream_path=jp_stream,
        status="completed",
        exit_code=0,
        suppress_done_run_id=True,
    )
    done_ev = json.loads(jp_stream.read_text(encoding="utf-8").strip().splitlines()[-1])
    assert done_ev["type"] == "done" and "run_id" not in done_ev


def test_stage1_minor_fixes_r1_must_fix_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression tests for all 6 Round 1 MUST-FIX findings."""
    from provrun import LocalProcessOrchestrator, ResolvedImageContext

    # MF-1: _MAX_STREAM_SEQ advances _next_seq past int64 max instead of clamping/duplicating
    exec_store = SqliteExecutionStore(tmp_path / "mf1.db")
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-mf1",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "mf1.jsonl"),
        )
    )
    sql_rep = SqliteExecutionReporter(exec_store, event_log_path=tmp_path / "mf1.jsonl")
    assert sql_rep.append_events("exec-mf1", [{"type": "p", "stream_seq": _MAX_STREAM_SEQ}]) == 1
    with pytest.raises(RunSettingError, match="int64 range"):
        sql_rep.append_events("exec-mf1", [{"type": "p"}])

    http_rep = HttpExecutionClient(
        "http://127.0.0.1:8000",
        "tok",
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"accepted": 1})),
    )
    try:
        assert http_rep.append_events("exec-mf1", [{"type": "p", "seq": _MAX_STREAM_SEQ}]) == 1
        with pytest.raises(RunSettingError, match="int64 range"):
            http_rep.append_events("exec-mf1", [{"type": "p"}])
    finally:
        http_rep.close()

    # MF-2: run_container_worker normalizes mode="STRICT" for user="0:0" and dirty=True
    cat, _ = _make_catalog(tmp_path / "mf2_cat")
    ev_store = SqliteStore(tmp_path / "mf2_ev.db", create=True)
    ctx = RunContext.open(
        catalog=cat,
        store=ev_store,
        runs_root=tmp_path / "mf2_runs",
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
        resolver=ProvcatResolver(cat),
    )
    in_d, out_d, scr_d = tmp_path / "mf2_in", tmp_path / "mf2_out", tmp_path / "mf2_scr"
    for d in (in_d, out_d, scr_d):
        d.mkdir()
    run_sp = RunSpec(ctx.run_id, [], in_d, out_d, scr_d)
    cm = CodeManifest(
        kind="workflow",
        name="w",
        source=CodeSource(repo="code://acme/fin/dev/w", commit="a" * 40),
        container=ContainerRuntime(image="python@sha256:" + "1" * 64, entrypoint=("python", "w.py")),
    )
    bad_root_ctx = ResolvedImageContext(
        image_resolved_ref="python@sha256:" + "1" * 64,
        image_id="sha256:" + "2" * 64,
        image_source_kind="registry",
        image_digest="sha256:" + "1" * 64,
        user="0:0",
        attestation_kind="mounted_source",
        attestation_verified=True,
    )
    with pytest.raises(RunSettingError, match="root user"):
        asyncio.run(
            run_container_worker(
                ctx=ctx,
                run=run_sp,
                manifest=cm,
                request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                resolved_image=bad_root_ctx,
                mode="  STRICT  ",
            )
        )
    ok_user_ctx = ResolvedImageContext(
        image_resolved_ref="python@sha256:" + "1" * 64,
        image_id="sha256:" + "2" * 64,
        image_source_kind="registry",
        image_digest="sha256:" + "1" * 64,
        user="1000:1000",
        attestation_kind="mounted_source",
        attestation_verified=True,
    )
    with pytest.raises(RunSettingError, match="dirty local code"):
        asyncio.run(
            run_container_worker(
                ctx=ctx,
                run=run_sp,
                manifest=cm,
                request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                resolved_image=ok_user_ctx,
                code_dir=tmp_path,
                dirty=True,
                mode="STRICT",
            )
        )

    # MF-3: hunk body lines starting with '--- ' or '+++ ' without trailing newline keep '\ No newline at end of file'
    b3, w3, o3 = tmp_path / "mf3_b", tmp_path / "mf3_w", tmp_path / "mf3_o"
    for d in (b3, w3, o3):
        d.mkdir()
    (b3 / "del.txt").write_text("-- divider", encoding="utf-8")
    (w3 / "add.txt").write_text("++ heading", encoding="utf-8")
    p3 = generate_workspace_patch(w3, output_dir=o3, baseline_dir=b3)
    body3 = p3.read_text(encoding="utf-8")
    assert "--- divider\n\\ No newline at end of file\n" in body3
    assert "+++ heading\n\\ No newline at end of file\n" in body3

    # MF-4: LocalProcessOrchestrator.cancel still delivers SIGTERM and cleans _cancelling if mark_cancel_requested fails
    orch = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "mf4_work")
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-mf4",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
        )
    )
    killed: list[tuple[int, int]] = []

    class _FakeSubproc:
        pid = 999999
        returncode: int | None = None

        async def wait(self) -> int:
            self.returncode = -15
            return -15

    orch._procs["exec-mf4"] = _FakeSubproc()  # type: ignore[assignment]
    with monkeypatch.context() as mp:
        mp.setattr(
            exec_store,
            "mark_cancel_requested",
            lambda _eid: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")),
        )
        mp.setattr("provrun.orchestrator.os.killpg", lambda pid, sig: killed.append((pid, int(sig))))
        asyncio.run(orch.cancel("exec-mf4"))
    assert killed == [(999999, int(signal.SIGTERM))]
    assert "exec-mf4" not in orch._cancelling

    # MF-5: authenticate_worker_token re-raises transient lock OperationalError instead of returning "unauthorized"
    with monkeypatch.context() as mp:
        mp.setattr(
            exec_store,
            "_connect",
            lambda readonly=False: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")),
        )
        with pytest.raises(sqlite3.OperationalError, match="database is locked"):
            exec_store.authenticate_worker_token("exec-mf1", "some-token")

    # R2 MF-1: rejected batch must NOT mutate _next_seq (both SqliteExecutionReporter & HttpExecutionClient)
    sql_rep_r2 = SqliteExecutionReporter(exec_store, event_log_path=tmp_path / "mf1.jsonl")
    with pytest.raises(RunSettingError, match="int64 range"):
        sql_rep_r2.append_events("exec-mf1", [{"type": "a", "stream_seq": _MAX_STREAM_SEQ}, {"type": "b", "seq": -1}])
    assert sql_rep_r2._next_seq == 1
    assert sql_rep_r2.append_events("exec-mf1", [{"type": "after_reject"}]) == 1

    http_rep_r2 = HttpExecutionClient(
        "http://127.0.0.1:8000",
        "tok",
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"accepted": 1})),
    )
    try:
        with pytest.raises(RunSettingError, match="int64 range"):
            http_rep_r2.append_events(
                "exec-mf1", [{"type": "a", "stream_seq": _MAX_STREAM_SEQ}, {"type": "b", "seq": -1}]
            )
        assert http_rep_r2._next_seq == 1
        assert http_rep_r2.append_events("exec-mf1", [{"type": "after_reject"}]) == 1
    finally:
        http_rep_r2.close()

    # R2 MF-2: HTTP POST /heartbeat cannot overwrite host-recorded pid:<real> or spoof pid_start_ticks
    exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-r2-pid",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            external_ref="pid:12345",
            metadata={"pid_start_ticks": 999},
            event_log_path=str(tmp_path / "r2pid.jsonl"),
        )
    )
    tok_r2 = exec_store.mint_worker_token("exec-r2-pid")
    _, cfg_r2 = _make_catalog(tmp_path / "r2_cat")
    ev_r2_db = tmp_path / "r2_ev.db"
    ev_r2_store = SqliteStore(ev_r2_db, create=True)
    sup_r2 = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "r2_sup",
        catalog_config=str(cfg_r2),
        evidence_db=ev_r2_db,
        runs_root=tmp_path / "r2_runs",
    )
    app_r2 = create_app(
        auth_provider=_StaticAuth(),
        catalog_source=YamlConfig(cfg_r2),
        evidence_store=ev_r2_store,
        job_supervisor=sup_r2,
    )
    tc_r2 = TestClient(app_r2)
    r_hb_spoof = tc_r2.post(
        "/api/v1/internal/executions/exec-r2-pid/heartbeat",
        json={"external_ref": f"pid:{os.getpid()}"},
        headers={"Authorization": f"Bearer {tok_r2}"},
    )
    assert r_hb_spoof.status_code == 200
    h_after = exec_store.get("exec-r2-pid")
    assert h_after is not None and h_after.external_ref == "pid:12345"
    assert h_after.metadata.get("pid_start_ticks") == 999

    # R3 MF-1: HTTP POST /heartbeat also cannot erase a host-recorded pid:<real> with a non-pid string
    r_hb_erase = tc_r2.post(
        "/api/v1/internal/executions/exec-r2-pid/heartbeat",
        json={"external_ref": "remote:spoof"},
        headers={"Authorization": f"Bearer {tok_r2}"},
    )
    assert r_hb_erase.status_code == 200
    h_after_erase = exec_store.get("exec-r2-pid")
    assert h_after_erase is not None and h_after_erase.external_ref == "pid:12345"
    assert h_after_erase.metadata.get("pid_start_ticks") == 999

    # MF-6: 100 GiB sparse file in /workspace completes instantly without hashing 100 GiB
    w6, o6 = tmp_path / "mf6_w", tmp_path / "mf6_o"
    w6.mkdir()
    o6.mkdir()
    sparse_f = w6 / "huge_sparse.bin"
    with sparse_f.open("wb") as fh:
        fh.truncate(100 * 1024 * 1024 * 1024)
    t0 = time.monotonic()
    p6 = generate_workspace_patch(w6, output_dir=o6)
    elapsed = time.monotonic() - t0
    assert elapsed < 2.0
    assert "# binary or oversized file added: huge_sparse.bin" in p6.read_text(encoding="utf-8")


def test_stage1_minor_fixes_full_branch_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover every remaining defensive branch across docker_orchestrator, mcp_gateway, spec, and outputs."""
    from provrun.models import ModelEndpoint
    from provrun.outputs import _classify_and_hash_fd, _format_unified_diff_lines, _scan_dir_for_patch

    # 1. docker_orchestrator.py: _chmod_tree_no_symlinks lstat OSError on subdir & file (L901-902, 912-913),
    # and run_container_worker broker_token short write (L1281).
    ct = tmp_path / "ct_err"
    ct.mkdir()
    (ct / "sub").mkdir()
    (ct / "f.txt").write_text("x", encoding="utf-8")
    orig_lstat = os.lstat

    def _lstat_boom(p: Any, *a: Any, **k: Any) -> Any:
        name = Path(p).name
        if name in ("sub", "f.txt"):
            raise OSError("vanished")
        return orig_lstat(p, *a, **k)

    with monkeypatch.context() as mp:
        mp.setattr("provrun.docker_orchestrator.os.lstat", _lstat_boom)
        _chmod_tree_no_symlinks(ct, dir_mode=0o755, file_mode=0o644)

    cat, _ = _make_catalog(tmp_path / "cov_cat")
    ev_store = SqliteStore(tmp_path / "cov_ev.db", create=True)
    ctx = RunContext.open(
        catalog=cat,
        store=ev_store,
        runs_root=tmp_path / "cov_runs",
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
        resolver=ProvcatResolver(cat),
    )
    in_d, out_d, scr_d = tmp_path / "c_in", tmp_path / "c_out", tmp_path / "c_scr"
    for d in (in_d, out_d, scr_d):
        d.mkdir()
    cm = CodeManifest(
        kind="workflow",
        name="w",
        source=CodeSource(repo="code://acme/fin/dev/w", commit="a" * 40),
        container=ContainerRuntime(image="python:3.12-slim", entrypoint=("python", "w.py")),
    )
    tools_ok = stage_tools_bin(tmp_path / "c_tools")
    r_sw = RunSpec(ctx.run_id, [], in_d, out_d, scr_d, tools_bin_dir=tools_ok, broker_token="tok-short")
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.docker_orchestrator.probe_docker",
            lambda **_k: DockerProbeResult(ok=True, binary="docker", version="27.0"),
        )
        orig_write = os.write
        mp.setattr(
            "provrun.docker_orchestrator.os.write",
            lambda fd, buf: 0 if bytes(buf) == b"tok-short" else orig_write(fd, buf),
        )
        with pytest.raises(OSError, match="short write"):
            asyncio.run(
                run_container_worker(
                    ctx=ctx,
                    run=r_sw,
                    manifest=cm,
                    request=WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                    code_dir=tmp_path,
                )
            )

    # 2. mcp_gateway.py: auth-file mid-read >64KiB (L2339), Anthropic SSE cache_creation_input_tokens (L2545),
    # and raw '#' fragment in HTTP request target (L2794).
    grow_auth = tmp_path / "grow_auth"
    grow_auth.write_text("small", encoding="utf-8")

    class _GrowSecrets(SecretsManager):
        def supports(self, ref: str) -> bool:
            return True

        def resolve(self, ref: str, *, target_env: str | None = None, ttl_seconds: int = 300) -> SecretLease:
            if ref == "auth-file:GROW":
                return SecretLease(lease_id="lg", ref=ref, scheme="auth-file", mount_paths=((grow_auth, "/x"),))
            return SecretLease(lease_id="la", ref=ref, scheme="env", env_vars={"LLM_PROXY_API_KEY": "sk-ant"})

        def revoke(self, lease: SecretLease) -> None:
            return None

    # Minimal loopback Anthropic SSE server returning cache_creation_input_tokens
    sse_payload = (
        b"event: message_start\n"
        b'data: {"type":"message_start","message":{"usage":'
        b'{"input_tokens":10,"cache_creation_input_tokens":7,"output_tokens":1}}}\n\n'
        b"event: message_delta\n"
        b'data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}\n\n'
    )
    import http.server

    class _AntHandler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            n = int(self.headers.get("Content-Length") or "0")
            if n:
                self.rfile.read(n)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(sse_payload)))
            self.end_headers()
            self.wfile.write(sse_payload)

        def log_message(self, _fmt: str, *_args: object) -> None:
            return None

    ant_srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _AntHandler)
    ant_port = ant_srv.server_address[1]
    ant_thread = threading.Thread(target=ant_srv.serve_forever, daemon=True)
    ant_thread.start()
    m_grow = ModelManifest(
        provider="openai",
        pinned_model_id="gpt-grow",
        backend="litellm",
        endpoint=ModelEndpoint(
            kind="direct", base_url=f"http://127.0.0.1:{ant_port}/v1", credential_ref="auth-file:GROW"
        ),
        uri="model://acme/fin/dev/grow",
    )
    m_ant = ModelManifest(
        provider="anthropic",
        pinned_model_id="claude-sonnet",
        backend="litellm",
        endpoint=ModelEndpoint(kind="direct", base_url=f"http://127.0.0.1:{ant_port}", credential_ref="env:ANT_KEY"),
        uri="model://acme/fin/dev/ant",
    )
    gw = BrokerGateway(allow_http_loopback=True)
    sm_g = _GrowSecrets()
    sess = gw.register_session(
        "exec-cov-gw",
        ctx=ctx,
        broker=ResourceBroker([], physical_schemes=cat.stores.keys(), secrets_manager=sm_g),
        servers={},
        allowed_model_manifests=[m_grow, m_ant],
        secrets_manager=sm_g,
    )
    sock_p = tmp_path / "cov_gw.sock"
    srv = BrokerGatewayServer(gw, unix_socket=sock_p)
    srv.start()
    try:
        # Raw '#' fragment over UDS returns 404 (L2794)
        raw_s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        raw_s.connect(str(sock_p))
        raw_s.sendall(
            f"GET /api/v1/broker/exec-cov-gw/tools#frag HTTP/1.1\r\n"
            f"Host: broker\r\nAuthorization: Bearer {sess.bearer_token}\r\nConnection: close\r\n\r\n".encode("ascii")
        )
        raw_resp = raw_s.recv(4096)
        raw_s.close()
        assert b"404" in raw_resp.splitlines()[0]

        transport = httpx.HTTPTransport(uds=str(sock_p))
        with httpx.Client(transport=transport, base_url="http://broker") as client:
            h_auth = {"Authorization": f"Bearer {sess.bearer_token}"}
            # Anthropic SSE with cache_creation_input_tokens (L2545)
            r_ant = client.post(
                "/api/v1/broker/exec-cov-gw/llm/anthropic/v1/messages",
                json={"model": "claude-sonnet", "stream": True, "messages": []},
                headers={"x-api-key": sess.bearer_token},
            )
            assert r_ant.status_code == 200

            # Auth-file growing past 65536 bytes mid-read (L2339)
            orig_read = os.read
            reads = {"n": 0}

            def _big_read(fd: int, size: int) -> bytes:
                if size == 4096:
                    reads["n"] += 1
                    return b"a" * 4096 if reads["n"] <= 18 else b""
                return orig_read(fd, size)

            with monkeypatch.context() as mp:
                mp.setattr("provrun.mcp_gateway.os.read", _big_read)
                r_grow = client.post(
                    "/api/v1/broker/exec-cov-gw/llm/openai/v1/chat/completions",
                    json={"model": "gpt-grow", "messages": []},
                    headers=h_auth,
                )
            assert r_grow.status_code == 502 and "exceeds size limit" in r_grow.text
    finally:
        srv.close()
        ant_srv.shutdown()
        ant_srv.server_close()
        ant_thread.join(timeout=2.0)

    # 3. spec.py L559: build_rerun_spec picks up staged_ws_pinned from store.inputs(rid) when event_ws_pinned is None
    rid_sp = "run-spec-cov-1"
    w_sp = ev_store.open_run(rid_sp, tmp_path / "sp_runs" / rid_sp)
    w_sp.append(
        json.dumps(
            {
                "run_id": rid_sp,
                "seq": 0,
                "time": "2026-12-18T00:00:00Z",
                "type": "run_created",
                "component": "test",
                "actor": "alice",
                "data": {
                    "org": "acme",
                    "domain": "fin",
                    "env": "dev",
                    "agent": "a",
                    "backend": "litellm",
                    "spec": {
                        "name": "a",
                        "backend": "litellm",
                        "model": "gpt-4o-mini",
                        "prompt": "hi",
                        "workspace_uri": "data://acme/fin/dev/ws",
                    },
                },
            }
        )
    )
    w_sp.close()
    with monkeypatch.context() as mp:
        mp.setattr(
            ev_store,
            "inputs",
            lambda _rid: [
                {"agent_path": "/workspace", "role": "workspace", "pinned": "data://acme/fin/dev/ws?at=commit:z"}
            ],
        )
        rr_sp = build_rerun_spec(ev_store, rid_sp)
    assert rr_sp["agent"]["workspace_uri"] == "data://acme/fin/dev/ws?at=commit:z"

    # 4. outputs.py remaining defensive branches
    # L218: mid-read exceeds hash_cap
    f_cap = tmp_path / "cap.bin"
    f_cap.write_bytes(b"a" * 32)
    with monkeypatch.context() as mp:
        mp.setattr("provrun.outputs._MAX_OVERSIZED_HASH_BYTES", 8)
        fd_cap = os.open(str(f_cap), os.O_RDONLY)
        try:
            assert _classify_and_hash_fd(fd_cap, initial_size=0, max_file_bytes=4) == ("oversized", None)
        finally:
            os.close(fd_cap)

    # L269: _format_unified_diff_lines header without trailing newline
    assert _format_unified_diff_lines(["--- a/x", "+++ b/x", "@@ -1 +1 @@", "+hi"]) == [
        "--- a/x\n",
        "+++ b/x\n",
        "@@ -1 +1 @@\n",
        "+hi\n\\ No newline at end of file\n",
    ]

    # _scan_dir_for_patch OSError/RuntimeError branches (allow_unsafe_notes True & False)
    sd = tmp_path / "scan_d"
    sd.mkdir()
    (sd / "sub_a").mkdir()
    (sd / "link_d").symlink_to(tmp_path)
    (sd / "file_a.txt").write_text("hi", encoding="utf-8")
    (sd / "link_f").symlink_to(sd / "file_a.txt")

    sd_dir_only = tmp_path / "scan_d_only"
    sd_dir_only.mkdir()
    (sd_dir_only / "sub_a").mkdir()

    # lstat OSError on dir & file (L311-315, L352-356)
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.outputs.os.lstat",
            lambda p, *a, **k: (
                (_ for _ in ()).throw(OSError("lstat fail"))
                if Path(p).name in ("sub_a", "file_a.txt")
                else orig_lstat(p, *a, **k)
            ),
        )
        _, notes_l = _scan_dir_for_patch(sd, label="ws", max_file_bytes=64, allow_unsafe_notes=True)
        assert any("omitted unreadable entry: sub_a" in n for n in notes_l)
        assert any("omitted unreadable entry: file_a.txt" in n for n in notes_l)
        with pytest.raises(ProvrunError, match="unreadable"):
            _scan_dir_for_patch(sd_dir_only, label="base", max_file_bytes=64, allow_unsafe_notes=False)

    sd_file_only = tmp_path / "scan_f_only"
    sd_file_only.mkdir()
    (sd_file_only / "file_a.txt").write_text("hi", encoding="utf-8")
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.outputs.os.lstat",
            lambda p, *a, **k: (
                (_ for _ in ()).throw(OSError("lstat fail")) if Path(p).name == "file_a.txt" else orig_lstat(p, *a, **k)
            ),
        )
        with pytest.raises(ProvrunError, match="unreadable"):
            _scan_dir_for_patch(sd_file_only, label="base", max_file_bytes=64, allow_unsafe_notes=False)

    # readlink OSError on symlink dir & symlink file (L320-321, L361-362)
    with monkeypatch.context() as mp:
        mp.setattr("provrun.outputs.os.readlink", lambda _p: (_ for _ in ()).throw(OSError("readlink fail")))
        _, notes_rl = _scan_dir_for_patch(sd, label="ws", max_file_bytes=64, allow_unsafe_notes=True)
        assert any("omitted unreadable symlink: link_d" in n for n in notes_rl)
        assert any("omitted unreadable symlink: link_f" in n for n in notes_rl)

    # dpath.resolve() RuntimeError on subdir (L337-341)
    orig_res = Path.resolve
    with monkeypatch.context() as mp:
        mp.setattr(
            Path,
            "resolve",
            lambda self, *a, **k: (
                (_ for _ in ()).throw(RuntimeError("loop")) if self.name == "sub_a" else orig_res(self, *a, **k)
            ),
        )
        _, notes_r = _scan_dir_for_patch(sd_dir_only, label="ws", max_file_bytes=64, allow_unsafe_notes=True)
        assert any("omitted unreadable entry: sub_a" in n for n in notes_r)
        with pytest.raises(ProvrunError, match="cannot be resolved"):
            _scan_dir_for_patch(sd_dir_only, label="base", max_file_bytes=64, allow_unsafe_notes=False)

    # _classify_and_hash_fd OSError (L386-390)
    with monkeypatch.context() as mp:
        mp.setattr(
            "provrun.outputs._classify_and_hash_fd",
            lambda *_a, **_k: (_ for _ in ()).throw(OSError("io fail")),
        )
        _, notes_io = _scan_dir_for_patch(sd_file_only, label="ws", max_file_bytes=64, allow_unsafe_notes=True)
        assert any("omitted unreadable entry: file_a.txt" in n for n in notes_io)
        with pytest.raises(OSError, match="io fail"):
            _scan_dir_for_patch(sd_file_only, label="base", max_file_bytes=64, allow_unsafe_notes=False)

    # generate_workspace_patch: ws_notes truncation break (L452), modified/added/deleted _read_text_lines_for_diff None
    # (L477, L492, L511), and mid-diff truncation break on modified (L484) & deleted (L517) + already-truncated (L441)
    b_p, w_p = tmp_path / "gp_b", tmp_path / "gp_w"
    b_p.mkdir()
    w_p.mkdir()
    (b_p / "mod.txt").write_text("line1\nline2\nline3\n", encoding="utf-8")
    (w_p / "mod.txt").write_text("LINE1\nLINE2\nLINE3\n", encoding="utf-8")
    (w_p / "add.txt").write_text("added\n", encoding="utf-8")
    (b_p / "del.txt").write_text("deleted1\ndeleted2\ndeleted3\n", encoding="utf-8")

    o_none = tmp_path / "gp_o_none"
    o_none.mkdir()
    with monkeypatch.context() as mp:
        mp.setattr("provrun.outputs._read_text_lines_for_diff", lambda *_a, **_k: None)
        p_none = generate_workspace_patch(w_p, output_dir=o_none, baseline_dir=b_p)
    body_none = p_none.read_text(encoding="utf-8")
    assert "# binary or oversized file modified: mod.txt" in body_none
    assert "# binary or oversized file added: add.txt" in body_none
    assert "# binary or oversized file deleted: del.txt" in body_none

    # Truncate during modified diff (L484) — modified-only directory so add.txt does not truncate first
    b_mod, w_mod, o_tm = tmp_path / "gp_bm", tmp_path / "gp_wm", tmp_path / "gp_o_tm"
    for d in (b_mod, w_mod, o_tm):
        d.mkdir()
    (b_mod / "mod.txt").write_text("line1\nline2\nline3\n", encoding="utf-8")
    (w_mod / "mod.txt").write_text("LINE1\nLINE2\nLINE3\n", encoding="utf-8")
    generate_workspace_patch(w_mod, output_dir=o_tm, baseline_dir=b_mod, max_patch_bytes=20)

    # Truncate during deleted diff (L517)
    b_del, w_del, o_td = tmp_path / "gp_bd", tmp_path / "gp_wd", tmp_path / "gp_otd"
    for d in (b_del, w_del, o_td):
        d.mkdir()
    (b_del / "only_del.txt").write_text("alpha\nbeta\ngamma\ndelta\n", encoding="utf-8")
    generate_workspace_patch(w_del, output_dir=o_td, baseline_dir=b_del, max_patch_bytes=20)

    # Truncate during ws_notes loop (L452) and hit L441 (already truncated)
    w_notes, o_tn = tmp_path / "gp_wn", tmp_path / "gp_otn"
    w_notes.mkdir()
    o_tn.mkdir()
    (w_notes / "s1").symlink_to("/tmp/x1")
    (w_notes / "s2").symlink_to("/tmp/x2")
    generate_workspace_patch(w_notes, output_dir=o_tn, max_patch_bytes=5)
