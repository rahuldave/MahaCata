"""Tests for PR 1.5A /tools capability bus projection and runtime_inventory.json."""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import io
import json
import os
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from provcat import McpManifest
from provevi import FileStore, SqliteStore, read_events, verify_run
from provrun import (
    AgentSpec,
    BrokerGateway,
    BrokerGatewayServer,
    BuiltinMcpHandler,
    CodeManifest,
    CodeSource,
    ContainerRuntime,
    LocalBindStager,
    LocalUvRuntime,
    Outputter,
    ProvcatResolver,
    ProvrunError,
    ResourceBroker,
    RunContext,
    RunSettingError,
    StubBroker,
    WorkflowBackend,
    build_bwrap_command,
    build_docker_inventory_probe_command,
    build_docker_run_command,
    build_runtime_inventory,
    build_sandbox_exec_command,
    code_pkg_inventory_section,
    collect_docker_inventory_facts,
    image_inventory_section,
    inspect_docker_image_facts,
    inspect_local_runtime_facts,
    inventory_cache_path,
    llm_query_main,
    mcp_call_main,
    read_cached_docker_facts,
    run_agent,
    run_container_worker,
    stage_tools_root,
    write_cached_docker_facts,
)
from provrun.docker_orchestrator import build_docker_sidecar_command
from provrun.image_resolver import ResolvedImageContext
from provrun.mcp_cli import broker_http_request
from provrun.worker_protocol import WorkerRequest


class _DemoBuiltin(BuiltinMcpHandler):
    def list_tools(self, session: Any, manifest: McpManifest) -> list[dict[str, Any]]:
        return [
            {"name": "query", "description": "Run a demo query", "inputSchema": {"type": "object"}},
            {"name": "big_blob", "description": "Return a large payload"},
        ]

    def call_tool(
        self, session: Any, manifest: McpManifest, tool_name: str, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        if tool_name == "big_blob":
            return {"data": "x" * 2048, "echo": arguments}
        return {"ok": True, "server": manifest.name, "tool": tool_name, "args": arguments}


def _open_ctx(tmp_path: Path, *, use_sqlite: bool = False, allow: list[str] | None = None):
    store = SqliteStore(tmp_path / "evidence.db") if use_sqlite else FileStore(tmp_path / "runs")
    broker = ResourceBroker(allow=allow, physical_schemes=()) if allow else StubBroker(allow=[], physical_schemes=())
    ctx = RunContext.open(
        org="acme",
        domain="fin",
        env="dev",
        actor="tester",
        broker=broker,
        resolver=ProvcatResolver(None),
        runs_root=tmp_path / "runs",
        store=store,
    )
    return store, broker, ctx


def test_stage_tools_root_collisions_reserved_nofollow_and_manifest(tmp_path: Path) -> None:
    """Verify /tools staging: O_NOFOLLOW, modes, manifest self-exclusion, 128-char slugs, and collision skip."""
    tool_index = {
        "schema_version": 1,
        "servers": [
            {"server": "sql", "server_uri": "mcp://acme/fin/dev/sql"},
            {"server": "SQL", "server_uri": "mcp://acme/fin/prod/SQL"},  # casefold server collision -> skip BOTH
            {"server": "provcat-ro", "server_uri": "mcp://acme/fin/dev/provcat-ro"},
            {"server": "human", "server_uri": "mcp://acme/fin/dev/human"},  # reserved name -> skip
            {"server": "a" * 129, "server_uri": "mcp://acme/fin/dev/long"},  # >128 chars -> skip
        ],
        "tools": [
            {"server": "sql", "server_uri": "mcp://acme/fin/dev/sql", "name": "query"},
            {"server": "SQL", "server_uri": "mcp://acme/fin/prod/SQL", "name": "query"},
            {"server": "provcat-ro", "server_uri": "mcp://acme/fin/dev/provcat-ro", "name": "read_file"},
            # Tool-level casefold collision: BOTH ReadItem and readitem must be skipped!
            {"server": "provcat-ro", "server_uri": "mcp://acme/fin/dev/provcat-ro", "name": "ReadItem"},
            {"server": "provcat-ro", "server_uri": "mcp://acme/fin/dev/provcat-ro", "name": "readitem"},
            {"server": "provcat-ro", "server_uri": "mcp://acme/fin/dev/provcat-ro", "name": "mcp-call"},  # reserved
            {"server": "human", "server_uri": "mcp://acme/fin/dev/human", "name": "ask"},
            {"server": "a" * 129, "server_uri": "mcp://acme/fin/dev/long", "name": "run"},
        ],
    }
    tools_dir, summary = stage_tools_root(tmp_path / "tools", tool_index=tool_index, python_executable=sys.executable)
    assert summary["wrappers"] == ["provcat-ro/read_file"]
    assert not (tools_dir / "bin" / "sql").exists()
    assert not (tools_dir / "bin" / "SQL").exists()
    assert not (tools_dir / "bin" / "provcat-ro" / "ReadItem").exists()
    assert not (tools_dir / "bin" / "provcat-ro" / "readitem").exists()
    assert not (tools_dir / "bin" / "human").exists()

    # Check permissions and manifest.sha256.json self-exclusion
    manifest_p = tools_dir / "manifest.sha256.json"
    manifest_doc = json.loads(manifest_p.read_text(encoding="utf-8"))
    assert "manifest.sha256.json" not in manifest_doc
    assert "index.json" in manifest_doc
    assert "py/provrun_tools.py" in manifest_doc
    assert "bin/provrun-pid1-wait" in manifest_doc
    assert "bin/provrun-turn-exec" in manifest_doc
    assert "bin/llm-query" in manifest_doc
    assert "bin/provcat-ro/read_file" in manifest_doc
    assert hashlib.sha256(manifest_p.read_bytes()).hexdigest() == summary["sha256"]
    for rel, expected_sha in manifest_doc.items():
        actual = hashlib.sha256((tools_dir / rel).read_bytes()).hexdigest()
        assert actual == expected_sha
    assert stat.S_IMODE((tools_dir / "index.json").stat().st_mode) == 0o444
    assert stat.S_IMODE((tools_dir / "py" / "provrun_tools.py").stat().st_mode) == 0o444
    assert stat.S_IMODE((tools_dir / "bin" / "mcp-call").stat().st_mode) == 0o555

    # O_NOFOLLOW rejects symlink root and symlink inside staging tree
    sym_root = tmp_path / "sym_tools"
    sym_root.symlink_to(tmp_path)
    with pytest.raises(ProvrunError, match="symlink"):
        stage_tools_root(sym_root)

    evil_dir = tmp_path / "evil_tools"
    evil_dir.mkdir()
    (evil_dir / "bin").symlink_to(tmp_path)
    with pytest.raises(ProvrunError, match="symlink"):
        stage_tools_root(evil_dir)


def test_tools_cli_wrappers_sdk_and_turn_scripts_e2e(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test mcp-call --save, ANSI wrapper, llm-query, provrun-turn-exec, provrun-pid1-wait, and provrun_tools.py."""
    _, broker, ctx = _open_ctx(tmp_path, allow=["mcp://acme/fin/dev/demo"])
    gw = BrokerGateway(allow_http_loopback=True, builtin_handlers={"demo": _DemoBuiltin()})
    m_srv = McpManifest(name="demo", kind="builtin_mcp", builtin="demo")
    sess = gw.register_session("exec-tools", ctx, broker, {"mcp://acme/fin/dev/demo": m_srv})
    idx = gw.snapshot_tools_index(sess)
    tools_dir, _ = stage_tools_root(tmp_path / "tools", tool_index=idx, python_executable=sys.executable)

    # broker_http_request remains strict when both socket_path and broker_url are passed
    with pytest.raises(ProvrunError, match="not both"):
        broker_http_request("GET", "/x", token="tok", socket_path="/tmp/a.sock", broker_url="http://127.0.0.1:9")

    scratch = tmp_path / "scratch"
    output = tmp_path / "output"
    scratch.mkdir()
    output.mkdir()

    with BrokerGatewayServer(gw, tcp_port=0) as srv:
        assert srv.url is not None
        env = {
            "PATH": f"{tools_dir / 'bin'}:{os.environ.get('PATH', '/usr/bin:/bin')}",
            "PROVRUN_EXECUTION_ID": "exec-tools",
            "PROVRUN_BROKER_URL": srv.url,
            "PROVRUN_BROKER_SOCKET": "/nonexistent/ignored-because-url-wins.sock",
            "PROVRUN_BROKER_TOKEN": sess.bearer_token,
            "PROVRUN_TOOLS_DIR": str(tools_dir),
            "PROVRUN_SCRATCH_DIR": str(scratch),
            "PROVRUN_OUTPUT_DIR": str(output),
        }

        # 1. mcp_call_main --save confined to scratch; rejects '..' and symlink
        out_s = io.StringIO()
        err_s = io.StringIO()
        rc = mcp_call_main(
            ["demo", "query", "--arg", "k=1", "--save", "sub/out.json"], env=env, stdout=out_s, stderr=err_s
        )
        assert rc == 0, err_s.getvalue()
        meta = json.loads(out_s.getvalue())
        assert Path(meta["saved_to"]).is_file()

        err_trav = io.StringIO()
        assert (
            mcp_call_main(["demo", "query", "--save", "../escape.json"], env=env, stdout=io.StringIO(), stderr=err_trav)
            == 1
        )
        assert ".." in err_trav.getvalue()

        sym_dir = scratch / "symdir"
        sym_dir.symlink_to(tmp_path)
        assert (
            mcp_call_main(
                ["demo", "query", "--save", "symdir/x.json"], env=env, stdout=io.StringIO(), stderr=io.StringIO()
            )
            == 1
        )

        # 2. Bounded response cap enforced via PROVRUN_BROKER_MAX_RESPONSE_BYTES
        small_env = {**env, "PROVRUN_BROKER_MAX_RESPONSE_BYTES": "128"}
        err_cap = io.StringIO()
        assert mcp_call_main(["demo", "big_blob"], env=small_env, stdout=io.StringIO(), stderr=err_cap) == 1
        assert "max_response_bytes" in err_cap.getvalue()

        # 3. Standalone ANSI wrapper /tools/bin/demo/query invokes mcp-call cleanly with --save
        proc = subprocess.run(
            [str(tools_dir / "bin" / "demo" / "query"), "--arg", "n=7", "--save", "from_wrapper.json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        saved_meta = json.loads(proc.stdout)
        saved_payload = json.loads(Path(saved_meta["saved_to"]).read_text(encoding="utf-8"))
        assert saved_payload["args"] == {"n": 7}

        # 4. Import staged /tools/py/provrun_tools.py and exercise full SDK
        for k, v in env.items():
            monkeypatch.setenv(k, v)
        spec = importlib.util.spec_from_file_location("provrun_tools_test_mod", tools_dir / "py" / "provrun_tools.py")
        assert spec is not None and spec.loader is not None
        sdk = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, "provrun_tools_test_mod", sdk)
        spec.loader.exec_module(sdk)

        assert len(sdk.mcp.list_tools()) == 2
        assert len(sdk.mcp.search_tools("large")) == 1
        direct_res = sdk.mcp.demo.query(x=42)
        assert direct_res["args"] == {"x": 42}
        # auto_spill_bytes spills to <scratch>/results/<call_id>.json and returns ScratchHandle
        handle = sdk.mcp["demo"]["big_blob"](auto_spill_bytes=100)
        assert isinstance(handle, sdk.ScratchHandle)
        assert Path(handle.path).parent == (scratch / "results").resolve()
        assert handle.bytes > 100
        # save_to into output_dir works; outside path fails
        h_out = sdk.mcp.call("demo", "query", {"ok": True}, save_to=output / "saved.json")
        assert Path(h_out.path) == (output / "saved.json").resolve()
        with pytest.raises(ValueError):
            sdk.mcp.call("demo", "query", {}, save_to="/etc/passwd")
        with pytest.raises(RuntimeError, match="ExecutionStore"):
            sdk.human.ask("clarify?", kind="clarification")
        with pytest.raises(NotImplementedError, match="Stage 3"):
            sdk.agents.spawn("child")

    # 5. provrun-turn-exec timeout (124) & normal exit + provrun-pid1-wait clean SIGTERM
    p_ok = subprocess.run(
        [str(tools_dir / "bin" / "provrun-turn-exec"), "--timeout", "5", "--", sys.executable, "-c", "print('ok')"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert p_ok.returncode == 0 and p_ok.stdout.strip() == "ok"
    p_to = subprocess.run(
        [
            str(tools_dir / "bin" / "provrun-turn-exec"),
            "--timeout",
            "0.2",
            "--",
            sys.executable,
            "-c",
            "import time; time.sleep(5)",
        ],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert p_to.returncode == 124
    pid1 = subprocess.Popen([str(tools_dir / "bin" / "provrun-pid1-wait")])
    time.sleep(0.25)
    pid1.terminate()
    assert pid1.wait(timeout=5) == 0

    # 6. llm_query_main --help and missing prompt validation
    h_out_s = io.StringIO()
    assert llm_query_main(["--help"], env={"PROVRUN_EXECUTION_ID": "e1"}, stdout=h_out_s) == 0
    assert "llm-query" in h_out_s.getvalue()
    assert llm_query_main([], env={"PROVRUN_EXECUTION_ID": "e1"}, stdin=io.StringIO(""), stderr=io.StringIO()) == 1


def test_sandbox_and_docker_builders_tools_dir_and_reserved_mounts(tmp_path: Path) -> None:
    """Verify tools_dir supersedes tools_bin_dir, sets PYTHONPATH=/tools/py, and blocks reserved mounts."""
    tools_dir, _ = stage_tools_root(tmp_path / "tools", python_executable=sys.executable)
    for d in ("code", "in", "out", "scr", "ev"):
        (tmp_path / d).mkdir()
    ev_file = tmp_path / "ev" / "events.ndjson"
    ev_file.write_text("", encoding="utf-8")
    sock = tmp_path / "broker.sock"
    sock.write_text("", encoding="utf-8")

    # bwrap: tools_dir supersedes tools_bin_dir, adds /tools/py to PYTHONPATH, blocks PROVRUN_TOOLS_DIR in extra_env
    bw_cmd = build_bwrap_command(
        entrypoint=("python", "/code/w.py"),
        code_dir=tmp_path / "code",
        input_dir=tmp_path / "in",
        output_dir=tmp_path / "out",
        scratch_dir=tmp_path / "scr",
        events_dir=tmp_path / "ev",
        tools_dir=tools_dir,
        tools_bin_dir=tools_dir / "bin",
        broker_socket_path=sock,
        extra_env={"PROVRUN_TOOLS_DIR": "/evil", "OK_VAR": "1"},
    )
    assert "/tools" in bw_cmd
    assert "/tools/bin" in bw_cmd  # in PATH / PROVRUN_TOOLS_BIN_DIR, NOT double-mounted via --ro-bind
    ro_targets = [bw_cmd[i + 2] for i, tok in enumerate(bw_cmd) if tok == "--ro-bind"]
    assert "/tools" in ro_targets and "/tools/bin" not in ro_targets
    env_pairs = {bw_cmd[i + 1]: bw_cmd[i + 2] for i, tok in enumerate(bw_cmd) if tok == "--setenv"}
    assert env_pairs["PROVRUN_TOOLS_DIR"] == "/tools"
    assert env_pairs["PROVRUN_TOOLS_BIN_DIR"] == "/tools/bin"
    assert "/tools/py" in env_pairs["PYTHONPATH"]
    assert env_pairs["OK_VAR"] == "1"

    # Custom mounts targeting /tools or /run/mahacata are rejected
    with pytest.raises(ProvrunError, match="collides with reserved"):
        build_bwrap_command(
            entrypoint=("python", "/code/w.py"),
            code_dir=tmp_path / "code",
            input_dir=tmp_path / "in",
            output_dir=tmp_path / "out",
            scratch_dir=tmp_path / "scr",
            events_dir=tmp_path / "ev",
            tools_dir=tools_dir,
            agent_tools_dir="/tools/evil",
        )
    with pytest.raises(ProvrunError, match="collides with reserved"):
        build_bwrap_command(
            entrypoint=("python", "/code/w.py"),
            code_dir=tmp_path / "code",
            input_dir=tmp_path / "in",
            output_dir=tmp_path / "out",
            scratch_dir=tmp_path / "scr",
            events_dir=tmp_path / "ev",
            broker_socket_path=sock,
            agent_broker_socket="/run/mahacata/other.sock",
        )

    # macOS sandbox_exec: PROVRUN_TOOLS_DIR and PYTHONPATH=<tools_dir>/py
    sb_cmd, sb_env = build_sandbox_exec_command(
        entrypoint=("python", "w.py"),
        code_dir=tmp_path / "code",
        input_dir=tmp_path / "in",
        output_dir=tmp_path / "out",
        scratch_dir=tmp_path / "scr",
        events_dir=tmp_path / "ev",
        tools_dir=tools_dir,
    )
    assert sb_env["PROVRUN_TOOLS_DIR"] == str(tools_dir.resolve())
    assert str((tools_dir / "py").resolve()) in sb_env["PYTHONPATH"]
    assert str(tools_dir.resolve()) in sb_cmd[2]

    # Docker: tools_dir supersedes tools_bin_dir, sets PYTHONPATH=/tools/py even when code_dir is None
    img = "ghcr.io/example/w@sha256:" + "a" * 64
    dk_cmd = build_docker_run_command(
        image=img,
        entrypoint=("python3", "-c", "print(1)"),
        container_name="w-tools",
        execution_id="exec-1",
        run_id="run-1",
        input_dir=tmp_path / "in",
        output_dir=tmp_path / "out",
        scratch_dir=tmp_path / "scr",
        events_file=ev_file,
        code_dir=None,
        tools_dir=tools_dir,
        tools_bin_dir=tools_dir / "bin",
        wrap_with_relay_exec=True,
    )
    assert f"{tools_dir.resolve()}:/tools:ro" in dk_cmd
    assert not any(":/tools/bin:ro" in tok for tok in dk_cmd)
    assert "PYTHONPATH=/tools/py" in dk_cmd
    assert "PROVRUN_TOOLS_DIR=/tools" in dk_cmd
    assert "PROVRUN_TOOLS_BIN_DIR=/tools/bin" in dk_cmd

    sc_cmd = build_docker_sidecar_command(
        image=img,
        container_name="sc-tools",
        execution_id="exec-1",
        run_id="run-1",
        internal_network_name="mahacata-net-1",
        broker_socket_path=sock,
        tools_dir=tools_dir,
    )
    assert f"{tools_dir.resolve()}:/tools:ro" in sc_cmd
    assert "/tools/bin/provrun-relay-exec" in sc_cmd


def test_runtime_inventory_cache_probe_hardening_and_evidence_verify(tmp_path: Path) -> None:
    """Verify runtime_inventory cache/probe hardening, distroless fallback, and FileStore + SqliteStore verify_run."""
    img_id = "sha256:" + "b" * 64
    cache_root = tmp_path / "inv_cache"

    # Reject non-sha256 image_id and 0:0 root user in strict mode
    with pytest.raises(ProvrunError, match="sha256"):
        inventory_cache_path("ubuntu:latest", cache_root=cache_root)
    with pytest.raises(RunSettingError, match="strict mode forbids"):
        build_docker_inventory_probe_command(img_id, user="0:0", mode="strict")

    probe_argv = build_docker_inventory_probe_command(img_id, user="1000:1000", mode="strict")
    assert "--pull=never" in probe_argv
    assert "--network=none" in probe_argv
    assert "--read-only" in probe_argv
    assert "--cap-drop=ALL" in probe_argv
    assert "--security-opt=no-new-privileges:true" in probe_argv
    assert "--pids-limit=64" in probe_argv
    assert "--memory=256m" in probe_argv
    assert "--user=1000:1000" in probe_argv

    # Fake docker returning probe JSON once; second call hits disk cache (0o600)
    calls_log = tmp_path / "probe_calls.txt"
    fake_docker = tmp_path / "fake-docker"
    fake_docker.write_text(
        f"#!{sys.executable}\n"
        "import json, sys\n"
        "from pathlib import Path\n"
        "args = sys.argv[1:]\n"
        "if args[:1] == ['info']:\n"
        "    print('27.0.0')\n"
        "    sys.exit(0)\n"
        "if args[:2] == ['image', 'inspect']:\n"
        f"    print(json.dumps([{{'Id': {img_id!r}, 'RepoDigests': [args[2]]}}]))\n"
        "    sys.exit(0)\n"
        "if args[:1] == ['run'] and '--entrypoint' in args and args[args.index('--entrypoint') + 1] == '/bin/sh':\n"
        f"    with open({str(calls_log)!r}, 'a') as fh: fh.write('probe\\n')\n"
        "    print(json.dumps({'os': 'linux', 'arch': 'x86_64', "
        "'interpreters': {'python3': '3.12.5', 'bash': '5.2', 'node': None}, "
        "'packages': [{'ecosystem': 'python', 'name': 'duckdb', 'version': '1.1.0'}], "
        "'path_executables': ['bash', 'python3']}))\n"
        "    sys.exit(0)\n"
        "if args[:1] == ['run']:\n"
        "    for i, t in enumerate(args):\n"
        "        if t == '-v' and i + 1 < len(args):\n"
        "            h, c = args[i + 1].split(':', 2)[:2]\n"
        "            if c == '/output':\n"
        "                Path(h, 'response.txt').write_text('container-ok', encoding='utf-8')\n"
        "    sys.exit(0)\n",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)

    facts1 = inspect_docker_image_facts(
        img_id, user="1000:1000", mode="strict", docker_bin=str(fake_docker), cache_root=cache_root
    )
    facts2 = inspect_docker_image_facts(
        img_id, user="1000:1000", mode="strict", docker_bin=str(fake_docker), cache_root=cache_root
    )
    assert facts1 == facts2
    assert calls_log.read_text().splitlines() == ["probe"]  # cached on 2nd call!
    cpath = inventory_cache_path(img_id, cache_root=cache_root)
    assert stat.S_IMODE(cpath.stat().st_mode) == 0o600

    # Symlink cache entry rejected via O_NOFOLLOW
    cpath.unlink()
    cpath.symlink_to(tmp_path)
    with pytest.raises(ProvrunError, match="symlink"):
        read_cached_docker_facts(img_id, cache_root=cache_root)
    cpath.unlink()
    write_cached_docker_facts(img_id, facts1, cache_root=cache_root)
    assert read_cached_docker_facts(img_id, cache_root=cache_root) == facts1

    # Output cap breach (> max_output_bytes) raises ProvrunError
    img_id_big = "sha256:" + "c" * 64
    noisy_docker = tmp_path / "noisy-docker"
    noisy_docker.write_text(f"#!{sys.executable}\nprint('x' * 5000)\n", encoding="utf-8")
    noisy_docker.chmod(0o755)
    with pytest.raises(ProvrunError, match="exceeded"):
        inspect_docker_image_facts(
            img_id_big, user="1000:1000", docker_bin=str(noisy_docker), cache_root=cache_root, max_output_bytes=1024
        )

    # Distroless fallback returns schema-valid minimal facts without caching
    fail_docker = tmp_path / "fail-docker"
    fail_docker.write_text(f"#!{sys.executable}\nimport sys; sys.exit(127)\n", encoding="utf-8")
    fail_docker.chmod(0o755)
    fb = collect_docker_inventory_facts(
        img_id_big, user="1000:1000", docker_bin=str(fail_docker), cache_root=cache_root
    )
    assert fb["os"] == "linux" and fb["packages"] == []
    assert read_cached_docker_facts(img_id_big, cache_root=cache_root) is None

    # Local runtime facts + build_runtime_inventory schema check
    local_facts = inspect_local_runtime_facts()
    assert local_facts["interpreters"]["python3"] is not None
    inv, inv_sha = build_runtime_inventory(
        runtime_kind="docker",
        facts=facts1,
        image=image_inventory_section(uri="image://acme/fin/dev/worker", digest="sha256:" + "d" * 64, image_id=img_id),
        code_pkg=code_pkg_inventory_section(
            CodeManifest(
                name="w",
                kind="workflow",
                source=CodeSource(repo="code://acme/w", commit="a" * 40),
                local_uv=LocalUvRuntime(entrypoint=("python", "w.py")),
            )
        ),
        tools_manifest=None,
    )
    assert inv["schema_version"] == 1 and inv["tools_manifest"] is None and inv["scanners"] == []
    assert len(inv_sha) == 64

    # Direct run_container_worker() emits sandbox_started with payload & verifies on BOTH FileStore and SqliteStore!
    for use_sqlite in (False, True):
        sub = tmp_path / ("sql_run" if use_sqlite else "file_run")
        sub.mkdir()
        store, _, ctx = _open_ctx(sub, use_sqlite=use_sqlite)
        run = LocalBindStager().stage(ctx, [])
        cm = CodeManifest(
            name="demo-ct",
            kind="workflow",
            source=CodeSource(repo="code://acme/w", commit="a" * 40),
            container=ContainerRuntime(
                image="ghcr.io/acme/w@sha256:" + "e" * 64,
                entrypoint=("python3", "-c", "print(1)"),
                user="1000:1000",
                attestation="mounted_source",
            ),
        )
        res_ctx = ResolvedImageContext(
            image_resolved_ref="ghcr.io/acme/w@sha256:" + "e" * 64,
            image_id=img_id,
            image_digest="sha256:" + "e" * 64,
            user="1000:1000",
            attestation_kind="mounted_source",
        )
        wres = asyncio.run(
            run_container_worker(
                ctx,
                run,
                WorkerRequest(run_id=ctx.run_id, prompt="hi"),
                manifest=cm,
                docker_bin=str(fake_docker),
                resolved_image=res_ctx,
            )
        )
        assert wres.text == "container-ok"
        Outputter().collect(ctx, run)
        ctx.finish(None)
        ev_list = read_events(ctx.folder / "evidence")
        sb = next(e for e in ev_list if e.type == "sandbox_started")
        assert sb.payload == sb.data["runtime_inventory_sha256"]
        assert sb.data["runtime_inventory_sha256"] == run.runtime_inventory_sha256
        report = verify_run(ctx.folder, store=store)
        assert report.ok, report.problems

    # Local code+pkg run_agent attaches local runtime_inventory on sandbox_started with tools_manifest=None
    code_dir = tmp_path / "local_code"
    code_dir.mkdir()
    (code_dir / "code.yaml").write_text(
        "api_version: provrun.code/v1\n"
        "name: local-demo\n"
        "kind: workflow\n"
        "source:\n"
        "  repo: code://acme/demo\n"
        "  commit: " + "a" * 40 + "\n"
        "runtime:\n"
        "  local_uv:\n"
        "    entrypoint: [python, worker.py]\n",
        encoding="utf-8",
    )
    (code_dir / "worker.py").write_text(
        "import os; from pathlib import Path\n"
        "Path(os.environ['PROVRUN_OUTPUT_DIR'], 'response.txt').write_text('local-ok', encoding='utf-8')\n",
        encoding="utf-8",
    )
    out_local = asyncio.run(
        run_agent(
            AgentSpec(name="local-inv", backend="workflow", model="unused", prompt="hi", settings={"sandbox": "none"}),
            catalog=None,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=tmp_path / "local_runs",
            code_dir=code_dir,
            backend=WorkflowBackend(),
        )
    )
    assert out_local.status == "completed", out_local.error
    sb_local = next(e for e in read_events(out_local.folder / "evidence") if e.type == "sandbox_started")
    assert sb_local.payload == sb_local.data["runtime_inventory_sha256"]
    assert verify_run(out_local.folder, store=FileStore(tmp_path / "local_runs")).ok


def test_tools_cli_stager_runner_and_inventory_edge_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover edge branches across mcp_cli, stagers, sandbox_uv, docker_orchestrator, runner, and inventory."""
    from types import SimpleNamespace

    from provrun.mcp_cli import _max_response_bytes_from_env, _safe_save_payload
    from provrun.runtime_inventory import default_inventory_cache_root

    # 1. mcp_cli edge cases: env limit, safe save, HTTP helper, llm_query_main, stage_tools_root
    assert _max_response_bytes_from_env({"PROVRUN_BROKER_MAX_RESPONSE_BYTES": "not-an-int"}) == 4 * 1024 * 1024
    scratch = tmp_path / "sc"
    output = tmp_path / "ou"
    scratch.mkdir()
    output.mkdir()
    save_env = {"PROVRUN_SCRATCH_DIR": str(scratch), "PROVRUN_OUTPUT_DIR": str(output)}
    meta_abs = _safe_save_payload(str(output / "abs.json"), b"{}", env=save_env)
    assert Path(meta_abs["saved_to"]).is_file()
    with pytest.raises(ProvrunError, match="cannot create"):
        _safe_save_payload(str(output / "abs.json"), b"{}", env=save_env)  # O_EXCL collision
    with pytest.raises(ProvrunError, match="stay inside"):
        _safe_save_payload("/etc/hosts", b"{}", env=save_env)
    with pytest.raises(ProvrunError, match="must name a file"):
        _safe_save_payload(".", b"{}", env=save_env)
    bad_root = tmp_path / "not_a_dir"
    bad_root.write_text("x", encoding="utf-8")
    with pytest.raises(ProvrunError, match="cannot open save root"):
        _safe_save_payload(
            "a.json", b"{}", env={"PROVRUN_SCRATCH_DIR": str(bad_root), "PROVRUN_OUTPUT_DIR": str(output)}
        )
    with pytest.raises(ProvrunError, match="max_response_bytes"):
        broker_http_request("GET", "/x", token="tok", broker_url="http://127.0.0.1:9", max_response_bytes=0)

    # stage_tools_root edge cases: non-dir target, re-stage over existing files, non-dict items in index
    not_dir_tools = tmp_path / "file_as_tools"
    not_dir_tools.write_text("x", encoding="utf-8")
    with pytest.raises(ProvrunError, match="non-symlink directory"):
        stage_tools_root(not_dir_tools)
    t_re, _ = stage_tools_root(
        tmp_path / "restage",
        tool_index={
            "servers": ["bad-item"],
            "tools": ["bad-item", {"server": "s1", "name": "t1"}, {"server": "s1", "name": "t1"}],
        },
        python_executable=sys.executable,
    )
    stage_tools_root(t_re, tool_index={"servers": [], "tools": []}, python_executable=sys.executable)
    # Symlink existing file at index.json rejected by _write_file_nofollow
    t_symfile = tmp_path / "symfile_tools"
    t_symfile.mkdir()
    (t_symfile / "index.json").symlink_to(tmp_path / "nonexistent")
    with pytest.raises(ProvrunError, match="symlink or special file"):
        stage_tools_root(t_symfile, tool_index={"servers": [], "tools": []}, python_executable=sys.executable)

    # Stager.mount_specs with tools_dir + build_sandbox_exec_command symlink tools_dir
    _, broker, ctx = _open_ctx(tmp_path / "stager_ctx")
    stager = LocalBindStager()
    run_s = stager.stage(ctx, [])
    stager.stage_tools_root(ctx, run_s, tool_index={"servers": [], "tools": []})
    mounts = stager.mount_specs(run_s)
    assert any(dest == "/tools" and ro for _, dest, ro in mounts)
    sym_td = tmp_path / "sym_td"
    sym_td.symlink_to(t_re)
    for d in ("c1", "i1", "o1", "s1", "e1"):
        (tmp_path / d).mkdir()
    with pytest.raises(ProvrunError, match="tools_dir must not be a symlink"):
        build_sandbox_exec_command(
            entrypoint=("python", "w.py"),
            code_dir=tmp_path / "c1",
            input_dir=tmp_path / "i1",
            output_dir=tmp_path / "o1",
            scratch_dir=tmp_path / "s1",
            events_dir=tmp_path / "e1",
            tools_dir=sym_td,
        )

    # build_docker_sidecar_command missing relay / missing both tools dirs
    empty_t = tmp_path / "empty_t"
    (empty_t / "bin").mkdir(parents=True)
    sock_f = tmp_path / "s.sock"
    sock_f.write_text("", encoding="utf-8")
    img_ref = "ghcr.io/example/w@sha256:" + "a" * 64
    with pytest.raises(ProvrunError, match="provrun-relay-exec"):
        build_docker_sidecar_command(
            image=img_ref,
            container_name="sc1",
            execution_id="e1",
            run_id="r1",
            internal_network_name="net1",
            broker_socket_path=sock_f,
            tools_dir=empty_t,
        )
    with pytest.raises(ProvrunError, match="requires tools_dir or tools_bin_dir"):
        build_docker_sidecar_command(
            image=img_ref,
            container_name="sc1",
            execution_id="e1",
            run_id="r1",
            internal_network_name="net1",
            broker_socket_path=sock_f,
        )

    # llm_query_main full option coverage & error paths
    assert llm_query_main(["--prompt", "hi"], env={}, stderr=io.StringIO()) == 1
    for bad_argv in (
        ["--max-tokens", "abc"],
        ["--temperature", "abc"],
        ["--temperature", "nan"],
        ["--json-schema", "{bad"],
        ["--json-schema", "[]"],
        ["--unknown"],
    ):
        assert llm_query_main(bad_argv, env={"PROVRUN_EXECUTION_ID": "e1"}, stderr=io.StringIO()) == 1

    # Mock /llm/complete via _broker_request for llm_query_main success (--text + JSON) & non-200
    monkeypatch.setattr(
        "provrun.mcp_cli._broker_request",
        lambda method, path, **kw: (200, {"text": "hello", "usage": {"input_tokens": 1}}),
    )
    out_q = io.StringIO()
    assert (
        llm_query_main(
            [
                "--prompt",
                "hi",
                "--model",
                "m1",
                "--system",
                "sys",
                "--max-tokens",
                "10",
                "--temperature",
                "0.2",
                "--json-schema",
                '{"type":"object"}',
                "--text",
            ],
            env={"PROVRUN_EXECUTION_ID": "e1"},
            stdout=out_q,
        )
        == 0
    )
    assert out_q.getvalue().strip() == "hello"
    out_j = io.StringIO()
    assert llm_query_main(["--prompt", "hi"], env={"PROVRUN_EXECUTION_ID": "e1"}, stdout=out_j) == 0
    assert json.loads(out_j.getvalue())["text"] == "hello"
    monkeypatch.setattr("provrun.mcp_cli._broker_request", lambda method, path, **kw: (429, {"error": "cap hit"}))
    assert llm_query_main(["--prompt", "hi"], env={"PROVRUN_EXECUTION_ID": "e1"}, stderr=io.StringIO()) == 1
    monkeypatch.undo()

    # 2. runtime_inventory edge cases + real non-mocked _DOCKER_PROBE_SHELL execution
    import subprocess
    from provrun.runtime_inventory import _DOCKER_PROBE_SHELL

    real_probe = subprocess.run(["/bin/sh", "-c", _DOCKER_PROBE_SHELL], capture_output=True, text=True, check=True)
    real_facts = json.loads(real_probe.stdout)
    assert real_facts["os"]
    assert real_facts["arch"]
    assert real_facts["interpreters"]["python3"] is not None
    assert isinstance(real_facts["packages"], list)
    assert isinstance(real_facts["path_executables"], list) and len(real_facts["path_executables"]) > 0

    monkeypatch.setenv("PROVRUN_INVENTORY_CACHE", str(tmp_path / "env_inv"))
    assert default_inventory_cache_root() == (tmp_path / "env_inv").resolve()
    sym_env_c = tmp_path / "sym_env_inv"
    sym_env_c.symlink_to(tmp_path)
    monkeypatch.setenv("PROVRUN_INVENTORY_CACHE", str(sym_env_c))
    with pytest.raises(ProvrunError, match="symlink"):
        default_inventory_cache_root()
    monkeypatch.delenv("PROVRUN_INVENTORY_CACHE")
    fake_pcat_cache = tmp_path / "pcat_cache"
    fake_pcat_cache.mkdir()
    (fake_pcat_cache / "inventory").symlink_to(tmp_path)
    monkeypatch.setattr("provrun.runtime_inventory.default_provcat_cache", lambda: fake_pcat_cache)
    with pytest.raises(ProvrunError, match="symlink"):
        default_inventory_cache_root()
    monkeypatch.undo()

    img_id = "sha256:" + "f" * 64
    with pytest.raises(RunSettingError, match="uid:gid"):
        build_docker_inventory_probe_command(img_id, user="root")

    inv_c = tmp_path / "inv_edge"
    sym_c = tmp_path / "sym_inv_cache"
    sym_c.symlink_to(tmp_path)
    with pytest.raises(ProvrunError, match="symlink"):
        read_cached_docker_facts(img_id, cache_root=sym_c)
    # Regular file as cache_root -> cannot open safely
    file_c = tmp_path / "file_inv_cache"
    file_c.write_text("x", encoding="utf-8")
    with pytest.raises(ProvrunError, match="cannot open inventory cache root"):
        read_cached_docker_facts(img_id, cache_root=file_c)
    # Existing cache_root without docker/ subdir -> cache miss (None)
    empty_c = tmp_path / "empty_inv_cache"
    empty_c.mkdir()
    assert read_cached_docker_facts(img_id, cache_root=empty_c) is None
    # Symlink docker/ subdir -> rejected
    sym_dk_c = tmp_path / "sym_dk_cache"
    sym_dk_c.mkdir()
    (sym_dk_c / "docker").symlink_to(tmp_path)
    with pytest.raises(ProvrunError, match="symlink"):
        read_cached_docker_facts(img_id, cache_root=sym_dk_c)
    # Regular file at docker/ subdir -> rejected
    file_dk_c = tmp_path / "file_dk_cache"
    file_dk_c.mkdir()
    (file_dk_c / "docker").write_text("x", encoding="utf-8")
    with pytest.raises(ProvrunError, match="symlink"):
        read_cached_docker_facts(img_id, cache_root=file_dk_c)
    (inv_c / "docker").mkdir(parents=True)
    # Non-regular cache entry (directory at file path)
    cf = inventory_cache_path(img_id, cache_root=inv_c)
    cf.mkdir()
    with pytest.raises(ProvrunError, match="regular file"):
        read_cached_docker_facts(img_id, cache_root=inv_c)
    cf.rmdir()
    # Oversized cache entry
    cf.write_bytes(b"a" * (2 * 1024 * 1024 + 10))
    with pytest.raises(ProvrunError, match="exceeds max size"):
        read_cached_docker_facts(img_id, cache_root=inv_c)
    # Corrupt JSON & non-object JSON return None
    cf.write_text("{corrupt", encoding="utf-8")
    assert read_cached_docker_facts(img_id, cache_root=inv_c) is None
    cf.write_text("[]", encoding="utf-8")
    assert read_cached_docker_facts(img_id, cache_root=inv_c) is None
    cf.unlink()

    # Probe timeout, invalid JSON, non-object JSON
    slow_dk = tmp_path / "slow-dk"
    slow_dk.write_text(f"#!{sys.executable}\nimport time; time.sleep(5)\n", encoding="utf-8")
    slow_dk.chmod(0o755)
    with pytest.raises(ProvrunError, match="timed out"):
        inspect_docker_image_facts(img_id, user="1000:1000", docker_bin=str(slow_dk), cache_root=inv_c, timeout=0.2)

    badjson_dk = tmp_path / "badjson-dk"
    badjson_dk.write_text(f"#!{sys.executable}\nprint('not-json')\n", encoding="utf-8")
    badjson_dk.chmod(0o755)
    with pytest.raises(ProvrunError, match="invalid JSON"):
        inspect_docker_image_facts(img_id, user="1000:1000", docker_bin=str(badjson_dk), cache_root=inv_c)

    listjson_dk = tmp_path / "listjson-dk"
    listjson_dk.write_text(f"#!{sys.executable}\nprint('[]')\n", encoding="utf-8")
    listjson_dk.chmod(0o755)
    with pytest.raises(ProvrunError, match="JSON object"):
        inspect_docker_image_facts(img_id, user="1000:1000", docker_bin=str(listjson_dk), cache_root=inv_c)

    # Extra interpreter key, non-dict package skipped, image_manifest fallback, code_pkg None
    inv_norm, _ = build_runtime_inventory(
        runtime_kind="bwrap",
        facts={
            "os": "linux",
            "arch": "x86_64",
            "interpreters": {"python3": "3.13", "ruby": "3.2"},
            "packages": ["skip-me", {"name": "pytest", "version": "9"}],
            "path_executables": ["sh"],
        },
        image=image_inventory_section(
            image_manifest=SimpleNamespace(pinned_uri="image://acme/fin/dev/w?at=commit:1", digest="sha256:" + "1" * 64)
        ),
        code_pkg=code_pkg_inventory_section(None),
    )
    assert inv_norm["interpreters"]["ruby"] == "3.2"
    assert inv_norm["image"]["uri"] == "image://acme/fin/dev/w?at=commit:1"
    assert inv_norm["code_pkg"] is None

    # inspect_local_runtime_facts with separate interpreter & missing PATH entry
    venv_fake = tmp_path / "fake_venv"
    (venv_fake / "bin").mkdir(parents=True)
    (venv_fake / "bin" / "python").symlink_to(Path(sys.executable))
    lf = inspect_local_runtime_facts(
        venv_dir=venv_fake, path_env=f"/nonexistent-dir-xyz:{os.path.dirname(sys.executable)}"
    )
    assert lf["interpreters"]["python3"] is not None

    # Direct run_container_worker without resolved_image (inspects local image Id) + with run.tools_dir staged!
    fake_dk2 = tmp_path / "fake-dk2"
    fake_dk2.write_text(
        f"#!{sys.executable}\n"
        "import json, sys\n"
        "from pathlib import Path\n"
        "args = sys.argv[1:]\n"
        "if args[:1] == ['info']: print('27.0.0'); sys.exit(0)\n"
        "if args[:2] == ['image', 'inspect']:\n"
        f"    print(json.dumps([{{'Id': {img_id!r}, 'RepoDigests': [args[2]]}}])); sys.exit(0)\n"
        "if args[:1] == ['run'] and '--entrypoint' in args and args[args.index('--entrypoint') + 1] == '/bin/sh':\n"
        "    out = {'os':'linux','arch':'x86_64','interpreters':{'python3':'3.12','bash':None,'node':None},\n"
        "           'packages':[],'path_executables':[]}\n"
        "    print(json.dumps(out)); sys.exit(0)\n"
        "if args[:1] == ['run']:\n"
        "    for i, t in enumerate(args):\n"
        "        if t == '-v' and i + 1 < len(args):\n"
        "            h, c = args[i + 1].split(':', 2)[:2]\n"
        "            if c == '/output': Path(h, 'response.txt').write_text('dk2-ok', encoding='utf-8')\n"
        "    sys.exit(0)\n",
        encoding="utf-8",
    )
    fake_dk2.chmod(0o755)
    store2, _, ctx2 = _open_ctx(tmp_path / "dk2_run")
    run2 = LocalBindStager().stage(ctx2, [])
    LocalBindStager().stage_tools_root(
        ctx2,
        run2,
        tool_index={"servers": [{"server": "s1"}], "tools": [{"server": "s1", "name": "t1"}]},
        python_executable=sys.executable,
    )
    cm2 = CodeManifest(
        name="dk2",
        kind="workflow",
        source=CodeSource(repo="code://acme/w", commit="a" * 40),
        container=ContainerRuntime(image=img_ref, entrypoint=("python3", "-c", "print(1)"), user="1000:1000"),
    )
    w2 = asyncio.run(
        run_container_worker(
            ctx2, run2, WorkerRequest(run_id=ctx2.run_id, prompt="hi"), manifest=cm2, docker_bin=str(fake_dk2)
        )
    )
    assert w2.text == "dk2-ok"
    assert run2.runtime_inventory is not None
    assert run2.runtime_inventory["tools_manifest"]["wrappers"] == ["s1/t1"]
    Outputter().collect(ctx2, run2)
    ctx2.finish(None)
    assert verify_run(ctx2.folder, store=store2).ok

    # runner.py raw OCI ref with ambient_credentials_allowed=False (upfront ImageResolver) and ambient=True (inspect)
    code_ct = tmp_path / "ct_code"
    code_ct.mkdir()
    (code_ct / "code.yaml").write_text(
        "api_version: provrun.code/v1\n"
        "name: raw-ct\n"
        "kind: workflow\n"
        "source:\n"
        "  repo: code://acme/demo\n"
        "  commit: " + "a" * 40 + "\n"
        "runtime:\n"
        "  container:\n"
        f"    image: {img_ref}\n"
        "    entrypoint: [python3, -c, 'print(1)']\n"
        "    user: '1000:1000'\n"
        "    attestation: mounted_source\n",
        encoding="utf-8",
    )
    out_raw_amb = asyncio.run(
        run_agent(
            AgentSpec(name="raw-amb", backend="workflow", model="unused", prompt="hi"),
            catalog=None,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=tmp_path / "raw_runs",
            code_dir=code_ct,
            runtime="single_container",
            backend=WorkflowBackend(docker_bin=str(fake_dk2)),
        )
    )
    assert out_raw_amb.status == "completed", out_raw_amb.error
    sb_raw = next(e for e in read_events(out_raw_amb.folder / "evidence") if e.type == "sandbox_started")
    assert sb_raw.payload == sb_raw.data["runtime_inventory_sha256"]

    # _probe_binary_version missing / timeout + _scan_path_executables scandir OSError
    from provrun.runtime_inventory import _probe_binary_version, _scan_path_executables

    assert _probe_binary_version(["nonexistent-provrun-bin-xyz"]) is None
    assert _probe_binary_version([str(slow_dk)], timeout=0.05) is None
    monkeypatch.setattr("os.scandir", lambda _p: (_ for _ in ()).throw(PermissionError("denied")))
    assert _scan_path_executables(str(tmp_path)) == []
    monkeypatch.undo()

    # runner.py raw OCI ref with ambient_credentials_allowed=False (upfront ImageResolver + lease revocation)
    from provevi import ProfilePolicy
    from provrun.access import Broker
    from provrun.secrets import LocalEnvSecretsManager

    class _RevokeSm(LocalEnvSecretsManager):
        def __init__(self) -> None:
            super().__init__(environ={})
            self.revoked: list[Any] = []

        def revoke(self, lease: Any) -> None:
            self.revoked.append(lease)

    rsm = _RevokeSm()
    orig_auth = Broker.authorize_container_image

    def _auth_with_lease(self_b: Any, *a: Any, **kw: Any) -> Any:
        grant, man, _ = orig_auth(self_b, *a, **kw)
        return grant, man, SimpleNamespace(lease_id="fake-img-lease", secret_ref="env:K", value="v", expires_at=None)

    monkeypatch.setattr(Broker, "authorize_container_image", _auth_with_lease)
    out_raw_noamb = asyncio.run(
        run_agent(
            AgentSpec(name="raw-noamb", backend="workflow", model="unused", prompt="hi"),
            catalog=None,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=tmp_path / "raw_noamb_runs",
            code_dir=code_ct,
            runtime="single_container",
            backend=WorkflowBackend(docker_bin=str(fake_dk2)),
            profile=ProfilePolicy(ambient_credentials_allowed=False, allow_dirty_code=True),
            secrets_manager=rsm,
        )
    )
    monkeypatch.undo()
    assert out_raw_noamb.status == "completed", out_raw_noamb.error
    assert len(rsm.revoked) >= 1


def test_runtime_inventory_surrogateescape_and_none_metadata_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify non-UTF-8 PATH filenames are sanitized and distributions with metadata=None do not crash probing."""
    import importlib.metadata
    import os
    import subprocess

    from provrun.runtime_inventory import _PYTHON_PROBE_SNIPPET, _scan_path_executables, inspect_local_runtime_facts

    bin_dir = tmp_path / "weird_bin"
    bin_dir.mkdir()
    bad_exe_bytes = os.fsencode(bin_dir) + b"/bad\x80bin"
    with open(bad_exe_bytes, "wb") as fh:
        fh.write(b"#!/bin/sh\nexit 0\n")
    os.chmod(bad_exe_bytes, 0o755)

    # 1. Host _scan_path_executables produces valid UTF-8 strings (no lone surrogates)
    found = _scan_path_executables(str(bin_dir))
    assert len(found) == 1
    assert found[0] == "bad\ufffdbin"
    found[0].encode("utf-8")

    # 2. Host inspect_local_runtime_facts tolerates real Distribution subclasses whose metadata is None
    class _NoneMetaDist(importlib.metadata.Distribution):
        @property
        def metadata(self) -> Any:
            return None

        def read_text(self, _filename: str) -> str | None:
            return None

        def locate_file(self, path: str | os.PathLike[str]) -> os.PathLike[str]:
            return Path(path)

    orig_dists = importlib.metadata.distributions
    monkeypatch.setattr(importlib.metadata, "distributions", lambda: [_NoneMetaDist(), *orig_dists()])
    local_facts = inspect_local_runtime_facts(path_env=str(bin_dir))
    assert local_facts["path_executables"] == ["bad\ufffdbin"]
    monkeypatch.undo()

    # 3. Container _PYTHON_PROBE_SNIPPET tolerates real Distribution subclasses with metadata=None and non-UTF-8 PATH
    wrapper = (
        "import importlib.metadata as _im\n"
        "from pathlib import Path as _P\n"
        "class _NoneMetaDist(_im.Distribution):\n"
        "    @property\n"
        "    def metadata(self):\n"
        "        return None\n"
        "    def read_text(self, _filename):\n"
        "        return None\n"
        "    def locate_file(self, path):\n"
        "        return _P(path)\n"
        "_orig = _im.distributions\n"
        "_im.distributions = lambda: [_NoneMetaDist(), *_orig()]\n" + _PYTHON_PROBE_SNIPPET
    )
    env = dict(os.environ)
    env["PATH"] = str(bin_dir)
    proc = subprocess.run([sys.executable, "-c", wrapper], env=env, capture_output=True, text=True, check=True)
    parsed = json.loads(proc.stdout)
    assert parsed["path_executables"] == ["bad\ufffdbin"]
    json.dumps(parsed, ensure_ascii=False).encode("utf-8")


def test_stage1_5d2_tools_scripts_sandbox_docker_and_backends_hardening(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify PR 1.5D-2 hardening across mcp_cli, _tools_scripts, sandbox_uv, docker_orchestrator, and backends."""
    import importlib.util
    import os
    import subprocess
    import time

    import provrun.docker_orchestrator as dko_mod
    import provrun.mcp_cli as mcli_mod
    from provcat import ImageLineage, ImageManifest, ImageSource
    from provrun.backends import backend_supports, get_backend_class, load_backend
    from provrun.docker_orchestrator import _read_regular_file_nofollow
    from provrun.mcp_cli import _safe_save_payload, stage_tools_root
    from provrun.sandbox_uv import _build_unisolated_command, build_bwrap_command, build_sandbox_exec_command

    # 1. stage_tools_root prunes stale wrappers, stale server dirs (including nested subdirs), and stray files
    tools_d = tmp_path / "tools_prune"
    stage_tools_root(
        tools_d,
        tool_index={
            "servers": [
                {"server": "srv1", "server_uri": "mcp://a/b/c/srv1"},
                {"server": "srv2", "server_uri": "mcp://a/b/c/srv2"},
            ],
            "tools": [
                {"server": "srv1", "server_uri": "mcp://a/b/c/srv1", "name": "keep"},
                {"server": "srv1", "server_uri": "mcp://a/b/c/srv1", "name": "drop"},
                {"server": "srv2", "server_uri": "mcp://a/b/c/srv2", "name": "old"},
            ],
        },
    )
    os.chmod(tools_d, 0o755)
    os.chmod(tools_d / "bin" / "srv2", 0o755)
    (tools_d / "stray.txt").write_text("x", encoding="utf-8")
    (tools_d / "bin" / "srv2" / "nested").mkdir()
    (tools_d / "bin" / "srv2" / "nested" / "leaf.txt").write_text("y", encoding="utf-8")
    stage_tools_root(
        tools_d,
        tool_index={
            "servers": [{"server": "srv1", "server_uri": "mcp://a/b/c/srv1"}],
            "tools": [{"server": "srv1", "server_uri": "mcp://a/b/c/srv1", "name": "keep"}],
        },
    )
    assert (tools_d / "bin" / "srv1" / "keep").is_file()
    assert not (tools_d / "bin" / "srv1" / "drop").exists()
    assert not (tools_d / "bin" / "srv2").exists()
    assert not (tools_d / "stray.txt").exists()

    # 2. _safe_save_payload tolerates concurrent os.mkdir FileExistsError race
    scr = tmp_path / "scr_race"
    scr.mkdir()
    orig_mkdir = os.mkdir

    def _racy_mkdir(path: Any, mode: int = 0o777, *, dir_fd: int | None = None) -> None:
        orig_mkdir(path, mode, dir_fd=dir_fd)
        raise FileExistsError("simulated concurrent mkdir")

    monkeypatch.setattr(mcli_mod.os, "mkdir", _racy_mkdir)
    meta = _safe_save_payload(
        "sub/file.json",
        b'{"ok":true}',
        env={"PROVRUN_SCRATCH_DIR": str(scr), "PROVRUN_OUTPUT_DIR": str(tmp_path / "out")},
    )
    assert Path(meta["saved_to"]).read_bytes() == b'{"ok":true}'
    monkeypatch.undo()

    # 3. _tools_scripts: turn-exec skips 50ms sleep on clean exit & escalates SIGTERM->SIGKILL; port==0 & non-JSON
    t0 = time.monotonic()
    rc_fast = subprocess.run(
        [
            sys.executable,
            str(tools_d / "bin" / "provrun-turn-exec"),
            "--timeout",
            "5",
            "--",
            sys.executable,
            "-c",
            "print(1)",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert rc_fast.returncode == 0
    assert (time.monotonic() - t0) < 2.0

    # Stubborn child ignoring SIGTERM is escalated to SIGKILL on SIGTERM to turn-exec
    stubborn = subprocess.Popen(
        [
            sys.executable,
            str(tools_d / "bin" / "provrun-turn-exec"),
            "--timeout",
            "10",
            "--",
            sys.executable,
            "-c",
            "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            "print('ready', flush=True); time.sleep(30)",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert stubborn.stdout is not None and stubborn.stdout.readline().strip() == "ready"
    stubborn.terminate()
    rc_stub = stubborn.wait(timeout=5.0)
    assert rc_stub != 0

    # Without --timeout, SIGTERM to provrun-turn-exec against a child exiting cleanly on SIGTERM
    # must NOT deadlock on proc._waitpid_lock (0.5s spin + SIGKILL) and returns child's clean exit code fast.
    graceful = subprocess.Popen(
        [
            sys.executable,
            str(tools_d / "bin" / "provrun-turn-exec"),
            "--",
            sys.executable,
            "-c",
            "import signal, sys, time; "
            "signal.signal(signal.SIGTERM, lambda *_: sys.exit(0)); "
            "print('ready', flush=True); time.sleep(30)",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert graceful.stdout is not None and graceful.stdout.readline().strip() == "ready"
    t_sig = time.monotonic()
    graceful.terminate()
    rc_grace = graceful.wait(timeout=3.0)
    assert rc_grace == 0
    assert (time.monotonic() - t_sig) < 0.4

    # llm-query & provrun_tools.py reject port==0 / invalid port, catch non-JSON, and handle mkdir race
    env_p0 = {
        **os.environ,
        "PROVRUN_EXECUTION_ID": "ex1",
        "PROVRUN_BROKER_TOKEN": "tok",
        "PROVRUN_BROKER_URL": "http://127.0.0.1:0",
    }
    res_lq0 = subprocess.run(
        [sys.executable, str(tools_d / "bin" / "llm-query"), "--prompt", "hi"],
        env=env_p0,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_lq0.returncode == 1 and "port must be between 1 and 65535" in res_lq0.stderr

    spec_pt = importlib.util.spec_from_file_location("provrun_tools_d2", str(tools_d / "py" / "provrun_tools.py"))
    assert spec_pt is not None and spec_pt.loader is not None
    pt_mod = importlib.util.module_from_spec(spec_pt)
    monkeypatch.setitem(sys.modules, spec_pt.name, pt_mod)
    spec_pt.loader.exec_module(pt_mod)
    monkeypatch.setenv("PROVRUN_BROKER_TOKEN", "tok")
    monkeypatch.setenv("PROVRUN_BROKER_URL", "http://127.0.0.1:0")
    with pytest.raises(RuntimeError, match="port must be between 1 and 65535"):
        pt_mod._broker_request("GET", "/x")
    monkeypatch.setenv("PROVRUN_BROKER_URL", "http://127.0.0.1:notaport")
    with pytest.raises(RuntimeError, match="invalid port"):
        pt_mod._broker_request("GET", "/x")

    # provrun_tools._open_dir_nofollow tolerates FileExistsError race
    scr2 = tmp_path / "scr_pt"
    scr2.mkdir()
    monkeypatch.setenv("PROVRUN_SCRATCH_DIR", str(scr2))
    monkeypatch.setenv("PROVRUN_OUTPUT_DIR", str(tmp_path / "out_pt"))
    monkeypatch.setattr(pt_mod.os, "mkdir", _racy_mkdir)
    h_pt = pt_mod._safe_write_confined("nested/out.txt", b"hello")
    assert Path(h_pt.path).read_bytes() == b"hello"
    monkeypatch.undo()

    # 4. sandbox_uv rejects symlinked tools_dir/bin and tools_dir/py and blocks reserved mount env overrides
    sym_tools = tmp_path / "sym_tools"
    sym_tools.mkdir()
    real_sub = tmp_path / "real_sub"
    real_sub.mkdir()
    (sym_tools / "bin").symlink_to(real_sub)
    (sym_tools / "py").mkdir()
    for p_sub in ("code", "in", "out", "scr", "ev"):
        (tmp_path / "sb_d2" / p_sub).mkdir(parents=True, exist_ok=True)
    sb_root = tmp_path / "sb_d2"
    with pytest.raises(ProvrunError, match="tools_dir/bin must not be a symlink"):
        build_bwrap_command(
            entrypoint=("python", "-c", "1"),
            code_dir=sb_root / "code",
            input_dir=sb_root / "in",
            output_dir=sb_root / "out",
            scratch_dir=sb_root / "scr",
            events_dir=sb_root / "ev",
            tools_dir=sym_tools,
        )
    with pytest.raises(ProvrunError, match="tools_dir/bin must not be a symlink"):
        build_sandbox_exec_command(
            entrypoint=("python", "-c", "1"),
            code_dir=sb_root / "code",
            input_dir=sb_root / "in",
            output_dir=sb_root / "out",
            scratch_dir=sb_root / "scr",
            events_dir=sb_root / "ev",
            tools_dir=sym_tools,
        )
    with pytest.raises(ProvrunError, match="tools_dir/bin must not be a symlink"):
        _build_unisolated_command(
            entrypoint=("python", "-c", "1"),
            code_dir=sb_root / "code",
            input_dir=sb_root / "in",
            output_dir=sb_root / "out",
            scratch_dir=sb_root / "scr",
            events_dir=sb_root / "ev",
            skills_dir=None,
            tools_dir=sym_tools,
            venv_dir=None,
            extra_env=None,
            python_executable=None,
        )
    # extra_env cannot spoof unmounted PROVRUN_SKILLS_DIR/PAGED_DIR/CONTEXT_PACKS_DIR/WORKSPACE_DIR
    spoof_env = {
        "PROVRUN_SKILLS_DIR": "/evil",
        "PROVRUN_PAGED_DIR": "/evil",
        "PROVRUN_CONTEXT_PACKS_DIR": "/evil",
        "PROVRUN_WORKSPACE_DIR": "/evil",
        "SAFE_VAR": "1",
    }
    bwrap_argv = build_bwrap_command(
        entrypoint=("python", "-c", "1"),
        code_dir=sb_root / "code",
        input_dir=sb_root / "in",
        output_dir=sb_root / "out",
        scratch_dir=sb_root / "scr",
        events_dir=sb_root / "ev",
        extra_env=spoof_env,
    )
    assert "PROVRUN_SKILLS_DIR" not in bwrap_argv and "SAFE_VAR" in bwrap_argv
    _, sb_env_out = build_sandbox_exec_command(
        entrypoint=("python", "-c", "1"),
        code_dir=sb_root / "code",
        input_dir=sb_root / "in",
        output_dir=sb_root / "out",
        scratch_dir=sb_root / "scr",
        events_dir=sb_root / "ev",
        extra_env=spoof_env,
    )
    assert "PROVRUN_SKILLS_DIR" not in sb_env_out and sb_env_out["SAFE_VAR"] == "1"
    _, un_env_out = _build_unisolated_command(
        entrypoint=("python", "-c", "1"),
        code_dir=sb_root / "code",
        input_dir=sb_root / "in",
        output_dir=sb_root / "out",
        scratch_dir=sb_root / "scr",
        events_dir=sb_root / "ev",
        skills_dir=None,
        venv_dir=None,
        extra_env=spoof_env,
        python_executable=None,
    )
    assert "PROVRUN_WORKSPACE_DIR" not in un_env_out and un_env_out["SAFE_VAR"] == "1"

    # 5. docker_orchestrator: _read_regular_file_nofollow + lenient unpulled OCI ref + image_manifest lineage
    reg_f = tmp_path / "reg.bin"
    reg_f.write_bytes(b"hello")
    assert _read_regular_file_nofollow(reg_f) == b"hello"
    assert _read_regular_file_nofollow(reg_f, max_bytes=2) is None
    sym_f = tmp_path / "sym.bin"
    sym_f.symlink_to(reg_f)
    assert _read_regular_file_nofollow(sym_f) is None
    assert _read_regular_file_nofollow(tmp_path) is None
    assert _read_regular_file_nofollow(tmp_path / "missing.bin") is None
    # Growing file (st_size lied) and os.fdopen OSError both return None cleanly
    orig_fstat_dk = dko_mod.os.fstat
    monkeypatch.setattr(
        dko_mod.os,
        "fstat",
        lambda fd: type("St", (), {"st_mode": orig_fstat_dk(fd).st_mode, "st_size": 1})(),
    )
    assert _read_regular_file_nofollow(reg_f, max_bytes=2) is None
    monkeypatch.undo()
    monkeypatch.setattr(dko_mod.os, "fdopen", lambda _fd, _m: (_ for _ in ()).throw(OSError("fdopen failed")))
    assert _read_regular_file_nofollow(reg_f, max_bytes=64) is None
    monkeypatch.undo()

    # Lenient unpulled raw OCI ref in direct run_container_worker() emits minimal runtime_inventory
    unpulled_dk = tmp_path / "unpulled-docker"
    unpulled_dk.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        "from pathlib import Path\n"
        "args = sys.argv[1:]\n"
        "if args[:1] == ['info']:\n"
        "    print('27.0.0'); sys.exit(0)\n"
        "if args[:2] == ['image', 'inspect']:\n"
        "    sys.exit(1)\n"
        "if args[:1] == ['run']:\n"
        "    for i, t in enumerate(args):\n"
        "        if t == '-v' and i + 1 < len(args):\n"
        "            h, c = args[i + 1].split(':', 2)[:2]\n"
        "            if c == '/output':\n"
        "                Path(h, 'response.txt').write_text('unpulled-ok', encoding='utf-8')\n"
        "    sys.exit(0)\n",
        encoding="utf-8",
    )
    unpulled_dk.chmod(0o755)
    store_u, _, ctx_u = _open_ctx(tmp_path / "unpulled_run")
    run_u = LocalBindStager().stage(ctx_u, [])
    run_u.tools_dir = tools_d
    cm_u = CodeManifest(
        name="unpulled-w",
        kind="workflow",
        source=CodeSource(repo="code://acme/w", commit="a" * 40),
        container=ContainerRuntime(
            image="python:3.13-slim",
            entrypoint=("python3", "-c", "print(1)"),
            user="1000:1000",
            attestation="mounted_source",
        ),
    )
    w_u = asyncio.run(
        run_container_worker(
            ctx_u,
            run_u,
            WorkerRequest(run_id=ctx_u.run_id, prompt="hi"),
            manifest=cm_u,
            mode="lenient",
            docker_bin=str(unpulled_dk),
        )
    )
    assert w_u.text == "unpulled-ok"
    assert run_u.runtime_inventory is not None
    assert run_u.runtime_inventory["image"]["image_id"] is None
    assert run_u.runtime_inventory["tools_manifest"] is not None
    assert "srv1" in run_u.runtime_inventory["tools_manifest"]["servers"]
    Outputter().collect(ctx_u, run_u)
    ctx_u.finish(None)
    assert verify_run(ctx_u.folder, store=store_u).ok

    # Image lineage carried when resolve_container_runtime returns an ImageManifest
    from types import SimpleNamespace

    img_man = ImageManifest(
        name="py313",
        kind="worker",
        source=ImageSource(kind="registry", registry="docker.io", ref="docker.io/library/python:3.13-slim"),
        digest="sha256:" + "1" * 64,
        image_id="sha256:" + "2" * 64,
        user="1000:1000",
        lineage=ImageLineage(dockerfile="Dockerfile"),
    )
    monkeypatch.setattr(
        dko_mod,
        "resolve_container_runtime",
        lambda *_a, **_k: SimpleNamespace(
            image="image://acme/fin/dev/py313",
            resolved_ref="docker.io/library/python@sha256:" + "1" * 64,
            digest="sha256:" + "1" * 64,
            user="1000:1000",
            attestation="mounted_source",
            image_manifest=img_man,
        ),
    )
    monkeypatch.setattr(
        dko_mod,
        "_verify_resolved_image_matches_runtime",
        lambda *_a, **_k: ("image://acme/fin/dev/py313", "own", "registry", ()),
    )
    lin_dk = tmp_path / "lin-docker"
    lin_dk.write_text(
        f"#!{sys.executable}\n"
        "import json, sys\n"
        "from pathlib import Path\n"
        "args = sys.argv[1:]\n"
        "if args[:1] == ['info']:\n"
        "    print('27.0.0'); sys.exit(0)\n"
        "if args[:2] == ['image', 'inspect']:\n"
        f"    print(json.dumps([{{'Id': {'sha256:' + '2' * 64!r}}}])); sys.exit(0)\n"
        "if args[:1] == ['run'] and '--entrypoint' in args and args[args.index('--entrypoint') + 1] == '/bin/sh':\n"
        "    print(json.dumps({'os':'linux','arch':'x86_64','interpreters':{},"
        "'packages':[],'path_executables':[]})); sys.exit(0)\n"
        "if args[:1] == ['run']:\n"
        "    for i, t in enumerate(args):\n"
        "        if t == '-v' and i + 1 < len(args):\n"
        "            h, c = args[i + 1].split(':', 2)[:2]\n"
        "            if c == '/output':\n"
        "                Path(h, 'response.txt').write_text('lin-ok', encoding='utf-8')\n"
        "    sys.exit(0)\n",
        encoding="utf-8",
    )
    lin_dk.chmod(0o755)
    _, _, ctx_lin = _open_ctx(tmp_path / "lin_run")
    run_lin = LocalBindStager().stage(ctx_lin, [])
    w_lin = asyncio.run(
        run_container_worker(
            ctx_lin,
            run_lin,
            WorkerRequest(run_id=ctx_lin.run_id, prompt="hi"),
            manifest=cm_u,
            mode="lenient",
            docker_bin=str(lin_dk),
            resolved_image=ResolvedImageContext(
                image_uri="image://acme/fin/dev/py313",
                image_resolved_ref="docker.io/library/python@sha256:" + "1" * 64,
                image_digest="sha256:" + "1" * 64,
                image_id="sha256:" + "2" * 64,
                user="1000:1000",
                attestation_kind="mounted_source",
            ),
        )
    )
    assert w_lin.text == "lin-ok"
    assert run_lin.runtime_inventory is not None
    assert run_lin.runtime_inventory["image"]["lineage"]["dockerfile"] == "Dockerfile"
    ctx_lin.finish(None)
    # 6. backends/__init__.py capability validation and whitespace normalization
    with pytest.raises(ValueError, match="unknown backend capability"):
        backend_supports("litellm", "nonexistent_cap")
    assert get_backend_class(" litellm ") is get_backend_class("litellm")
    assert load_backend(" litellm ").name == "litellm"
    with pytest.raises(ValueError, match="no backend"):
        load_backend("no-such-backend-xyz")
    monkeypatch.undo()
