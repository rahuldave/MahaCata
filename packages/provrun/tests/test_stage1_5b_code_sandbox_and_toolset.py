"""Comprehensive tests for Stage 1.5B Code Mode sandbox, toolset, runner, and examples."""

from __future__ import annotations

import asyncio
import hashlib
import os
import stat
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from provcat import Catalog
from provevi import FileStore, SqliteStore, compile_profile_policy, verify_run
from provrun import (
    AgentManifest,
    AgentSpec,
    CodeRunner,
    CodeSandboxSession,
    CodeTurnResult,
    LocalEnvSecretsManager,
    RunFile,
    RunSettingError,
    RunSettings,
    SweepQuestion,
    SweepSetup,
    SweepSpec,
    build_rerun_spec,
    format_inline_turn_output,
    lint_sweep_spec,
    parse_agent_manifest,
    run_agent,
    run_sweep,
    write_model,
)
from provrun.runner import preflight_isolated_run, preflight_isolated_sweep
from provrun.backends.pydantic_ai import (
    _CODE_MODE_RUN_CODE_SENTINEL,
    _code_mode_instructions_block,
    _direct_host_mcp_toolset,
    _write_response_txt_safe,
    code_mode_toolset,
)
from provrun.cli import _run_file_to_payload_dict
from provrun.code_sandbox import (
    _head_tail_preview,
    _parse_uid_gid,
    _read_bounded_stream,
    _restore_tree_modes,
    _snapshot_tree_modes,
    _write_scratch_turn_file_nofollow,
    _write_turn_script_nofollow,
)
from provrun.docker_orchestrator import DockerProbeResult, build_docker_run_command
from provrun.errors import ProvrunError
from provrun.evidence import EVENT_TYPES
from provrun.mcp_gateway import McpGatewayError
from provrun.models import collect_model_credential_refs
from provrun.otel import _OPERATION as OTEL_OPERATION
from provrun.runner import _select_default_code_mode_sandbox, _validate_rlm_default_model_binding
from provrun.sandbox_uv import (
    SandboxProbeResult,
    build_bwrap_command,
    build_sandbox_exec_command,
    probe_bwrap,
)
from provrun.spec import RunSpec


def _make_catalog(tmp_path: Path) -> Catalog:
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(tmp_path / "store")}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "mcp": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///mcps/{org}/{domain}/{env}/{name}/{path}",
            },
            "model": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///models/{org}/{domain}/{env}/{name}/{path}",
            },
            "image": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///images/{org}/{domain}/{env}/{name}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///codepkgs/{org}/{domain}/{env}/{name}/{path}",
            },
            "agent": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///agents/{org}/{domain}/{env}/{name}/{path}",
            },
        },
    }
    cfg_path = tmp_path / "catalog.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    return Catalog.open(str(cfg_path))


def _code_mode_policy(**overrides: Any) -> Any:
    exec_cfg: dict[str, Any] = {
        "allow_code_mode": True,
        "code_mode_max_turns": 4,
        "code_mode_turn_timeout_s": 15.0,
        "code_mode_inline_stdout_bytes": 512,
        "code_mode_max_turn_output_bytes": 65_536,
        "llm_proxy_enabled": True,
        "allowed_runtimes": ["bwrap", "sandbox_exec", "docker", "single_container"],
    }
    exec_cfg.update(overrides)
    return compile_profile_policy({"api_version": "provevi.profile/v1", "execution": exec_cfg})


def _make_run_spec(tmp_path: Path, **overrides: Any) -> RunSpec:
    for sub in ("input", "output", "scratch"):
        (tmp_path / sub).mkdir(parents=True, exist_ok=True)
    defaults: dict[str, Any] = {
        "run_id": "run-test-code-mode",
        "inputs": [],
        "execution_id": "exec-test-1",
        "input_dir": tmp_path / "input",
        "output_dir": tmp_path / "output",
        "scratch_dir": tmp_path / "scratch",
        "agent_input": "/input",
        "agent_output": "/output",
        "agent_scratch": "/scratch",
        "agent_tools_dir": "/tools",
        "env": {"SECRET_API_KEY": "must-never-leak"},
    }
    defaults.update(overrides)
    return RunSpec(**defaults)


# ---------------------------------------------------------------------------
# 1. Spec, AgentManifest, SweepSetup, CLI payload, evidence & OTel registry
# ---------------------------------------------------------------------------


def test_evidence_and_otel_register_code_executed() -> None:
    """code_executed is registered in EVENT_TYPES and OTel _OPERATION."""
    assert "code_executed" in EVENT_TYPES
    assert OTEL_OPERATION["code_executed"] == "execute_code"


def test_agent_spec_manifest_sweep_and_cli_code_mode_fields(tmp_path: Path) -> None:
    """All 5 opt-in Code Mode fields validate, serialize cleanly, and round-trip."""
    spec = AgentSpec(
        name="coder",
        backend="pydantic-ai",
        model="gpt-4o",
        prompt="solve",
        tool_mode="hybrid",
        code_runtime_image="image://acme/risk/dev/py313",
        rlm_default_model="model://acme/risk/dev/fast",
        direct_mcp_tools=["sql/query", "kb/search"],
        llm_models=["model://acme/risk/dev/fast"],
    )
    d = spec.to_dict()
    assert d["tool_mode"] == "hybrid"
    assert d["code_runtime_image"] == "image://acme/risk/dev/py313"
    assert d["rlm_default_model"] == "model://acme/risk/dev/fast"
    assert d["direct_mcp_tools"] == ["sql/query", "kb/search"]
    rt = AgentSpec.from_dict(d)
    assert rt == spec

    # Default direct spec omits Code Mode keys
    plain = AgentSpec(name="plain", backend="pydantic-ai", model="gpt-4o", prompt="hi").to_dict()
    for key in ("tool_mode", "code_runtime_image", "code_pkg_uri", "rlm_default_model", "direct_mcp_tools"):
        assert key not in plain

    # Validation errors on AgentSpec
    with pytest.raises(ValueError, match="tool_mode"):
        AgentSpec(name="x", backend="pydantic-ai", model="m", prompt="p", tool_mode="bogus")
    with pytest.raises(ValueError, match="tool_mode"):
        AgentSpec(name="x", backend="pydantic-ai", model="m", prompt="p", tool_mode=123)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="code_runtime_image"):
        AgentSpec(name="x", backend="pydantic-ai", model="m", prompt="p", code_runtime_image=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="code_runtime_image"):
        AgentSpec(name="x", backend="pydantic-ai", model="m", prompt="p", code_runtime_image="data://a/b/c/x")
    with pytest.raises(TypeError, match="code_pkg_uri"):
        AgentSpec(name="x", backend="pydantic-ai", model="m", prompt="p", code_pkg_uri=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="code_pkg_uri"):
        AgentSpec(name="x", backend="pydantic-ai", model="m", prompt="p", code_pkg_uri="image://a/b/c/x")
    with pytest.raises(ValueError, match="both code_runtime_image and code_pkg_uri"):
        AgentSpec(
            name="x",
            backend="pydantic-ai",
            model="m",
            prompt="p",
            code_runtime_image="image://a/b/c/i",
            code_pkg_uri="code+pkg://a/b/c/p",
        )
    with pytest.raises(ValueError, match="rlm_default_model"):
        AgentSpec(name="x", backend="pydantic-ai", model="m", prompt="p", rlm_default_model=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="rlm_default_model"):
        AgentSpec(name="x", backend="pydantic-ai", model="m", prompt="p", rlm_default_model="  ")
    with pytest.raises(TypeError, match="direct_mcp_tools"):
        AgentSpec(name="x", backend="pydantic-ai", model="m", prompt="p", direct_mcp_tools="sql/q")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="direct_mcp_tools"):
        AgentSpec(name="x", backend="pydantic-ai", model="m", prompt="p", direct_mcp_tools=[" "])

    # AgentManifest round-trip + validation
    am = AgentManifest(
        uri="agent://acme/risk/dev/coder",
        model="model://acme/risk/dev/main",
        tool_mode="hybrid",
        code_pkg_uri="code+pkg://acme/risk/dev/env",
        rlm_default_model="fast",
        direct_mcp_tools=("sql/query",),
    )
    am_dict = am.to_dict()
    assert am_dict["tool_mode"] == "hybrid"
    assert am_dict["code_pkg_uri"] == "code+pkg://acme/risk/dev/env"
    parsed_am = parse_agent_manifest(yaml.safe_dump(am_dict), uri="agent://acme/risk/dev/coder")
    assert parsed_am.tool_mode == "hybrid"
    assert parsed_am.direct_mcp_tools == ("sql/query",)
    with pytest.raises(RunSettingError, match="both code_runtime_image and code_pkg_uri"):
        parse_agent_manifest(
            yaml.safe_dump(
                {
                    "model": "m",
                    "code_runtime_image": "image://a/b/c/i",
                    "code_pkg_uri": "code+pkg://a/b/c/p",
                }
            ),
            uri="agent://acme/risk/dev/bad",
        )

    # SweepSetup + lint_sweep_spec
    sweep_dict = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
        "setups": [
            {
                "name": "s1",
                "backend": "pydantic-ai",
                "model": "gpt-4o",
                "tool_mode": "code",
                "code_runtime_image": "image://acme/risk/dev/py313",
                "rlm_default_model": "model://acme/risk/dev/fast",
                "llm_models": ["model://acme/risk/dev/fast"],
            }
        ],
        "questions": [{"id": "q1", "prompt": "go"}],
    }
    res_ok = lint_sweep_spec(sweep_dict)
    assert res_ok.ok, res_ok.issues
    bad_sweep_dict = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
        "setups": [
            {
                "name": "s1",
                "backend": "pydantic-ai",
                "model": "gpt-4o",
                "tool_mode": "code",
                "direct_mcp_tools": ["sql/q"],
            }
        ],
        "questions": [{"id": "q1", "prompt": "go"}],
    }
    res_bad = lint_sweep_spec(bad_sweep_dict)
    assert not res_bad.ok
    assert any("direct_mcp_tools" in i.message for i in res_bad.issues)

    # CLI _run_file_to_payload_dict preserves all 5 Code Mode fields
    rf = RunFile(settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice"), agent=spec)
    payload = _run_file_to_payload_dict(rf)
    assert payload["agent"]["tool_mode"] == "hybrid"
    assert payload["agent"]["code_runtime_image"] == "image://acme/risk/dev/py313"
    assert payload["agent"]["rlm_default_model"] == "model://acme/risk/dev/fast"
    assert payload["agent"]["direct_mcp_tools"] == ["sql/query", "kb/search"]

    # collect_model_credential_refs resolves rlm_default_model when it is model://
    cat = _make_catalog(tmp_path)
    write_model(
        cat,
        "model://acme/risk/dev/fast",
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini",
            "backend": "pydantic-ai",
            "endpoint": {"kind": "direct", "credential_ref": "env:RLM_KEY"},
        },
    )
    from provrun import write_agent

    write_agent(
        cat,
        "agent://acme/risk/dev/rlm-ag",
        {"model": "gpt-4o", "rlm_default_model": "model://acme/risk/dev/fast"},
    )
    refs = collect_model_credential_refs(cat, agent_uris=["agent://acme/risk/dev/rlm-ag"])
    assert "env:RLM_KEY" in refs


def test_build_rerun_spec_preserves_code_mode_fields(tmp_path: Path) -> None:
    """build_rerun_spec preserves tool_mode and related Code Mode fields from run_created."""
    from provrun.evidence import EvidenceRecorder

    store = SqliteStore(tmp_path / "rerun.db")
    run_folder = tmp_path / "run-1"
    run_folder.mkdir()
    rec = EvidenceRecorder("run-1", "alice", run_folder, store=store)
    rec.emit(
        "run_created",
        "runner",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "dev",
            "spec": {
                "name": "coder",
                "backend": "pydantic-ai",
                "model": "gpt-4o",
                "prompt": "solve",
                "tool_mode": "hybrid",
                "code_runtime_image": "image://acme/risk/dev/py313",
                "rlm_default_model": "model://acme/risk/dev/fast",
                "direct_mcp_tools": ["sql/query"],
                "llm_models": ["model://acme/risk/dev/fast"],
            },
        },
    )
    rec.emit("run_completed", "runner", data={})
    rec.close()
    spec_dict = build_rerun_spec(store, "run-1")
    rf = RunFile.from_dict(spec_dict)
    assert rf.agent.tool_mode == "hybrid"
    assert rf.agent.code_runtime_image == "image://acme/risk/dev/py313"
    assert rf.agent.rlm_default_model == "model://acme/risk/dev/fast"
    assert rf.agent.direct_mcp_tools == ["sql/query"]


# ---------------------------------------------------------------------------
# 2. sandbox_uv and docker_orchestrator turns_dir & detached hardening
# ---------------------------------------------------------------------------


def test_sandbox_uv_and_docker_turns_dir_and_detached_flags(tmp_path: Path) -> None:
    """turns_dir mounts read-only at /run/provrun-turns, rejects symlinks, and docker detached sets /tmp tmpfs."""
    in_d = tmp_path / "in"
    out_d = tmp_path / "out"
    scr_d = tmp_path / "scr"
    turns_d = tmp_path / "turns"
    for d in (in_d, out_d, scr_d, turns_d):
        d.mkdir()
    sym = tmp_path / "sym_turns"
    sym.symlink_to(turns_d)

    # bwrap command with turns_dir and no code_dir/events_dir
    bw_cmd = build_bwrap_command(
        bwrap_bin="/usr/bin/bwrap",
        entrypoint=("/usr/bin/python3", "/run/provrun-turns/turn_1.py"),
        code_dir=None,
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_dir=None,
        turns_dir=turns_d,
    )
    assert "--ro-bind" in bw_cmd
    assert "/run/provrun-turns" in bw_cmd
    assert "/code" not in bw_cmd
    assert "/run/provrun-events" not in bw_cmd

    with pytest.raises(ProvrunError, match="symlink"):
        build_bwrap_command(
            bwrap_bin="/usr/bin/bwrap",
            entrypoint=("/usr/bin/python3",),
            code_dir=None,
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_dir=None,
            turns_dir=sym,
        )

    # sandbox-exec command with turns_dir
    sb_cmd, _env = build_sandbox_exec_command(
        entrypoint=("/usr/bin/python3",),
        code_dir=None,
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_dir=None,
        turns_dir=turns_d,
        sandbox_exec_bin="/usr/bin/sandbox-exec",
    )
    assert any(str(turns_d.resolve()) in arg for arg in sb_cmd)

    with pytest.raises(ProvrunError, match="symlink"):
        build_sandbox_exec_command(
            entrypoint=("/usr/bin/python3",),
            code_dir=None,
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_dir=None,
            turns_dir=sym,
            sandbox_exec_bin="/usr/bin/sandbox-exec",
        )

    # docker detached command with turns_dir and no events_file
    dk_cmd = build_docker_run_command(
        image="python@sha256:" + "a" * 64,
        entrypoint=("/tools/bin/provrun-pid1-wait",),
        container_name="mc-code-test",
        execution_id="exec-1",
        run_id="run-1",
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_file=None,
        turns_dir=turns_d,
        detached=True,
    )
    assert "-d" in dk_cmd
    assert f"{turns_d.resolve()}:/run/provrun-turns:ro" in dk_cmd
    assert any("/tmp:rw,noexec,nosuid,size=64m" in a for a in dk_cmd)
    assert not any("PROVRUN_EVENTS_OUT" in a for a in dk_cmd)

    with pytest.raises(ProvrunError, match="symlink"):
        build_docker_run_command(
            image="python@sha256:" + "a" * 64,
            entrypoint=("/tools/bin/provrun-pid1-wait",),
            container_name="mc-code-test",
            execution_id="exec-1",
            run_id="run-1",
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_file=None,
            turns_dir=sym,
            detached=True,
        )


# ---------------------------------------------------------------------------
# 3. code_sandbox helpers, tamper resistance, bwrap, Docker & sandbox-exec
# ---------------------------------------------------------------------------


def test_code_sandbox_helpers_and_tamper_resistance(tmp_path: Path) -> None:
    """Formatting, preview, bounded reads, mode snapshots, and O_NOFOLLOW/O_EXCL tamper guards work."""
    assert _parse_uid_gid("1000:1000") == (1000, 1000)
    with pytest.raises(ValueError):
        _parse_uid_gid("root")

    assert _head_tail_preview("short", 100) == "short"
    assert len(_head_tail_preview("x" * 200, 32)) == 32
    preview = _head_tail_preview("A" * 200 + "Z" * 200, 120)
    assert "truncated" in preview and preview.startswith("A") and preview.endswith("Z")

    # Bounded stream reader
    async def _run_reader() -> tuple[bytes, int, bool]:
        reader = asyncio.StreamReader()
        reader.feed_data(b"0123456789ABCDEF")
        reader.feed_eof()
        return await _read_bounded_stream(reader, budget_state=[10])

    data, total, capped = asyncio.run(_run_reader())
    assert data == b"0123456789" and capped is True and total == 16

    # Mode snapshot & restore skips symlinks
    tree = tmp_path / "tree"
    tree.mkdir()
    f1 = tree / "a.txt"
    f1.write_text("hi", encoding="utf-8")
    f1.chmod(0o640)
    (tree / "link").symlink_to(f1)
    saved = _snapshot_tree_modes(tree)
    f1.chmod(0o666)
    _restore_tree_modes(saved)
    assert stat.S_IMODE(f1.stat().st_mode) == 0o640
    assert _snapshot_tree_modes(tmp_path / "missing") == []
    assert _snapshot_tree_modes(tree / "link") == []

    # Scratch tamper resistance: regular write, uid_differs=True, symlink & existing file refusal
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    ok, warn = _write_scratch_turn_file_nofollow(scratch, "turn_1.stdout", b"hello", uid_differs=False)
    assert ok is True and warn is None
    assert stat.S_IMODE((scratch / "turns" / "turn_1.stdout").stat().st_mode) == 0o600

    # Refuses overwriting an existing file (O_EXCL)
    ok2, warn2 = _write_scratch_turn_file_nofollow(scratch, "turn_1.stdout", b"overwrite", uid_differs=False)
    assert ok2 is False and warn2 is not None and "refused" in warn2

    # uid_differs=True sets 0o444
    ok3, warn3 = _write_scratch_turn_file_nofollow(scratch, "turn_2.stdout", b"world", uid_differs=True)
    assert ok3 is True and warn3 is None
    assert stat.S_IMODE((scratch / "turns" / "turn_2.stdout").stat().st_mode) == 0o444

    # Symlink placed in /scratch/turns is refused without clobbering target
    victim = tmp_path / "victim.txt"
    victim.write_text("keep", encoding="utf-8")
    (scratch / "turns" / "turn_3.stdout").symlink_to(victim)
    ok4, warn4 = _write_scratch_turn_file_nofollow(scratch, "turn_3.stdout", b"evil", uid_differs=False)
    assert ok4 is False and warn4 is not None
    assert victim.read_text(encoding="utf-8") == "keep"

    # Symlinked /scratch/turns directory itself is refused
    scratch2 = tmp_path / "scratch2"
    scratch2.mkdir()
    (scratch2 / "turns").symlink_to(tmp_path)
    ok5, warn5 = _write_scratch_turn_file_nofollow(scratch2, "turn_1.stdout", b"evil", uid_differs=False)
    assert ok5 is False and warn5 is not None

    # _write_turn_script_nofollow writes script cleanly and rejects symlinks
    turns_dir = tmp_path / "turns_dir"
    turns_dir.mkdir()
    sp = _write_turn_script_nofollow(turns_dir, "turn_1.py", b"print(1)\n", uid_differs=True)
    assert sp.read_bytes() == b"print(1)\n"
    assert stat.S_IMODE(sp.stat().st_mode) == 0o444

    # format_inline_turn_output covers normal, truncated, timed_out, stderr, and warnings
    formatted, trunc = format_inline_turn_output(
        exit_code=0,
        timed_out=True,
        stdout="A" * 500,
        stderr="err1",
        stdout_bytes=5000,
        stderr_bytes=120,
        stdout_path="/scratch/turns/turn_1_stdout.txt",
        stderr_path="/scratch/turns/turn_1_stderr.txt",
        inline_cap_bytes=120,
        truncated_output=True,
    )
    assert trunc is True
    assert "exit_code=0" in formatted
    assert "timed_out=true" in formatted
    assert "capture_truncated=true" in formatted
    assert "/scratch/turns/turn_1_stdout.txt" in formatted
    assert "/scratch/turns/turn_1_stderr.txt" in formatted


def test_code_sandbox_session_bwrap_live_or_mocked(tmp_path: Path) -> None:
    """CodeSandboxSession executes multi-turn Python & Bash in real bwrap when available."""
    bw = probe_bwrap()
    if not bw.ok:
        pytest.skip(f"bwrap unavailable in test environment: {bw.error}")

    run = _make_run_spec(tmp_path)
    pol = _code_mode_policy(code_mode_inline_stdout_bytes=200, code_mode_max_turn_output_bytes=4096)

    async def _run() -> None:
        sess = CodeSandboxSession(run, runtime_kind="bwrap", policy=pol)
        assert isinstance(sess, CodeRunner)
        await sess.start()
        try:
            # Turn 1: write to /scratch and verify zero secrets in env
            r1 = await sess.execute(
                "turn_1",
                "import os, pathlib\n"
                "assert 'SECRET_API_KEY' not in os.environ\n"
                "pathlib.Path('/scratch/state.txt').write_text('persisted-42')\n"
                "print('turn1-ok')\n",
                "python",
            )
            assert r1.exit_code == 0
            assert r1.timed_out is False
            assert "turn1-ok" in r1.stdout
            assert r1.stdout_path == "/scratch/turns/turn_1_stdout.txt"
            assert (run.scratch_dir / "turns" / "turn_1_stdout.txt").read_text(encoding="utf-8").strip() == "turn1-ok"

            # Turn 2: bash reads persisted /scratch/state.txt and tests bounded output cap
            r2 = await sess.execute("turn_2", "cat /scratch/state.txt\necho ''\n", "bash")
            assert r2.exit_code == 0
            assert "persisted-42" in r2.stdout

            # Turn 3: timeout enforcement
            r3 = await sess.execute("turn_3", "import time; time.sleep(5)", "python", timeout_s=0.4)
            assert r3.timed_out is True
            assert r3.exit_code != 0
        finally:
            await sess.close()

    asyncio.run(_run())


def test_code_sandbox_session_docker_and_seatbelt_mocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Mocked Docker session covers sidecar, uid_differs, docker exec, docker top recycle, and teardown."""
    import provrun.code_sandbox as cs_mod

    run = _make_run_spec(
        tmp_path,
        broker_socket_path=tmp_path / "broker.sock",
        broker_token="tok-123",
    )
    (tmp_path / "broker.sock").write_text("", encoding="utf-8")
    pol = _code_mode_policy(code_mode_inline_stdout_bytes=64, code_mode_max_turn_output_bytes=128)

    docker_calls: list[list[str]] = []
    top_counter = {"n": 0}

    monkeypatch.setattr(
        cs_mod, "probe_docker", lambda *, docker_bin="docker": DockerProbeResult(ok=True, binary="/usr/bin/docker")
    )
    monkeypatch.setattr(cs_mod, "_create_internal_network", lambda _b, _e: "mahacata-net-test")
    monkeypatch.setattr(cs_mod, "_remove_internal_network", lambda _b, n: docker_calls.append(["net-rm", n]))
    monkeypatch.setattr(cs_mod, "_start_and_wait_sidecar", lambda _b, _a, name: docker_calls.append(["sidecar", name]))
    monkeypatch.setattr(cs_mod, "_force_remove_container", lambda _b, name: docker_calls.append(["rm-f", name]))

    def _fake_subproc_run(argv: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        docker_calls.append(list(argv))
        if len(argv) >= 2 and argv[1] == "top":
            top_counter["n"] += 1
            # First turn clean (only PID 1), second turn has leaked background PID 42 -> triggers recycle
            out = "PID\n1\n" if top_counter["n"] == 1 else "PID\n1\n42\n"
            return subprocess.CompletedProcess(argv, 0, stdout=out, stderr="")
        return subprocess.CompletedProcess(argv, 0, stdout="cid123\n", stderr="")

    monkeypatch.setattr(subprocess, "run", _fake_subproc_run)

    class _FakeProc:
        def __init__(self, out: bytes, err: bytes, rc: int = 0) -> None:
            self.stdout = asyncio.StreamReader()
            self.stdout.feed_data(out)
            self.stdout.feed_eof()
            self.stderr = asyncio.StreamReader()
            self.stderr.feed_data(err)
            self.stderr.feed_eof()
            self.returncode: int | None = rc

        async def wait(self) -> int:
            assert self.returncode is not None
            return self.returncode

        def kill(self) -> None:
            self.returncode = -9

    async def _fake_exec(*argv: str, **_kw: Any) -> _FakeProc:
        docker_calls.append(list(argv))
        return _FakeProc(b"A" * 200, b"err-msg")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _fake_exec)

    turn_stamps: list[str | None] = []
    fake_bs = SimpleNamespace(
        execution_id="exec-test-1",
        set_active_code_turn=lambda tid: turn_stamps.append(tid),
    )
    run.broker_session = fake_bs

    other_uid = f"{os.getuid() + 1}:{os.getgid() + 1}"

    async def _run_docker() -> None:
        sess = CodeSandboxSession(
            run,
            runtime_kind="docker",
            broker_session=fake_bs,
            image="python@sha256:" + "a" * 64,
            user=other_uid,
            policy=pol,
        )
        # Cannot execute before start
        with pytest.raises(ProvrunError, match="started"):
            await sess.execute("turn_1", "print(1)")

        await sess.start()
        try:
            r1 = await sess.execute("turn_1", "print('ok')", "python")
            assert r1.exit_code == 0
            assert r1.truncated_inline is True
            assert r1.truncated_output is True
            assert r1.stdout_bytes == 200
            assert len(r1.stdout) == 128  # bounded by max_turn_output_bytes
            assert turn_stamps == ["turn_1", None]

            # Second turn triggers leaked background PID recycle (-g2)
            r2 = await sess.execute("turn_2", "echo hi", "bash")
            assert r2.exit_code == 0
            assert r2.container_recycled is True
            assert sess._container_gen == 2

            # Validation errors
            with pytest.raises(RunSettingError, match="lang"):
                await sess.execute("turn_3", "x", "ruby")
            with pytest.raises(RunSettingError, match="turn_id"):
                await sess.execute("../bad", "x", "python")
            with pytest.raises(RunSettingError, match="timeout_s"):
                await sess.execute("turn_3", "x", "python", timeout_s=-1)
        finally:
            await sess.close()
        assert any(c[0] == "rm-f" for c in docker_calls)
        assert any(c[0] == "net-rm" for c in docker_calls)

    asyncio.run(_run_docker())

    # Validation errors on constructor
    with pytest.raises(RunSettingError, match="runtime_kind"):
        CodeSandboxSession(run, runtime_kind="bogus")
    with pytest.raises(RunSettingError, match="requires a resolved container image"):
        CodeSandboxSession(run, runtime_kind="docker")

    # Mocked sandbox_exec mode
    monkeypatch.setattr(
        cs_mod,
        "probe_sandbox_exec",
        lambda *, sandbox_exec_bin="sandbox-exec": SandboxProbeResult(ok=True, binary="/usr/bin/sandbox-exec"),
    )

    class _FakeRelay:
        def __init__(self, _sock: Path) -> None:
            self.port = 43210

        def start(self) -> int:
            return self.port

        def close(self) -> None:
            return None

    monkeypatch.setattr(cs_mod, "TcpToUdsRelay", _FakeRelay)

    async def _run_seatbelt() -> None:
        sess = CodeSandboxSession(run, runtime_kind="sandbox_exec", policy=pol)
        await sess.start()
        try:
            r = await sess.execute("turn_1", "print(1)", "python")
            assert r.exit_code == 0
        finally:
            await sess.close()

    asyncio.run(_run_seatbelt())


# ---------------------------------------------------------------------------
# 4. CodeModeToolset, hybrid direct MCP toolset, and /output/response.txt guard
# ---------------------------------------------------------------------------


def test_code_mode_toolset_and_hybrid_direct_mcp_and_response_txt_guard(tmp_path: Path) -> None:
    """code_mode_toolset, _direct_host_mcp_toolset, and _write_response_txt_safe enforce all invariants."""
    from pydantic_ai.exceptions import ModelRetry

    emitted: list[tuple[str, dict[str, Any], dict[str, Any] | None]] = []
    fake_recorder = SimpleNamespace(
        emit=lambda etype, _comp, *, data=None, payload=None, **_kw: emitted.append((etype, dict(data or {}), payload))
    )
    fake_ctx = SimpleNamespace(
        recorder=fake_recorder,
        run_id="run-test-code-mode",
        run_uri="run://acme/risk/dev/run-test-code-mode",
    )
    run = _make_run_spec(
        tmp_path,
        tool_index={
            "servers": [
                {"server": "sql", "server_uri": "mcp://acme/analytics/dev/sql"},
                {"server": "kb", "server_uri": "mcp://acme/analytics/dev/kb"},
            ],
            "tools": [
                {
                    "server": "sql",
                    "server_uri": "mcp://acme/analytics/dev/sql",
                    "name": "query",
                    "description": "Run SQL query",
                    "inputSchema": {"type": "object"},
                },
                {
                    "server": "sql",
                    "server_uri": "mcp://acme/analytics/dev/sql",
                    "name": "schema",
                    "description": "Inspect tables",
                    "inputSchema": {"type": "object"},
                },
                {
                    "server": "kb",
                    "server_uri": "mcp://acme/analytics/dev/kb",
                    "name": "query",
                    "description": "Search KB",
                    "inputSchema": {"type": "object"},
                },
                {
                    "server": "kb",
                    "server_uri": "mcp://acme/analytics/dev/kb",
                    "name": "fetch",
                    "description": "Fetch doc",
                    "inputSchema": {"type": "object"},
                },
            ],
        },
    )

    class _StubRunner:
        def __init__(self) -> None:
            self.turn_count = 0

        async def start(self) -> None:
            return None

        async def execute(
            self, turn_id: str, code: str, lang: str = "python", *, timeout_s: float | None = None
        ) -> CodeTurnResult:
            del timeout_s
            self.turn_count += 1
            rc = 2 if "FAIL" in code else 0
            return CodeTurnResult(
                turn_id=turn_id,
                turn_index=self.turn_count,
                lang=lang,
                exit_code=rc,
                timed_out=False,
                duration_ms=11.0,
                stdout="out",
                stderr="",
                stdout_bytes=3,
                stderr_bytes=0,
                stdout_lines=1,
                stderr_lines=0,
                script_sha256=hashlib.sha256(code.encode()).hexdigest(),
                stdout_sha256=hashlib.sha256(b"out").hexdigest(),
                stderr_sha256=hashlib.sha256(b"").hexdigest(),
                stdout_path=f"/scratch/turns/{turn_id}.stdout",
                stderr_path=f"/scratch/turns/{turn_id}.stderr",
                truncated_output=False,
                truncated_inline=False,
                inline_output=f"exit_code={rc}\n--- stdout ---\nout",
                warnings=("minor-warn",) if rc else (),
            )

        async def close(self) -> None:
            return None

    ts = code_mode_toolset(
        _StubRunner(),
        run.tool_index or {},
        fake_ctx,
        policy=_code_mode_policy(code_mode_max_turns=2, code_mode_turn_timeout_s=10.0),
    )
    assert ts.id is not None

    async def _exercise_toolset() -> None:
        tools = await ts.get_tools(None)
        assert set(tools) == {"search_tools", "run_code"}
        assert getattr(tools["run_code"], "_provrun_broker_gateway_sentinel", None) is _CODE_MODE_RUN_CODE_SENTINEL

        # search_tools filtering
        found = await ts.call_tool(
            "search_tools", {"query": "Inspect tables", "server": "sql"}, None, tools["search_tools"]
        )
        assert len(found["matches"]) == 1 and found["matches"][0]["name"] == "schema"

        # run_code valid turn 1 and non-zero turn 2 (does NOT raise ModelRetry on non-zero exit)
        out1 = await ts.call_tool("run_code", {"code": "print(1)", "lang": "python"}, None, tools["run_code"])
        assert "exit_code=0" in out1
        out2 = await ts.call_tool("run_code", {"code": "FAIL", "lang": "bash"}, None, tools["run_code"])
        assert "exit_code=2" in out2
        assert len(emitted) == 2
        assert emitted[0][0] == "code_executed" and emitted[0][1]["code_turn_id"] == "turn_1"
        assert emitted[1][1]["exit_code"] == 2 and emitted[1][1]["warnings"] == ["minor-warn"]

        # Turn 3 hits max_turns cap -> ModelRetry
        with pytest.raises(ModelRetry, match="turn limit"):
            await ts.call_tool("run_code", {"code": "print(3)"}, None, tools["run_code"])

        # Bad args / lang / unknown tool -> ModelRetry
        with pytest.raises(ModelRetry, match="Unknown"):
            await ts.call_tool("nope", {}, None, tools["run_code"])
        with pytest.raises(ModelRetry, match="non-empty"):
            await ts.call_tool("run_code", {"code": "   "}, None, tools["run_code"])
        with pytest.raises(ModelRetry, match="must be one of"):
            await ts.call_tool("run_code", {"code": "x", "lang": "perl"}, None, tools["run_code"])

    asyncio.run(_exercise_toolset())

    # Hybrid _direct_host_mcp_toolset
    gw_calls: list[dict[str, Any]] = []

    class _FakeGateway:
        def call_tool(
            self, session: Any, *, server: str, tool_name: str, arguments: dict[str, Any], stamp_code_turn: bool = True
        ) -> dict[str, Any]:
            del session
            gw_calls.append({"server": server, "tool": tool_name, "args": arguments, "stamp": stamp_code_turn})
            if arguments.get("fail_http"):
                raise McpGatewayError("rate limited", status_code=429)
            if arguments.get("is_err"):
                return {"isError": True, "content": [{"text": "boom"}]}
            return {"content": [{"text": "ok"}]}

    fake_session = SimpleNamespace(
        execution_id="exec-1",
        servers={
            "mcp://acme/analytics/dev/sql": SimpleNamespace(name="sql"),
            "mcp://acme/analytics/dev/kb": SimpleNamespace(name="kb"),
        },
    )
    # Fail-closed on unknown server or unknown tool
    with pytest.raises(RunSettingError, match="not authorized|unknown"):
        _direct_host_mcp_toolset(
            gateway=_FakeGateway(),
            session=fake_session,
            tool_index=run.tool_index or {},
            direct_mcp_tools=["missing/tool"],
        )
    with pytest.raises(RunSettingError, match="not found|unknown|authorized"):
        _direct_host_mcp_toolset(
            gateway=_FakeGateway(),
            session=fake_session,
            tool_index=run.tool_index or {},
            direct_mcp_tools=["sql/nope"],
        )

    hybrid_ts = _direct_host_mcp_toolset(
        gateway=_FakeGateway(),
        session=fake_session,
        tool_index=run.tool_index or {},
        direct_mcp_tools=["sql/query", "kb/fetch"],
    )

    async def _exercise_hybrid() -> None:
        htools = await hybrid_ts.get_tools(None)
        assert "mcp__sql__query" in htools and "mcp__kb__fetch" in htools
        res = await hybrid_ts.call_tool("mcp__sql__query", {"q": "1"}, None, htools["mcp__sql__query"])
        assert res["content"][0]["text"] == "ok"
        assert gw_calls[-1]["stamp"] is False
        with pytest.raises(ModelRetry, match="429"):
            await hybrid_ts.call_tool("mcp__sql__query", {"fail_http": True}, None, htools["mcp__sql__query"])
        with pytest.raises(ModelRetry, match="error"):
            await hybrid_ts.call_tool("mcp__sql__query", {"is_err": True}, None, htools["mcp__sql__query"])
        with pytest.raises(ModelRetry, match="finite JSON"):
            await hybrid_ts.call_tool("mcp__sql__query", {"x": float("nan")}, None, htools["mcp__sql__query"])

    asyncio.run(_exercise_hybrid())

    # _code_mode_instructions_block
    ws = tmp_path / "ws"
    ws.mkdir()
    run.workspace_dir = ws
    run.agent_workspace = "/workspace"
    instr = _code_mode_instructions_block(
        AgentSpec(name="c", backend="pydantic-ai", model="m", prompt="p", tool_mode="code", rlm_default_model="fast"),
        run,
    )
    assert (
        "search_tools" in instr
        and "run_code" in instr
        and "sql" in instr
        and "llm.query" in instr
        and "/workspace" in instr
    )

    # _write_response_txt_safe guards dangling symlink, regular symlink, and hardlink
    out_dir = tmp_path / "out_guard"
    out_dir.mkdir()
    _write_response_txt_safe(out_dir, "hello")
    assert (out_dir / "response.txt").read_text(encoding="utf-8") == "hello"

    # Existing regular file is preserved
    _write_response_txt_safe(out_dir, "second")
    assert (out_dir / "response.txt").read_text(encoding="utf-8") == "hello"

    # Dangling symlink rejected
    out_sym = tmp_path / "out_sym"
    out_sym.mkdir()
    (out_sym / "response.txt").symlink_to(tmp_path / "nonexistent_target")
    with pytest.raises(ProvrunError, match="symlink"):
        _write_response_txt_safe(out_sym, "evil")

    # Hardlink rejected
    out_hl = tmp_path / "out_hl"
    out_hl.mkdir()
    other = tmp_path / "other.txt"
    other.write_text("orig", encoding="utf-8")
    os.link(other, out_hl / "response.txt")
    with pytest.raises(ProvrunError, match="hard link"):
        _write_response_txt_safe(out_hl, "evil")


# ---------------------------------------------------------------------------
# 5. Runner validation, preflight, end-to-end Code & Hybrid runs, & examples
# ---------------------------------------------------------------------------


def test_runner_code_mode_validation_and_preflight_failures(tmp_path: Path) -> None:
    """Runner, preflight, and DagRunExecutor fail closed on invalid Code Mode configurations."""
    cat = _make_catalog(tmp_path)
    pol_off = compile_profile_policy({"api_version": "provevi.profile/v1"})
    pol_on = _code_mode_policy()

    # 1. Missing profile fails closed
    with pytest.raises(RunSettingError, match="ProfilePolicy"):
        asyncio.run(
            run_agent(
                AgentSpec(name="c", backend="pydantic-ai", model="gpt-4o", prompt="p", tool_mode="code"),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
            )
        )

    # 2. allow_code_mode=False fails closed
    with pytest.raises(RunSettingError, match="allow_code_mode"):
        asyncio.run(
            run_agent(
                AgentSpec(name="c", backend="pydantic-ai", model="gpt-4o", prompt="p", tool_mode="code"),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                profile=pol_off,
            )
        )

    # 3. Non-pydantic-ai backend rejected
    with pytest.raises(RunSettingError, match="pydantic-ai"):
        asyncio.run(
            run_agent(
                AgentSpec(name="c", backend="litellm", model="gpt-4o", prompt="p", tool_mode="code"),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                profile=pol_on,
            )
        )

    # 4. tool_mode='code' forbids agent.tools; direct_mcp_tools forbidden outside hybrid
    with pytest.raises(RunSettingError, match="agent.tools"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="c", backend="pydantic-ai", model="gpt-4o", prompt="p", tool_mode="code", tools=["grep_file"]
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                profile=pol_on,
            )
        )
    with pytest.raises(RunSettingError, match="direct_mcp_tools"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="c",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="p",
                    tool_mode="code",
                    direct_mcp_tools=["sql/q"],
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                profile=pol_on,
            )
        )

    # 5. mock_response forbidden when tool_mode != 'direct' or rlm_default_model set
    with pytest.raises(RunSettingError, match="mock_response"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="c",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="p",
                    tool_mode="code",
                    settings={"mock_response": "bad"},
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                profile=pol_on,
            )
        )
    with pytest.raises(RunSettingError, match="mock_response"):
        preflight_isolated_run(
            cat,
            RunFile(
                settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice"),
                agent=AgentSpec(
                    name="c",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="p",
                    tool_mode="code",
                    settings={"mock_response": "bad"},
                ),
            ),
        )

    # 6. DagRunExecutor rejects mock_response on Code Mode setup
    sweep = SweepSpec(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice"),
        setups=(SweepSetup(name="s1", backend="pydantic-ai", model="gpt-4o", tool_mode="code"),),
        questions=(SweepQuestion(id="q1", prompt="hi", mock_response="nope"),),
    )
    with pytest.raises(RunSettingError, match="ProfilePolicy|mock_response"):
        preflight_isolated_sweep(cat, sweep)
    with pytest.raises(RunSettingError, match="mock_response"):
        asyncio.run(run_sweep(sweep, catalog=cat, runs_root=tmp_path / "runs"))

    # 7. _validate_rlm_default_model_binding error and alias resolution
    m_stub = SimpleNamespace(
        uri="model://acme/risk/dev/fast",
        pinned_uri="model://acme/risk/dev/fast?at=commit:abc",
        pinned_model_id="gpt-4o-mini",
        provider="openai",
    )
    assert _validate_rlm_default_model_binding(None, [m_stub]) is None
    assert _validate_rlm_default_model_binding("gpt-4o-mini", [m_stub]) == "gpt-4o-mini"
    assert _validate_rlm_default_model_binding("openai/gpt-4o-mini", [m_stub]) == "gpt-4o-mini"
    assert _validate_rlm_default_model_binding("model://acme/risk/dev/fast", [m_stub]) == "gpt-4o-mini"
    with pytest.raises(RunSettingError, match="rlm_default_model"):
        _validate_rlm_default_model_binding("missing", [m_stub])


def test_select_default_code_mode_sandbox_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    """_select_default_code_mode_sandbox handles darwin/linux ok and failure branches."""
    import provrun.sandbox_uv as suv

    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(suv, "probe_sandbox_exec", lambda: SandboxProbeResult(ok=True))
    assert _select_default_code_mode_sandbox() == "sandbox_exec"
    monkeypatch.setattr(suv, "probe_sandbox_exec", lambda: SandboxProbeResult(ok=False, error="no", remediation="fix"))
    with pytest.raises(RunSettingError, match="sandbox-exec"):
        _select_default_code_mode_sandbox()

    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(suv, "probe_bwrap", lambda: SandboxProbeResult(ok=True))
    assert _select_default_code_mode_sandbox() == "bwrap"
    monkeypatch.setattr(suv, "probe_bwrap", lambda: SandboxProbeResult(ok=False, error="no", remediation="fix"))
    with pytest.raises(RunSettingError, match="bwrap"):
        _select_default_code_mode_sandbox()


def test_end_to_end_code_and_hybrid_runs_verified_in_file_and_sqlite_stores(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Full run_agent() in tool_mode='code' and 'hybrid' verifies cleanly on FileStore and SqliteStore."""
    from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    import provrun.code_sandbox as cs_mod
    import provrun.runner as runner_mod

    # Patch sandbox probe & CodeSandboxSession.execute so this test runs cleanly even inside nested sandboxes
    monkeypatch.setattr(runner_mod, "_select_default_code_mode_sandbox", lambda: "bwrap")

    async def _fake_start(self: CodeSandboxSession) -> None:
        self._started = True
        (self.run.scratch_dir / "turns").mkdir(parents=True, exist_ok=True)

    async def _fake_exec(
        self: CodeSandboxSession, turn_id: str, code: str, lang: str = "python", *, timeout_s: float | None = None
    ) -> CodeTurnResult:
        del timeout_s
        self._turn_counter += 1
        bs = self.run.broker_session
        if bs is not None:
            bs.set_active_code_turn(turn_id)
        try:
            out = b"computed-sum=42\n"
            _write_scratch_turn_file_nofollow(self.run.scratch_dir, f"{turn_id}.stdout", out, uid_differs=False)
            return CodeTurnResult(
                turn_id=turn_id,
                turn_index=self._turn_counter,
                lang=lang,
                exit_code=0,
                timed_out=False,
                duration_ms=7.0,
                stdout=out.decode(),
                stderr="",
                stdout_bytes=len(out),
                stderr_bytes=0,
                stdout_lines=1,
                stderr_lines=0,
                script_sha256=hashlib.sha256(code.encode()).hexdigest(),
                stdout_sha256=hashlib.sha256(out).hexdigest(),
                stderr_sha256=hashlib.sha256(b"").hexdigest(),
                stdout_path=f"/scratch/turns/{turn_id}.stdout",
                stderr_path=f"/scratch/turns/{turn_id}.stderr",
                truncated_output=False,
                truncated_inline=False,
                inline_output=f"exit_code=0\n--- stdout ---\n{out.decode()}",
            )
        finally:
            if bs is not None:
                bs.set_active_code_turn(None)

    async def _fake_close(self: CodeSandboxSession) -> None:
        self._started = False

    monkeypatch.setattr(cs_mod.CodeSandboxSession, "start", _fake_start)
    monkeypatch.setattr(cs_mod.CodeSandboxSession, "execute", _fake_exec)
    monkeypatch.setattr(cs_mod.CodeSandboxSession, "close", _fake_close)

    cat = _make_catalog(tmp_path)
    pol = _code_mode_policy()

    def _make_model() -> FunctionModel:
        calls = {"n": 0}

        def _fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            del info
            calls["n"] += 1
            if calls["n"] == 1:
                return ModelResponse(
                    parts=[ToolCallPart("run_code", {"code": "print('computed-sum=42')", "lang": "python"})]
                )
            return ModelResponse(parts=[TextPart("Answer: 42")])

        return FunctionModel(_fn)

    from provrun.backends.pydantic_ai import PydanticAIBackend

    for store_kind, store in (
        ("file", FileStore()),
        ("sqlite", SqliteStore(tmp_path / "evidence.db")),
    ):
        outcome = asyncio.run(
            run_agent(
                AgentSpec(
                    name=f"coder-{store_kind}",
                    backend="pydantic-ai",
                    model="scripted",
                    prompt="compute sum",
                    tool_mode="code",
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / f"runs-{store_kind}",
                store=store,
                profile=pol,
                backend=PydanticAIBackend(model=_make_model()),
            )
        )
        assert outcome.status == "completed", outcome.error
        vr = verify_run(outcome.folder, store=store)
        assert vr.ok, vr.problems
        from provrun import read_events

        events = list(read_events(outcome.folder / "evidence"))
        types = [e.type for e in events]
        assert "code_executed" in types
        sb = next(e for e in events if e.type == "sandbox_started")
        assert sb.data.get("runtime_inventory_sha256")
        assert sb.payload is not None
        # Ensure run_code did NOT double-record a duplicate tool_called event
        assert not any(e.type == "tool_called" and e.data.get("tool") == "run_code" for e in events)

    # Also test hybrid mode with in-process add_note tool
    def _make_hybrid_model() -> FunctionModel:
        calls = {"n": 0}

        def _fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            del info
            calls["n"] += 1
            if calls["n"] == 1:
                return ModelResponse(parts=[ToolCallPart("add_note", {"text": "hybrid-note"})])
            if calls["n"] == 2:
                return ModelResponse(parts=[ToolCallPart("run_code", {"code": "print(42)", "lang": "python"})])
            return ModelResponse(parts=[TextPart("Hybrid done")])

        return FunctionModel(_fn)

    out_hyb = asyncio.run(
        run_agent(
            AgentSpec(
                name="hybrid-coder",
                backend="pydantic-ai",
                model="scripted",
                prompt="note and run",
                tool_mode="hybrid",
                tools=["add_note"],
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-hybrid",
            profile=pol,
            backend=PydanticAIBackend(model=_make_hybrid_model()),
        )
    )
    assert out_hyb.status == "completed", out_hyb.error
    assert verify_run(out_hyb.folder).ok


def test_code_mode_examples_run_end_to_end_when_bwrap_available(tmp_path: Path) -> None:
    """Both examples/code_mode demos execute cleanly and verify on real bwrap."""
    bw = probe_bwrap()
    if not bw.ok:
        pytest.skip(f"bwrap unavailable in test environment: {bw.error}")

    repo_root = Path(__file__).resolve().parents[3]
    sys.path.insert(0, str(repo_root / "examples" / "code_mode"))
    try:
        import rlm_map_reduce
        import sql_composition

        sql_res = sql_composition.run_demo(work_dir=tmp_path / "sql")
        assert sql_res["status"] == "completed"
        assert sql_res["verified"] is True
        assert sql_res["code_turns"] == 1
        assert sql_res["sql_calls_observed"] == 2
        assert sql_res["sql_call_turn_ids"] == ["turn_1", "turn_1"]
        assert sql_res["runtime_inventory_sha256"]

        rlm_res = rlm_map_reduce.run_demo(work_dir=tmp_path / "rlm")
        assert rlm_res["status"] == "completed"
        assert rlm_res["verified"] is True
        assert rlm_res["code_turns"] == 1
        assert rlm_res["rlm_calls_observed"] == 4
        assert rlm_res["rlm_call_turn_ids"] == ["turn_1", "turn_1", "turn_1", "turn_1"]
        assert rlm_res["runtime_inventory_sha256"]
    finally:
        sys.path.remove(str(repo_root / "examples" / "code_mode"))


def test_stage1_5b_models_sweep_spec_edge_validations(tmp_path: Path) -> None:
    """Cover edge validation branches in models.py, sweep.py, and spec.py for Code Mode fields."""
    cat = _make_catalog(tmp_path)

    # models.py: parse_agent_manifest validation error branches
    for bad_doc in (
        {"model": "m", "tool_mode": "invalid"},
        {"model": "m", "code_runtime_image": 123},
        {"model": "m", "code_runtime_image": "not a uri ://"},
        {"model": "m", "code_runtime_image": "data://a/b/c/x"},
        {"model": "m", "code_pkg_uri": 123},
        {"model": "m", "code_pkg_uri": "not a uri ://"},
        {"model": "m", "code_pkg_uri": "image://a/b/c/x"},
        {"model": "m", "rlm_default_model": "  "},
        {"model": "m", "rlm_default_model": "model://acme/../x"},
        {"model": "m", "direct_mcp_tools": "sql/q"},
        {"model": "m", "direct_mcp_tools": ["noslash"]},
        {"model": "m", "direct_mcp_tools": ["mcp://acme/../x/tool"]},
    ):
        with pytest.raises(RunSettingError):
            parse_agent_manifest(yaml.safe_dump(bad_doc), uri="agent://acme/risk/dev/bad")

    # spec.py: mcp://.../<tool> direct_mcp_tools and from_dict branches
    s_mcp = AgentSpec.from_dict(
        {
            "name": "hyb",
            "backend": "pydantic-ai",
            "model": "gpt-4o",
            "prompt": "go",
            "tool_mode": "hybrid",
            "code_pkg_uri": "code+pkg://acme/risk/dev/env",
            "rlm_default_model": "model://acme/risk/dev/fast",
            "direct_mcp_tools": ["mcp://acme/analytics/dev/sql/query"],
            "llm_models": ["model://acme/risk/dev/fast"],
        }
    )
    assert s_mcp.code_pkg_uri == "code+pkg://acme/risk/dev/env"
    assert s_mcp.direct_mcp_tools == ["mcp://acme/analytics/dev/sql/query"]

    # sweep.py: invalid parsing and lint_sweep_spec branches
    for bad_setup in (
        {"name": "s1", "backend": "pydantic-ai", "model": "m", "tool_mode": "nope"},
        {"name": "s1", "backend": "pydantic-ai", "model": "m", "code_runtime_image": 123},
        {"name": "s1", "backend": "pydantic-ai", "model": "m", "code_pkg_uri": ""},
        {"name": "s1", "backend": "pydantic-ai", "model": "m", "rlm_default_model": "  "},
        {"name": "s1", "backend": "pydantic-ai", "model": "m", "direct_mcp_tools": "bad"},
    ):
        res = lint_sweep_spec(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [bad_setup],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        )
        assert not res.ok

    # direct mode rejects code_runtime_image / code_pkg_uri / direct_mcp_tools; code mode rejects tools
    for bad_setup, needle in (
        (
            {"name": "s1", "backend": "pydantic-ai", "model": "m", "code_runtime_image": "image://acme/risk/dev/i"},
            "code_runtime_image",
        ),
        (
            {"name": "s1", "backend": "pydantic-ai", "model": "m", "code_pkg_uri": "code+pkg://acme/risk/dev/p"},
            "code_pkg_uri",
        ),
        ({"name": "s1", "backend": "pydantic-ai", "model": "m", "direct_mcp_tools": ["sql/q"]}, "direct_mcp_tools"),
        (
            {"name": "s1", "backend": "pydantic-ai", "model": "m", "tool_mode": "code", "tools": ["grep_file"]},
            "tools",
        ),
    ):
        res = lint_sweep_spec(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [bad_setup],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        )
        assert not res.ok and any(needle in i.message for i in res.issues)

    # lint_sweep_spec with catalog reports unresolved Code Mode URIs
    res_cat = lint_sweep_spec(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "setups": [
                {
                    "name": "s1",
                    "backend": "pydantic-ai",
                    "model": "gpt-4o",
                    "tool_mode": "code",
                    "code_runtime_image": "image://acme/risk/dev/missing-img",
                    "rlm_default_model": "model://acme/risk/dev/missing-m",
                    "llm_models": ["model://acme/risk/dev/missing-m"],
                },
                {
                    "name": "s2",
                    "backend": "pydantic-ai",
                    "model": "gpt-4o",
                    "tool_mode": "code",
                    "code_pkg_uri": "code+pkg://acme/risk/dev/missing-pkg",
                },
            ],
            "questions": [{"id": "q1", "prompt": "hi"}],
        },
        catalog=cat,
    )
    assert not res_cat.ok
    msgs = " ".join(i.message for i in res_cat.issues)
    assert "unexpected keyword argument" not in msgs
    assert "missing-img" in msgs and "missing-pkg" in msgs and "missing-m" in msgs

    # lint_sweep_spec with a real cataloged code_runtime_image succeeds cleanly (regression for R4-1)
    from provcat import write_image

    cfg_img = {
        "stores": {"local": {"driver": "file", "root": str(tmp_path / "store_lint_img")}},
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///images/{org}/{domain}/{env}/{name}/{path}",
            },
        },
    }
    cfg_img_p = tmp_path / "cat_lint_img.yaml"
    cfg_img_p.write_text(yaml.safe_dump(cfg_img), encoding="utf-8")
    cat_img = Catalog.open(str(cfg_img_p))
    write_image(
        cat_img,
        "image://acme/risk/dev/py313",
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "py313",
            "source": {"kind": "registry", "registry": "docker.io", "ref": "docker.io/library/python:3.13-slim"},
            "digest": "sha256:" + "1" * 64,
            "user": "1000:1000",
        },
    )
    res_cat_ok = lint_sweep_spec(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "setups": [
                {
                    "name": "s-ok",
                    "backend": "pydantic-ai",
                    "model": "gpt-4o",
                    "tool_mode": "code",
                    "code_runtime_image": "image://acme/risk/dev/py313",
                }
            ],
            "questions": [{"id": "q1", "prompt": "hi"}],
        },
        catalog=cat_img,
    )
    assert res_cat_ok.ok, [i.message for i in res_cat_ok.issues]


def test_stage1_5b_runner_docker_and_code_pkg_and_preflight_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover runner.py code_runtime_image, code_pkg_uri, preflight_isolated_run, and hybrid direct MCP paths."""
    from pydantic_ai.messages import ModelResponse, TextPart
    from pydantic_ai.models.function import FunctionModel

    import provrun.code_sandbox as cs_mod
    import provrun.runner as runner_mod
    from provcat import write_image
    from provevi import write_profile
    from provrun.backends.pydantic_ai import PydanticAIBackend
    from provrun.image_resolver import ImageResolver, ResolvedImageContext

    cat = _make_catalog(tmp_path)
    # Add profile scheme to catalog for preflight_isolated_run
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(tmp_path / "store2")}},
        "schemes": {
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
            "image": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///images/{org}/{domain}/{env}/{name}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///codepkgs/{org}/{domain}/{env}/{name}/{path}",
            },
            "code": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///codesrc/{org}/{domain}/{env}/{name}/{path}",
            },
            "model": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///models/{org}/{domain}/{env}/{name}/{path}",
            },
            "mcp": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///mcps/{org}/{domain}/{env}/{name}/{path}",
            },
        },
    }
    cfg_path = tmp_path / "cat2.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    cat = Catalog.open(str(cfg_path))

    prof_pin, _ = write_profile(
        cat,
        "profile://acme/risk/dev/cm",
        {
            "api_version": "provevi.profile/v1",
            "execution": {
                "allow_code_mode": True,
                "code_mode_max_turns": 6,
                "llm_proxy_enabled": True,
                "allowed_runtimes": ["bwrap", "sandbox_exec", "docker", "single_container"],
                "allowed_images": ["image://acme/risk/dev/*"],
                "allowed_image_sources": ["registry"],
                "allowed_image_registries": ["docker.io"],
            },
        },
    )
    img_uri = "image://acme/risk/dev/py313"
    write_image(
        cat,
        img_uri,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "py313",
            "source": {
                "kind": "registry",
                "registry": "docker.io",
                "ref": "docker.io/library/python:3.13-slim",
            },
            "digest": "sha256:" + "1" * 64,
            "image_id": "sha256:" + "2" * 64,
            "user": "1000:1000",
            "attestation": {"kind": "mounted_source"},
        },
    )
    write_model(
        cat,
        "model://acme/risk/dev/fast",
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini",
            "backend": "pydantic-ai",
            "endpoint": {"kind": "direct", "credential_ref": "env:FAST_KEY"},
        },
    )
    # Write a local_uv code+pkg:// package
    cat.put("code://acme/risk/dev/myenv/pyproject.toml", b"[project]\nname='x'\nversion='0.1.0'\n")
    cat.put("code://acme/risk/dev/myenv/uv.lock", b"version = 1\n")
    src_commit = cat.commit("code://acme/risk/dev/myenv", "seed")
    src_hash = str(src_commit).split("commit:")[-1]
    lock_sha = hashlib.sha256(b"version = 1\n").hexdigest()
    cat.put(
        "code+pkg://acme/risk/dev/env/code.yaml",
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "tool",
                "name": "env",
                "source": {
                    "repo": "code://acme/risk/dev/myenv",
                    "commit": src_hash,
                    "lockfile": "uv.lock",
                    "lockfile_sha256": lock_sha,
                },
                "runtime": {
                    "local_uv": {
                        "python": "3.13",
                        "entrypoint": ["python", "-c", "print(1)"],
                    }
                },
            }
        ).encode(),
    )
    cat.commit("code+pkg://acme/risk/dev/env", "seed code pkg")

    # 1. preflight_isolated_run with code_runtime_image & rlm_default_model + callbacks
    seen_imgs: list[str] = []
    seen_llms: list[str] = []
    pf_res = preflight_isolated_run(
        cat,
        RunFile(
            settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice", profile_pin=prof_pin),
            agent=AgentSpec(
                name="cm-docker",
                backend="pydantic-ai",
                model="gpt-4o",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
                rlm_default_model="model://acme/risk/dev/fast",
                llm_models=["model://acme/risk/dev/fast"],
            ),
        ),
        on_image_uri=seen_imgs.append,
        on_llm_model_uri=seen_llms.append,
    )
    assert img_uri in seen_imgs
    assert "env:FAST_KEY" in pf_res.credential_refs

    # 2. preflight_isolated_run with code_pkg_uri
    monkeypatch.setattr(runner_mod, "_select_default_code_mode_sandbox", lambda: "bwrap")
    seen_code_srcs: list[str] = []
    preflight_isolated_run(
        cat,
        RunFile(
            settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice", profile_pin=prof_pin),
            agent=AgentSpec(
                name="cm-pkg",
                backend="pydantic-ai",
                model="gpt-4o",
                prompt="hi",
                tool_mode="code",
                code_pkg_uri="code+pkg://acme/risk/dev/env",
            ),
        ),
        on_code_source_uri=seen_code_srcs.append,
    )
    assert any("code://acme/risk/dev/myenv" in u for u in seen_code_srcs)

    # 3. Direct-mode conflict checks in _validate_code_mode_settings
    for bad_spec in (
        AgentSpec(name="d1", backend="pydantic-ai", model="gpt-4o", prompt="p", code_runtime_image=img_uri),
        AgentSpec(
            name="d2", backend="pydantic-ai", model="gpt-4o", prompt="p", code_pkg_uri="code+pkg://acme/risk/dev/env"
        ),
        AgentSpec(name="d3", backend="pydantic-ai", model="gpt-4o", prompt="p", direct_mcp_tools=["sql/q"]),
    ):
        with pytest.raises(RunSettingError):
            asyncio.run(
                run_agent(
                    bad_spec,
                    catalog=cat,
                    org="acme",
                    domain="risk",
                    env="dev",
                    actor="alice",
                    runs_root=tmp_path / "runs-bad",
                    profile=_code_mode_policy(),
                )
            )

    # 4. Full run_agent with code_runtime_image (mocked ImageResolver + CodeSandboxSession + Docker inventory)
    fake_resolved = ResolvedImageContext(
        image_resolved_ref=f"docker.io/library/python@sha256:{'1' * 64}",
        image_id=f"sha256:{'2' * 64}",
        image_uri=img_uri,
        image_pinned_uri=f"{img_uri}?at=commit:abc",
        image_yaml_sha256="3" * 64,
        image_source_kind="registry",
        image_digest=f"sha256:{'1' * 64}",
        user="1000:1000",
    )
    monkeypatch.setattr(ImageResolver, "ensure_image", lambda self, *a, **k: fake_resolved)
    monkeypatch.setattr(
        "provrun.runtime_inventory.collect_docker_inventory_facts",
        lambda *_a, **_k: {"os": "linux", "arch": "x86_64", "interpreters": {"python3": "/usr/bin/python3"}},
    )

    async def _noop_start(self: CodeSandboxSession) -> None:
        self._started = True

    async def _noop_close(self: CodeSandboxSession) -> None:
        self._started = False

    monkeypatch.setattr(cs_mod.CodeSandboxSession, "start", _noop_start)
    monkeypatch.setattr(cs_mod.CodeSandboxSession, "close", _noop_close)

    sm = LocalEnvSecretsManager(environ={"FAST_KEY": "sk-test"})
    out_dk = asyncio.run(
        run_agent(
            AgentSpec(
                name="cm-dk",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
                rlm_default_model="model://acme/risk/dev/fast",
                llm_models=["model://acme/risk/dev/fast"],
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-dk",
            profile_pin=prof_pin,
            secrets_manager=sm,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_dk.status == "completed", out_dk.error
    assert verify_run(out_dk.folder).ok

    # 5. Full run_agent with code_pkg_uri (mocked ensure_uv_venv + sandbox probe)
    monkeypatch.setattr(runner_mod, "_select_default_code_mode_sandbox", lambda: "bwrap")
    fake_venv = tmp_path / "fake_venv"
    (fake_venv / "bin").mkdir(parents=True)
    (fake_venv / "bin" / "python").symlink_to(Path(sys.executable))
    monkeypatch.setattr("provrun.sandbox_uv.ensure_uv_venv", lambda *_a, **_k: fake_venv)

    out_pkg = asyncio.run(
        run_agent(
            AgentSpec(
                name="cm-pkg-run",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_pkg_uri="code+pkg://acme/risk/dev/env",
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-pkg",
            profile_pin=prof_pin,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_pkg.status == "completed", out_pkg.error
    assert verify_run(out_pkg.folder).ok

    # 6. Strict mode blocks local_uv code_pkg_uri when runtime not in allowed_runtimes
    strict_pol = _code_mode_policy(allowed_runtimes=["docker"])
    with pytest.raises(RunSettingError, match="strict mode"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="cm-strict-uv",
                    backend="pydantic-ai",
                    model="scripted",
                    prompt="hi",
                    tool_mode="code",
                    code_pkg_uri="code+pkg://acme/risk/dev/env",
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                mode="strict",
                actor="alice",
                runs_root=tmp_path / "runs-strict-uv",
                profile=strict_pol,
            )
        )


def test_stage1_5b_r1_must_fixes_and_branch_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify every R1 MUST-FIX and close remaining branch coverage across spec, sweep, sandbox, toolset, and runner."""
    from pydantic_ai.exceptions import ModelRetry
    from pydantic_ai.messages import ModelResponse, TextPart
    from pydantic_ai.models.function import FunctionModel

    import provrun.code_sandbox as cs_mod
    import provrun.runner as runner_mod
    from provcat import write_image
    from provevi import ProveviError, write_profile
    from provrun.access import ResourceBroker
    from provrun.backends.pydantic_ai import PydanticAIBackend
    from provrun.image_resolver import ImageResolver, ResolvedImageContext
    from provrun.tools import Tool, ToolRegistry

    # --- spec.py from_dict type guards & build_rerun_spec code_pkg_uri ---
    base_spec = {"name": "a", "backend": "pydantic-ai", "model": "gpt-4o", "prompt": "hi"}
    for bad_key, bad_val in (
        ("tool_mode", 123),
        ("code_runtime_image", 123),
        ("code_pkg_uri", 123),
        ("rlm_default_model", 123),
        ("direct_mcp_tools", "sql/q"),
    ):
        with pytest.raises(TypeError):
            AgentSpec.from_dict({**base_spec, bad_key: bad_val})

    from provrun.evidence import EvidenceRecorder

    store_rr = SqliteStore(tmp_path / "rr_pkg.db")
    rr_folder = tmp_path / "run-rr-pkg"
    rr_folder.mkdir()
    rec = EvidenceRecorder("run-rr-pkg", "alice", rr_folder, store=store_rr)
    rec.emit(
        "run_created",
        "runner",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "dev",
            "spec": {
                **base_spec,
                "tool_mode": "code",
                "code_pkg_uri": "code+pkg://acme/risk/dev/env",
            },
        },
    )
    rec.emit("run_completed", "runner", data={})
    rec.close()
    rr_rf = RunFile.from_dict(build_rerun_spec(store_rr, "run-rr-pkg"))
    assert rr_rf.agent.code_pkg_uri == "code+pkg://acme/risk/dev/env"

    # --- sweep.py line 427: non-string tool_mode ---
    res_bad_tm = lint_sweep_spec(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "setups": [{"name": "s1", "backend": "pydantic-ai", "model": "m", "tool_mode": 123}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    assert not res_bad_tm.ok

    # --- code_sandbox.py: format_inline_turn_output stderr-only & inline stderr ---
    small_err, trunc_sm = format_inline_turn_output(
        exit_code=1,
        timed_out=False,
        stdout="",
        stderr="boom",
        stdout_bytes=0,
        stderr_bytes=4,
        stdout_path=None,
        stderr_path="/scratch/turns/t_stderr.txt",
        inline_cap_bytes=200,
        truncated_output=False,
    )
    assert trunc_sm is False and "--- stderr ---" in small_err

    big_err, trunc_bg = format_inline_turn_output(
        exit_code=1,
        timed_out=False,
        stdout="",
        stderr="E" * 400,
        stdout_bytes=0,
        stderr_bytes=400,
        stdout_path=None,
        stderr_path="/scratch/turns/t_stderr.txt",
        inline_cap_bytes=160,
        truncated_output=False,
    )
    assert trunc_bg is True and "--- stderr preview ---" in big_err
    assert len(big_err.encode("utf-8")) <= 160

    # Unreadable/missing scratch_dir fails closed in _write_scratch_turn_file_nofollow
    ok_miss, warn_miss = _write_scratch_turn_file_nofollow(
        tmp_path / "no_such_scratch", "turn_1.stdout", b"x", uid_differs=False
    )
    assert ok_miss is False and warn_miss is not None

    # --- MF-5 & MF-6 & MF-7 in CodeSandboxSession ---
    # MF-5A: Pre-existing symlink at /scratch/turns is rejected without modifying target
    run_sym = _make_run_spec(tmp_path / "mf5a")
    target_dir = tmp_path / "mf5a_target"
    target_dir.mkdir()
    target_dir.chmod(0o700)
    (run_sym.scratch_dir / "turns").symlink_to(target_dir)
    monkeypatch.setattr(
        cs_mod, "probe_docker", lambda *, docker_bin="docker": DockerProbeResult(ok=True, binary="/usr/bin/docker")
    )
    with pytest.raises(ProvrunError, match="symlink"):
        asyncio.run(
            CodeSandboxSession(
                run_sym,
                runtime_kind="docker",
                image="python@sha256:" + "a" * 64,
                user=f"{os.getuid() + 1}:{os.getgid() + 1}",
                policy=_code_mode_policy(),
            ).start()
        )
    assert stat.S_IMODE(target_dir.stat().st_mode) == 0o700

    # MF-5B + MF-6 + MF-7 + Docker extra dirs + idempotent start/restart + cancel/timeout kill
    ws_dir = tmp_path / "mf5b" / "ws"
    ws_dir.mkdir(parents=True)
    ws_script = ws_dir / "run.sh"
    ws_script.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
    ws_script.chmod(0o750)
    for extra in ("skills", "paged", "ctxpacks"):
        (tmp_path / "mf5b" / extra).mkdir(parents=True, exist_ok=True)
    run_dk = _make_run_spec(
        tmp_path / "mf5b",
        workspace_dir=ws_dir,
        skills_dir=tmp_path / "mf5b" / "skills",
        paged_dir=tmp_path / "mf5b" / "paged",
        context_packs_dir=tmp_path / "mf5b" / "ctxpacks",
    )
    removed_containers: list[str] = []
    monkeypatch.setattr(cs_mod, "_force_remove_container", lambda _b, n: removed_containers.append(n))
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda argv, **_kw: subprocess.CompletedProcess(
            argv, 0, stdout=("PID\n1\n" if len(argv) >= 2 and argv[1] == "top" else "cid\n"), stderr=""
        ),
    )

    killed_procs: list[int] = []

    class _SlowProc:
        def __init__(self, *, sleep_s: float = 5.0) -> None:
            self.pid = None  # triggers proc.kill() branch safely without signalling test process group
            self.returncode: int | None = None
            self._sleep_s = sleep_s
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            self._ev = asyncio.Event()

        async def wait(self) -> int:
            try:
                await asyncio.wait_for(self._ev.wait(), timeout=self._sleep_s)
            except asyncio.TimeoutError:
                self.returncode = 0
            assert self.returncode is not None
            return self.returncode

        def kill(self) -> None:
            killed_procs.append(1)
            self.returncode = -9
            self.stdout.feed_eof()
            self.stderr.feed_eof()
            self._ev.set()

    async def _exercise_mf567() -> None:
        other_uid = f"{os.getuid() + 1}:{os.getgid() + 1}"
        sess = CodeSandboxSession(
            run_dk,
            runtime_kind="docker",
            image="python@sha256:" + "a" * 64,
            user=other_uid,
            policy=_code_mode_policy(code_mode_max_turns=2),
        )
        await sess.start()
        assert sess.container_name is not None
        # Idempotent start()
        await sess.start()
        # MF-5B: sticky bit 0o1777 on output_dir and scratch_dir, 0o755 on turns, exec bit preserved on workspace
        assert stat.S_IMODE(run_dk.output_dir.stat().st_mode) == 0o1777
        assert stat.S_IMODE(run_dk.scratch_dir.stat().st_mode) == 0o1777
        assert stat.S_IMODE((run_dk.scratch_dir / "turns").stat().st_mode) == 0o755
        assert stat.S_IMODE(ws_script.stat().st_mode) & 0o111 == 0o111

        # MF-6: Docker staged /tools/bin/provrun-pid1-wait uses portable #!/usr/bin/env python3 shebang
        assert sess._eff_tools_dir is not None
        shebang = (sess._eff_tools_dir / "bin" / "provrun-pid1-wait").read_text(encoding="utf-8").splitlines()[0]
        assert shebang == "#!/usr/bin/env python3"

        # Verify docker exec command includes workspace/skills/paged/context_packs env vars
        exec_cmd = sess._build_docker_exec_command(script_name="turn_1.py", lang="python", timeout_s=5.0)
        assert "PROVRUN_WORKSPACE_DIR=/workspace" in exec_cmd
        assert "PROVRUN_SKILLS_DIR=/skills" in exec_cmd
        assert "PROVRUN_PAGED_DIR=/paged" in exec_cmd
        assert "PROVRUN_CONTEXT_PACKS_DIR=/context/packs" in exec_cmd

        # Non-string code rejected
        with pytest.raises(RunSettingError, match="string"):
            await sess.execute("turn_1", 123, "python")  # type: ignore[arg-type]

        # MF-7: asyncio.CancelledError kills live turn subprocess and removes Docker container
        async def _fake_slow(*_a: Any, **_k: Any) -> _SlowProc:
            return _SlowProc(sleep_s=30.0)

        monkeypatch.setattr(asyncio, "create_subprocess_exec", _fake_slow)
        task = asyncio.create_task(sess.execute("turn_1", "import time; time.sleep(30)", "python"))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert killed_procs, "CancelledError must kill the live turn subprocess"
        assert removed_containers, "CancelledError must remove the Docker container"

        # MF-R2-3: After CancelledError aborts the session, reuse fails cleanly with ProvrunError (not AssertionError)
        with pytest.raises(ProvrunError, match="started and open"):
            await sess.execute("turn_after_cancel", "print(1)", "python")

        await sess.close()
        # Cannot restart after close
        with pytest.raises(ProvrunError, match="restarted"):
            await sess.start()

        # Fresh session hits host timeout + container recycle + max_turns exceeded
        sess2 = CodeSandboxSession(
            run_dk,
            runtime_kind="docker",
            image="python@sha256:" + "a" * 64,
            user=other_uid,
            policy=_code_mode_policy(code_mode_max_turns=1),
        )
        await sess2.start()
        monkeypatch.setattr(cs_mod, "_HOST_TIMEOUT_GRACE_S", 0.0)
        r_to = await sess2.execute("turn_2", "import time; time.sleep(30)", "python", timeout_s=0.05)
        assert r_to.timed_out is True and r_to.exit_code == 124
        with pytest.raises(ProvrunError, match="turn limit"):
            await sess2.execute("turn_3", "print(3)", "python")
        await sess2.close()

    asyncio.run(_exercise_mf567())

    # Probe failure branches & docker run non-zero exit
    monkeypatch.setattr(
        cs_mod,
        "probe_docker",
        lambda *, docker_bin="docker": DockerProbeResult(ok=False, error="no", remediation="fix"),
    )
    with pytest.raises(RunSettingError, match="docker preflight"):
        asyncio.run(CodeSandboxSession(run_dk, runtime_kind="docker", image="python@sha256:" + "a" * 64).start())
    monkeypatch.setattr(
        cs_mod, "probe_bwrap", lambda *, bwrap_bin="bwrap": SandboxProbeResult(ok=False, error="no", remediation="fix")
    )
    with pytest.raises(RunSettingError, match="bwrap preflight"):
        asyncio.run(CodeSandboxSession(run_dk, runtime_kind="bwrap").start())
    monkeypatch.setattr(
        cs_mod,
        "probe_sandbox_exec",
        lambda *, sandbox_exec_bin="sandbox-exec": SandboxProbeResult(ok=False, error="no", remediation="fix"),
    )
    with pytest.raises(RunSettingError, match="sandbox-exec preflight"):
        asyncio.run(CodeSandboxSession(run_dk, runtime_kind="sandbox_exec").start())

    monkeypatch.setattr(
        cs_mod, "probe_docker", lambda *, docker_bin="docker": DockerProbeResult(ok=True, binary="/usr/bin/docker")
    )
    monkeypatch.setattr(
        subprocess, "run", lambda argv, **_kw: subprocess.CompletedProcess(argv, 1, stdout="", stderr="daemon boom")
    )
    with pytest.raises(ProvrunError, match="daemon boom"):
        asyncio.run(CodeSandboxSession(run_dk, runtime_kind="docker", image="python@sha256:" + "a" * 64).start())

    # --- backends/pydantic_ai.py remaining branches ---
    from provrun.backends.pydantic_ai import _direct_host_mcp_toolset, code_mode_toolset

    class _ErrRunner:
        turn_count = 0

        async def start(self) -> None:
            return None

        async def execute(
            self, turn_id: str, code: str, lang: str = "python", *, timeout_s: float | None = None
        ) -> Any:
            del turn_id, lang, timeout_s
            if code == "ERR":
                raise ProvrunError("sandbox crashed")
            self.turn_count += 1
            return CodeTurnResult(
                turn_id="turn_1",
                turn_index=1,
                lang="python",
                exit_code=0,
                timed_out=False,
                duration_ms=2.0,
                stdout="ok",
                stderr="",
                stdout_bytes=2,
                stderr_bytes=0,
                stdout_lines=1,
                stderr_lines=0,
                script_sha256="a" * 64,
                stdout_sha256="b" * 64,
                stderr_sha256="c" * 64,
                stdout_path=None,
                stderr_path=None,
                truncated_output=False,
                truncated_inline=False,
                inline_output="ok",
                container_recycled=True,
            )

        async def close(self) -> None:
            return None

    emitted_cm: list[dict[str, Any]] = []
    f_ctx = SimpleNamespace(
        recorder=SimpleNamespace(emit=lambda _t, _c, *, data=None, **_k: emitted_cm.append(dict(data or {}))),
        run_id="r-cm",
        run_uri="run://a/b/c/r-cm",
    )
    cm_ts = code_mode_toolset(_ErrRunner(), {"servers": [], "tools": ["not-a-dict"]}, f_ctx)

    async def _exercise_cm_edges() -> None:
        tmap = await cm_ts.get_tools(None)
        res_s = await cm_ts.call_tool("search_tools", {"query": "x"}, None, tmap["search_tools"])
        assert res_s["total_matches"] == 0
        with pytest.raises(ModelRetry, match="sandbox crashed"):
            await cm_ts.call_tool("run_code", {"code": "ERR"}, None, tmap["run_code"])
        await cm_ts.call_tool("run_code", {"code": "print(1)"}, None, tmap["run_code"])
        assert emitted_cm[-1]["container_recycled"] is True

    asyncio.run(_exercise_cm_edges())

    # _direct_host_mcp_toolset edge cases: mcp:// unauthorized/authorized, ambiguous server name, allowed_tools block,
    # duplicate dedup, unknown exposed tool, non-mapping tool_args, non-retryable McpGatewayError
    ambig_session = SimpleNamespace(
        execution_id="ex-ambig",
        servers={
            "mcp://acme/d1/dev/dup": SimpleNamespace(name="dup", policy=SimpleNamespace(allowed_tools=("q",))),
            "mcp://acme/d2/dev/dup": SimpleNamespace(name="dup", policy=SimpleNamespace(allowed_tools=("q",))),
        },
    )
    idx_ambig = {
        "tools": [
            {"server": "dup", "server_uri": "mcp://acme/d1/dev/dup", "name": "q"},
            {"server": "dup", "server_uri": "mcp://acme/d2/dev/dup", "name": "q"},
        ]
    }

    class _FatalGw:
        def call_tool(self, *_a: Any, **_k: Any) -> Any:
            raise McpGatewayError("internal server error", status_code=500)

    with pytest.raises(RunSettingError, match="unauthorized"):
        _direct_host_mcp_toolset(
            gateway=_FatalGw(),
            session=ambig_session,
            direct_mcp_tools=["mcp://acme/d1/dev/other/q"],
            tool_index=idx_ambig,
        )
    with pytest.raises(RunSettingError, match="ambiguous"):
        _direct_host_mcp_toolset(
            gateway=_FatalGw(),
            session=ambig_session,
            direct_mcp_tools=["dup/q"],
            tool_index=idx_ambig,
        )
    with pytest.raises(RunSettingError, match="allowed_tools"):
        _direct_host_mcp_toolset(
            gateway=_FatalGw(),
            session=ambig_session,
            direct_mcp_tools=["mcp://acme/d1/dev/dup/forbidden"],
            tool_index=idx_ambig,
        )
    dedup_ts = _direct_host_mcp_toolset(
        gateway=_FatalGw(),
        session=ambig_session,
        direct_mcp_tools=["mcp://acme/d1/dev/dup/q", "mcp://acme/d1/dev/dup/q"],
        tool_index=idx_ambig,
    )
    assert dedup_ts.id is not None

    async def _exercise_hybrid_edges() -> None:
        ht = await dedup_ts.get_tools(None)
        assert len(ht) == 1
        only_name = next(iter(ht))
        with pytest.raises(ModelRetry, match="Unknown"):
            await dedup_ts.call_tool("nope", {}, None, ht[only_name])
        with pytest.raises(ModelRetry, match="JSON object"):
            await dedup_ts.call_tool(only_name, ["not-a-dict"], None, ht[only_name])  # type: ignore[arg-type]
        with pytest.raises(McpGatewayError, match="internal server error"):
            await dedup_ts.call_tool(only_name, {}, None, ht[only_name])

    asyncio.run(_exercise_hybrid_edges())

    # _write_response_txt_safe rejects non-regular file (directory at response.txt)
    out_dir_nonreg = tmp_path / "out_nonreg"
    (out_dir_nonreg / "response.txt").mkdir(parents=True)
    with pytest.raises(ProvrunError, match="regular file"):
        _write_response_txt_safe(out_dir_nonreg, "hi")

    # PydanticAIBackend.execute() direct guards (code+tools, missing session, hybrid non-in_process, missing gateway)
    reg = ToolRegistry()
    reg.add(Tool(name="remote_tool", fn=lambda: "x", mode="remote_mcp"))
    pb = PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")])), registry=reg)
    r_spec = _make_run_spec(tmp_path / "pb_guards")
    with pytest.raises(RunSettingError, match="agent.tools"):
        asyncio.run(
            pb.execute(
                f_ctx,
                AgentSpec(name="a", backend="pydantic-ai", model="m", prompt="p", tool_mode="code", tools=["add_note"]),
                r_spec,
            )
        )
    with pytest.raises(RunSettingError, match="CodeSandboxSession"):
        asyncio.run(
            pb.execute(
                f_ctx,
                AgentSpec(name="a", backend="pydantic-ai", model="m", prompt="p", tool_mode="code"),
                r_spec,
            )
        )
    r_spec.code_sandbox_session = _ErrRunner()
    with pytest.raises(ValueError, match="in_process"):
        asyncio.run(
            pb.execute(
                f_ctx,
                AgentSpec(
                    name="a", backend="pydantic-ai", model="m", prompt="p", tool_mode="hybrid", tools=["remote_tool"]
                ),
                r_spec,
            )
        )
    with pytest.raises(RunSettingError, match="BrokerGateway"):
        asyncio.run(
            pb.execute(
                f_ctx,
                AgentSpec(
                    name="a",
                    backend="pydantic-ai",
                    model="m",
                    prompt="p",
                    tool_mode="hybrid",
                    direct_mcp_tools=["sql/query"],
                ),
                r_spec,
            )
        )
    # Hybrid direct_mcp_tools wired cleanly in PydanticAIBackend.execute()
    r_spec.broker_gateway = _FatalGw()
    r_spec.broker_session = ambig_session
    r_spec.tool_index = idx_ambig
    pb_ok = PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("hybrid-ok")])))
    hyb_rec = EvidenceRecorder("r-hyb", "alice", r_spec.scratch_dir.parent)
    f_ctx_full = SimpleNamespace(
        recorder=hyb_rec,
        run_id="r-hyb",
        run_uri="run://a/b/c/r-hyb",
        on_text=None,
        custom_prices=None,
    )
    try:
        res_pb = asyncio.run(
            pb_ok.execute(
                f_ctx_full,
                AgentSpec(
                    name="a",
                    backend="pydantic-ai",
                    model="m",
                    prompt="p",
                    tool_mode="hybrid",
                    direct_mcp_tools=["mcp://acme/d1/dev/dup/q"],
                    limits={"retries": {"tools": 1}},
                ),
                r_spec,
            )
        )
    finally:
        hyb_rec.close()
    assert res_pb.output == "hybrid-ok"

    # --- MF-1, MF-2, MF-3, MF-4 + runner.py edge branches ---
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(tmp_path / "store_mf")}},
        "schemes": {
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
            "image": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///images/{org}/{domain}/{env}/{name}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///codepkgs/{org}/{domain}/{env}/{name}/{path}",
            },
            "code": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///codesrc/{org}/{domain}/{env}/{name}/{path}",
            },
        },
    }
    cfg_p = tmp_path / "cat_mf.yaml"
    cfg_p.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    cat = Catalog.open(str(cfg_p))

    img_uri = "image://acme/risk/dev/py313"
    img_pin_r1, img_sha_r1 = write_image(
        cat,
        img_uri,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "py313",
            "source": {"kind": "registry", "registry": "docker.io", "ref": "docker.io/library/python:3.13-slim"},
            "digest": "sha256:" + "1" * 64,
            "image_id": "sha256:" + "2" * 64,
            "user": "1000:1000",
            "attestation": {"kind": "cosign", "subject": "https://ci.example/build", "issuer": "https://oidc.example"},
        },
    )
    prof_bwrap_only, _ = write_profile(
        cat,
        "profile://acme/risk/dev/bwrap-only",
        {
            "api_version": "provevi.profile/v1",
            "execution": {
                "allow_code_mode": True,
                "allowed_runtimes": ["bwrap"],
                "allowed_images": ["image://acme/risk/dev/*"],
                "allowed_image_sources": ["registry"],
                "allowed_image_registries": ["docker.io"],
            },
        },
    )
    # MF-4: allowed_runtimes=[bwrap] blocks Docker Code Mode in BOTH preflight_isolated_run and run_agent
    with pytest.raises(ProveviError, match="forbids runtime"):
        preflight_isolated_run(
            cat,
            RunFile(
                settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice", profile_pin=prof_bwrap_only),
                agent=AgentSpec(
                    name="dk-blocked",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_runtime_image=img_uri,
                ),
            ),
        )
    with pytest.raises(RunSettingError, match="forbids runtime"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="dk-blocked",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_runtime_image=img_uri,
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-mf4",
                profile_pin=prof_bwrap_only,
            )
        )

    # MF-2: Outer ResourceBroker profile Code Mode caps are intersected (min) with looser run profile
    tight_outer = _code_mode_policy(
        code_mode_max_turns=2,
        code_mode_turn_timeout_s=5.0,
        code_mode_inline_stdout_bytes=512,
        code_mode_max_turn_output_bytes=8192,
    )
    loose_inner = _code_mode_policy(
        code_mode_max_turns=16,
        code_mode_turn_timeout_s=60.0,
        code_mode_inline_stdout_bytes=4096,
        code_mode_max_turn_output_bytes=16_777_216,
    )
    seen_caps: dict[str, Any] = {}

    async def _cap_start(self: CodeSandboxSession) -> None:
        seen_caps["max_turns"] = self.max_turns
        seen_caps["timeout"] = self.default_timeout_s
        seen_caps["inline"] = self.inline_stdout_bytes
        seen_caps["max_out"] = self.max_turn_output_bytes
        self._started = True

    async def _cap_close(self: CodeSandboxSession) -> None:
        self._started = False

    monkeypatch.setattr(runner_mod, "_select_default_code_mode_sandbox", lambda: "bwrap")
    monkeypatch.setattr(cs_mod.CodeSandboxSession, "start", _cap_start)
    monkeypatch.setattr(cs_mod.CodeSandboxSession, "close", _cap_close)

    out_mf2 = asyncio.run(
        run_agent(
            AgentSpec(name="mf2", backend="pydantic-ai", model="scripted", prompt="hi", tool_mode="code"),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-mf2",
            broker=ResourceBroker(profile=tight_outer),
            profile=loose_inner,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_mf2.status == "completed", out_mf2.error
    assert seen_caps == {"max_turns": 2, "timeout": 5.0, "inline": 512, "max_out": 8192}

    # MF-1: ensure_uv_venv receives exact keyword arguments (lockfile=..., expected_lockfile_sha256=...)
    cat.put("code://acme/risk/dev/envsrc/pyproject.toml", b"[project]\nname='x'\nversion='0.1.0'\n")
    cat.put("code://acme/risk/dev/envsrc/uv.lock", b"version = 1\n")
    src_c = str(cat.commit("code://acme/risk/dev/envsrc", "seed")).split("commit:")[-1]
    lsha = hashlib.sha256(b"version = 1\n").hexdigest()
    cat.put(
        "code+pkg://acme/risk/dev/env1/code.yaml",
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "tool",
                "name": "env1",
                "source": {
                    "repo": "code://acme/risk/dev/envsrc",
                    "commit": src_c,
                    "lockfile": "uv.lock",
                    "lockfile_sha256": lsha,
                },
                "runtime": {"local_uv": {"python": "3.13", "entrypoint": ["python", "-c", "print(1)"]}},
            }
        ).encode(),
    )
    cat.commit("code+pkg://acme/risk/dev/env1", "seed")

    fake_venv = tmp_path / "mf1_venv"
    (fake_venv / "bin").mkdir(parents=True)
    (fake_venv / "bin" / "python").symlink_to(Path(sys.executable))
    venv_calls: list[tuple[Path, str, str]] = []

    def _strict_ensure_uv_venv(
        code_dir: Path, *, lockfile: str = "uv.lock", expected_lockfile_sha256: str = ""
    ) -> Path:
        venv_calls.append((code_dir, lockfile, expected_lockfile_sha256))
        return fake_venv

    monkeypatch.setattr("provrun.sandbox_uv.ensure_uv_venv", _strict_ensure_uv_venv)
    out_mf1 = asyncio.run(
        run_agent(
            AgentSpec(
                name="mf1",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_pkg_uri="code+pkg://acme/risk/dev/env1",
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-mf1",
            profile=_code_mode_policy(),
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_mf1.status == "completed", out_mf1.error
    assert len(venv_calls) == 1 and venv_calls[0][1] == "uv.lock" and venv_calls[0][2] == lsha

    # MF-3: Pre-supplied resolved_image is verified against code_runtime_image (URI/digest/id/attestation)
    pol_dk = _code_mode_policy(
        allowed_images=["image://acme/risk/dev/*"],
        allowed_image_sources=["registry"],
        allowed_image_registries=["docker.io"],
    )
    monkeypatch.setattr(
        "provrun.runtime_inventory.collect_docker_inventory_facts",
        lambda *_a, **_k: {"os": "linux", "arch": "x86_64", "interpreters": {"python3": "/usr/bin/python3"}},
    )
    for bad_ri, needle in (
        (
            ResolvedImageContext(
                image_resolved_ref=f"docker.io/library/python@sha256:{'1' * 64}",
                image_id=f"sha256:{'2' * 64}",
                image_uri="image://acme/risk/dev/wrong",
                image_pinned_uri=img_pin_r1,
                image_yaml_sha256=img_sha_r1,
                image_digest=f"sha256:{'1' * 64}",
                attestation_kind="cosign",
                attestation_verified=True,
            ),
            "conflicts with container image URI",
        ),
        (
            ResolvedImageContext(
                image_resolved_ref=f"docker.io/library/python@sha256:{'9' * 64}",
                image_id=f"sha256:{'2' * 64}",
                image_uri=img_uri,
                image_pinned_uri=img_pin_r1,
                image_yaml_sha256=img_sha_r1,
                image_digest=f"sha256:{'9' * 64}",
                attestation_kind="cosign",
                attestation_verified=True,
            ),
            "digest",
        ),
        (
            ResolvedImageContext(
                image_resolved_ref=f"docker.io/library/python@sha256:{'1' * 64}",
                image_id=f"sha256:{'9' * 64}",
                image_uri=img_uri,
                image_pinned_uri=img_pin_r1,
                image_yaml_sha256=img_sha_r1,
                image_digest=f"sha256:{'1' * 64}",
                attestation_kind="cosign",
                attestation_verified=True,
            ),
            "image_id",
        ),
    ):
        out_bad_ri = asyncio.run(
            run_agent(
                AgentSpec(
                    name="mf3-bad",
                    backend="pydantic-ai",
                    model="scripted",
                    prompt="hi",
                    tool_mode="code",
                    code_runtime_image=img_uri,
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-mf3-bad",
                profile=pol_dk,
                resolved_image=bad_ri,
                backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
            )
        )
        assert out_bad_ri.status == "failed" and needle in str(out_bad_ri.error)

    # Strict mode rejects unattested pre-resolved image; attested matching image succeeds!
    unattested_ri = ResolvedImageContext(
        image_resolved_ref=f"docker.io/library/python@sha256:{'1' * 64}",
        image_id=f"sha256:{'2' * 64}",
        image_uri=img_uri,
        image_pinned_uri=img_pin_r1,
        image_yaml_sha256=img_sha_r1,
        image_digest=f"sha256:{'1' * 64}",
        attestation_kind="cosign",
        attestation_verified=False,
    )
    out_strict_unatt = asyncio.run(
        run_agent(
            AgentSpec(
                name="mf3-unatt",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            mode="strict",
            actor="alice",
            runs_root=tmp_path / "runs-mf3-unatt",
            profile=pol_dk,
            resolved_image=unattested_ri,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_strict_unatt.status == "failed" and "attestation" in str(out_strict_unatt.error)

    attested_ri = ResolvedImageContext(
        image_resolved_ref=f"docker.io/library/python@sha256:{'1' * 64}",
        image_id=f"sha256:{'2' * 64}",
        image_uri=img_uri,
        image_pinned_uri=img_pin_r1,
        image_yaml_sha256=img_sha_r1,
        image_digest=f"sha256:{'1' * 64}",
        attestation_kind="cosign",
        attestation_verified=True,
    )
    out_strict_ok = asyncio.run(
        run_agent(
            AgentSpec(
                name="mf3-ok",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            mode="strict",
            actor="alice",
            runs_root=tmp_path / "runs-mf3-ok",
            profile=pol_dk,
            resolved_image=attested_ri,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_strict_ok.status == "completed", out_strict_ok.error

    # Remaining runner.py error branches: code_pkg_uri without local_uv, code_pkg_uri+code_dir conflict,
    # blank rlm_default_model, catalog=None, disallowed image, disallowed default runtime
    assert _validate_rlm_default_model_binding("   ", []) is None
    cat.put(
        "code+pkg://acme/risk/dev/container-only/code.yaml",
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "tool",
                "name": "container-only",
                "source": {"repo": "code://acme/risk/dev/envsrc", "commit": src_c},
                "runtime": {"container": {"image": img_uri, "entrypoint": ["python3"]}},
            }
        ).encode(),
    )
    cat.commit("code+pkg://acme/risk/dev/container-only", "seed")
    with pytest.raises(RunSettingError, match="local_uv"):
        preflight_isolated_run(
            cat,
            RunFile(
                settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice", profile_pin=prof_bwrap_only),
                agent=AgentSpec(
                    name="no-uv",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_pkg_uri="code+pkg://acme/risk/dev/container-only",
                ),
            ),
        )
    with pytest.raises(RunSettingError, match="local_uv"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="no-uv",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_pkg_uri="code+pkg://acme/risk/dev/container-only",
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-nouv",
                profile=_code_mode_policy(),
            )
        )
    with pytest.raises(RunSettingError, match="code-package-capable backend"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="conf",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_pkg_uri="code+pkg://acme/risk/dev/env1",
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-conf",
                profile=_code_mode_policy(),
                code_dir=tmp_path,
            )
        )
    # Default bwrap Code Mode blocked when profile allows only docker
    with pytest.raises(RunSettingError, match="forbids runtime"):
        asyncio.run(
            run_agent(
                AgentSpec(name="def-blk", backend="pydantic-ai", model="gpt-4o", prompt="hi", tool_mode="code"),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-defblk",
                profile=_code_mode_policy(allowed_runtimes=["docker"]),
            )
        )
    # Disallowed image registry rejected on code_runtime_image
    with pytest.raises(RunSettingError):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="bad-reg",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_runtime_image=img_uri,
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-badreg",
                profile=_code_mode_policy(allowed_image_registries=["ghcr.io"]),
            )
        )
    # Unused import guard: ImageResolver kept referenced
    assert ImageResolver is not None


def test_stage1_5b_remaining_diff_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Close remaining diff-coverage lines in pydantic_ai.py, code_sandbox.py, and runner.py."""
    import signal
    from types import SimpleNamespace

    from pydantic_ai.messages import ModelResponse, TextPart
    from pydantic_ai.models.function import FunctionModel

    import provrun.backends.pydantic_ai as pai_mod
    import provrun.code_sandbox as cs_mod
    import provrun.runner as runner_mod
    from provcat import write_image
    from provevi import write_profile
    from provrun.access import Grant, ResourceBroker
    from provrun.backends.pydantic_ai import PydanticAIBackend, _write_response_txt_safe
    from provrun.code_sandbox import _docker_top_pid_count
    from provrun.image_resolver import ImageResolver, ResolvedImageContext
    from provrun.runner import _validate_code_mode_settings
    from provrun.secrets import SecretLease, SecretsManager
    from provrun.tools import Tool, ToolRegistry

    # --- pydantic_ai.py:982-983 (_write_response_txt_safe write error) ---
    out_dir = tmp_path / "out_err"
    out_dir.mkdir()
    monkeypatch.setattr(
        pai_mod,
        "write_regular_file_nofollow",
        lambda *_a, **_k: (_ for _ in ()).throw(OSError("disk full")),
    )
    with pytest.raises(ProvrunError, match="disk full"):
        _write_response_txt_safe(out_dir, "hello")
    monkeypatch.undo()

    # --- pydantic_ai.py:1199 (direct mode forbids non-in_process tools) ---
    run_direct = _make_run_spec(tmp_path / "direct_subproc")
    reg_sub = ToolRegistry()
    reg_sub.add(Tool(name="sub_tool", fn=lambda: "ok", mode="remote_mcp"))
    with pytest.raises(ValueError, match="in_process"):
        asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")])),
                registry=reg_sub,
            ).execute(
                SimpleNamespace(tools=reg_sub, recorder=SimpleNamespace(emit=lambda *_a, **_k: None)),  # type: ignore[arg-type]
                AgentSpec(name="d", backend="pydantic-ai", model="scripted", prompt="hi", tools=["sub_tool"]),
                run_direct,
            )
        )

    # --- code_sandbox.py:387-388, 390, 393 (_docker_top_pid_count failure branches) ---
    monkeypatch.setattr(subprocess, "run", lambda *_a, **_k: (_ for _ in ()).throw(OSError("no docker")))
    assert _docker_top_pid_count("docker", "c") is None
    monkeypatch.setattr(
        subprocess, "run", lambda argv, **_k: subprocess.CompletedProcess(argv, 1, stdout="", stderr="err")
    )
    assert _docker_top_pid_count("docker", "c") is None
    monkeypatch.setattr(
        subprocess, "run", lambda argv, **_k: subprocess.CompletedProcess(argv, 0, stdout="BADHEADER\n", stderr="")
    )
    assert _docker_top_pid_count("docker", "c") is None
    monkeypatch.undo()

    # --- code_sandbox.py:965-966, 973-974 (os.killpg on timeout & CancelledError when proc.pid is set) ---
    run_pg = _make_run_spec(tmp_path / "killpg")
    killpg_calls: list[tuple[int, int]] = []
    active_procs: list[Any] = []

    class _PidProc:
        def __init__(self, pid: int) -> None:
            self.pid = pid
            self.returncode: int | None = None
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            self._ev = asyncio.Event()
            active_procs.append(self)

        async def wait(self) -> int:
            await self._ev.wait()
            assert self.returncode is not None
            return self.returncode

        def terminate_now(self) -> None:
            self.returncode = -9
            self.stdout.feed_eof()
            self.stderr.feed_eof()
            self._ev.set()

    def _fake_killpg(pid: int, sig: int) -> None:
        killpg_calls.append((pid, sig))
        for p in active_procs:
            if p.pid == pid:
                p.terminate_now()

    monkeypatch.setattr(os, "killpg", _fake_killpg)
    monkeypatch.setattr(
        cs_mod,
        "probe_bwrap",
        lambda *, bwrap_bin="bwrap": SimpleNamespace(ok=True, binary="/usr/bin/bwrap", error="", remediation=""),
    )
    monkeypatch.setattr(cs_mod, "_HOST_TIMEOUT_GRACE_S", 0.0)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", lambda *_a, **_k: asyncio.sleep(0, result=_PidProc(424242)))

    async def _run_killpg() -> None:
        sess = CodeSandboxSession(
            run_pg,
            runtime_kind="bwrap",
            policy=_code_mode_policy(code_mode_max_turns=4),
        )
        await sess.start()
        res_to = await sess.execute("turn_1", "import time; time.sleep(10)", "python", timeout_s=0.02)
        assert res_to.timed_out is True and res_to.exit_code == 124
        t = asyncio.create_task(sess.execute("turn_2", "import time; time.sleep(10)", "python", timeout_s=10.0))
        await asyncio.sleep(0.05)
        t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t
        await sess.close()

    asyncio.run(_run_killpg())
    assert killpg_calls == [(424242, signal.SIGKILL), (424242, signal.SIGKILL)]
    monkeypatch.undo()

    # --- runner.py:675, 682 (_validate_code_mode_settings direct defensive guards) ---
    pol_ok = _code_mode_policy()
    with pytest.raises(RunSettingError, match="both code_runtime_image and code_pkg_uri"):
        _validate_code_mode_settings(
            SimpleNamespace(
                backend="pydantic-ai",
                tool_mode="code",
                tools=(),
                direct_mcp_tools=(),
                code_runtime_image="image://a/b/c/d",
                code_pkg_uri="code+pkg://a/b/c/d",
                rlm_default_model=None,
                settings={},
                model="gpt-4o",
            ),
            active_policies=(pol_ok,),
            code_pkg_uri=None,
            code_dir=None,
        )
    with pytest.raises(RunSettingError, match="conflicts"):
        _validate_code_mode_settings(
            SimpleNamespace(
                backend="pydantic-ai",
                tool_mode="code",
                tools=(),
                direct_mcp_tools=(),
                code_runtime_image=None,
                code_pkg_uri="code+pkg://a/b/c/d",
                rlm_default_model=None,
                settings={},
                model="gpt-4o",
            ),
            active_policies=(pol_ok,),
            code_pkg_uri=None,
            code_dir=tmp_path,
        )

    # --- runner.py remaining branches ---
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(tmp_path / "store_cov")}},
        "schemes": {
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
            "image": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///images/{org}/{domain}/{env}/{name}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///codepkgs/{org}/{domain}/{env}/{name}/{path}",
            },
            "code": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///codesrc/{org}/{domain}/{env}/{name}/{path}",
            },
        },
    }
    cfg_p = tmp_path / "cat_cov.yaml"
    cfg_p.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    cat = Catalog.open(str(cfg_p))

    img_uri = "image://acme/risk/dev/py313"
    img_pin_r1, img_sha_r1 = write_image(
        cat,
        img_uri,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "py313",
            "source": {"kind": "registry", "registry": "docker.io", "ref": "docker.io/library/python:3.13-slim"},
            "digest": "sha256:" + "1" * 64,
            "image_id": "sha256:" + "2" * 64,
            "user": "1000:1000",
            "attestation": {"kind": "cosign", "subject": "https://ci.example/build", "issuer": "https://oidc.example"},
        },
    )
    cat.put("code://acme/risk/dev/envsrc/pyproject.toml", b"[project]\nname='x'\nversion='0.1.0'\n")
    cat.put("code://acme/risk/dev/envsrc/uv.lock", b"version = 1\n")
    src_c = str(cat.commit("code://acme/risk/dev/envsrc", "seed")).split("commit:")[-1]
    lsha = hashlib.sha256(b"version = 1\n").hexdigest()
    cat.put(
        "code+pkg://acme/risk/dev/env1/code.yaml",
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "tool",
                "name": "env1",
                "source": {
                    "repo": "code://acme/risk/dev/envsrc",
                    "commit": src_c,
                    "lockfile": "uv.lock",
                    "lockfile_sha256": lsha,
                },
                "runtime": {"local_uv": {"python": "3.13", "entrypoint": ["python", "-c", "print(1)"]}},
            }
        ).encode(),
    )
    cat.commit("code+pkg://acme/risk/dev/env1", "seed")
    prof_dk_only, _ = write_profile(
        cat,
        "profile://acme/risk/dev/dk-only",
        {
            "api_version": "provevi.profile/v1",
            "execution": {"allow_code_mode": True, "allowed_runtimes": ["docker"]},
        },
    )

    monkeypatch.setattr(runner_mod, "_select_default_code_mode_sandbox", lambda: "bwrap")

    # runner.py:1143 (preflight_isolated_run strict mode rejects local_uv when bwrap not in allowed_runtimes)
    with pytest.raises(RunSettingError, match="strict mode"):
        preflight_isolated_run(
            cat,
            RunFile(
                settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice", profile_pin=prof_dk_only),
                agent=AgentSpec(
                    name="pf-strict-uv",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_pkg_uri="code+pkg://acme/risk/dev/env1",
                ),
            ),
            mode="strict",
        )

    # runner.py:2322 & 2372 (catalog=None with code_runtime_image / code_pkg_uri)
    with pytest.raises(RunSettingError, match="catalog"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="nocat-img",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_runtime_image=img_uri,
                ),
                catalog=None,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-nocat-img",
                profile=_code_mode_policy(),
            )
        )
    with pytest.raises(RunSettingError, match="catalog"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="nocat-pkg",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_pkg_uri="code+pkg://acme/risk/dev/env1",
                ),
                catalog=None,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-nocat-pkg",
                profile=_code_mode_policy(),
            )
        )

    # runner.py:2377-2378 (disallowed code+pkg URI scheme) & 2407-2408 (lenient mode disallowed runtime on code_pkg_uri)
    with pytest.raises(RunSettingError):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="bad-scheme",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_pkg_uri="code+pkg://acme/risk/dev/env1",
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-badscheme",
                profile=compile_profile_policy(
                    {
                        "api_version": "provevi.profile/v1",
                        "access": {"denied_schemes": ["code+pkg"]},
                        "execution": {"allow_code_mode": True},
                    }
                ),
            )
        )
    with pytest.raises(RunSettingError, match="forbids runtime"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="lenient-rt",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_pkg_uri="code+pkg://acme/risk/dev/env1",
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-lenient-rt",
                profile=_code_mode_policy(allowed_runtimes=["docker"]),
            )
        )

    # runner.py:2332, 2382, 2415 (early_denied when broker denies image, code+pkg, or code_source)
    class _DenySchemeBroker(ResourceBroker):
        def __init__(self, deny_scheme: str, **kw: Any) -> None:
            super().__init__(**kw)
            self._deny_scheme = deny_scheme

        def decide(self, ctx: Any, uri: str, mode: str, purpose: str) -> Grant:
            if uri.startswith(self._deny_scheme):
                return Grant("grant-deny", uri, mode, "deny", f"denied {self._deny_scheme}", None, "deny_test")
            return super().decide(ctx, uri, mode, purpose)

    pol_dk = _code_mode_policy(
        allowed_images=["image://acme/risk/dev/*"],
        allowed_image_sources=["registry"],
        allowed_image_registries=["docker.io"],
    )
    out_d1 = asyncio.run(
        run_agent(
            AgentSpec(
                name="d-img",
                backend="pydantic-ai",
                model="gpt-4o",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-d1",
            broker=_DenySchemeBroker("image://", profile=pol_dk),
        )
    )
    assert out_d1.status == "failed" and "denied" in str(out_d1.error)

    out_d2 = asyncio.run(
        run_agent(
            AgentSpec(
                name="d-pkg",
                backend="pydantic-ai",
                model="gpt-4o",
                prompt="hi",
                tool_mode="code",
                code_pkg_uri="code+pkg://acme/risk/dev/env1",
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-d2",
            broker=_DenySchemeBroker("code+pkg://", profile=_code_mode_policy()),
        )
    )
    assert out_d2.status == "failed" and "denied" in str(out_d2.error)

    out_d3 = asyncio.run(
        run_agent(
            AgentSpec(
                name="d-src",
                backend="pydantic-ai",
                model="gpt-4o",
                prompt="hi",
                tool_mode="code",
                code_pkg_uri="code+pkg://acme/risk/dev/env1",
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-d3",
            broker=_DenySchemeBroker("code://", allow=["code+pkg://acme/risk/dev/env1"], profile=_code_mode_policy()),
        )
    )
    assert out_d3.status == "failed" and "denied" in str(out_d3.error)

    # runner.py:2419 (code_pkg_uri source snapshot kind != 'folder')
    orig_snap = cat.snapshot
    monkeypatch.setattr(
        cat,
        "snapshot",
        lambda u, *a, **k: (
            SimpleNamespace(kind="file", path=tmp_path / "f") if str(u).startswith("code://") else orig_snap(u, *a, **k)
        ),
    )
    with pytest.raises(RunSettingError, match="must be a folder"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="file-src",
                    backend="pydantic-ai",
                    model="gpt-4o",
                    prompt="hi",
                    tool_mode="code",
                    code_pkg_uri="code+pkg://acme/risk/dev/env1",
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-filesrc",
                profile=_code_mode_policy(),
            )
        )
    monkeypatch.setattr(cat, "snapshot", orig_snap)

    # runner.py:3204-3205 (pre-resolved image fails pol.check_image), 3212 (lease revoked),
    # and 3549-3551 (fallback cm_img_ref)
    async def _noop_start(self: CodeSandboxSession) -> None:
        self._started = True

    async def _noop_close(self: CodeSandboxSession) -> None:
        self._started = False

    monkeypatch.setattr(cs_mod.CodeSandboxSession, "start", _noop_start)
    monkeypatch.setattr(cs_mod.CodeSandboxSession, "close", _noop_close)
    monkeypatch.setattr(
        "provrun.runtime_inventory.collect_docker_inventory_facts",
        lambda *_a, **_k: {"os": "linux", "arch": "x86_64", "interpreters": {"python3": "/usr/bin/python3"}},
    )

    bad_reg_ri = ResolvedImageContext(
        image_resolved_ref=f"ghcr.io/evil/python@sha256:{'1' * 64}",
        image_id=f"sha256:{'2' * 64}",
        image_uri=img_uri,
        image_digest=f"sha256:{'1' * 64}",
        attestation_verified=True,
    )
    out_bad_reg = asyncio.run(
        run_agent(
            AgentSpec(
                name="ri-badreg",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-ri-badreg",
            profile=pol_dk,
            resolved_image=bad_reg_ri,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_bad_reg.status == "failed"

    revoked_leases: list[str] = []

    class _TrackingSM(SecretsManager):
        def supports(self, scheme: str) -> bool:
            return scheme == "env"

        def resolve(self, ref: str, *, ttl_seconds: int = 3600) -> SecretLease:
            del ttl_seconds
            return SecretLease(ref=ref, scheme="env", lease_id="lease-img-1")

        def revoke(self, lease: SecretLease) -> None:
            revoked_leases.append(lease.lease_id)

    class _LeaseBroker(ResourceBroker):
        def authorize_container_image(
            self, ctx: Any, image_uri: str, **kw: Any
        ) -> tuple[Grant, Any, SecretLease | None]:
            grant, manifest, _ = super().authorize_container_image(ctx, image_uri, **kw)
            lease = SecretLease(ref="env:REG_TOKEN", scheme="env", lease_id="lease-img-1")
            return grant, manifest, lease

    monkeypatch.setattr(ImageResolver, "ensure_image", lambda *_a, **_k: None)
    out_fb = asyncio.run(
        run_agent(
            AgentSpec(
                name="ri-fallback",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-ri-fb",
            broker=_LeaseBroker(allow=[img_uri], profile=pol_dk, secrets_manager=_TrackingSM()),
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_fb.status == "completed", out_fb.error
    assert revoked_leases == ["lease-img-1"]


def test_stage1_5b_r2_must_fixes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify R2 MUST-FIXes: multi-layer broker profiles, strict resolved_image checks, and Docker orphan cleanup."""
    import threading
    from pydantic_ai.messages import ModelResponse, TextPart
    from pydantic_ai.models.function import FunctionModel

    import provrun.code_sandbox as cs_mod
    import provrun.runner as runner_mod
    from provcat import write_image
    from provevi import ProveviError
    from provrun.access import ResourceBroker
    from provrun.backends.pydantic_ai import PydanticAIBackend
    from provrun.image_resolver import ImageResolver, ResolvedImageContext

    cfg = {
        "stores": {"local": {"driver": "file", "root": str(tmp_path / "store_r2")}},
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///images/{org}/{domain}/{env}/{name}/{path}",
            },
        },
    }
    cfg_p = tmp_path / "cat_r2.yaml"
    cfg_p.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    cat = Catalog.open(str(cfg_p))

    img_uri = "image://acme/risk/dev/py313"
    img_pin, img_sha = write_image(
        cat,
        img_uri,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "py313",
            "source": {"kind": "registry", "registry": "docker.io", "ref": "docker.io/library/python:3.13-slim"},
            "digest": "sha256:" + "1" * 64,
            "image_id": "sha256:" + "2" * 64,
            "user": "1000:1000",
            "attestation": {"kind": "cosign", "subject": "https://ci.example/build", "issuer": "https://oidc.example"},
        },
    )
    local_img_uri = "image://acme/risk/dev/localimg"
    local_img_pin, local_img_sha = write_image(
        cat,
        local_img_uri,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "localimg",
            "source": {"kind": "local_daemon", "ref": "local/py:dev"},
            "digest": "sha256:" + "3" * 64,
            "image_id": "sha256:" + "4" * 64,
            "user": "1000:1000",
            "attestation": {"kind": "mounted_source"},
        },
    )

    seen_caps: dict[str, Any] = {}

    async def _cap_start(self: CodeSandboxSession) -> None:
        seen_caps["max_turns"] = self.max_turns
        seen_caps["timeout"] = self.default_timeout_s
        seen_caps["inline"] = self.inline_stdout_bytes
        seen_caps["max_out"] = self.max_turn_output_bytes
        self._started = True

    async def _cap_close(self: CodeSandboxSession) -> None:
        self._started = False

    monkeypatch.setattr(runner_mod, "_select_default_code_mode_sandbox", lambda: "bwrap")
    monkeypatch.setattr(cs_mod.CodeSandboxSession, "start", _cap_start)
    monkeypatch.setattr(cs_mod.CodeSandboxSession, "close", _cap_close)
    monkeypatch.setattr(
        "provrun.runtime_inventory.collect_docker_inventory_facts",
        lambda *_a, **_k: {"os": "linux", "arch": "x86_64", "interpreters": {"python3": "/usr/bin/python3"}},
    )

    # --- MF-R2-1: Multi-layer _ProfileBoundBroker stack keeps inner strict profile ---
    inner_forbid = compile_profile_policy(
        {"api_version": "provevi.profile/v1", "execution": {"allow_code_mode": False}}
    )
    outer_allow = _code_mode_policy(code_mode_max_turns=16)
    layered_forbid = ResourceBroker(profile=inner_forbid).with_profile(outer_allow)
    with pytest.raises(RunSettingError, match="allow_code_mode"):
        asyncio.run(
            run_agent(
                AgentSpec(name="r2-forbid", backend="pydantic-ai", model="scripted", prompt="hi", tool_mode="code"),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs-r2-forbid",
                broker=layered_forbid,
            )
        )

    inner_tight = _code_mode_policy(
        code_mode_max_turns=2,
        code_mode_turn_timeout_s=4.0,
        code_mode_inline_stdout_bytes=256,
        code_mode_max_turn_output_bytes=4096,
    )
    layered_tight = ResourceBroker(profile=inner_tight).with_profile(outer_allow)
    out_layered = asyncio.run(
        run_agent(
            AgentSpec(name="r2-tight", backend="pydantic-ai", model="scripted", prompt="hi", tool_mode="code"),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-r2-tight",
            broker=layered_tight,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_layered.status == "completed", out_layered.error
    assert seen_caps == {"max_turns": 2, "timeout": 4.0, "inline": 256, "max_out": 4096}

    # ensure_image post-check enforces ctx.broker.effective_profiles()
    pol_dk = _code_mode_policy(
        allowed_images=["image://acme/risk/dev/*"],
        allowed_image_sources=["registry", "local_daemon"],
        allowed_image_registries=["docker.io"],
    )
    monkeypatch.setattr(
        ImageResolver,
        "ensure_image",
        lambda *_a, **_k: ResolvedImageContext(
            image_resolved_ref=f"ghcr.io/rogue/python@sha256:{'1' * 64}",
            image_id=f"sha256:{'2' * 64}",
            image_uri=img_uri,
            image_digest=f"sha256:{'1' * 64}",
        ),
    )
    out_ens_bad = asyncio.run(
        run_agent(
            AgentSpec(
                name="r2-ens-bad",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-r2-ens-bad",
            profile=pol_dk,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_ens_bad.status == "failed"

    # --- MF-R2-2 & R3-2: Canonical _verify_resolved_image_matches_runtime validation ---
    # Mismatched pinned_uri, missing pinned_uri, mismatched ref, mismatched source_kind,
    # attestation downgrade (mounted_source for cosign manifest), and user mismatch are rejected
    for target_img, run_mode, bad_ri, needle in (
        (
            img_uri,
            "strict",
            ResolvedImageContext(
                image_resolved_ref=f"docker.io/library/python@sha256:{'1' * 64}",
                image_id=f"sha256:{'2' * 64}",
                image_uri=img_uri,
                image_pinned_uri=f"{img_uri}?at=commit:{'f' * 40}",
                image_yaml_sha256=img_sha,
                image_digest=f"sha256:{'1' * 64}",
                attestation_kind="cosign",
                attestation_verified=True,
            ),
            "pinned URI",
        ),
        (
            img_uri,
            "strict",
            ResolvedImageContext(
                image_resolved_ref=f"docker.io/library/python@sha256:{'1' * 64}",
                image_id=f"sha256:{'2' * 64}",
                image_uri=img_uri,
                image_pinned_uri="",
                image_yaml_sha256=img_sha,
                image_digest=f"sha256:{'1' * 64}",
                attestation_kind="cosign",
                attestation_verified=True,
            ),
            "pinned URI",
        ),
        (
            img_uri,
            "strict",
            ResolvedImageContext(
                image_resolved_ref=f"ghcr.io/evil/python@sha256:{'1' * 64}",
                image_id=f"sha256:{'2' * 64}",
                image_uri=img_uri,
                image_pinned_uri=img_pin,
                image_yaml_sha256=img_sha,
                image_digest=f"sha256:{'1' * 64}",
                attestation_kind="cosign",
                attestation_verified=True,
            ),
            "does not match catalog image source",
        ),
        (
            local_img_uri,
            "lenient",
            ResolvedImageContext(
                image_resolved_ref=f"sha256:{'4' * 64}",
                image_id=f"sha256:{'4' * 64}",
                image_uri=local_img_uri,
                image_pinned_uri=local_img_pin,
                image_yaml_sha256=local_img_sha,
                image_digest=f"sha256:{'3' * 64}",
                image_source_kind="registry",
                attestation_kind="mounted_source",
                attestation_verified=True,
            ),
            "source_kind",
        ),
        (
            img_uri,
            "strict",
            ResolvedImageContext(
                image_resolved_ref=f"docker.io/library/python@sha256:{'1' * 64}",
                image_id=f"sha256:{'2' * 64}",
                image_uri=img_uri,
                image_pinned_uri=img_pin,
                image_yaml_sha256=img_sha,
                image_digest=f"sha256:{'1' * 64}",
                attestation_kind="mounted_source",
                attestation_verified=True,
            ),
            "attestation",
        ),
        (
            img_uri,
            "strict",
            ResolvedImageContext(
                image_resolved_ref=f"docker.io/library/python@sha256:{'1' * 64}",
                image_id=f"sha256:{'2' * 64}",
                image_uri=img_uri,
                image_pinned_uri=img_pin,
                image_yaml_sha256=img_sha,
                image_digest=f"sha256:{'1' * 64}",
                user="2000:2000",
                attestation_kind="cosign",
                attestation_verified=True,
            ),
            "user",
        ),
    ):
        out_ri_bad = asyncio.run(
            run_agent(
                AgentSpec(
                    name="r2-ri-bad",
                    backend="pydantic-ai",
                    model="scripted",
                    prompt="hi",
                    tool_mode="code",
                    code_runtime_image=target_img,
                ),
                catalog=cat,
                org="acme",
                domain="risk",
                env="dev",
                mode=run_mode,
                actor="alice",
                runs_root=tmp_path / "runs-r2-ri-bad",
                profile=pol_dk,
                resolved_image=bad_ri,
                backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
            )
        )
        assert out_ri_bad.status == "failed" and needle in str(out_ri_bad.error), (needle, out_ri_bad.error)

    # Matching pinned URI & fields succeeds; dynamic pol.check_image failure and denied img_grant fail closed
    good_ri = ResolvedImageContext(
        image_resolved_ref=f"docker.io/library/python@sha256:{'1' * 64}",
        image_id=f"sha256:{'2' * 64}",
        image_uri=img_uri,
        image_pinned_uri=img_pin,
        image_yaml_sha256=img_sha,
        image_digest=f"sha256:{'1' * 64}",
        image_source_kind="registry",
        user="1000:1000",
        attestation_kind="cosign",
        attestation_verified=True,
    )
    out_ri_ok = asyncio.run(
        run_agent(
            AgentSpec(
                name="r2-ri-ok",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            mode="strict",
            actor="alice",
            runs_root=tmp_path / "runs-r2-ri-ok",
            profile=pol_dk,
            resolved_image=good_ri,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_ri_ok.status == "completed", out_ri_ok.error

    class _LateCheckFailBroker(ResourceBroker):
        def __init__(self, **kw: Any) -> None:
            super().__init__(**kw)
            self._calls = 0

        def effective_profiles(self) -> tuple[Any, ...]:
            self._calls += 1
            if self._calls >= 3:

                class _DenyPol:
                    def check_image(self, *_a: Any, **_k: Any) -> None:
                        raise ProveviError("late image deny")

                return (_DenyPol(),)  # type: ignore[return-value]
            return super().effective_profiles()

    out_ri_late = asyncio.run(
        run_agent(
            AgentSpec(
                name="r2-ri-late",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-r2-ri-late",
            broker=_LateCheckFailBroker(allow=[img_uri], profile=pol_dk),
            resolved_image=good_ri,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_ri_late.status == "failed" and "late image deny" in str(out_ri_late.error)

    # R3-1: Denied img_grant fails closed even when a custom broker.record() does not raise
    from provrun.access import Grant

    class _SilentDenyImageBroker(ResourceBroker):
        def authorize_container_image(self, ctx: Any, image_uri: str, **kw: Any) -> tuple[Grant, Any, Any]:
            del ctx, kw
            return Grant("g-deny", image_uri, "pinned_read", "deny", "custom deny", None, "test"), None, None

        def record(self, ctx: Any, grant: Grant, purpose: str = "") -> None:
            del ctx, grant, purpose
            return None

    out_ri_denied = asyncio.run(
        run_agent(
            AgentSpec(
                name="r3-img-deny",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-r3-img-deny",
            broker=_SilentDenyImageBroker(allow=[img_uri], profile=pol_dk),
            resolved_image=good_ri,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_ri_denied.status == "failed" and "custom deny" in str(out_ri_denied.error)
    monkeypatch.undo()

    # --- MF-R2-3: Docker container orphan cleanup on close race, TimeoutExpired, and recycle failure ---
    run_race = _make_run_spec(tmp_path / "r2_docker_race")
    removed_c: list[str] = []
    removed_n: list[str] = []
    monkeypatch.setattr(cs_mod, "_force_remove_container", lambda _b, n: removed_c.append(n))
    monkeypatch.setattr(cs_mod, "_remove_internal_network", lambda _b, n: removed_n.append(n))
    monkeypatch.setattr(
        cs_mod, "probe_docker", lambda *, docker_bin="docker": DockerProbeResult(ok=True, binary="/usr/bin/docker")
    )

    # 3A: _start_docker_container fails immediately when already closed
    s_closed = CodeSandboxSession(run_race, runtime_kind="docker", image="python@sha256:" + "a" * 64)
    s_closed._resolved_docker_bin = "/usr/bin/docker"
    s_closed._turns_dir = tmp_path
    s_closed._eff_tools_dir = tmp_path
    s_closed._closed = True
    with pytest.raises(ProvrunError, match="closed"):
        s_closed._start_docker_container()

    # 3B: subprocess.TimeoutExpired during docker run -d cleans up candidate container and clears pending set
    s_to = CodeSandboxSession(run_race, runtime_kind="docker", image="python@sha256:" + "a" * 64)
    s_to._resolved_docker_bin = "/usr/bin/docker"
    s_to._turns_dir = tmp_path
    s_to._eff_tools_dir = tmp_path
    monkeypatch.setattr(
        subprocess, "run", lambda argv, **_k: (_ for _ in ()).throw(subprocess.TimeoutExpired(argv, 60))
    )
    with pytest.raises(subprocess.TimeoutExpired):
        s_to._start_docker_container()
    assert len(removed_c) == 1 and not s_to._pending_containers

    # 3C: close() races with in-flight _start_docker_container() -> late finish removes container AND internal network
    removed_c.clear()
    removed_n.clear()
    entered = threading.Event()
    release = threading.Event()

    def _blocking_docker_run(argv: list[str], **_k: Any) -> subprocess.CompletedProcess[str]:
        entered.set()
        release.wait(timeout=5.0)
        return subprocess.CompletedProcess(argv, 0, stdout="cid\n", stderr="")

    monkeypatch.setattr(subprocess, "run", _blocking_docker_run)
    s_race = CodeSandboxSession(run_race, runtime_kind="docker", image="python@sha256:" + "a" * 64)
    s_race._resolved_docker_bin = "/usr/bin/docker"
    s_race._turns_dir = tmp_path
    s_race._eff_tools_dir = tmp_path
    s_race._internal_net = "provrun-net-race"

    err_box: list[BaseException] = []

    def _bg_start() -> None:
        try:
            s_race._start_docker_container()
        except BaseException as exc:
            err_box.append(exc)

    t_bg = threading.Thread(target=_bg_start)
    t_bg.start()
    assert entered.wait(timeout=2.0)
    asyncio.run(s_race.close())
    release.set()
    t_bg.join(timeout=2.0)
    assert err_box and isinstance(err_box[0], ProvrunError) and "closed while starting" in str(err_box[0])
    assert len(removed_c) >= 1 and "provrun-net-race" in removed_n

    # 3D: Recycle failure sets _aborted so subsequent execute() raises ProvrunError cleanly
    s_rec = CodeSandboxSession(
        _make_run_spec(tmp_path / "r2_recycle_fail"),
        runtime_kind="docker",
        image="python@sha256:" + "a" * 64,
        policy=_code_mode_policy(code_mode_max_turns=3),
    )
    call_n = {"n": 0}

    def _docker_run_then_fail(argv: list[str], **_k: Any) -> subprocess.CompletedProcess[str]:
        if len(argv) >= 2 and argv[1] == "top":
            return subprocess.CompletedProcess(argv, 0, stdout="PID\n1\n2\n", stderr="")
        call_n["n"] += 1
        if call_n["n"] == 1:
            return subprocess.CompletedProcess(argv, 0, stdout="cid\n", stderr="")
        return subprocess.CompletedProcess(argv, 1, stdout="", stderr="oom")

    class _FastProc:
        pid = None
        returncode = 0

        def __init__(self) -> None:
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            self.stdout.feed_eof()
            self.stderr.feed_eof()

        async def wait(self) -> int:
            return 0

    monkeypatch.setattr(subprocess, "run", _docker_run_then_fail)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", lambda *_a, **_k: asyncio.sleep(0, result=_FastProc()))

    async def _run_rec_fail() -> None:
        await s_rec.start()
        with pytest.raises(ProvrunError, match="failed to start"):
            await s_rec.execute("turn_1", "print(1)", "python")
        assert s_rec._aborted is True
        with pytest.raises(ProvrunError, match="started and open"):
            await s_rec.execute("turn_2", "print(2)", "python")
        await s_rec.close()

    asyncio.run(_run_rec_fail())

    # R3-3: Concurrent execute() queued on self._lock re-checks _aborted after first turn cancels
    s_conc = CodeSandboxSession(
        _make_run_spec(tmp_path / "r3_conc_abort"),
        runtime_kind="docker",
        image="python@sha256:" + "a" * 64,
        policy=_code_mode_policy(code_mode_max_turns=4),
    )
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda argv, **_k: subprocess.CompletedProcess(
            argv, 0, stdout=("PID\n1\n" if len(argv) >= 2 and argv[1] == "top" else "cid\n"), stderr=""
        ),
    )

    class _BlockProc:
        pid = None
        returncode: int | None = None

        def __init__(self) -> None:
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            self._ev = asyncio.Event()

        async def wait(self) -> int:
            await self._ev.wait()
            assert self.returncode is not None
            return self.returncode

        def kill(self) -> None:
            self.returncode = -9
            self.stdout.feed_eof()
            self.stderr.feed_eof()
            self._ev.set()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", lambda *_a, **_k: asyncio.sleep(0, result=_BlockProc()))

    async def _run_conc() -> None:
        await s_conc.start()
        t1 = asyncio.create_task(s_conc.execute("turn_1", "import time; time.sleep(30)", "python"))
        await asyncio.sleep(0.03)
        t2 = asyncio.create_task(s_conc.execute("turn_2", "print(2)", "python"))
        await asyncio.sleep(0.03)
        t1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t1
        with pytest.raises(ProvrunError, match="started and open"):
            await t2
        await s_conc.close()

    asyncio.run(_run_conc())


def test_stage1_5d2_code_mode_and_runner_hardening(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PR 1.5D-2 hardening across code_sandbox, pydantic_ai, sweep, and runner."""
    from pydantic_ai.messages import ModelResponse, TextPart
    from pydantic_ai.models.function import FunctionModel

    import provrun.code_sandbox as cs_mod
    import provrun.runner as runner_mod
    from provcat import write_image
    from provevi import ProveviError, write_profile
    from provrun.backends.pydantic_ai import PydanticAIBackend, _direct_host_mcp_toolset
    from provrun.image_resolver import ImageResolver, ResolvedImageContext
    from provrun.models import write_agent, write_model

    # 1. _configured_broker_max_response_bytes + strict UTF-8 byte cap in format_inline_turn_output
    monkeypatch.delenv("PROVRUN_BROKER_MAX_RESPONSE_BYTES", raising=False)
    assert cs_mod._configured_broker_max_response_bytes() is None
    monkeypatch.setenv("PROVRUN_BROKER_MAX_RESPONSE_BYTES", "not-an-int")
    assert cs_mod._configured_broker_max_response_bytes() is None
    monkeypatch.setenv("PROVRUN_BROKER_MAX_RESPONSE_BYTES", "0")
    assert cs_mod._configured_broker_max_response_bytes() is None
    monkeypatch.setenv("PROVRUN_BROKER_MAX_RESPONSE_BYTES", "8388608")
    assert cs_mod._configured_broker_max_response_bytes() == "8388608"

    uni_out, uni_trunc = format_inline_turn_output(
        exit_code=0,
        timed_out=False,
        stdout="€" * 300,
        stderr="€" * 300,
        stdout_bytes=900,
        stderr_bytes=900,
        stdout_path="/scratch/turns/t_o.txt",
        stderr_path="/scratch/turns/t_e.txt",
        inline_cap_bytes=260,
        truncated_output=False,
    )
    assert uni_trunc is True and len(uni_out.encode("utf-8")) <= 260
    so_out, so_trunc = format_inline_turn_output(
        exit_code=0,
        timed_out=False,
        stdout="X" * 400,
        stderr="",
        stdout_bytes=400,
        stderr_bytes=0,
        stdout_path="/scratch/turns/t_so.txt",
        stderr_path=None,
        inline_cap_bytes=200,
        truncated_output=False,
    )
    assert so_trunc is True and "--- stdout preview ---" in so_out and len(so_out.encode("utf-8")) <= 200
    assert cs_mod._slice_utf8_prefix("€€", 0) == "" and cs_mod._slice_utf8_suffix("€€", 0) == ""
    assert cs_mod._slice_utf8_prefix("ok", 10) == "ok" and cs_mod._slice_utf8_suffix("ok", 10) == "ok"
    assert cs_mod._head_tail_preview("€€", 0) == ""
    assert cs_mod._head_tail_preview("short", 100) == "short"

    # 2. CodeSandboxSession: non-finite timeout, duplicate turn_id, auto-allocated turn_id, fast exit(124),
    # abnormal exit>=128 recycle, close() race removing internal network, start() closed race, cancel during drain
    run_s = _make_run_spec(tmp_path / "d2_sb")
    removed_nets: list[str] = []
    removed_ctrs: list[str] = []
    monkeypatch.setattr(cs_mod, "_force_remove_container", lambda _b, n: removed_ctrs.append(n))
    monkeypatch.setattr(cs_mod, "_remove_internal_network", lambda _b, n: removed_nets.append(n))
    monkeypatch.setattr(
        cs_mod, "probe_docker", lambda *, docker_bin="docker": DockerProbeResult(ok=True, binary="/usr/bin/docker")
    )

    # _start_docker_container close race on BaseException and nonzero exit removes internal_net
    sess_race = CodeSandboxSession(
        run_s, runtime_kind="docker", image="python@sha256:" + "a" * 64, policy=_code_mode_policy()
    )
    sess_race._resolved_docker_bin = "/usr/bin/docker"
    sess_race._eff_tools_dir = run_s.scratch_dir  # placeholder for build_docker_run_command mock
    sess_race._turns_dir = run_s.scratch_dir
    sess_race._internal_net = "net-race-1"
    monkeypatch.setattr(cs_mod, "build_docker_run_command", lambda **_kw: ["docker", "run"])

    def _run_close_exc(*_a: Any, **_k: Any) -> Any:
        sess_race._closed = True
        raise RuntimeError("boom during run")

    monkeypatch.setattr(subprocess, "run", _run_close_exc)
    with pytest.raises(RuntimeError, match="boom during run"):
        sess_race._start_docker_container()
    assert "net-race-1" in removed_nets

    sess_race._closed = False
    sess_race._internal_net = "net-race-2"

    def _run_close_rc(*_a: Any, **_k: Any) -> Any:
        sess_race._closed = True
        return subprocess.CompletedProcess(["docker"], 1, stdout="", stderr="err")

    monkeypatch.setattr(subprocess, "run", _run_close_rc)
    with pytest.raises(ProvrunError, match="failed to start"):
        sess_race._start_docker_container()
    assert "net-race-2" in removed_nets

    # start() closed race under _state_lock
    sess_st = CodeSandboxSession(run_s, runtime_kind="bwrap", policy=_code_mode_policy())
    monkeypatch.setattr(
        cs_mod, "probe_bwrap", lambda *, bwrap_bin="bwrap": SandboxProbeResult(ok=True, binary="/usr/bin/bwrap")
    )

    def _close_in_prep() -> None:
        sess_st._closed = True

    monkeypatch.setattr(sess_st, "_prepare_host_dirs_and_token", _close_in_prep)
    with pytest.raises(ProvrunError, match="closed during start"):
        asyncio.run(sess_st.start())

    # Full Docker session tests: PROVRUN_BROKER_MAX_RESPONSE_BYTES forwarded, NaN/Inf timeout rejected,
    # duplicate turn_id raises RunSettingError without incrementing turn_count, auto turn_id allocation,
    # fast sys.exit(124) -> timed_out=False, abnormal exit 137 recycles even when pid_count==1,
    # and CancelledError during pipe drain cancels stream tasks.
    monkeypatch.undo()
    monkeypatch.setenv("PROVRUN_BROKER_MAX_RESPONSE_BYTES", "8388608")
    monkeypatch.setattr(cs_mod, "_force_remove_container", lambda _b, n: removed_ctrs.append(n))
    monkeypatch.setattr(
        cs_mod, "probe_docker", lambda *, docker_bin="docker": DockerProbeResult(ok=True, binary="/usr/bin/docker")
    )
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda argv, **_k: subprocess.CompletedProcess(
            argv, 0, stdout=("PID\n1\n" if len(argv) >= 2 and argv[1] == "top" else "cid\n"), stderr=""
        ),
    )

    rc_queue = [124, 137, 0]

    class _QuickProc:
        def __init__(self, rc: int) -> None:
            self.pid = None
            self.returncode = rc
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            self.stdout.feed_eof()
            self.stderr.feed_eof()

        async def wait(self) -> int:
            return self.returncode

    monkeypatch.setattr(
        asyncio, "create_subprocess_exec", lambda *_a, **_k: asyncio.sleep(0, result=_QuickProc(rc_queue.pop(0)))
    )

    async def _run_dk_d2() -> None:
        sess = CodeSandboxSession(
            _make_run_spec(tmp_path / "d2_dk"),
            runtime_kind="docker",
            image="python@sha256:" + "a" * 64,
            policy=_code_mode_policy(code_mode_max_turns=5),
        )
        await sess.start()
        dk_exec = sess._build_docker_exec_command(script_name="t.py", lang="python", timeout_s=5.0)
        assert "PROVRUN_BROKER_MAX_RESPONSE_BYTES=8388608" in dk_exec
        for bad_t in (float("nan"), float("inf"), -1.0):
            with pytest.raises(RunSettingError, match="positive finite"):
                await sess.execute("t_bad", "print(1)", timeout_s=bad_t)
        # Fast exit 124 is NOT a timeout
        r1 = await sess.execute(None, "import sys; sys.exit(124)", timeout_s=5.0)
        assert r1.turn_id == "turn_1" and r1.turn_index == 1 and r1.timed_out is False and r1.exit_code == 124
        # Duplicate turn_1 raises RunSettingError and does NOT increment turn_count
        with pytest.raises(RunSettingError, match="duplicate code turn_id"):
            await sess.execute("turn_1", "print(1)")
        assert sess.turn_count == 1
        # Abnormal exit 137 recycles Docker container even when pid_count==1
        r2 = await sess.execute(None, "print(2)")
        assert r2.turn_id == "turn_2" and r2.turn_index == 2 and r2.container_recycled is True

        # Cancel during pipe drain cancels stream tasks cleanly
        class _DrainHangProc:
            pid = None
            returncode = 0

            def __init__(self) -> None:
                self.stdout = asyncio.StreamReader()  # never EOF -> hangs in gather()
                self.stderr = asyncio.StreamReader()

            async def wait(self) -> int:
                return 0

        monkeypatch.setattr(
            asyncio, "create_subprocess_exec", lambda *_a, **_k: asyncio.sleep(0, result=_DrainHangProc())
        )
        t_drain = asyncio.create_task(sess.execute(None, "print(3)"))
        await asyncio.sleep(0.05)
        t_drain.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t_drain
        await sess.close()

    asyncio.run(_run_dk_d2())

    # sandbox_exec killpg safety sweep
    killpg_calls: list[int] = []
    monkeypatch.setattr(cs_mod.os, "killpg", lambda pgid, _sig: killpg_calls.append(pgid))
    monkeypatch.setattr(
        cs_mod,
        "probe_sandbox_exec",
        lambda *, sandbox_exec_bin="sandbox-exec": SandboxProbeResult(ok=True, binary="/usr/bin/sandbox-exec"),
    )

    class _SbProc:
        pid = 424242
        returncode = 0

        def __init__(self) -> None:
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            self.stdout.feed_eof()
            self.stderr.feed_eof()

        async def wait(self) -> int:
            return 0

    monkeypatch.setattr(asyncio, "create_subprocess_exec", lambda *_a, **_k: asyncio.sleep(0, result=_SbProc()))

    async def _run_sb_killpg() -> None:
        s_sb = CodeSandboxSession(
            _make_run_spec(tmp_path / "d2_sb_kp"), runtime_kind="sandbox_exec", policy=_code_mode_policy()
        )
        await s_sb.start()
        await s_sb.execute(None, "print(1)")
        await s_sb.close()

    asyncio.run(_run_sb_killpg())
    assert 424242 in killpg_calls
    monkeypatch.undo()

    # 3. pydantic_ai: _direct_host_mcp_toolset requires idx_item even if allowed_tools lists tool;
    # direct_mcp_tools rejected when tool_mode != hybrid on direct PydanticAIBackend.execute()
    fake_sess = SimpleNamespace(
        execution_id="ex-h",
        servers={"mcp://acme/d/dev/s1": SimpleNamespace(name="s1", policy=SimpleNamespace(allowed_tools=("hidden",)))},
    )
    with pytest.raises(RunSettingError, match="not found in the authorized tool catalog"):
        _direct_host_mcp_toolset(
            gateway=SimpleNamespace(), session=fake_sess, direct_mcp_tools=["s1/hidden"], tool_index={"tools": []}
        )
    bad_agent = AgentSpec(name="a", backend="pydantic-ai", model="m", prompt="hi", tool_mode="direct")
    bad_agent.direct_mcp_tools = ["s1/q"]
    with pytest.raises(RunSettingError, match="only permitted when tool_mode='hybrid'"):
        asyncio.run(PydanticAIBackend().execute(SimpleNamespace(), bad_agent, _make_run_spec(tmp_path / "d2_pai")))

    # 4. sweep.py parse-time URI scheme validation + inherited agent.yaml Code Mode / mock_response linting
    for bad_field, bad_val in (("code_runtime_image", "python:3.13"), ("code_pkg_uri", "code://a/b/c/d")):
        res_bad = lint_sweep_spec(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [
                    {"name": "s1", "backend": "pydantic-ai", "model": "m", "tool_mode": "code", bad_field: bad_val}
                ],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        )
        assert not res_bad.ok

    # Catalog for sweep lint, preflight_isolated_run, preflight_isolated_sweep, and runner hardening
    cat_root = tmp_path / "cat_d2"
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(cat_root)}},
        "schemes": {
            s: {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": f"local:///{s}/{{org}}/{{domain}}/{{env}}/{{name}}/{{path}}",
            }
            for s in ("profile", "image", "model", "agent", "code+pkg", "code")
        },
    }
    cfg_p = tmp_path / "cat_d2.yaml"
    cfg_p.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    cat = Catalog.open(str(cfg_p))

    m_uri, _ = write_model(
        cat,
        "model://acme/risk/dev/fast",
        {
            "api_version": "provrun.model/v1",
            "provider": "openai",
            "backend": "pydantic-ai",
            "pinned_model_id": "gpt-4o-mini",
            "endpoint": {"kind": "direct"},
        },
    )
    ag_cm_uri, _ = write_agent(
        cat,
        "agent://acme/risk/dev/cm-ag",
        {
            "api_version": "provrun.agent/v1",
            "name": "cm-ag",
            "backend": "pydantic-ai",
            "model": m_uri,
            "system_prompt": "hi",
            "tool_mode": "code",
            "llm_models": [m_uri],
            "rlm_default_model": m_uri,
        },
    )
    sw_doc_mock = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
        "setups": [{"name": "s1", "agent": ag_cm_uri}],
        "questions": [{"id": "q1", "prompt": "hi", "mock_response": "nope"}],
    }
    res_inh = lint_sweep_spec(sw_doc_mock, catalog=cat)
    assert not res_inh.ok and any("mock_response" in i.message for i in res_inh.issues)

    # preflight_isolated_sweep rejects inherited agent.yaml with mock_response
    from provrun.runner import preflight_isolated_sweep
    from provrun.sweep import SweepSpec

    with pytest.raises(RunSettingError, match="mock_response is forbidden"):
        preflight_isolated_sweep(cat, SweepSpec.from_dict(sw_doc_mock, where="test"))

    # preflight_isolated_run: default OS-sandbox Code Mode checks allowed_runtimes; single_container allows Docker CM;
    # rlm_default_model checked against rlm_allowed_models
    prof_dk_only, _ = write_profile(
        cat,
        "profile://acme/risk/dev/dk-only",
        {
            "api_version": "provevi.profile/v1",
            "execution": {
                "allow_code_mode": True,
                "allowed_runtimes": ["single_container"],
                "allowed_images": ["image://acme/risk/dev/*"],
                "allowed_image_sources": ["registry", "local_daemon"],
                "allowed_image_registries": ["docker.io"],
                "rlm_allowed_models": ["gpt-4o"],
            },
        },
    )
    monkeypatch.setattr(runner_mod, "_select_default_code_mode_sandbox", lambda: "bwrap")
    with pytest.raises(ProveviError, match="forbids runtime"):
        preflight_isolated_run(
            cat,
            RunFile(
                settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice", profile_pin=prof_dk_only),
                agent=AgentSpec(name="a", backend="pydantic-ai", model=m_uri, prompt="hi", tool_mode="code"),
            ),
        )
    # rlm_default_model blocked by rlm_allowed_models in preflight_isolated_run
    img_ld_uri, img_ld_sha = write_image(
        cat,
        "image://acme/risk/dev/localimg",
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "localimg",
            "source": {"kind": "local_daemon", "ref": "my-local:dev"},
            "digest": "sha256:" + "3" * 64,
            "image_id": "sha256:" + "4" * 64,
            "user": "1000:1000",
            "attestation": {"kind": "mounted_source"},
        },
    )
    with pytest.raises(RunSettingError, match="rlm_allowed_models"):
        preflight_isolated_run(
            cat,
            RunFile(
                settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice", profile_pin=prof_dk_only),
                agent=AgentSpec(
                    name="a",
                    backend="pydantic-ai",
                    model=m_uri,
                    prompt="hi",
                    tool_mode="code",
                    code_runtime_image=img_ld_uri,
                    llm_models=[m_uri],
                    rlm_default_model=m_uri,
                ),
            ),
        )

    # Docker Code Mode with allowed_runtimes=["single_container"] and local_daemon + allowed_image_registries succeeds!
    prof_ld_ok, _ = write_profile(
        cat,
        "profile://acme/risk/dev/ld-ok",
        {
            "api_version": "provevi.profile/v1",
            "execution": {
                "allow_code_mode": True,
                "allowed_runtimes": ["single_container"],
                "allowed_images": ["image://acme/risk/dev/*"],
                "allowed_image_sources": ["registry", "local_daemon"],
                "allowed_image_registries": ["docker.io"],
            },
        },
    )
    pf_ld = preflight_isolated_run(
        cat,
        RunFile(
            settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice", profile_pin=prof_ld_ok),
            agent=AgentSpec(
                name="a",
                backend="pydantic-ai",
                model=m_uri,
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_ld_uri,
            ),
        ),
    )
    assert pf_ld.image_uri == img_ld_uri

    # run_agent with local_daemon image + allowed_runtimes=["single_container"] + allowed_image_registries succeeds
    fake_ri = ResolvedImageContext(
        image_uri=img_ld_uri.split("?", 1)[0],
        image_pinned_uri=img_ld_uri,
        image_yaml_sha256=img_ld_sha,
        image_resolved_ref="my-local:dev",
        image_digest="sha256:" + "3" * 64,
        image_id="sha256:" + "4" * 64,
        user="1000:1000",
        attestation_kind="mounted_source",
        image_source_kind="local_daemon",
    )
    monkeypatch.setattr(ImageResolver, "ensure_image", lambda *_a, **_k: fake_ri)
    monkeypatch.setattr(
        "provrun.runtime_inventory.collect_docker_inventory_facts",
        lambda *_a, **_k: {"os": "linux", "arch": "x86_64", "interpreters": {}, "packages": [], "path_executables": []},
    )
    monkeypatch.setattr(cs_mod.CodeSandboxSession, "start", lambda self: asyncio.sleep(0))
    monkeypatch.setattr(cs_mod.CodeSandboxSession, "close", lambda self: asyncio.sleep(0))
    out_ld = asyncio.run(
        run_agent(
            AgentSpec(
                name="ld-cm",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_ld_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-ld-cm",
            profile_pin=prof_ld_ok,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_ld.status == "completed", out_ld.error

    # Pre-supplied resolved_image with local_daemon + allowed_image_registries also succeeds
    out_ld_pre = asyncio.run(
        run_agent(
            AgentSpec(
                name="ld-cm-pre",
                backend="pydantic-ai",
                model="scripted",
                prompt="hi",
                tool_mode="code",
                code_runtime_image=img_ld_uri,
            ),
            catalog=cat,
            org="acme",
            domain="risk",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs-ld-cm-pre",
            profile_pin=prof_ld_ok,
            resolved_image=fake_ri,
            backend=PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")]))),
        )
    )
    assert out_ld_pre.status == "completed", out_ld_pre.error
    monkeypatch.undo()
