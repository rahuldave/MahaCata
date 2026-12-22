"""Focused regression tests for Stage 1 and Stage 1.5 runtime/Code Mode hardening follow-ups."""

from __future__ import annotations

import asyncio
import email.message
import io
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from provcat import Catalog, write_image
from provcat.images import ImageAttestation, ImageManifest, ImageSource
from provevi.profiles import ProfilePolicy
from provevi.store import FileStore
from provrun.code_pkg import CodeManifest, CodeSource, ContainerRuntime
from provrun.code_sandbox import (
    CodeSandboxSession,
    _configured_broker_max_response_bytes,
    format_inline_turn_output,
)
from provrun.docker_orchestrator import DockerProbeResult, LocalDockerOrchestrator, run_container_worker
from provrun.errors import ProvrunError, RunFileError, RunSettingError
from provrun.http_execution_client import _validate_control_base_url
from provrun.llm_dialects import (
    OpenAIDialect,
    _validate_https_default_base_url,
)
from provrun.mcp_cli import stage_tools_root
from provrun.mcp_gateway import (
    BrokerGateway,
    BrokerGatewayServer,
    McpGatewayError,
    _read_http_body,
)
from provrun.models import ModelEndpoint, ModelManifest
from provrun.orchestrator import ExecutionHandle, LocalProcessOrchestrator, SqliteExecutionStore
from provrun.outputs import _escape_patch_text, _has_patch_control_chars, generate_workspace_patch
from provrun.runner import run_agent
from provrun.secrets import SecretLease, SecretsManager
from provrun.spec import AgentSpec, RunSpec
from provrun.worker_protocol import WorkerRequest
from provrun.sweep import SweepSpec


class _DummyBackend:
    """Minimal mock backend returning deterministic text."""

    supports_code_pkg = True

    def __init__(self, *, venv_cache_root: Path | None = None, uv_bin: str | None = None) -> None:
        self.venv_cache_root = venv_cache_root
        self.uv_bin = uv_bin
        self.seen_policies: list[ProfilePolicy | None] = []

    async def run(self, ctx: Any, agent: AgentSpec, run: RunSpec, **kw: Any) -> Any:
        self.seen_policies.append(run.profile)
        from provrun.backends import BackendResult

        return BackendResult(text="ok", data={"ok": True})


def test_turn_exec_signal_window_and_exit_code(tmp_path: Path) -> None:
    """provrun-turn-exec installs signal handlers inside try and reaps children cleanly on SIGTERM."""
    tools_dir = tmp_path / "tools"
    stage_tools_root(tools_dir)
    turn_exec = tools_dir / "bin" / "provrun-turn-exec"
    proc = subprocess.Popen(
        [sys.executable, str(turn_exec), "--timeout", "10", "--", sys.executable, "-c", "import time; time.sleep(30)"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    time.sleep(0.15)
    proc.send_signal(signal.SIGTERM)
    rc = proc.wait(timeout=5)
    assert rc in (143, 0) or rc >= 128


def test_code_sandbox_format_inline_tiny_cap_and_broker_max_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """format_inline_turn_output strictly bounds output even when inline_cap_bytes < meta_bytes."""
    monkeypatch.setenv("PROVRUN_BROKER_MAX_RESPONSE_BYTES", "1024")
    assert _configured_broker_max_response_bytes() == "1024"
    monkeypatch.setenv("PROVRUN_BROKER_MAX_RESPONSE_BYTES", "0")
    assert _configured_broker_max_response_bytes() is None

    out_zero, trunc_zero = format_inline_turn_output(
        exit_code=0,
        timed_out=False,
        stdout="hello world",
        stderr="",
        stdout_bytes=11,
        stderr_bytes=0,
        stdout_path="/scratch/turns/turn_1.stdout",
        stderr_path="/scratch/turns/turn_1.stderr",
        inline_cap_bytes=0,
        truncated_output=False,
    )
    assert trunc_zero is True
    assert "/scratch/turns/turn_1.stdout" in out_zero
    assert "--- stdout preview ---" not in out_zero

    out_small, trunc_small = format_inline_turn_output(
        exit_code=0,
        timed_out=False,
        stdout="x" * 200,
        stderr="",
        stdout_bytes=200,
        stderr_bytes=0,
        stdout_path="/scratch/turns/turn_1.stdout",
        stderr_path="/scratch/turns/turn_1.stderr",
        inline_cap_bytes=20,
        truncated_output=False,
    )
    assert trunc_small is True
    assert "/scratch/turns/turn_1.stdout" in out_small
    assert "--- stdout preview ---" not in out_small


def _make_catalog(root: Path) -> Catalog:
    """Build a minimal local versioned Catalog with data, code, and image schemes."""
    store_root = root / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    return Catalog(
        {
            "stores": {"ver": {"driver": "file", "root": str(store_root)}},
            "schemes": {
                "data": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "ver:///data/{org}/{domain}/{env}/{path}",
                },
                "code": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "ver:///code/{org}/{domain}/{env}/{path}",
                },
                "image": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "pass_selector": True,
                    "target": "ver:///images/{org}/{domain}/{env}/{path}",
                },
            },
        },
        cache_root=root / "cache",
    )


def test_code_sandbox_mixed_explicit_auto_turn_ids_and_fast_exit_124(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Auto-allocated turn_ids skip previously used explicit IDs, and fast sys.exit(124) is not timed_out."""
    tools_dir = tmp_path / "tools"
    stage_tools_root(tools_dir)
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"
    scratch = tmp_path / "scratch"
    for d in (in_dir, out_dir, scratch):
        d.mkdir()
    run_spec = RunSpec(
        run_id="r1", inputs=[], input_dir=in_dir, output_dir=out_dir, scratch_dir=scratch, tools_dir=tools_dir
    )
    policy = ProfilePolicy(allow_code_mode=True, code_mode_max_turns=5, code_mode_turn_timeout_s=0.12)
    sess = CodeSandboxSession(run_spec, runtime_kind="bwrap", policy=policy)
    monkeypatch.setattr(
        sess,
        "_build_local_turn_command",
        lambda *, script_path, script_name, lang, timeout_s: (
            [
                sys.executable,
                str(tools_dir / "bin" / "provrun-turn-exec"),
                "--timeout",
                str(timeout_s),
                "--",
                sys.executable,
                str(script_path),
            ],
            dict(os.environ),
        ),
    )

    async def _run() -> tuple[Any, Any, Any]:
        sess._started = True
        sess._turns_dir = scratch / "turns"
        sess._turns_dir.mkdir(exist_ok=True)
        try:
            r1 = await sess.execute("turn_2", "print('explicit')")
            r2 = await sess.execute(None, "print('auto_1')")
            r3 = await sess.execute(None, "import sys; sys.exit(124)", timeout_s=0.10)
            return r1, r2, r3
        finally:
            await sess.close()

    r1, r2, r3 = asyncio.run(_run())
    assert r1.turn_id == "turn_2"
    assert r2.turn_id == "turn_3"
    assert r3.turn_id == "turn_4"
    assert r3.exit_code == 124
    assert r3.timed_out is False


def test_stage_tools_root_prunes_frozen_0o555_stale_server_dir(tmp_path: Path) -> None:
    """Re-staging /tools cleanly prunes frozen 0o555 stale MCP server wrapper directories."""
    tools_dir = tmp_path / "tools"
    idx1 = {
        "servers": [{"name": "old_srv"}, {"name": "keep_srv"}],
        "tools": [
            {"server": "old_srv", "name": "ping", "description": "ping"},
            {"server": "keep_srv", "name": "ok", "description": "ok"},
        ],
    }
    stage_tools_root(tools_dir, tool_index=idx1)
    stale_dir = tools_dir / "bin" / "old_srv"
    assert stale_dir.is_dir()
    assert (stale_dir.stat().st_mode & 0o777) == 0o555

    idx2 = {
        "servers": [{"name": "keep_srv"}],
        "tools": [{"server": "keep_srv", "name": "ok", "description": "ok"}],
    }
    stage_tools_root(tools_dir, tool_index=idx2)
    assert not stale_dir.exists()
    assert (tools_dir / "bin" / "keep_srv" / "ok").is_file()


def test_llm_dialects_non_ascii_url_and_colon_reasoning_model() -> None:
    """Reject non-ASCII characters in default_base_url and match openai:o3-mini reasoning models."""
    with pytest.raises(ValueError, match="ASCII"):
        _validate_https_default_base_url("https://api.example.com/\u00e9")
    assert _validate_https_default_base_url("https://api.example.com/v1/") == "https://api.example.com/v1"

    dialect = OpenAIDialect()
    _, body, _ = dialect.build_complete_request(
        pinned_model_id="openai:o3-mini",
        messages=[{"role": "user", "content": "hi"}],
        system=None,
        max_tokens=128,
        temperature=None,
        json_schema=None,
    )
    assert body["max_completion_tokens"] == 128
    assert "max_tokens" not in body


def test_sweep_rejects_bare_image_and_code_pkg_uris(tmp_path: Path) -> None:
    """SweepSpec.load rejects bare 'image://' and 'code+pkg://' strings at parse time."""
    for field, val in (("code_runtime_image", "image://"), ("code_pkg_uri", "code+pkg://")):
        p = tmp_path / f"sweep_{field}.yaml"
        p.write_text(
            "run:\n  org: acme\n  domain: fin\n  env: dev\n  actor: tester\n"
            "questions:\n  - id: q1\n    text: hi\n"
            f"setups:\n  - name: s1\n    backend: mock\n    model: m1\n    {field}: '{val}'\n",
            encoding="utf-8",
        )
        with pytest.raises(RunFileError, match="non-empty"):
            SweepSpec.load(p)


def test_runner_multi_policy_ambient_credentials_and_venv_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Runner intersects ambient_credentials_allowed across policies and forwards backend venv overrides."""
    store = FileStore(tmp_path / "runs")
    cat = _make_catalog(tmp_path / "cat")
    p_true = ProfilePolicy(ambient_credentials_allowed=True, allow_dirty_code=True)
    p_false = ProfilePolicy(ambient_credentials_allowed=False, allow_dirty_code=True)
    custom_cache = tmp_path / "custom_venv_cache"
    custom_venv = tmp_path / "resolved_venv"
    custom_venv.mkdir()
    backend = _DummyBackend(venv_cache_root=custom_cache, uv_bin="/usr/local/bin/custom-uv")

    seen_ensure_calls: list[dict[str, Any]] = []
    seen_venv_dirs: list[Path | None] = []

    def _fake_ensure(code_dir: Path, **kw: Any) -> Path:
        seen_ensure_calls.append({"code_dir": code_dir, **kw})
        return custom_venv

    def _fake_inspect_local(*, venv_dir: Path | None = None, **kw: Any) -> dict[str, Any]:
        seen_venv_dirs.append(venv_dir)
        return {"platform": {"system": "Linux"}, "interpreters": [], "packages": [], "executables": []}

    monkeypatch.setattr("provrun.sandbox_uv.ensure_uv_venv", _fake_ensure)
    monkeypatch.setattr("provrun.runtime_inventory.inspect_local_runtime_facts", _fake_inspect_local)

    code_dir = tmp_path / "pkg"
    code_dir.mkdir()
    (code_dir / "code.yaml").write_text(
        "api_version: provrun.code/v1\n"
        "name: demo\n"
        "kind: workflow\n"
        "source:\n"
        "  repo: github://acme/demo\n"
        f"  commit: {'a' * 40}\n"
        "  lockfile: uv.lock\n"
        "runtime:\n"
        "  local_uv:\n"
        "    entrypoint: ['python', 'main.py']\n"
        "    sandbox: none\n",
        encoding="utf-8",
    )
    from provrun.access import ResourceBroker

    broker = ResourceBroker(profile=p_true)
    agent = AgentSpec(name="demo", prompt="hello", backend="workflow", model="demo")
    res = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            broker=broker,
            backend=backend,
            runs_root=tmp_path / "runs",
            store=store,
            profile=p_false,
            code_dir=code_dir,
        )
    )
    assert res.run_id
    assert len(backend.seen_policies) == 1
    assert backend.seen_policies[0] is not None
    assert backend.seen_policies[0].ambient_credentials_allowed is False
    assert len(seen_ensure_calls) == 1
    assert seen_ensure_calls[0]["cache_root"] == custom_cache
    assert seen_ensure_calls[0]["uv_bin"] == "/usr/local/bin/custom-uv"
    assert seen_venv_dirs == [custom_venv]


def test_outputs_patch_control_chars_and_unchanged_oversized_skip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Escape VT/FF/ESC in patch notes and skip unchanged >16 MiB oversized files."""
    for ch in ("\x0b", "\x0c", "\x1b"):
        assert _has_patch_control_chars(f"bad{ch}name") is True
    assert "\\x0b" in _escape_patch_text("a\x0bb")
    assert "\\x0c" in _escape_patch_text("a\x0cb")
    assert "\\x1b" in _escape_patch_text("a\x1bb")

    monkeypatch.setattr("provrun.outputs._MAX_OVERSIZED_HASH_BYTES", 64)
    base = tmp_path / "base"
    ws = tmp_path / "ws"
    out = tmp_path / "out"
    base.mkdir()
    ws.mkdir()
    out.mkdir()

    same_bytes = b"A" * 128
    (base / "same.bin").write_bytes(same_bytes)
    (ws / "same.bin").write_bytes(same_bytes)
    (base / "changed.bin").write_bytes(b"B" * 128)
    (ws / "changed.bin").write_bytes(b"C" * 128)

    patch_path = generate_workspace_patch(ws, output_dir=out, baseline_dir=base, max_file_bytes=32)
    content = patch_path.read_text(encoding="utf-8")
    assert "same.bin" not in content
    assert "# binary or oversized file modified: changed.bin" in content


def test_http_execution_client_rejects_percent_encoded_traversal() -> None:
    """_validate_control_base_url rejects percent-encoded traversal, slashes, and control chars."""
    assert _validate_control_base_url("http://127.0.0.1:8000/api/v1") == "http://127.0.0.1:8000/api/v1"
    for bad in (
        "http://127.0.0.1:8000/api/%2e%2e/admin",
        "http://127.0.0.1:8000/api/a%2fb",
        "http://127.0.0.1:8000/api/a%5cb",
        "http://127.0.0.1:8000/api/%00null",
    ):
        with pytest.raises(RunSettingError, match="disallowed"):
            _validate_control_base_url(bad)


def test_mcp_gateway_chunked_strict_read1_and_auth_file_hardening(tmp_path: Path) -> None:
    """Enforce strict chunk-size framing, read1 deadline checks, duplicate Content-Encoding, and auth file checks."""
    hdrs = email.message.Message()
    hdrs["Transfer-Encoding"] = "chunked"

    # Leading space before chunk size rejected
    with pytest.raises(McpGatewayError) as ei:
        _read_http_body(hdrs, io.BytesIO(b" 4\r\ntest\r\n0\r\n\r\n"), max_bytes=1024)
    assert ei.value.status_code == 400

    # Bare CR inside chunk size line rejected
    with pytest.raises(McpGatewayError) as ei2:
        _read_http_body(hdrs, io.BytesIO(b"4\r;ext=1\r\ntest\r\n0\r\n\r\n"), max_bytes=1024)
    assert ei2.value.status_code == 400

    # Trailing OWS before chunk extension accepted
    assert _read_http_body(hdrs, io.BytesIO(b"4 \t;ext=1\r\ntest\r\n0\r\n\r\n"), max_bytes=1024) == b"test"

    # read1 is used so deadline fires between partial chunks
    class _SlowReader:
        def __init__(self) -> None:
            self.calls = 0

        def read1(self, n: int) -> bytes:
            self.calls += 1
            time.sleep(0.03)
            return b"a"

        def read(self, n: int) -> bytes:  # pragma: no cover - must use read1
            raise AssertionError("should call read1")

    cl_hdrs = email.message.Message()
    cl_hdrs["Content-Length"] = "5"
    with pytest.raises(McpGatewayError) as ei3:
        _read_http_body(cl_hdrs, _SlowReader(), max_bytes=1024, timeout=0.04)
    assert ei3.value.status_code == 408

    # Hardlinked and non-UTF8 auth lease files return clean McpGatewayError(502)
    gw = BrokerGateway()
    bad_utf8 = tmp_path / "bad_utf8.key"
    bad_utf8.write_bytes(b"\xff\xfe\xfd")
    linked = tmp_path / "linked.key"
    linked.write_text("secret-val", encoding="utf-8")
    os.link(linked, tmp_path / "linked_alias.key")

    class _FakeSM(SecretsManager):
        def __init__(self, target: Path) -> None:
            super().__init__()
            self._target = target

        def supports(self, ref: str) -> bool:
            return True

        def revoke(self, lease: SecretLease) -> None:
            pass

        def resolve(self, ref: str, **kw: Any) -> SecretLease:
            return SecretLease(
                lease_id="l1",
                ref=ref,
                scheme="auth-file",
                mount_paths=((str(self._target), "/run/secrets/k"),),
            )

    manifest = ModelManifest(
        uri="model://acme/fin/dev/m1",
        provider="openai",
        pinned_model_id="gpt-4o-mini",
        endpoint=ModelEndpoint(credential_ref="env:OPENAI_API_KEY"),
    )
    sess_utf8 = SimpleNamespace(secrets_manager=_FakeSM(bad_utf8))
    with pytest.raises(McpGatewayError) as ei4:
        gw._lease_llm_secret(sess_utf8, manifest)  # type: ignore[arg-type]
    assert ei4.value.status_code == 502

    sess_link = SimpleNamespace(secrets_manager=_FakeSM(linked))
    with pytest.raises(McpGatewayError) as ei5:
        gw._lease_llm_secret(sess_link, manifest)  # type: ignore[arg-type]
    assert ei5.value.status_code == 502

    # Multiple Content-Encoding headers rejected on /otel/v1/traces
    sock = tmp_path / "gw.sock"
    srv = BrokerGatewayServer(gw, unix_socket=sock)
    exec_id = "ex_otlp_ce"
    from provrun.access import StubBroker

    otel_ctx = SimpleNamespace(
        run_id="run_1",
        org="acme",
        domain="fin",
        env="dev",
        actor="tester",
        recorder=SimpleNamespace(emit=lambda *a, **kw: None),
    )
    sess = gw.register_session(
        exec_id,
        otel_ctx,  # type: ignore[arg-type]
        StubBroker(allow=[], physical_schemes=set()),
        {},
    )
    srv.start()
    try:
        import socket as _socket

        with _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM) as s:
            s.connect(str(sock))
            req = (
                f"POST /api/v1/broker/{exec_id}/otel/v1/traces HTTP/1.1\r\n"
                f"Host: localhost\r\n"
                f"Authorization: Bearer {sess.bearer_token}\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Encoding: gzip\r\n"
                f"Content-Encoding: identity\r\n"
                f"Content-Length: 2\r\n\r\n{{}}"
            ).encode("ascii")
            s.sendall(req)
            chunks: list[bytes] = []
            while True:
                piece = s.recv(4096)
                if not piece:
                    break
                chunks.append(piece)
            resp = b"".join(chunks).decode("utf-8", errors="replace")
        assert "400 Bad Request" in resp
        assert "multiple Content-Encoding" in resp
    finally:
        srv.close()


def test_docker_orchestrator_inf_orphan_age_and_image_sidecar_resolution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """+inf min_orphan_age_seconds never sweeps unmanaged orphans; image:// sidecar resolves with catalog."""
    orch = LocalDockerOrchestrator(work_dir=tmp_path / "work")
    now = datetime.now(timezone.utc)
    old_created = (now - timedelta(days=365)).strftime("%Y-%m-%d %H:%M:%S +0000 UTC")
    assert (
        orch._is_orphan_safe_to_sweep(
            "ex_old",
            old_created,
            keep_eids=set(),
            terminal_eids=set(),
            min_orphan_age_seconds=float("inf"),
            now_utc=now,
        )
        is False
    )
    assert (
        orch._is_orphan_safe_to_sweep(
            "ex_old",
            old_created,
            keep_eids=set(),
            terminal_eids=set(),
            min_orphan_age_seconds=True,  # type: ignore[arg-type]
            now_utc=now,
        )
        is True
    )
    assert (
        orch._is_orphan_safe_to_sweep(
            "ex_old",
            old_created,
            keep_eids=set(),
            terminal_eids=set(),
            min_orphan_age_seconds=float("nan"),
            now_utc=now,
        )
        is True
    )

    # image:// sidecar resolution via catalog in run_container_worker
    cat_root = tmp_path / "cat"
    cat = _make_catalog(cat_root)
    dig = "sha256:" + "a" * 64
    sc_uri = "image://acme/fin/dev/sidecar"
    sc_pinned, _ = write_image(
        cat,
        sc_uri,
        ImageManifest(
            uri=sc_uri,
            name="sidecar",
            kind="worker",
            origin="own",
            source=ImageSource(kind="registry", ref=f"ghcr.io/acme/sidecar@{dig}"),
            digest=dig,
            image_id="sha256:" + "b" * 64,
            user="1000:1000",
            attestation=ImageAttestation(kind="mounted_source"),
        ),
        message="seed sidecar",
    )

    from provrun.access import StubBroker

    run_folder = tmp_path / "run_sc_folder"
    run_folder.mkdir()
    run_ctx = SimpleNamespace(
        run_id="run_sc",
        run_uri="run://acme/fin/dev/run_sc",
        org="acme",
        domain="fin",
        env="dev",
        actor="tester",
        broker=StubBroker(allow=[sc_uri, sc_pinned], physical_schemes={"ver"}),
        recorder=SimpleNamespace(emit=lambda *a, **kw: None),
        folder=run_folder,
    )
    run_spec = RunSpec(
        run_id="run_sc",
        inputs=[],
        input_dir=tmp_path / "in",
        output_dir=tmp_path / "out",
        scratch_dir=tmp_path / "scratch",
        broker_socket_path=tmp_path / "broker.sock",
        broker_token="tok",
    )
    run_spec.input_dir.mkdir()
    run_spec.output_dir.mkdir()
    run_spec.scratch_dir.mkdir()
    run_spec.broker_socket_path.write_text("", encoding="utf-8")

    cm = CodeManifest(
        name="worker",
        kind="workflow",
        source=CodeSource(repo="github://acme/worker", commit="a" * 40),
        container=ContainerRuntime(image=f"ghcr.io/acme/worker@{dig}", entrypoint=("python", "w.py")),
    )

    monkeypatch.setattr(
        "provrun.docker_orchestrator.probe_docker",
        lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
    )
    seen_sidecar_cmds: list[list[str]] = []

    orig_run = subprocess.run

    def _fake_subproc_run(argv: list[str], **kw: Any) -> subprocess.CompletedProcess[str]:
        if not argv or Path(str(argv[0])).name != "docker":
            return orig_run(argv, **kw)
        if "network" in argv and "create" in argv:
            return subprocess.CompletedProcess(argv, 0, stdout="net-id\n", stderr="")
        if "run" in argv:
            seen_sidecar_cmds.append(list(argv))
            return subprocess.CompletedProcess(argv, 1, stdout="", stderr="stop-after-sidecar-launch")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    monkeypatch.setattr("provrun.docker_orchestrator.subprocess.run", _fake_subproc_run)

    from provrun.image_resolver import ResolvedImageContext

    monkeypatch.setattr(
        "provrun.docker_orchestrator.ImageResolver.ensure_image",
        lambda self, *a, **kw: ResolvedImageContext(
            image_resolved_ref=f"ghcr.io/acme/sidecar@{dig}",
            image_id="sha256:" + "b" * 64,
            image_uri=sc_uri,
            image_pinned_uri=f"{sc_uri}?at=commit:1",
            image_source_kind="registry",
            image_digest=dig,
            user="1000:1000",
            attestation_kind="mounted_source",
        ),
    )

    with pytest.raises(ProvrunError, match="stop-after-sidecar-launch"):
        asyncio.run(
            run_container_worker(
                ctx=run_ctx,
                run=run_spec,
                manifest=cm,
                request=WorkerRequest(run_id="run_sc", prompt="hi"),
                code_dir=tmp_path,
                catalog=cat,
                network_mode="internal",
                sidecar_image=sc_uri,
            )
        )
    assert seen_sidecar_cmds
    assert f"ghcr.io/acme/sidecar@{dig}" in seen_sidecar_cmds[0]
    assert "--pull" in seen_sidecar_cmds[0] and "never" in seen_sidecar_cmds[0]


def test_sidecar_does_not_bypass_cosign_via_worker_attestation_verifier_and_env_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Worker attestation_verifier must not bypass sidecar cosign; explicit env_name beats ctx.env."""
    from provrun.access import StubBroker

    dig = "sha256:" + "a" * 64
    cat = Catalog(
        {
            "stores": {"ver": {"driver": "file", "root": str(tmp_path / "store")}},
            "schemes": {
                "image": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "pass_selector": True,
                    "target": "ver:///images/{org}/{domain}/{env}/{path}",
                },
            },
            "registries": {
                "insecure.local:5000": {"insecure_http": True},
            },
        },
        cache_root=tmp_path / "cache",
    )
    (tmp_path / "store").mkdir(parents=True, exist_ok=True)
    sc_uri = "image://acme/fin/prod/cosign-sidecar"
    sc_pinned, _ = write_image(
        cat,
        sc_uri,
        ImageManifest(
            uri=sc_uri,
            name="cosign-sidecar",
            kind="worker",
            origin="own",
            source=ImageSource(kind="registry", ref=f"ghcr.io/acme/sidecar@{dig}"),
            digest=dig,
            image_id="sha256:" + "b" * 64,
            user="1000:1000",
            attestation=ImageAttestation(kind="cosign", issuer="https://issuer.example", subject="sub@example"),
        ),
        message="seed cosign sidecar",
    )

    run_folder = tmp_path / "run_strict"
    run_folder.mkdir()
    run_spec = RunSpec(
        run_id="run_strict",
        inputs=[],
        input_dir=tmp_path / "in_s",
        output_dir=tmp_path / "out_s",
        scratch_dir=tmp_path / "sc_s",
        broker_socket_path=tmp_path / "b.sock",
        broker_token="tok",
    )
    for d in (run_spec.input_dir, run_spec.output_dir, run_spec.scratch_dir):
        d.mkdir()
    run_spec.broker_socket_path.write_text("", encoding="utf-8")

    # 1. Explicit env_name="prod" overrides ctx.env="dev" and rejects insecure_http registry
    ctx_dev = SimpleNamespace(
        run_id="run_strict",
        run_uri="run://acme/fin/dev/run_strict",
        org="acme",
        domain="fin",
        env="dev",
        actor="tester",
        broker=StubBroker(allow=[sc_uri, sc_pinned], physical_schemes={"ver"}),
        recorder=SimpleNamespace(emit=lambda *a, **kw: None),
        folder=run_folder,
    )
    cm_insec = CodeManifest(
        name="worker",
        kind="workflow",
        source=CodeSource(repo="github://acme/worker", commit="a" * 40),
        container=ContainerRuntime(image=f"insecure.local:5000/acme/worker@{dig}", entrypoint=("python", "w.py")),
    )
    with pytest.raises(RunSettingError, match="insecure_http"):
        asyncio.run(
            run_container_worker(
                ctx=ctx_dev,
                run=run_spec,
                manifest=cm_insec,
                request=WorkerRequest(run_id="run_strict", prompt="hi"),
                code_dir=tmp_path,
                catalog=cat,
                mode="lenient",
                env_name="prod",
            )
        )

    # 2. Omitted env_name inherits ctx.env="prod" and also rejects insecure_http
    ctx_prod = SimpleNamespace(**{**ctx_dev.__dict__, "env": "prod"})
    with pytest.raises(RunSettingError, match="insecure_http"):
        asyncio.run(
            run_container_worker(
                ctx=ctx_prod,
                run=run_spec,
                manifest=cm_insec,
                request=WorkerRequest(run_id="run_strict", prompt="hi"),
                code_dir=tmp_path,
                catalog=cat,
                mode="lenient",
            )
        )

    # 3. Worker attestation_verifier=lambda cm: True must NOT bypass sidecar cosign verification
    cm_strict = CodeManifest(
        name="worker",
        kind="workflow",
        source=CodeSource(repo="github://acme/worker", commit="a" * 40),
        container=ContainerRuntime(image=f"ghcr.io/acme/worker@{dig}", entrypoint=("python", "w.py")),
    )
    monkeypatch.setattr(
        "provrun.docker_orchestrator.probe_docker",
        lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
    )
    orig_run = subprocess.run

    def _fake_docker_run(argv: list[str], **kw: Any) -> subprocess.CompletedProcess[str]:
        if not argv or Path(str(argv[0])).name != "docker":
            return orig_run(argv, **kw)
        if "network" in argv and "create" in argv:
            return subprocess.CompletedProcess(argv, 0, stdout="net-id\n", stderr="")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    monkeypatch.setattr("provrun.docker_orchestrator.subprocess.run", _fake_docker_run)
    monkeypatch.setattr(
        "provrun.image_resolver.shutil.which",
        lambda name: "/usr/bin/docker" if name == "docker" else None,
    )
    strict_profile = ProfilePolicy(network_mode="internal")
    with pytest.raises(RunSettingError, match="cosign"):
        asyncio.run(
            run_container_worker(
                ctx=ctx_prod,
                run=run_spec,
                manifest=cm_strict,
                request=WorkerRequest(run_id="run_strict", prompt="hi"),
                code_dir=tmp_path,
                catalog=cat,
                mode="strict",
                profile=strict_profile,
                network_mode="internal",
                docker_bin="/usr/bin/docker",
                sidecar_image=sc_uri,
                attestation_verifier=lambda _cm: True,
            )
        )


def test_runner_does_not_reuse_code_mode_venv_for_distinct_code_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Workflow code_manifest resolves its own venv when run.code_venv_dir came from a different package."""
    from provrun.access import ResourceBroker

    store = FileStore(tmp_path / "runs")
    cat = _make_catalog(tmp_path / "cat")
    wf_dir = tmp_path / "wf_pkg"
    wf_dir.mkdir()
    (wf_dir / "code.yaml").write_text(
        "api_version: provrun.code/v1\n"
        "name: wf_pkg\n"
        "kind: workflow\n"
        "source:\n"
        "  repo: github://acme/wf\n"
        f"  commit: {'a' * 40}\n"
        "  lockfile: uv.lock\n"
        "runtime:\n"
        "  local_uv:\n"
        "    entrypoint: ['python', 'main.py']\n"
        "    sandbox: none\n",
        encoding="utf-8",
    )
    wf_venv = tmp_path / "wf_venv"
    wf_venv.mkdir()
    cm_venv = tmp_path / "cm_venv"
    cm_venv.mkdir()

    seen_venv_dirs: list[Path | None] = []
    monkeypatch.setattr("provrun.sandbox_uv.ensure_uv_venv", lambda code_dir, **kw: wf_venv)
    monkeypatch.setattr(
        "provrun.runtime_inventory.inspect_local_runtime_facts",
        lambda *, venv_dir=None, **kw: (
            seen_venv_dirs.append(venv_dir)
            or {"platform": {"system": "Linux"}, "interpreters": [], "packages": [], "executables": []}
        ),
    )

    class _PreSetVenvBackend(_DummyBackend):
        pass

    from provrun import LocalBindStager

    class _PreSeedVenvStager(LocalBindStager):
        def stage(self, ctx: Any, snapshots: Any, **kw: Any) -> RunSpec:
            rs = super().stage(ctx, snapshots, **kw)
            rs.code_venv_dir = cm_venv
            return rs

    pol = ProfilePolicy(allow_dirty_code=True)
    res = asyncio.run(
        run_agent(
            AgentSpec(name="wf_pkg", prompt="hi", backend="workflow", model="wf_pkg"),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            broker=ResourceBroker(profile=pol),
            stager=_PreSeedVenvStager(),
            backend=_PreSetVenvBackend(),
            runs_root=tmp_path / "runs",
            store=store,
            profile=pol,
            code_dir=wf_dir,
        )
    )
    assert res.run_id
    assert seen_venv_dirs == [wf_venv]


def test_pr1_defensive_branch_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover defensive error and edge branches in outputs, orchestrator, and docker_orchestrator."""
    from provrun.access import StubBroker
    from provrun.outputs import _files_identical_nofollow

    # 1. _files_identical_nofollow edge cases (missing base, missing ws, size mismatch, OSError on read)
    b_dir = tmp_path / "b"
    w_dir = tmp_path / "w"
    b_dir.mkdir()
    w_dir.mkdir()
    assert _files_identical_nofollow(b_dir, w_dir, "missing.bin") is False
    (b_dir / "f.bin").write_bytes(b"1234")
    assert _files_identical_nofollow(b_dir, w_dir, "f.bin") is False
    (w_dir / "f.bin").write_bytes(b"123456")
    assert _files_identical_nofollow(b_dir, w_dir, "f.bin") is False
    (w_dir / "f.bin").write_bytes(b"1234")
    orig_read = os.read
    monkeypatch.setattr(os, "read", lambda *_a, **_kw: (_ for _ in ()).throw(OSError("boom")))
    assert _files_identical_nofollow(b_dir, w_dir, "f.bin") is False
    monkeypatch.setattr(os, "read", orig_read)

    # 2. _sweep_orphan_control_tokens edge cases
    store = SqliteExecutionStore(tmp_path / "sweep_exec.db")
    store.upsert(
        ExecutionHandle(
            execution_id="ex_live_9",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
        )
    )
    # 2a. .control_tokens as regular file (not dir)
    w_file = tmp_path / "w_file"
    w_file.mkdir()
    (w_file / ".control_tokens").write_text("not-a-dir", encoding="utf-8")
    LocalProcessOrchestrator(store=store, work_dir=w_file)._sweep_orphan_control_tokens(skip_ids=set())

    # 2b. normal dir with non-suffix file, invalid eid, live execution, and lstat OSError
    w_dir2 = tmp_path / "w_dir2"
    td2 = w_dir2 / ".control_tokens"
    td2.mkdir(parents=True)
    (td2 / "README.txt").write_text("x", encoding="utf-8")
    (td2 / "bad!eid.control.token").write_text("x", encoding="utf-8")
    (td2 / "ex_live_9.control.token").write_text("x", encoding="utf-8")
    (td2 / "ex_gone_9.control.token").write_text("x", encoding="utf-8")
    orch2 = LocalProcessOrchestrator(store=store, work_dir=w_dir2)

    orig_listdir = os.listdir
    monkeypatch.setattr(os, "listdir", lambda _p: (_ for _ in ()).throw(OSError("no perms")))
    orch2._sweep_orphan_control_tokens(skip_ids=set())
    monkeypatch.setattr(os, "listdir", orig_listdir)

    orig_lstat = os.lstat

    def _flaky_lstat(path: Any, *a: Any, **kw: Any) -> Any:
        if str(path).endswith("ex_gone_9.control.token"):
            raise OSError("vanished")
        return orig_lstat(path, *a, **kw)

    monkeypatch.setattr(os, "lstat", _flaky_lstat)
    orch2._sweep_orphan_control_tokens(skip_ids=set())
    monkeypatch.setattr(os, "lstat", orig_lstat)
    assert (td2 / "ex_live_9.control.token").exists()

    # 3. docker_orchestrator image:// sidecar profile scheme deny, image deny, and lease revoke
    dig = "sha256:" + "c" * 64
    cat = _make_catalog(tmp_path / "cat_sc")
    sc_uri = "image://acme/fin/dev/sc-priv"
    sc_pinned, _ = write_image(
        cat,
        sc_uri,
        ImageManifest(
            uri=sc_uri,
            name="sc-priv",
            kind="worker",
            origin="own",
            source=ImageSource(
                kind="registry",
                ref=f"ghcr.io/acme/sc-priv@{dig}",
                credential_ref="env:SC_REG_TOK",
            ),
            digest=dig,
            image_id="sha256:" + "d" * 64,
            user="1000:1000",
            attestation=ImageAttestation(kind="mounted_source"),
        ),
        message="seed sc-priv",
    )
    rf = tmp_path / "rf_sc"
    rf.mkdir()
    rs = RunSpec(
        run_id="r_sc2",
        inputs=[],
        input_dir=tmp_path / "i_sc2",
        output_dir=tmp_path / "o_sc2",
        scratch_dir=tmp_path / "s_sc2",
        broker_socket_path=tmp_path / "b_sc2.sock",
        broker_token="tok",
    )
    for d in (rs.input_dir, rs.output_dir, rs.scratch_dir):
        d.mkdir()
    rs.broker_socket_path.write_text("", encoding="utf-8")
    cm = CodeManifest(
        name="w",
        kind="workflow",
        source=CodeSource(repo="github://acme/w", commit="a" * 40),
        container=ContainerRuntime(image=f"ghcr.io/acme/w@{dig}", entrypoint=("python", "w.py")),
    )
    monkeypatch.setattr(
        "provrun.docker_orchestrator.probe_docker",
        lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
    )
    orig_subproc = subprocess.run

    def _fake_dk(argv: list[str], **kw: Any) -> subprocess.CompletedProcess[str]:
        if not argv or Path(str(argv[0])).name != "docker":
            return orig_subproc(argv, **kw)
        if "network" in argv and "create" in argv:
            return subprocess.CompletedProcess(argv, 0, stdout="net-id\n", stderr="")
        if "run" in argv:
            return subprocess.CompletedProcess(argv, 1, stdout="", stderr="stop-after-revoke")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    monkeypatch.setattr("provrun.docker_orchestrator.subprocess.run", _fake_dk)
    ctx_sc = SimpleNamespace(
        run_id="r_sc2",
        run_uri="run://acme/fin/dev/r_sc2",
        org="acme",
        domain="fin",
        env="dev",
        actor="tester",
        broker=StubBroker(allow=[sc_uri, sc_pinned], physical_schemes={"ver"}),
        recorder=SimpleNamespace(emit=lambda *a, **kw: None),
        folder=rf,
    )

    # 3a. Profile denies "image" URI scheme
    prof_no_img = ProfilePolicy(network_mode="internal", allowed_schemes=("data", "code"))
    with pytest.raises(RunSettingError, match="image"):
        asyncio.run(
            run_container_worker(
                ctx=ctx_sc,
                run=rs,
                manifest=cm,
                request=WorkerRequest(run_id="r_sc2", prompt="hi"),
                code_dir=tmp_path,
                catalog=cat,
                profile=prof_no_img,
                network_mode="internal",
                sidecar_image=sc_uri,
            )
        )

    revoked: list[str] = []

    class _TrackSM(SecretsManager):
        def supports(self, ref: str) -> bool:
            return True

        def resolve(self, ref: str, **kw: Any) -> SecretLease:
            return SecretLease(lease_id="lease-sc-1", ref=ref, scheme="env", env_vars={"SC_REG_TOK": "tok"})

        def revoke(self, lease: SecretLease) -> None:
            revoked.append(lease.lease_id)

    # 3b. Profile allows worker registry (docker.io) but denies sidecar registry (ghcr.io)
    cm_dockerio = CodeManifest(
        name="w",
        kind="workflow",
        source=CodeSource(repo="github://acme/w", commit="a" * 40),
        container=ContainerRuntime(image=f"docker.io/library/python@{dig}", entrypoint=("python", "w.py")),
    )
    prof_deny_img = ProfilePolicy(network_mode="internal", allowed_image_registries=("docker.io",))
    with pytest.raises(RunSettingError, match="ghcr.io|allowed_image_registries|not allowed"):
        asyncio.run(
            run_container_worker(
                ctx=ctx_sc,
                run=rs,
                manifest=cm_dockerio,
                request=WorkerRequest(run_id="r_sc2", prompt="hi"),
                code_dir=tmp_path,
                catalog=cat,
                profile=prof_deny_img,
                secrets_manager=_TrackSM(),
                network_mode="internal",
                sidecar_image=sc_uri,
            )
        )
    assert revoked == ["lease-sc-1"]
    revoked.clear()

    # 3c. Sidecar secret lease is revoked in finally

    from provrun.image_resolver import ResolvedImageContext

    monkeypatch.setattr(
        "provrun.docker_orchestrator.ImageResolver.ensure_image",
        lambda self, *a, **kw: ResolvedImageContext(
            image_resolved_ref=f"ghcr.io/acme/sc_priv@{dig}",
            image_id="sha256:" + "d" * 64,
            image_uri=sc_uri,
            image_pinned_uri=sc_pinned,
            image_source_kind="registry",
            image_digest=dig,
            user="1000:1000",
            attestation_kind="mounted_source",
        ),
    )
    with pytest.raises(ProvrunError, match="stop-after-revoke"):
        asyncio.run(
            run_container_worker(
                ctx=ctx_sc,
                run=rs,
                manifest=cm,
                request=WorkerRequest(run_id="r_sc2", prompt="hi"),
                code_dir=tmp_path,
                catalog=cat,
                secrets_manager=_TrackSM(),
                network_mode="internal",
                sidecar_image=sc_uri,
            )
        )
    assert revoked == ["lease-sc-1"]


def test_orchestrator_heartbeat_non_pid_ref_guard_and_orphan_control_token_sweep(tmp_path: Path) -> None:
    """Untrusted heartbeat cannot overwrite an existing non-pid external_ref, and reconcile sweeps stale tokens."""
    db_path = tmp_path / "exec.db"
    store = SqliteExecutionStore(db_path)
    h = ExecutionHandle(
        execution_id="ex_nonpid_1",
        kind="single_run",
        orchestrator_name="local_process",
        topology="subprocess",
        status="running",
        external_ref="docker:abc123",
    )
    store.upsert(h)

    updated, accepted, reason = store.heartbeat("ex_nonpid_1", external_ref="docker:evil999")
    assert accepted is True
    assert reason == "ok"
    assert updated is not None
    assert updated.external_ref == "docker:abc123"

    # Trusted host update still allowed when allow_host_pid_update=True
    updated2, accepted2, _ = store.heartbeat("ex_nonpid_1", external_ref="docker:new456", allow_host_pid_update=True)
    assert accepted2 is True
    assert updated2 is not None
    assert updated2.external_ref == "docker:new456"

    # Orphan control token sweep removes tokens for terminal and missing executions, keeps running ones
    work_dir = tmp_path / "work"
    tok_dir = work_dir / ".control_tokens"
    tok_dir.mkdir(parents=True)
    term_h = ExecutionHandle(
        execution_id="ex_term_1",
        kind="single_run",
        orchestrator_name="local_process",
        topology="subprocess",
        status="completed",
    )
    store.upsert(term_h)
    tok_running = tok_dir / "ex_nonpid_1.control.token"
    tok_term = tok_dir / "ex_term_1.control.token"
    tok_missing = tok_dir / "ex_missing_1.control.token"
    for p in (tok_running, tok_term, tok_missing):
        p.write_text("tok", encoding="utf-8")

    orch = LocalProcessOrchestrator(store=store, work_dir=work_dir)
    asyncio.run(orch.reconcile(skip_ids={"ex_nonpid_1"}))
    assert tok_running.exists()
    assert not tok_term.exists()
    assert not tok_missing.exists()
