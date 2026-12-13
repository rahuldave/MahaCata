"""Unit and live macOS Seatbelt (sandbox-exec) tests for local code+pkg:// workers."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import uuid
from pathlib import Path
from typing import Any

import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import SqliteStore, compile_profile_policy, read_profile_chain, verify_run
from provrun import (
    AgentSpec,
    CodeManifest,
    CodeSource,
    InputSpec,
    LocalUvRuntime,
    ProvrunError,
    RunContext,
    RunSettingError,
    SandboxExecProbeResult,
    WorkerRequest,
    WorkflowBackend,
    build_sandbox_exec_command,
    ensure_uv_venv,
    probe_sandbox_exec,
    run_agent,
    run_sandboxed_worker,
    write_code_pkg,
)
from provrun.access import ResourceBroker
from provrun.resolve import ProvcatResolver
from provrun.sandbox_uv import _python_read_rules, _sbpl_quote_str
from provrun.spec import RunSpec


def _make_catalog(tmp_path: Path) -> Catalog:
    """Create a rooted local versioned provcat catalog for sandbox-exec tests."""
    store_root = tmp_path / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cache_root = tmp_path / "cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    cfg_path = tmp_path / "provcat.yaml"
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
            "project": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///projects/{org}/{domain}/{env}/{name}/{path}",
            },
            "experiment": {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///code/{org}/{domain}/{env}/{name}/{path}",
            },
        },
        "cache": {"root": str(cache_root)},
    }
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    return Catalog.open(YamlConfig(cfg_path, writable=True), cache_root=cache_root)


def _write_worker_pkg(pkg_dir: Path, *, body: str, lockfile: str = "") -> Path:
    """Write a minimal worker.py and code.yaml using sandbox_exec."""
    pkg_dir.mkdir(parents=True, exist_ok=True)
    (pkg_dir / "worker.py").write_text(body, encoding="utf-8")
    manifest = {
        "api_version": "provrun.code/v1",
        "kind": "workflow",
        "name": "macos-sb-worker",
        "description": "macOS sandbox-exec test worker",
        "source": {
            "repo": "code+pkg://acme/demo/dev/macos-sb-worker",
            "commit": "a" * 40,
            "lockfile": lockfile,
        },
        "runtime": {
            "local_uv": {
                "python": ">=3.11",
                "entrypoint": ["python", "-m", "worker"],
                "sandbox": "sandbox_exec",
            }
        },
        "wire_protocol": "provrun-worker-v1",
    }
    (pkg_dir / "code.yaml").write_text(yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8")
    return pkg_dir


def test_probe_sandbox_exec_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover probe_sandbox_exec missing, OSError, non-zero exit, and working shim branches."""
    # Missing binary returns ok=False with actionable remediation.
    orig_exists = Path.exists

    def _no_default_sb(self: Path) -> bool:
        if str(self) == "/usr/bin/sandbox-exec":
            return False
        return orig_exists(self)

    with monkeypatch.context() as mp:
        mp.setattr("provrun.sandbox_uv.shutil.which", lambda _name: None)
        mp.setattr(Path, "exists", _no_default_sb)
        missing = probe_sandbox_exec()
    assert isinstance(missing, SandboxExecProbeResult)
    assert not missing.ok
    assert missing.binary is None
    assert "sandbox-exec binary not found" in (missing.error or "")
    assert "docker" in (missing.remediation or "")

    # Non-zero exit from sandbox-exec returns ok=False with Seatbelt remediation.
    false_bin = "/usr/bin/false" if Path("/usr/bin/false").exists() else "/bin/false"
    failed = probe_sandbox_exec(sandbox_exec_bin=false_bin)
    assert not failed.ok
    assert failed.binary == false_bin
    assert "exited with code" in (failed.error or "")
    assert "Seatbelt" in (failed.remediation or "")

    # Missing executable path triggers OSError branch cleanly.
    errored = probe_sandbox_exec(sandbox_exec_bin="/nonexistent-sandbox-exec-binary")
    assert not errored.ok
    assert errored.binary == "/nonexistent-sandbox-exec-binary"
    assert errored.error and "docker" in (errored.remediation or "")

    # Working shim passes the Seatbelt smoke check.
    shim = tmp_path / "sandbox-exec"
    shim.write_text('#!/bin/sh\nshift 3\nexec "$@"\n', encoding="utf-8")
    shim.chmod(0o755)
    ok_res = probe_sandbox_exec(sandbox_exec_bin=str(shim))
    assert ok_res.ok
    assert ok_res.binary == str(shim)
    assert ok_res.error is None


def test_sbpl_quoting_and_python_read_rules(tmp_path: Path) -> None:
    """Cover SBPL escaping, control-char rejection, symlink chains, cycles, pyvenv.cfg, and broad-root guards."""
    assert _sbpl_quote_str('/a/b"c\\d') == '/a/b\\"c\\\\d'
    for bad in ("/tmp/bad\nline", "/tmp/bad\rline", "/tmp/bad\x00nul"):
        with pytest.raises(RunSettingError, match="control character"):
            _sbpl_quote_str(bad)

    fake_home = tmp_path / "fake_home"
    fake_home.mkdir()

    # 1. Symlink chain + pyvenv.cfg home parsing adds narrow prefixes only.
    base_py_root = tmp_path / "uv_py" / "cpython-3.13.1"
    (base_py_root / "bin").mkdir(parents=True)
    real_py = base_py_root / "bin" / "python3.13"
    real_py.write_text("", encoding="utf-8")

    mid_dir = tmp_path / "uv_py" / "cpython-3.13"
    (mid_dir / "bin").mkdir(parents=True)
    mid_py = mid_dir / "bin" / "python3.13"
    mid_py.symlink_to("../../cpython-3.13.1/bin/python3.13")

    cfg_home_root = tmp_path / "cfg_py"
    (cfg_home_root / "bin").mkdir(parents=True)

    venv_dir = tmp_path / "cached_venv"
    (venv_dir / "bin").mkdir(parents=True)
    (venv_dir / "bin" / "python").symlink_to(mid_py)
    (venv_dir / "pyvenv.cfg").write_text(f"home = {cfg_home_root / 'bin'}\ninclude-system-site-packages = false\n")

    subpaths, literals = _python_read_rules(venv_dir / "bin" / "python", venv_dir=venv_dir, home_dir=fake_home)
    assert venv_dir.resolve() in subpaths
    assert base_py_root.resolve() in subpaths
    assert mid_dir.resolve() in subpaths
    assert cfg_home_root.resolve() in subpaths
    assert literals == []

    # 2. Binary under <home>/bin/python or <home>/.local/bin/python never grants <home> or <home>/.local.
    home_bin = fake_home / "bin"
    home_bin.mkdir()
    home_py = home_bin / "python"
    home_py.write_text("", encoding="utf-8")
    h_subpaths, h_literals = _python_read_rules(home_py, venv_dir=None, home_dir=fake_home)
    assert fake_home.resolve() not in h_subpaths
    assert home_bin.resolve() in h_subpaths
    assert h_literals == []

    local_bin = fake_home / ".local" / "bin"
    local_bin.mkdir(parents=True)
    local_py = local_bin / "python3"
    local_py.write_text("", encoding="utf-8")
    lb_subpaths, lb_literals = _python_read_rules(local_py, venv_dir=None, home_dir=fake_home)
    assert (fake_home / ".local").resolve() not in lb_subpaths
    assert local_bin.resolve() in lb_subpaths
    assert lb_literals == []

    # 2b. Relative symlink traversing up with ".." normalizes cleanly to the target prefix.
    deep_venv = tmp_path / "venvs" / "myvenv" / "bin"
    deep_venv.mkdir(parents=True)
    up_target_root = tmp_path / "up_py"
    (up_target_root / "bin").mkdir(parents=True)
    up_real = up_target_root / "bin" / "python3"
    up_real.write_text("", encoding="utf-8")
    up_link = deep_venv / "python"
    up_link.symlink_to("../../../up_py/bin/python3")
    up_subpaths, _ = _python_read_rules(up_link, venv_dir=tmp_path / "venvs" / "myvenv", home_dir=fake_home)
    assert up_target_root.resolve() in up_subpaths

    # 2c. Empty, relative, or NUL pyvenv.cfg home values are ignored safely (never grant cwd.parent).
    for idx, bad_cfg in enumerate(("home = \n", "home = relative/bin\n", "home = /bad\x00path\n")):
        bad_venv = tmp_path / f"bad_cfg_venv_{idx}"
        (bad_venv / "bin").mkdir(parents=True)
        (bad_venv / "bin" / "python").write_text("", encoding="utf-8")
        (bad_venv / "pyvenv.cfg").write_text(bad_cfg, encoding="utf-8")
        b_subpaths, _ = _python_read_rules(bad_venv / "bin" / "python", venv_dir=bad_venv, home_dir=fake_home)
        assert Path.cwd().resolve().parent not in b_subpaths

    # 3. Binary whose prefix AND parent are overly broad falls back to literal path (never subpath /tmp).
    tmp_bin = Path("/tmp") / f"provrun-lit-py-{uuid.uuid4().hex[:8]}"
    tmp_bin.write_text("", encoding="utf-8")
    try:
        l_subpaths, l_literals = _python_read_rules(tmp_bin, venv_dir=None, home_dir=fake_home)
        assert Path("/tmp") not in l_subpaths
        assert Path("/private/tmp") not in l_subpaths
        assert Path("/") not in l_subpaths
        assert tmp_bin.resolve() in l_literals
    finally:
        tmp_bin.unlink(missing_ok=True)

    # 4. Symlink cycle breaks cleanly without infinite recursion.
    cyc_dir = tmp_path / "cyc" / "bin"
    cyc_dir.mkdir(parents=True)
    link_a = cyc_dir / "py_a"
    link_b = cyc_dir / "py_b"
    link_a.symlink_to(link_b)
    link_b.symlink_to(link_a)
    c_subpaths, _ = _python_read_rules(link_a, venv_dir=None, home_dir=fake_home)
    assert (tmp_path / "cyc").resolve() in c_subpaths


def test_build_sandbox_exec_command_hardened_sbpl_and_env(tmp_path: Path) -> None:
    """Verify hardened SBPL profile rules, events.ndjson literal locking, symlink refusal, and extra_env filtering."""
    code_d, in_d, out_d, scr_d, ev_d, sk_d = (tmp_path / n for n in ("code", "in", "out", "scr", "ev", "sk"))
    for d in (code_d, in_d, out_d, scr_d, ev_d, sk_d):
        d.mkdir()
    (code_d / "src").mkdir()

    # Symlinked events.ndjson is rejected before generating SBPL.
    sym_ev_dir = tmp_path / "sym_ev"
    sym_ev_dir.mkdir()
    (sym_ev_dir / "events.ndjson").symlink_to("/etc/hosts")
    with pytest.raises(ProvrunError, match="must not be a symlink"):
        build_sandbox_exec_command(
            entrypoint=("python", "-m", "worker"),
            code_dir=code_d,
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_dir=sym_ev_dir,
        )

    # Overly broad worker root (such as $HOME or /tmp) is rejected before generating SBPL.
    with pytest.raises(RunSettingError, match="overly broad worker root"):
        build_sandbox_exec_command(
            entrypoint=("python", "-m", "worker"),
            code_dir=Path.home(),
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_dir=ev_d,
        )

    # Build hardened profile with a literal-only python binary so both subpath and literal read rules are exercised.
    tmp_bin = Path("/tmp") / f"provrun-sb-py-{uuid.uuid4().hex[:8]}"
    tmp_bin.write_text("", encoding="utf-8")
    try:
        cmd, env = build_sandbox_exec_command(
            entrypoint=("python", "-m", "worker"),
            code_dir=code_d,
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_dir=ev_d,
            skills_dir=sk_d,
            extra_env={
                "SAFE_LEASE": "ok",
                "HOME": "/evil/home",
                "PROVRUN_INPUT_DIR": "/evil/in",
                "LD_PRELOAD": "/evil.so",
                "DYLD_INSERT_LIBRARIES": "/evil.dylib",
                "DYLD_LIBRARY_PATH": "/evil/lib",
                "PYTHONSTARTUP": "/evil.py",
            },
            python_executable=tmp_bin,
        )
    finally:
        tmp_bin.unlink(missing_ok=True)

    assert cmd[0] == "/usr/bin/sandbox-exec"
    assert cmd[1] == "-p"
    profile = cmd[2]
    assert cmd[3] == "--"
    assert cmd[4] == str(tmp_bin.resolve())

    ev_path = (ev_d / "events.ndjson").resolve()
    assert ev_path.is_file()

    # Network, hard-link, clone, global file-read-data, and global file-write* are denied.
    assert "(deny network*)" in profile
    assert "(deny file-link)" in profile
    assert "(deny file-clone)" in profile
    assert "(deny file-read-data)" in profile
    assert "(deny file-write*)" in profile

    # events.ndjson is allowed only as a literal, never as a subpath of events_dir.
    assert f'(literal "{ev_path}")' in profile
    assert f'(subpath "{ev_d.resolve()}")' not in profile

    # Read-only worker roots appear in file-read-data only, not in file-write*.
    read_section, write_section = profile.split("(deny file-write*)", 1)
    assert '(literal "/")' in read_section
    assert '(subpath "/")' not in read_section
    for ro_dir in (code_d, in_d, sk_d):
        assert f'(subpath "{ro_dir.resolve()}")' in read_section
        assert f'(subpath "{ro_dir.resolve()}")' not in write_section
    assert f'(literal "{tmp_bin.resolve()}")' in read_section

    # Writable roots are strictly output, scratch, /dev/null (file-write*), and events.ndjson (file-write-data only).
    assert f'(subpath "{out_d.resolve()}")' in write_section
    assert f'(subpath "{scr_d.resolve()}")' in write_section
    assert '(literal "/dev/null")' in write_section
    assert f'(allow file-write-data (literal "{ev_path}"))' in write_section

    # Environment is clean and blocks dangerous/protected overrides.
    assert env["HOME"] == str(scr_d.resolve())
    assert env["TMPDIR"] == str(scr_d.resolve())
    assert env["PROVRUN_INPUT_DIR"] == str(in_d.resolve())
    assert env["PROVRUN_OUTPUT_DIR"] == str(out_d.resolve())
    assert env["PROVRUN_SCRATCH_DIR"] == str(scr_d.resolve())
    assert env["PROVRUN_SKILLS_DIR"] == str(sk_d.resolve())
    assert env["PROVRUN_EVENTS_OUT"] == str(ev_path)
    assert env["PYTHONPATH"] == f"{code_d.resolve() / 'src'}:{code_d.resolve()}"
    assert env["SAFE_LEASE"] == "ok"
    for blocked in ("LD_PRELOAD", "DYLD_INSERT_LIBRARIES", "DYLD_LIBRARY_PATH", "PYTHONSTARTUP"):
        assert blocked not in env


def test_run_sandboxed_worker_sandbox_exec_preflight_and_shim(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify run_sandboxed_worker runs probe_sandbox_exec preflight and passes hardened env through a shim."""
    cat = _make_catalog(tmp_path)
    pkg_dir = _write_worker_pkg(
        tmp_path / "shim_pkg",
        body=(
            "import json, os\n"
            "from pathlib import Path\n"
            "res = {\n"
            "    'safe': os.environ.get('SAFE_KEY'),\n"
            "    'dyld_blocked': 'DYLD_INSERT_LIBRARIES' not in os.environ,\n"
            "    'ambient_stripped': 'AMBIENT_HOST_SECRET' not in os.environ,\n"
            "    'home_is_scratch': os.environ.get('HOME') == os.environ.get('PROVRUN_SCRATCH_DIR'),\n"
            "}\n"
            "ev = Path(os.environ['PROVRUN_EVENTS_OUT'])\n"
            "with ev.open('a', encoding='utf-8') as fh:\n"
            "    fh.write(json.dumps({'schema': 'provrun-worker-v1', 'seq': 1, 'ts': '2026-01-01T00:00:00Z', "
            "'kind': 'trace_note', 'result': {'ok': True}}) + '\\n')\n"
            "out = Path(os.environ['PROVRUN_OUTPUT_DIR'])\n"
            "(out / 'response.json').write_text(json.dumps(res), encoding='utf-8')\n"
            "(out / 'response.txt').write_text('shim-ok', encoding='utf-8')\n"
        ),
    )
    monkeypatch.setenv("AMBIENT_HOST_SECRET", "top-secret-value")

    ctx = RunContext.open(
        org="acme",
        domain="demo",
        env="dev",
        actor="alice",
        broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
        resolver=ProvcatResolver(cat),
        runs_root=tmp_path / "runs",
        mode="lenient",
    )
    try:
        in_d, out_d, scr_d = ctx.folder / "input", ctx.folder / "output", ctx.folder / "scratch"
        for d in (in_d, out_d, scr_d):
            d.mkdir(exist_ok=True)
        run_spec = RunSpec(run_id=ctx.run_id, inputs=(), input_dir=in_d, output_dir=out_d, scratch_dir=scr_d)

        # Preflight failure surfaces probe error and remediation.
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.sandbox_uv.probe_sandbox_exec",
                lambda: SandboxExecProbeResult(ok=False, error="seatbelt denied", remediation="use --runtime docker"),
            )
            with pytest.raises(ProvrunError, match="sandbox-exec preflight failed.*seatbelt denied.*docker"):
                asyncio.run(
                    run_sandboxed_worker(
                        ctx,
                        run_spec,
                        WorkerRequest(run_id=ctx.run_id, prompt="fail"),
                        code_dir=pkg_dir,
                        entrypoint=("python", "-m", "worker"),
                        sandbox="sandbox_exec",
                        mode="lenient",
                    )
                )

        # Working shim executes worker with clean env and imports NDJSON events.
        shim = tmp_path / "sandbox-exec"
        shim.write_text('#!/bin/sh\nshift 3\nexec "$@"\n', encoding="utf-8")
        shim.chmod(0o755)
        with monkeypatch.context() as mp:
            mp.setattr(
                "provrun.sandbox_uv.probe_sandbox_exec",
                lambda: SandboxExecProbeResult(ok=True, binary=str(shim)),
            )
            result = asyncio.run(
                run_sandboxed_worker(
                    ctx,
                    run_spec,
                    WorkerRequest(run_id=ctx.run_id, prompt="ok"),
                    code_dir=pkg_dir,
                    entrypoint=("python", "-m", "worker"),
                    sandbox="sandbox_exec",
                    mode="lenient",
                    extra_env={"SAFE_KEY": "leased-1", "DYLD_INSERT_LIBRARIES": "/evil.dylib"},
                )
            )
        assert result.runtime == "sandbox_exec"
        assert result.text == "shim-ok"
        assert result.events_imported == 1
        assert result.data == {
            "safe": "leased-1",
            "dyld_blocked": True,
            "ambient_stripped": True,
            "home_is_scratch": True,
        }
    finally:
        ctx.finish("completed")


def _require_live_macos_sandbox_exec() -> None:
    """Skip live macOS Seatbelt tests when not on macOS or sandbox-exec probe fails."""
    if sys.platform != "darwin":
        pytest.skip("live Seatbelt tests require macOS (darwin)")
    probe = probe_sandbox_exec()
    if not probe.ok:
        pytest.skip(f"sandbox-exec unavailable on this macOS host: {probe.error}")


def test_live_macos_sandbox_exec_isolation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Prove LIVE macOS Seatbelt isolation: RO input/code/skills, events literal lock, no net, no $HOME reads."""
    _require_live_macos_sandbox_exec()

    # Open a local TCP loopback listener to prove Seatbelt blocks outbound TCP even to localhost.
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    host_port = srv.getsockname()[1]

    # Create a temporary canary file directly inside real $HOME (outside allowed roots) and a code dir inside $HOME.
    real_home = Path.home().resolve()
    home_canary = real_home / f".provrun-sb-canary-{uuid.uuid4().hex[:10]}.txt"
    home_canary.write_text("home-secret-canary-value\n", encoding="utf-8")
    home_code_dir = real_home / f".provrun-sb-code-{uuid.uuid4().hex[:10]}"

    monkeypatch.setenv("HOST_SECRET_CANARY", "super-secret-ambient-value")

    try:
        cat = _make_catalog(tmp_path)
        ctx = RunContext.open(
            org="acme",
            domain="demo",
            env="dev",
            actor="alice",
            broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
            resolver=ProvcatResolver(cat),
            runs_root=tmp_path / "runs",
            mode="lenient",
        )
        try:
            in_d = ctx.folder / "input"
            out_d = ctx.folder / "output"
            scr_d = ctx.folder / "scratch"
            sk_d = ctx.folder / "skills"
            for d in (in_d, out_d, scr_d, sk_d):
                d.mkdir(exist_ok=True)
            (in_d / "sample.txt").write_text("staged-input-data", encoding="utf-8")
            (sk_d / "guide.md").write_text("staged-skill-data", encoding="utf-8")

            # Place a sibling file in worker_events to verify events.ndjson literal lock blocks sibling read/write.
            ev_dir = ctx.folder / "worker_events"
            ev_dir.mkdir(parents=True, exist_ok=True)
            ev_sibling = ev_dir / "sibling_secret.txt"
            ev_sibling.write_text("do-not-read-sibling", encoding="utf-8")

            worker_body = (
                "import json, os, socket, tempfile\n"
                "from pathlib import Path\n"
                "req = json.loads(Path(os.environ['PROVRUN_REQUEST_PATH']).read_text(encoding='utf-8'))\n"
                "in_dir = Path(os.environ['PROVRUN_INPUT_DIR'])\n"
                "out_dir = Path(os.environ['PROVRUN_OUTPUT_DIR'])\n"
                "scr_dir = Path(os.environ['PROVRUN_SCRATCH_DIR'])\n"
                "sk_dir = Path(os.environ['PROVRUN_SKILLS_DIR'])\n"
                "ev_path = Path(os.environ['PROVRUN_EVENTS_OUT'])\n"
                "res = {}\n"
                "res['prompt'] = req['prompt']\n"
                "res['input_read'] = (in_dir / 'sample.txt').read_text(encoding='utf-8')\n"
                "res['skill_read'] = (sk_dir / 'guide.md').read_text(encoding='utf-8')\n"
                "res['host_secret_visible'] = 'HOST_SECRET_CANARY' in os.environ\n"
                "res['dyld_visible'] = 'DYLD_INSERT_LIBRARIES' in os.environ\n"
                "res['safe_env'] = os.environ.get('SAFE_ENV')\n"
                "res['tmpdir_in_scratch'] = Path(tempfile.gettempdir()).resolve() == scr_dir.resolve()\n"
                "# Write scratch + /dev/null + events.ndjson (including parent.mkdir exist_ok=True).\n"
                "(scr_dir / 'tmp.txt').write_text('scratch-ok', encoding='utf-8')\n"
                "res['scratch_rw'] = (scr_dir / 'tmp.txt').read_text(encoding='utf-8') == 'scratch-ok'\n"
                "Path('/dev/null').write_text('discard', encoding='utf-8')\n"
                "res['dev_null_ok'] = True\n"
                "ev_path.parent.mkdir(parents=True, exist_ok=True)\n"
                "with ev_path.open('a', encoding='utf-8') as fh:\n"
                "    fh.write(json.dumps({'schema': 'provrun-worker-v1', 'seq': 1, 'ts': '2026-01-01T00:00:00Z', "
                "'kind': 'step_completed', 'tool': 'probe_tool', 'result': {'ok': True}, "
                "'usage': {'steps': 1}}) + '\\n')\n"
                "    fh.write(json.dumps({'schema': 'provrun-worker-v1', 'seq': 2, 'ts': '2026-01-01T00:00:01Z', "
                "'kind': 'trace_note', 'result': {'done': True}}) + '\\n')\n"
                "# Verify writes to input_dir, code_dir, skills_dir, and events_dir sibling are blocked.\n"
                "for label, target in (\n"
                "    ('input_ro', in_dir / 'pwn.txt'),\n"
                "    ('code_ro', Path(__file__).parent / 'pwn.txt'),\n"
                "    ('skills_ro', sk_dir / 'pwn.txt'),\n"
                "    ('events_dir_ro', ev_path.parent / 'pwn.txt'),\n"
                "):\n"
                "    try:\n"
                "        target.write_text('pwn', encoding='utf-8')\n"
                "        res[label] = False\n"
                "    except PermissionError:\n"
                "        res[label] = True\n"
                "# Verify reads of $HOME canary, $HOME listing, and events_dir sibling are blocked.\n"
                f"home_canary = Path({str(home_canary)!r})\n"
                f"real_home = Path({str(real_home)!r})\n"
                f"ev_sibling = Path({str(ev_sibling)!r})\n"
                "for label, fn in (\n"
                "    ('home_canary_denied', lambda: home_canary.read_text(encoding='utf-8')),\n"
                "    ('home_listdir_denied', lambda: os.listdir(real_home)),\n"
                "    ('events_sibling_read_denied', lambda: ev_sibling.read_text(encoding='utf-8')),\n"
                "    ('hardlink_escape_denied', lambda: os.link(home_canary, scr_dir / 'hardlink_leak')),\n"
                "    ('events_unlink_denied', lambda: os.unlink(ev_path)),\n"
                "):\n"
                "    try:\n"
                "        fn()\n"
                "        res[label] = False\n"
                "    except PermissionError:\n"
                "        res[label] = True\n"
                "# Verify outbound TCP (loopback) and UDP sockets are denied by Seatbelt.\n"
                "tcp_s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n"
                "tcp_s.settimeout(1.0)\n"
                "try:\n"
                f"    tcp_s.connect(('127.0.0.1', {host_port}))\n"
                "    res['tcp_denied'] = False\n"
                "except PermissionError:\n"
                "    res['tcp_denied'] = True\n"
                "finally:\n"
                "    tcp_s.close()\n"
                "udp_s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)\n"
                "try:\n"
                "    udp_s.sendto(b'ping', ('127.0.0.1', 9))\n"
                "    res['udp_denied'] = False\n"
                "except PermissionError:\n"
                "    res['udp_denied'] = True\n"
                "finally:\n"
                "    udp_s.close()\n"
                "(out_dir / 'response.json').write_text(json.dumps(res), encoding='utf-8')\n"
                "(out_dir / 'response.txt').write_text('seatbelt-isolated', encoding='utf-8')\n"
            )

            # Run 1: code_dir inside tmp_path.
            pkg_tmp = _write_worker_pkg(tmp_path / "iso_pkg", body=worker_body)
            run_spec = RunSpec(
                run_id=ctx.run_id,
                inputs=(),
                input_dir=in_d,
                output_dir=out_d,
                scratch_dir=scr_d,
                skills_dir=sk_d,
            )
            w_res = asyncio.run(
                run_sandboxed_worker(
                    ctx,
                    run_spec,
                    WorkerRequest(run_id=ctx.run_id, prompt="seatbelt-probe"),
                    code_dir=pkg_tmp,
                    entrypoint=("python", "-m", "worker"),
                    sandbox="sandbox_exec",
                    mode="lenient",
                    extra_env={"SAFE_ENV": "hello-macos", "DYLD_INSERT_LIBRARIES": "/evil.dylib"},
                )
            )
            expected: dict[str, Any] = {
                "prompt": "seatbelt-probe",
                "input_read": "staged-input-data",
                "skill_read": "staged-skill-data",
                "host_secret_visible": False,
                "dyld_visible": False,
                "safe_env": "hello-macos",
                "tmpdir_in_scratch": True,
                "scratch_rw": True,
                "dev_null_ok": True,
                "input_ro": True,
                "code_ro": True,
                "skills_ro": True,
                "events_dir_ro": True,
                "home_canary_denied": True,
                "home_listdir_denied": True,
                "events_sibling_read_denied": True,
                "hardlink_escape_denied": True,
                "events_unlink_denied": True,
                "tcp_denied": True,
                "udp_denied": True,
            }
            assert w_res.runtime == "sandbox_exec"
            assert w_res.text == "seatbelt-isolated"
            assert w_res.events_imported == 2
            assert w_res.usage == {"steps": 1}
            assert w_res.data == expected

            # Run 2: code_dir inside $HOME; code_dir allow must win while $HOME canary stays denied.
            _write_worker_pkg(home_code_dir, body=worker_body)
            w_home = asyncio.run(
                run_sandboxed_worker(
                    ctx,
                    run_spec,
                    WorkerRequest(run_id=ctx.run_id, prompt="seatbelt-home-code"),
                    code_dir=home_code_dir,
                    entrypoint=("python", "-m", "worker"),
                    sandbox="sandbox_exec",
                    mode="lenient",
                    extra_env={"SAFE_ENV": "hello-macos", "DYLD_INSERT_LIBRARIES": "/evil.dylib"},
                )
            )
            assert w_home.data == {**expected, "prompt": "seatbelt-home-code"}
        finally:
            ctx.finish("completed")
    finally:
        srv.close()
        home_canary.unlink(missing_ok=True)
        shutil.rmtree(home_code_dir, ignore_errors=True)


def test_live_macos_sandbox_exec_uv_venv(tmp_path: Path) -> None:
    """Prove LIVE uv venv creation (with lockfile) + execution works inside macOS Seatbelt."""
    _require_live_macos_sandbox_exec()
    uv_bin = shutil.which("uv")
    if uv_bin is None:
        pytest.skip("uv binary not found on PATH")

    pkg = tmp_path / "uv_sb_pkg"
    real_home = Path.home().resolve()
    home_canary = real_home / f".provrun-uv-canary-{uuid.uuid4().hex[:10]}.txt"
    home_canary.write_text("uv-home-secret\n", encoding="utf-8")
    _write_worker_pkg(
        pkg,
        lockfile="uv.lock",
        body=(
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "out = Path(os.environ['PROVRUN_OUTPUT_DIR'])\n"
            "try:\n"
            f"    Path({str(home_canary)!r}).read_text(encoding='utf-8')\n"
            "    canary_denied = False\n"
            "except PermissionError:\n"
            "    canary_denied = True\n"
            "payload = {'executable': sys.executable, 'prefix': sys.prefix, 'canary_denied': canary_denied}\n"
            "(out / 'response.json').write_text(json.dumps(payload), encoding='utf-8')\n"
            "(out / 'response.txt').write_text('uv-venv-ok', encoding='utf-8')\n"
        ),
    )
    (pkg / "pyproject.toml").write_text(
        '[project]\nname = "uv-sb-worker"\nversion = "0.1.0"\nrequires-python = ">=3.11"\ndependencies = []\n',
        encoding="utf-8",
    )
    lock_proc = subprocess.run([uv_bin, "lock", "--project", str(pkg)], capture_output=True, text=True, check=False)
    assert lock_proc.returncode == 0, lock_proc.stderr
    lock_sha = hashlib.sha256((pkg / "uv.lock").read_bytes()).hexdigest()

    try:
        vcache = tmp_path / "vcache"
        venv_dir = ensure_uv_venv(pkg, cache_root=vcache, lockfile="uv.lock", expected_lockfile_sha256=lock_sha)
        assert venv_dir is not None and (venv_dir / "bin" / "python").exists()

        cat = _make_catalog(tmp_path)
        ctx = RunContext.open(
            org="acme",
            domain="demo",
            env="dev",
            actor="alice",
            broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
            resolver=ProvcatResolver(cat),
            runs_root=tmp_path / "runs",
            mode="lenient",
        )
        try:
            in_d, out_d, scr_d = ctx.folder / "input", ctx.folder / "output", ctx.folder / "scratch"
            for d in (in_d, out_d, scr_d):
                d.mkdir(exist_ok=True)
            run_spec = RunSpec(run_id=ctx.run_id, inputs=(), input_dir=in_d, output_dir=out_d, scratch_dir=scr_d)
            res = asyncio.run(
                run_sandboxed_worker(
                    ctx,
                    run_spec,
                    WorkerRequest(run_id=ctx.run_id, prompt="uv-test"),
                    code_dir=pkg,
                    entrypoint=("python", "-m", "worker"),
                    sandbox="sandbox_exec",
                    mode="lenient",
                    lockfile="uv.lock",
                    expected_lockfile_sha256=lock_sha,
                    venv_cache_root=vcache,
                )
            )
            assert res.runtime == "sandbox_exec"
            assert res.text == "uv-venv-ok"
            assert Path(res.data["prefix"]).resolve() == venv_dir.resolve()
            assert res.data["canary_denied"] is True

            # Also verify a uv-managed Python installed inside $HOME/.local/share/uv/python works under Seatbelt.
            uv_py_root = real_home / ".local" / "share" / "uv" / "python"
            uv_pythons = sorted(uv_py_root.glob("cpython-*/bin/python3.*")) if uv_py_root.is_dir() else []
            uv_py = next((p for p in uv_pythons if p.is_file() and os.access(p, os.X_OK)), None)
            if uv_py is not None:
                vcache_uv = tmp_path / "vcache_uv_managed"
                venv_uv = ensure_uv_venv(
                    pkg,
                    cache_root=vcache_uv,
                    lockfile="uv.lock",
                    expected_lockfile_sha256=lock_sha,
                    python_executable=uv_py,
                )
                assert venv_uv is not None
                cmd_uv, env_uv = build_sandbox_exec_command(
                    entrypoint=("python", "-m", "worker"),
                    code_dir=pkg,
                    input_dir=in_d,
                    output_dir=out_d,
                    scratch_dir=scr_d,
                    events_dir=ctx.folder / "worker_events",
                    venv_dir=venv_uv,
                    sandbox_exec_bin=probe_sandbox_exec().binary or "/usr/bin/sandbox-exec",
                )
                proc_uv = subprocess.run(
                    cmd_uv, env=env_uv, cwd=str(pkg.resolve()), capture_output=True, text=True, check=False
                )
                assert proc_uv.returncode == 0, proc_uv.stderr
                out_uv = json.loads((out_d / "response.json").read_text(encoding="utf-8"))
                assert Path(out_uv["prefix"]).resolve() == venv_uv.resolve()
                assert out_uv["canary_denied"] is True
        finally:
            ctx.finish("completed")
    finally:
        home_canary.unlink(missing_ok=True)


def test_live_macos_sandbox_exec_benefits_navigator_verified_bundle(tmp_path: Path) -> None:
    """Prove examples/benefits_navigator runs end-to-end under sandbox_exec in strict mode and passes verify_run."""
    _require_live_macos_sandbox_exec()
    repo_root = Path(__file__).resolve().parents[3]
    bn_src = repo_root / "examples" / "benefits_navigator" / "src"
    if not bn_src.is_dir():
        pytest.skip("examples/benefits_navigator not present")
    if str(bn_src) not in sys.path:
        sys.path.insert(0, str(bn_src))

    from benefits_navigator.bootstrap import bootstrap_workspace
    from benefits_navigator.schema import CODE_PKG_URI, DATA_INPUT_URIS, EXPERIMENT_URI

    ws = bootstrap_workspace(tmp_path / "bn_ws")
    cat = Catalog.open(YamlConfig(ws.catalog_config, writable=True), cache_root=ws.catalog_cache)
    ev_store = SqliteStore(ws.evidence_db, create=True)

    # Commit a macOS sandbox_exec variant of benefits-v1 into the bootstrapped catalog so strict mode runs unchanged.
    fs = cat.fs(register=False)
    existing_manifest = yaml.safe_load(fs.cat_file(f"{CODE_PKG_URI}/code.yaml").decode("utf-8"))
    src_commit = str(existing_manifest["source"]["commit"])
    macos_manifest = CodeManifest(
        kind="workflow",
        name="benefits-v1",
        description="Benefits Navigator workflow running under macOS Seatbelt sandbox_exec",
        source=CodeSource(repo=CODE_PKG_URI, commit=src_commit, subdir="source", lockfile=""),
        local_uv=LocalUvRuntime(
            python=">=3.11",
            entrypoint=("python", "-m", "benefits_navigator.worker"),
            sandbox="sandbox_exec",
        ),
        wire_protocol="provrun-worker-v1",
    )
    write_code_pkg(cat, CODE_PKG_URI, macos_manifest, message="configure benefits-v1 for macOS sandbox_exec")
    profile_policy = compile_profile_policy(read_profile_chain(cat, ws.profile_pin), profile_pin=ws.profile_pin)

    res = asyncio.run(
        run_agent(
            AgentSpec(
                name="benefits-macos-strict",
                backend="workflow",
                model=CODE_PKG_URI,
                prompt=(
                    '{"question": "Is physical therapy covered and what is the copay?", '
                    '"inputs": {"member_id": "M001", "provider_id": "P001", '
                    '"as_of_date": "2026-11-04", "service_category": "Physical Therapy"}}'
                ),
                inputs=[InputSpec(u) for u in DATA_INPUT_URIS],
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="staging",
            actor="alice",
            mode="strict",
            bundle_scheme="run",
            experiment=EXPERIMENT_URI,
            profile=profile_policy,
            profile_pin=ws.profile_pin,
            surface="api",
            runs_root=ws.runs_root,
            store=ev_store,
            backend=WorkflowBackend(),
        )
    )
    assert res.status == "completed", res.error
    out_doc = json.loads((res.folder / "output" / "response.json").read_text(encoding="utf-8"))
    assert out_doc["coverage"] == "conditional"
    assert out_doc["estimate"]["amount"] == "35"

    check = verify_run(res.folder, catalog=cat, require_bundle=True, store=ev_store)
    assert check.ok, check.problems
