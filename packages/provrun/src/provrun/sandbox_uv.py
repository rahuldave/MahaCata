"""Isolated ``uv`` dependency venv cache and local ``bwrap`` / ``sandbox-exec`` runner.

Runs ``code+pkg://`` packages locally over the ``provrun-worker-v1`` wire
contract:

- Caches third-party dependencies per ``<python_abi>-<lockfile_sha256>`` with
  ``uv sync --frozen --no-install-project`` so two code commits sharing one
  ``uv.lock`` never collide via editable ``.pth`` files.
- On Linux, launches ``bwrap`` with literal ``/input`` (``:ro``), ``/skills``
  (``:ro``), ``/code`` (``:ro``), ``/output`` (``:rw``), ``/scratch`` (``:rw``),
  ``--unshare-user``, ``--unshare-net``, ``--unshare-pid``, ``--die-with-parent``
  and ``--clearenv``.
- On macOS, launches ``sandbox-exec`` with a generated Seatbelt profile denying
  network access and restricting writes to ``output``, ``scratch``, and the
  NDJSON events directory.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import platform
import shutil
import signal
import subprocess
import sys
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from provcat.cache import default_root as default_provcat_cache
from provevi import ProveviError

from .backends.workflow import _safe_rel_path
from .errors import ProvrunError, RunSettingError
from .worker_protocol import (
    TraceImporter,
    WorkerRequest,
    collect_worker_output,
    write_worker_request,
)

if TYPE_CHECKING:
    from provevi import ProfilePolicy

    from .context import RunContext
    from .spec import RunSpec

__all__ = [
    "BwrapProbeResult",
    "WorkerRunResult",
    "build_bwrap_command",
    "build_sandbox_exec_command",
    "default_venv_cache_root",
    "ensure_uv_venv",
    "probe_bwrap",
    "run_sandboxed_worker",
]

_DEFAULT_WORKER_TIMEOUT = 120.0
_BWRAP_SYSTEM_LINKS = ("/bin", "/sbin", "/lib", "/lib64")
_BLOCKED_EXTRA_ENV = frozenset(
    {
        "LD_PRELOAD",
        "LD_LIBRARY_PATH",
        "DYLD_INSERT_LIBRARIES",
        "DYLD_LIBRARY_PATH",
        "PYTHONINSPECT",
        "PYTHONSTARTUP",
        "PYTHONUSERBASE",
    }
)


@dataclass(frozen=True)
class BwrapProbeResult:
    """Result of probing ``bwrap`` namespace support on the current Linux host."""

    ok: bool  # True when unprivileged user, net and pid namespaces work
    binary: str | None = None  # Resolved path to the bwrap binary if present
    error: str | None = None  # Failure summary when ok is False
    remediation: str | None = None  # Actionable remediation steps for the operator


@dataclass(frozen=True)
class WorkerRunResult:
    """Structured result returned by ``run_sandboxed_worker()``."""

    text: str  # Validated /output/response.txt summary
    data: Any  # Validated /output/response.json payload, or None
    usage: dict[str, int]  # Aggregated integer usage counters from worker events
    events_imported: int  # Number of provrun-worker-v1 events imported into evidence
    runtime: str  # Effective sandbox driver used (bwrap, sandbox_exec, or none)
    exit_code: int  # Worker process exit code (0 on success)


def default_venv_cache_root() -> Path:  # Default root folder holding per-lockfile uv virtualenvs
    """Return the default cache directory for isolated per-lockfile ``uv`` virtualenvs."""
    override = (os.environ.get("PROVRUN_VENV_CACHE") or "").strip()
    if override:
        return Path(override).expanduser().resolve()
    return (default_provcat_cache() / "venvs").resolve()


def _python_abi_tag(python_executable: str | Path | None = None) -> str:
    """Return a filesystem-safe Python ABI and platform tag (for example cpython-3.13-linux-x86_64)."""
    if python_executable is None or Path(python_executable).resolve() == Path(sys.executable).resolve():
        ver = f"{sys.version_info.major}.{sys.version_info.minor}"
        impl = sys.implementation.name
    else:
        proc = subprocess.run(
            [
                str(python_executable),
                "-c",
                "import sys; print(f'{sys.implementation.name}-{sys.version_info.major}.{sys.version_info.minor}')",
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            raise ProvrunError(f"cannot inspect Python ABI for {python_executable}: {proc.stderr.strip()}")
        impl, ver = proc.stdout.strip().split("-", 1)
    sys_name = platform.system().lower() or "linux"
    machine = platform.machine().lower() or "x86_64"
    return f"{impl}-{ver}-{sys_name}-{machine}"


def _host_os_ro_binds() -> list[str]:
    """Build portable read-only OS library binds and symlinks for Linux bwrap."""
    args: list[str] = ["--ro-bind", "/usr", "/usr"]
    for path_str in _BWRAP_SYSTEM_LINKS:
        p = Path(path_str)
        if p.is_symlink():
            args.extend(["--symlink", os.readlink(p), path_str])
        elif p.is_dir():  # pragma: no cover - distro-dependent non-symlink /bin or /lib
            args.extend(["--ro-bind", path_str, path_str])
    if Path("/etc/alternatives").is_dir():  # pragma: no cover - Debian/Ubuntu-only directory
        args.extend(["--ro-bind", "/etc/alternatives", "/etc/alternatives"])
    if Path("/etc/ld.so.cache").is_file():
        args.extend(["--ro-bind", "/etc/ld.so.cache", "/etc/ld.so.cache"])
    return args


def probe_bwrap(
    *,
    bwrap_bin: str | None = None,  # Optional explicit path to the bwrap binary
) -> BwrapProbeResult:  # Probe result with remediation instructions on failure
    """Run a fast 10 ms namespace probe to verify ``bwrap`` works on this host."""
    binary = bwrap_bin or shutil.which("bwrap")
    if not binary:
        return BwrapProbeResult(
            ok=False,
            binary=None,
            error="bwrap binary not found on PATH",
            remediation="Install bubblewrap (e.g. `sudo apt install bubblewrap` or `sudo pacman -S bubblewrap`) "
            "or switch to `--runtime docker`.",
        )
    true_bin = "/usr/bin/true" if Path("/usr/bin/true").exists() else "/bin/true"
    cmd = [
        binary,
        "--unshare-user",
        "--unshare-net",
        "--unshare-pid",
        "--die-with-parent",
        "--clearenv",
        *_host_os_ro_binds(),
        "--",
        true_bin,
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=5, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        return BwrapProbeResult(
            ok=False,
            binary=binary,
            error=str(exc),
            remediation="Verify bubblewrap permissions or switch to `--runtime docker`.",
        )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or f"bwrap exited with code {proc.returncode}").strip()
        return BwrapProbeResult(
            ok=False,
            binary=binary,
            error=err,
            remediation=(
                "Unprivileged user namespaces appear restricted (for example Ubuntu "
                "kernel.apparmor_restrict_unprivileged_userns=1). Install an AppArmor profile for /usr/bin/bwrap "
                "or run with `--runtime docker`."
            ),
        )
    return BwrapProbeResult(ok=True, binary=binary)


def ensure_uv_venv(
    code_dir: str | Path,  # Directory holding pyproject.toml and optional uv.lock
    *,
    cache_root: str | Path | None = None,  # Root folder for cached venvs (defaults to provcat cache/venvs)
    lockfile: str = "uv.lock",  # Relative lockfile path inside code_dir
    expected_lockfile_sha256: str = "",  # Optional expected SHA-256 digest of lockfile
    python_executable: str | Path | None = None,  # Optional explicit Python interpreter for ABI keying
    uv_bin: str | None = None,  # Optional explicit path to the uv binary
) -> Path | None:  # Path to the ready isolated venv, or None for zero-lockfile stdlib packages
    """Create or reuse a cached ``uv`` virtualenv keyed by ``<python_abi>-<lockfile_sha256>``."""
    root = Path(code_dir).expanduser().resolve()
    if lockfile:
        try:
            lock_path: Path | None = _safe_rel_path(root, lockfile, label="lockfile")
        except ValueError as exc:
            raise RunSettingError(str(exc)) from exc
    else:
        lock_path = None
    if lock_path is None or not lock_path.is_file():
        if expected_lockfile_sha256:
            raise RunSettingError(
                f"code package requires lockfile {lockfile!r} (sha256 {expected_lockfile_sha256}), "
                f"but it was not found in {root}"
            )
        return None
    actual_sha = hashlib.sha256(lock_path.read_bytes()).hexdigest()
    if expected_lockfile_sha256 and actual_sha != expected_lockfile_sha256.lower():
        raise RunSettingError(
            f"lockfile {lockfile!r} SHA-256 {actual_sha} does not match manifest lockfile_sha256 "
            f"{expected_lockfile_sha256.lower()}"
        )
    abi = _python_abi_tag(python_executable)
    cache_dir = Path(cache_root).expanduser().resolve() if cache_root is not None else default_venv_cache_root()
    cache_dir.mkdir(parents=True, exist_ok=True)
    venv_dir = cache_dir / f"{abi}-{actual_sha}"
    ready_marker = venv_dir / ".provrun-ready"
    venv_python = venv_dir / "bin" / "python"
    if ready_marker.is_file() and venv_python.exists():
        return venv_dir

    uv_path = uv_bin or shutil.which("uv")
    if not uv_path:
        raise ProvrunError("uv binary not found on PATH; install uv to sync code+pkg:// dependencies")
    staging_dir = cache_dir / f".staging-{abi}-{actual_sha[:12]}-{uuid.uuid4().hex[:8]}"
    env = {**os.environ, "UV_PROJECT_ENVIRONMENT": str(staging_dir)}
    cmd = [uv_path, "sync", "--frozen", "--no-install-project", "--project", str(root)]
    if python_executable is not None:
        cmd.extend(["--python", str(python_executable)])
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=300, check=False)
        if proc.returncode != 0:
            raise ProvrunError(
                f"uv sync failed for {root} (exit {proc.returncode}): {(proc.stderr or proc.stdout).strip()}"
            )
        (staging_dir / ".provrun-ready").write_text(actual_sha + "\n", encoding="utf-8")
        try:
            staging_dir.rename(venv_dir)
        except OSError:  # pragma: no cover - concurrent cache population race
            if ready_marker.is_file() and venv_python.exists():
                shutil.rmtree(staging_dir, ignore_errors=True)
                return venv_dir
            raise
    except BaseException:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise
    return venv_dir


def _resolve_python_entrypoint(
    entrypoint: tuple[str, ...],
    *,
    python_bin: Path,
) -> list[str]:
    """Replace leading 'python' / 'python3' token with the resolved interpreter path."""
    argv = list(entrypoint)
    if argv and argv[0] in ("python", "python3"):
        argv[0] = str(python_bin)
    return argv


def _python_prefix_binds(python_bin: Path) -> list[str]:
    """Build read-only bwrap mount flags for host Python prefix roots outside /usr.

    Handles ``uv`` / ``mise`` / ``pyenv`` symlink chains (for example a venv's
    ``bin/python`` pointing through a minor-version symlink such as
    ``cpython-3.13-linux-x86_64-gnu`` -> ``cpython-3.13.18-linux-x86_64-gnu``).
    """
    args: list[str] = []
    seen_dests: set[str] = set()

    def _add_ro_bind(src: Path, dest: Path) -> None:
        """Append a read-only bwrap bind for src -> dest when outside /usr and not yet bound."""
        dest_s = str(dest)
        if dest_s == "/usr" or dest_s.startswith("/usr/") or dest_s in seen_dests:
            return
        if src.is_dir():
            args.extend(["--ro-bind", str(src), dest_s])
            seen_dests.add(dest_s)

    resolved_bin = python_bin.resolve()
    _add_ro_bind(resolved_bin.parent.parent, resolved_bin.parent.parent)
    if python_bin.is_symlink():
        raw_target = Path(os.readlink(python_bin))
        if not raw_target.is_absolute():
            raw_target = python_bin.parent / raw_target
        target_prefix = raw_target.parent.parent
        _add_ro_bind(target_prefix.resolve(), target_prefix)
    _add_ro_bind(python_bin.parent.parent.resolve(), python_bin.parent.parent)
    return args


def _pythonpath_entries(code_mount: str, code_dir: Path) -> str:
    """Return colon-separated PYTHONPATH entries for a mounted code directory."""
    entries: list[str] = []
    if (code_dir / "src").is_dir():
        entries.append(f"{code_mount.rstrip('/')}/src")
    entries.append(code_mount.rstrip("/"))
    return ":".join(entries)


def build_bwrap_command(
    *,
    entrypoint: tuple[str, ...],  # Worker command argv
    code_dir: Path,  # Host code package directory mounted read-only at /code
    input_dir: Path,  # Host staged /input directory mounted read-only at /input
    output_dir: Path,  # Host /output directory mounted read-write at /output
    scratch_dir: Path,  # Host /scratch directory mounted read-write at /scratch
    events_dir: Path,  # Host writable directory mounted at /run/provrun-events for PROVRUN_EVENTS_OUT
    skills_dir: Path | None = None,  # Optional host staged /skills directory mounted read-only at /skills
    venv_dir: Path | None = None,  # Optional cached uv virtualenv mounted read-only
    extra_env: Mapping[str, str] | None = None,  # Optional non-secret / leased env vars for the worker
    bwrap_bin: str = "bwrap",  # Path to the bwrap binary
    python_executable: Path | None = None,  # Host Python used when venv_dir is None
) -> list[str]:  # Complete bwrap argv ready for subprocess execution
    """Construct a hardened Linux ``bwrap`` command with literal ``/input`` and ``/output`` mounts."""
    py_bin = (
        (venv_dir / "bin" / "python") if venv_dir is not None else (python_executable or Path(sys.executable)).resolve()
    )
    cmd: list[str] = [
        bwrap_bin,
        "--unshare-user",
        "--unshare-net",
        "--unshare-pid",
        "--die-with-parent",
        "--clearenv",
        "--proc",
        "/proc",
        "--dev",
        "/dev",
        "--tmpfs",
        "/tmp",
        *_host_os_ro_binds(),
        *_python_prefix_binds(py_bin),
    ]

    cmd.extend(["--ro-bind", str(code_dir.resolve()), "/code"])
    cmd.extend(["--ro-bind", str(input_dir.resolve()), "/input"])
    if skills_dir is not None:
        cmd.extend(["--ro-bind", str(skills_dir.resolve()), "/skills"])
    events_path = events_dir.resolve() / "events.ndjson"
    if not events_path.exists():
        events_path.parent.mkdir(parents=True, exist_ok=True)
        events_path.touch()
    cmd.extend(["--bind", str(output_dir.resolve()), "/output"])
    cmd.extend(["--bind", str(scratch_dir.resolve()), "/scratch"])
    cmd.extend(["--tmpfs", "/run/provrun-events"])
    cmd.extend(["--bind", str(events_path), "/run/provrun-events/events.ndjson"])
    cmd.extend(["--chdir", "/code"])

    path_env = f"{py_bin.parent}:/usr/bin:/bin"
    env_vars: dict[str, str] = {
        "PATH": path_env,
        "HOME": "/scratch",
        "TMPDIR": "/tmp",
        "PYTHONUNBUFFERED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": _pythonpath_entries("/code", code_dir),
        "PROVRUN_INPUT_DIR": "/input",
        "PROVRUN_OUTPUT_DIR": "/output",
        "PROVRUN_SCRATCH_DIR": "/scratch",
        "PROVRUN_REQUEST_PATH": "/input/_request.json",
        "PROVRUN_EVENTS_OUT": "/run/provrun-events/events.ndjson",
    }
    if skills_dir is not None:
        env_vars["PROVRUN_SKILLS_DIR"] = "/skills"
    if extra_env:
        for k, v in extra_env.items():
            if k not in env_vars and k not in _BLOCKED_EXTRA_ENV:
                env_vars[k] = v
    for k, v in sorted(env_vars.items()):
        cmd.extend(["--setenv", k, v])

    cmd.append("--")
    cmd.extend(_resolve_python_entrypoint(entrypoint, python_bin=py_bin))
    return cmd


def _sbpl_quote(path: Path) -> str:
    """Escape a filesystem path for a macOS Seatbelt SBPL string literal."""
    return str(path.resolve()).replace("\\", "\\\\").replace('"', '\\"')


def build_sandbox_exec_command(
    *,
    entrypoint: tuple[str, ...],  # Worker command argv
    code_dir: Path,  # Host code directory allowed read-only
    input_dir: Path,  # Host staged input directory allowed read-only
    output_dir: Path,  # Host output directory allowed read-write
    scratch_dir: Path,  # Host scratch directory allowed read-write
    events_dir: Path,  # Host events directory allowed read-write
    skills_dir: Path | None = None,  # Optional staged skills directory allowed read-only
    venv_dir: Path | None = None,  # Optional cached uv virtualenv allowed read-only
    sandbox_exec_bin: str = "/usr/bin/sandbox-exec",  # Path to macOS sandbox-exec
    python_executable: Path | None = None,  # Host Python used when venv_dir is None
) -> tuple[list[str], dict[str, str]]:  # (argv, clean_env) for macOS sandbox-exec
    """Construct a macOS ``sandbox-exec`` command and clean environment denying network access."""
    py_bin = (
        (venv_dir / "bin" / "python") if venv_dir is not None else (python_executable or Path(sys.executable)).resolve()
    )
    rw_roots = [output_dir, scratch_dir, events_dir]
    rw_rules = "\n".join(f'  (subpath "{_sbpl_quote(p)}")' for p in rw_roots)
    profile = (
        "(version 1)\n"
        "(allow default)\n"
        "(deny network*)\n"
        "(deny file-write*)\n"
        "(allow file-write*\n"
        f"{rw_rules}\n"
        '  (literal "/dev/null")\n'
        ")\n"
    )
    env_vars: dict[str, str] = {
        "PATH": f"{py_bin.parent}:/usr/bin:/bin",
        "HOME": str(scratch_dir.resolve()),
        "TMPDIR": str(scratch_dir.resolve()),
        "PYTHONUNBUFFERED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": _pythonpath_entries(str(code_dir.resolve()), code_dir),
        "PROVRUN_INPUT_DIR": str(input_dir.resolve()),
        "PROVRUN_OUTPUT_DIR": str(output_dir.resolve()),
        "PROVRUN_SCRATCH_DIR": str(scratch_dir.resolve()),
        "PROVRUN_REQUEST_PATH": str((input_dir / "_request.json").resolve()),
        "PROVRUN_EVENTS_OUT": str((events_dir / "events.ndjson").resolve()),
    }
    if skills_dir is not None:
        env_vars["PROVRUN_SKILLS_DIR"] = str(skills_dir.resolve())
    cmd = [sandbox_exec_bin, "-p", profile, "--", *_resolve_python_entrypoint(entrypoint, python_bin=py_bin)]
    return cmd, env_vars


def _build_unisolated_command(
    *,
    entrypoint: tuple[str, ...],
    code_dir: Path,
    input_dir: Path,
    output_dir: Path,
    scratch_dir: Path,
    events_dir: Path,
    skills_dir: Path | None,
    venv_dir: Path | None,
    extra_env: Mapping[str, str] | None,
    python_executable: Path | None,
) -> tuple[list[str], dict[str, str]]:
    """Build a dev-only clean-env subprocess command without OS namespace isolation."""
    py_bin = (
        (venv_dir / "bin" / "python") if venv_dir is not None else (python_executable or Path(sys.executable)).resolve()
    )
    env_vars: dict[str, str] = {
        "PATH": f"{py_bin.parent}:/usr/bin:/bin",
        "HOME": str(scratch_dir.resolve()),
        "TMPDIR": str(scratch_dir.resolve()),
        "PYTHONUNBUFFERED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": _pythonpath_entries(str(code_dir.resolve()), code_dir),
        "PROVRUN_INPUT_DIR": str(input_dir.resolve()),
        "PROVRUN_OUTPUT_DIR": str(output_dir.resolve()),
        "PROVRUN_SCRATCH_DIR": str(scratch_dir.resolve()),
        "PROVRUN_REQUEST_PATH": str((input_dir / "_request.json").resolve()),
        "PROVRUN_EVENTS_OUT": str((events_dir / "events.ndjson").resolve()),
    }
    if skills_dir is not None:
        env_vars["PROVRUN_SKILLS_DIR"] = str(skills_dir.resolve())
    if extra_env:
        for k, v in extra_env.items():
            if k not in env_vars and k not in _BLOCKED_EXTRA_ENV:
                env_vars[k] = v
    return _resolve_python_entrypoint(entrypoint, python_bin=py_bin), env_vars


async def run_sandboxed_worker(
    ctx: RunContext,  # Active RunContext receiving imported worker events
    run: RunSpec,  # Staged RunSpec with input_dir, output_dir, scratch_dir, and optional skills_dir
    request: WorkerRequest,  # WorkerRequest written to /input/_request.json
    *,
    code_dir: Path,  # Local verified or dev code directory
    entrypoint: tuple[str, ...],  # Worker command argv
    sandbox: str = "bwrap",  # Sandbox driver: bwrap, sandbox_exec, or none (dev-only)
    mode: str = "lenient",  # Effective evidence mode ("lenient" or "strict")
    dirty: bool = False,  # Whether code_dir is an unpinned local working tree
    profile: ProfilePolicy | None = None,  # Optional compiled ProfilePolicy enforced before launch
    lockfile: str = "uv.lock",  # Optional relative lockfile path inside code_dir
    expected_lockfile_sha256: str = "",  # Optional expected SHA-256 of lockfile
    venv_cache_root: Path | None = None,  # Optional override for the uv venv cache directory
    timeout: float = _DEFAULT_WORKER_TIMEOUT,  # Maximum worker runtime in seconds
    on_event: Callable[[dict[str, Any]], None] | None = None,  # Optional live worker event callback
    extra_env: Mapping[str, str] | None = None,  # Optional allowlisted or leased env vars
) -> WorkerRunResult:  # Validated output summary, parsed JSON, usage, and event count
    """Run one ``provrun-worker-v1`` process inside ``bwrap``, ``sandbox-exec``, or dev subprocess."""
    clean_sandbox = sandbox.strip().lower()
    if clean_sandbox not in ("bwrap", "sandbox_exec", "none"):
        raise RunSettingError(f"unsupported local sandbox driver {sandbox!r}")
    if dirty and mode == "strict":
        raise RunSettingError("dirty local code (--code-dir) is forbidden in strict mode")
    if clean_sandbox == "none" and mode == "strict":
        raise RunSettingError("sandbox='none' is dev-only and forbidden in strict mode")
    if mode == "strict":
        if profile is None or clean_sandbox not in profile.allowed_runtimes:
            raise RunSettingError(
                f"local_uv runtime ({clean_sandbox!r}) is not allowed in strict mode without explicit "
                "profile execution.allowed_runtimes; use a digest-pinned container runtime"
            )
    if profile is not None:
        try:
            profile.check_code_pkg(dirty=dirty, runtime=clean_sandbox)
        except ProveviError as exc:
            raise RunSettingError(str(exc)) from exc

    venv_dir = await asyncio.to_thread(
        ensure_uv_venv,
        code_dir,
        cache_root=venv_cache_root,
        lockfile=lockfile,
        expected_lockfile_sha256=expected_lockfile_sha256,
    )

    events_dir = ctx.folder / "worker_events"
    events_dir.mkdir(parents=True, exist_ok=True)
    events_path = events_dir / "events.ndjson"
    events_path.write_bytes(b"")

    await asyncio.to_thread(write_worker_request, run.input_dir, request)

    spawn_env: dict[str, str] | None
    cwd: str | None = None
    if clean_sandbox == "bwrap":
        probe = await asyncio.to_thread(probe_bwrap)
        if not probe.ok or not probe.binary:
            raise ProvrunError(f"bwrap sandbox preflight failed: {probe.error}. {probe.remediation}")
        argv = build_bwrap_command(
            entrypoint=entrypoint,
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            skills_dir=run.skills_dir,
            venv_dir=venv_dir,
            extra_env=extra_env,
            bwrap_bin=probe.binary,
        )
        # bwrap --clearenv wipes child environment; pass a minimal env for bwrap itself.
        spawn_env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    elif clean_sandbox == "sandbox_exec":
        sb_bin = shutil.which("sandbox-exec") or "/usr/bin/sandbox-exec"
        if not Path(sb_bin).is_file():
            raise ProvrunError("sandbox-exec binary not found; use bwrap on Linux or a container runtime")
        argv, spawn_env = build_sandbox_exec_command(
            entrypoint=entrypoint,
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            skills_dir=run.skills_dir,
            venv_dir=venv_dir,
            sandbox_exec_bin=sb_bin,
        )
        if extra_env:
            for k, v in extra_env.items():
                if k not in spawn_env and k not in _BLOCKED_EXTRA_ENV:
                    spawn_env[k] = v
        cwd = str(code_dir.resolve())
    else:
        argv, spawn_env = _build_unisolated_command(
            entrypoint=entrypoint,
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            skills_dir=run.skills_dir,
            venv_dir=venv_dir,
            extra_env=extra_env,
            python_executable=None,
        )
        cwd = str(code_dir.resolve())

    importer = TraceImporter(ctx, events_path, on_event=on_event)
    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=spawn_env,
        cwd=cwd,
        start_new_session=True,
    )
    comm_task = asyncio.create_task(proc.communicate())
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0.1, float(timeout))

    def _terminate_worker() -> None:
        """Terminate the isolated worker's process group cleanly."""
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):  # pragma: no cover - already exited
            pass

    try:
        while not comm_task.done():
            importer.poll(final=False)
            remaining = deadline - loop.time()
            if remaining <= 0:
                _terminate_worker()
                await comm_task
                raise ProvrunError(f"sandboxed worker timed out after {timeout}s")
            try:
                await asyncio.wait_for(asyncio.shield(comm_task), timeout=min(0.05, remaining))
            except TimeoutError:
                pass
        _, stderr_bytes = await comm_task
        if proc.returncode != 0:
            importer.poll(final=False)
            err_msg = (stderr_bytes or b"").decode("utf-8", errors="replace").strip()
            raise ProvrunError(f"sandboxed worker exited with code {proc.returncode}: {err_msg or 'no stderr'}")
        importer.poll(final=True)
    except BaseException:
        if not comm_task.done():
            _terminate_worker()
            try:
                await comm_task
            except Exception:  # pragma: no cover - defensive cleanup on abort
                pass
        raise

    text_val, json_val = await asyncio.to_thread(
        collect_worker_output,
        run.output_dir,
        output_schema=request.output_schema,
    )
    return WorkerRunResult(
        text=text_val,
        data=json_val,
        usage=dict(importer.usage),
        events_imported=importer.imported_count,
        runtime=clean_sandbox,
        exit_code=0,
    )
