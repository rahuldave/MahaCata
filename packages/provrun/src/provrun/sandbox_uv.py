"""Isolated ``uv`` dependency venv cache and local ``bwrap`` / ``sandbox-exec`` runner.

Runs ``code+pkg://`` packages locally over the ``provrun-worker-v1`` wire
contract:

- Caches third-party dependencies per ``<python_abi>-<lockfile_sha256>`` with
  ``uv sync --frozen --no-install-project`` so two code commits sharing one
  ``uv.lock`` never collide via editable ``.pth`` files.
- On Linux, launches ``bwrap`` with read-only ``/input``, ``/paged``, ``/skills``,
  ``/context/packs``, ``/tools/bin`` and ``/code`` mounts plus writable
  ``/workspace``, ``/output`` and ``/scratch`` mounts. It binds an optional
  ``/run/mahacata/broker.sock`` socket and passes ``--unshare-user``,
  ``--unshare-net``, ``--unshare-pid``, ``--die-with-parent`` and ``--clearenv``.
- On macOS, launches ``sandbox-exec`` with a generated Seatbelt profile denying
  network access except an optional literal host Broker Gateway Unix socket.
  It restricts file reads to system roots, Python/venv prefixes, approved host
  worker folders and ``events.ndjson``, and limits writes to ``workspace``,
  ``output``, ``scratch``, ``events.ndjson`` and ``/dev/null``.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import hashlib
import math
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

from provcat.cache import default_root as default_provcat_cache
from provevi import ProveviError

from .backends.workflow import _safe_rel_path
from .errors import EXIT_CODE_PAUSED, ProvrunError, RunPausedSignal, RunSettingError
from .mcp_cli import RELAY_EXEC_BIN_NAME, stage_tools_bin
from .mcp_gateway import TcpToUdsRelay
from .worker_protocol import (
    TraceImporter,
    WorkerRequest,
    collect_worker_output,
    verify_host_pause_exit,
    write_worker_request,
    write_worker_resume_files,
)

if TYPE_CHECKING:  # pragma: no cover - static typing only
    from provevi import ProfilePolicy

    from .context import RunContext
    from .orchestrator import ExecutionStore
    from .spec import RunSpec

__all__ = [
    "BwrapProbeResult",
    "BwrapSandboxDriver",
    "SANDBOX_DRIVERS",
    "SandboxDriver",
    "SandboxExecDriver",
    "SandboxExecProbeResult",
    "SandboxProbeResult",
    "UnisolatedSandboxDriver",
    "WorkerRunResult",
    "build_bwrap_command",
    "build_sandbox_exec_command",
    "build_worker_base_env",
    "default_venv_cache_root",
    "ensure_uv_venv",
    "get_sandbox_driver",
    "probe_bwrap",
    "probe_sandbox_exec",
    "register_sandbox_driver",
    "run_sandboxed_worker",
]

_DEFAULT_WORKER_TIMEOUT = 120.0
_DEFAULT_RELAY_IDLE_TIMEOUT = 300.0
_BWRAP_SYSTEM_LINKS = ("/bin", "/sbin", "/lib", "/lib64")
_SANDBOX_EXEC_PROBE_PROFILE = "(version 1)(allow default)(deny network*)(deny file-link)(deny file-clone)"
_MACOS_SYSTEM_READ_ROOTS: tuple[str, ...] = (
    "/usr",
    "/bin",
    "/sbin",
    "/System",
    "/Library",
    "/private/etc",
    "/private/var/db",
    "/private/var/select",
    "/dev",
    "/opt/homebrew",
)
_OVERLY_BROAD_READ_ROOTS: frozenset[str] = frozenset(
    {
        "/",
        "/Applications",
        "/Users",
        "/Volumes",
        "/home",
        "/tmp",
        "/private/tmp",
        "/var",
        "/private/var",
        "/private",
    }
)
_BROAD_HOME_SUBDIRS: tuple[str, ...] = (".local", ".local/share", ".config", ".cache", "Library")
_BLOCKED_EXTRA_ENV = frozenset(
    {
        "LD_PRELOAD",
        "LD_LIBRARY_PATH",
        "LD_AUDIT",
        "DYLD_INSERT_LIBRARIES",
        "DYLD_LIBRARY_PATH",
        "PYTHONINSPECT",
        "PYTHONSTARTUP",
        "PYTHONUSERBASE",
        "PYTHONHOME",
        "PYTHONEXECUTABLE",
        "PYTHONPLATLIBDIR",
        "PYTHONBREAKPOINT",
        "BASH_ENV",
        "ENV",
        "PROVRUN_BROKER_TOKEN",
        "PROVRUN_BROKER_TOKEN_FILE",
        "PROVRUN_BROKER_SOCKET",
        "PROVRUN_BROKER_URL",
        "PROVRUN_CONTROL_TOKEN",
        "PROVRUN_CONTROL_TOKEN_FILE",
        "PROVRUN_CONTROL_URL",
        "PROVRUN_EXECUTION_ID",
        "PROVRUN_FENCING_EPOCH",
        "PROVRUN_TOOLS_DIR",
        "PROVRUN_TOOLS_BIN_DIR",
        "PROVRUN_RELAY_IDLE_TIMEOUT",
    }
)
_UV_SAFE_ENV_KEYS = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "TMPDIR",
        "TEMP",
        "TMP",
        "LANG",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
        "XDG_CACHE_HOME",
        "XDG_DATA_HOME",
        "UV_CACHE_DIR",
        "UV_PYTHON_INSTALL_DIR",
        "UV_LINK_MODE",
        "UV_OFFLINE",
        "UV_NO_PROGRESS",
        "SYSTEMROOT",
    }
)


def _is_blocked_extra_env(key: str) -> bool:
    """Return True if key is a forbidden loader, shell-startup, Python-hook, broker, or control-plane env variable."""
    upper = key.upper()
    return (
        key in _BLOCKED_EXTRA_ENV
        or key.startswith(("DYLD_", "LD_"))
        or upper.startswith("PROVRUN_CONTROL")
        or upper == "PROVRUN_FENCING_EPOCH"
    )


def _sanitized_uv_env(staging_dir: Path) -> dict[str, str]:
    """Build a minimal host environment for ``uv sync`` without leaking ambient secrets or loader vars."""
    clean: dict[str, str] = {}
    for k, v in os.environ.items():
        if _is_blocked_extra_env(k):
            continue
        if k in _UV_SAFE_ENV_KEYS or k.startswith("LC_"):
            clean[k] = v
    clean["UV_PROJECT_ENVIRONMENT"] = str(staging_dir)
    return clean


def _validate_events_path(events_dir: Path) -> Path:
    """Reject symlinked events_dir or events.ndjson and non-regular files, returning the events file path."""
    if events_dir.is_symlink():
        raise ProvrunError(f"worker events directory must not be a symlink: {events_dir}")
    events_root = events_dir.resolve()
    events_path = events_root / "events.ndjson"
    if events_path.is_symlink():
        raise ProvrunError(f"worker events path must not be a symlink: {events_path}")
    if events_path.exists() and not events_path.is_file():
        raise ProvrunError(f"worker events path must be a regular file: {events_path}")
    return events_path


@dataclass(frozen=True)
class SandboxProbeResult:
    """Unified probe result returned by local sandbox runtime preflight checks."""

    ok: bool  # True when the runtime binary and isolation prerequisites are usable
    binary: str | None = None  # Resolved path to the runtime binary if present
    error: str | None = None  # Failure summary when ok is False
    remediation: str | None = None  # Actionable remediation steps for the operator
    version: str | None = None  # Optional daemon or runtime version reported by the probe


BwrapProbeResult = SandboxProbeResult
SandboxExecProbeResult = SandboxProbeResult


def build_worker_base_env(
    *,
    home: str,  # Value for HOME inside the worker environment
    tmpdir: str,  # Value for TMPDIR inside the worker environment
    input_dir: str,  # Value for PROVRUN_INPUT_DIR
    output_dir: str,  # Value for PROVRUN_OUTPUT_DIR
    scratch_dir: str,  # Value for PROVRUN_SCRATCH_DIR
    request_path: str | None = None,  # Optional value for PROVRUN_REQUEST_PATH
    events_out: str | None = None,  # Optional value for PROVRUN_EVENTS_OUT
    path_env: str | None = None,  # Optional PATH override
    pythonpath: str | None = None,  # Optional PYTHONPATH override
    skills_dir: str | None = None,  # Optional PROVRUN_SKILLS_DIR
    paged_dir: str | None = None,  # Optional PROVRUN_PAGED_DIR
    context_packs_dir: str | None = None,  # Optional PROVRUN_CONTEXT_PACKS_DIR
    workspace_dir: str | None = None,  # Optional PROVRUN_WORKSPACE_DIR
    tools_dir: str | None = None,  # Optional PROVRUN_TOOLS_DIR
    tools_bin_dir: str | None = None,  # Optional PROVRUN_TOOLS_BIN_DIR
    broker_socket: str | None = None,  # Optional PROVRUN_BROKER_SOCKET
    broker_url: str | None = None,  # Optional PROVRUN_BROKER_URL
    broker_token_file: str | None = None,  # Optional PROVRUN_BROKER_TOKEN_FILE
    broker_token: str | None = None,  # Optional PROVRUN_BROKER_TOKEN (unisolated dev-only fallback)
    execution_id: str | None = None,  # Optional PROVRUN_EXECUTION_ID
    extra_env: Mapping[str, str] | None = None,  # Optional caller-supplied allowlisted env vars
    reserved_keys: frozenset[str] = frozenset(),  # Optional extra reserved env keys never overridden by extra_env
    invalid_key_exc: type[Exception] = ProvrunError,  # Exception class raised on invalid extra_env key names
    invalid_key_label: str = "invalid extra_env variable name",  # Error prefix on invalid extra_env keys
) -> dict[str, str]:  # Sanitized worker environment dictionary
    """Assemble the common ``provrun-worker-v1`` environment shared across bwrap, Seatbelt, dev, and Docker."""
    env_vars: dict[str, str] = {
        "HOME": home,
        "TMPDIR": tmpdir,
        "PYTHONUNBUFFERED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PROVRUN_INPUT_DIR": input_dir,
        "PROVRUN_OUTPUT_DIR": output_dir,
        "PROVRUN_SCRATCH_DIR": scratch_dir,
    }
    if request_path is not None:
        env_vars["PROVRUN_REQUEST_PATH"] = request_path
    if events_out is not None:
        env_vars["PROVRUN_EVENTS_OUT"] = events_out
    if path_env is not None:
        env_vars["PATH"] = path_env
    if pythonpath is not None:
        env_vars["PYTHONPATH"] = pythonpath
    if skills_dir is not None:
        env_vars["PROVRUN_SKILLS_DIR"] = skills_dir
    if paged_dir is not None:
        env_vars["PROVRUN_PAGED_DIR"] = paged_dir
    if context_packs_dir is not None:
        env_vars["PROVRUN_CONTEXT_PACKS_DIR"] = context_packs_dir
    if workspace_dir is not None:
        env_vars["PROVRUN_WORKSPACE_DIR"] = workspace_dir
    if tools_dir is not None:
        env_vars["PROVRUN_TOOLS_DIR"] = tools_dir
    if tools_bin_dir is not None:
        env_vars["PROVRUN_TOOLS_BIN_DIR"] = tools_bin_dir
    if broker_socket is not None:
        env_vars["PROVRUN_BROKER_SOCKET"] = broker_socket
    if broker_url:
        env_vars["PROVRUN_BROKER_URL"] = broker_url
    if broker_token_file is not None:
        env_vars["PROVRUN_BROKER_TOKEN_FILE"] = broker_token_file
    elif broker_token:
        env_vars["PROVRUN_BROKER_TOKEN"] = broker_token
    if execution_id:
        env_vars["PROVRUN_EXECUTION_ID"] = execution_id
    if extra_env:
        for k, v in extra_env.items():
            if not isinstance(k, str) or not _ENV_KEY_RE.fullmatch(k):
                raise invalid_key_exc(f"{invalid_key_label} {k!r}")
            if k not in env_vars and k not in reserved_keys and not _is_blocked_extra_env(k):
                env_vars[k] = str(v)
    return env_vars


_SANDBOX_RESERVED_MOUNT_ENV: frozenset[str] = frozenset(
    {"PROVRUN_SKILLS_DIR", "PROVRUN_PAGED_DIR", "PROVRUN_CONTEXT_PACKS_DIR", "PROVRUN_WORKSPACE_DIR"}
)


def _check_tools_subdirs_not_symlinks(tools_dir: Path | None) -> None:
    """Reject symlinked bin/ or py/ subdirectories under tools_dir before resolving paths."""
    if tools_dir is None:
        return
    if tools_dir.is_symlink():
        raise ProvrunError(f"tools_dir must not be a symlink: {tools_dir}")
    for sub in ("bin", "py"):
        cand = tools_dir / sub
        if cand.is_symlink():
            raise ProvrunError(f"tools_dir/{sub} must not be a symlink: {cand}")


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


def probe_sandbox_exec(
    *,
    sandbox_exec_bin: str | None = None,  # Optional explicit path to the sandbox-exec binary
) -> SandboxExecProbeResult:  # Probe result with remediation instructions on failure
    """Run a fast Seatbelt smoke check to verify macOS ``sandbox-exec`` works on this host."""
    binary = (
        sandbox_exec_bin
        or shutil.which("sandbox-exec")
        or ("/usr/bin/sandbox-exec" if Path("/usr/bin/sandbox-exec").exists() else None)
    )
    if not binary:
        return SandboxExecProbeResult(
            ok=False,
            binary=None,
            error="sandbox-exec binary not found on PATH or at /usr/bin/sandbox-exec",
            remediation=(
                "macOS Seatbelt sandbox-exec is required for sandbox='sandbox_exec'. "
                "Use bwrap on Linux or switch to `--runtime docker`."
            ),
        )
    true_bin = "/usr/bin/true" if Path("/usr/bin/true").exists() else "/bin/true"
    cmd = [binary, "-p", _SANDBOX_EXEC_PROBE_PROFILE, "--", true_bin]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=5, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        return SandboxExecProbeResult(
            ok=False,
            binary=binary,
            error=str(exc),
            remediation="Verify macOS sandbox-exec availability or switch to `--runtime docker`.",
        )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or f"sandbox-exec exited with code {proc.returncode}").strip()
        return SandboxExecProbeResult(
            ok=False,
            binary=binary,
            error=err,
            remediation=(
                "macOS Seatbelt rejected the probe profile or sandbox-exec is restricted on this host. "
                "Check macOS Seatbelt permissions or switch to `--runtime docker`."
            ),
        )
    return SandboxExecProbeResult(ok=True, binary=binary)


def _ready_marker_matches(ready_marker: Path, venv_python: Path, expected_sha: str) -> bool:
    """Return True when the cached venv marker exists, is readable, and matches expected_sha."""
    if not (ready_marker.is_file() and venv_python.exists()):
        return False
    try:
        return ready_marker.read_text(encoding="utf-8").strip() == expected_sha
    except (OSError, UnicodeDecodeError):
        return False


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
    if _ready_marker_matches(ready_marker, venv_python, actual_sha):
        return venv_dir

    uv_path = uv_bin or shutil.which("uv")
    if not uv_path:
        raise ProvrunError("uv binary not found on PATH; install uv to sync code+pkg:// dependencies")
    staging_dir = cache_dir / f".staging-{abi}-{actual_sha[:12]}-{uuid.uuid4().hex[:8]}"
    env = _sanitized_uv_env(staging_dir)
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
        lock_file = cache_dir / f".lock-{abi}-{actual_sha}"
        with lock_file.open("a+b") as lock_fh:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            try:
                if _ready_marker_matches(ready_marker, venv_python, actual_sha):
                    shutil.rmtree(staging_dir, ignore_errors=True)
                    return venv_dir
                tombstone: Path | None = None
                if venv_dir.exists() or venv_dir.is_symlink():
                    tombstone = cache_dir / f".stale-{abi}-{actual_sha[:12]}-{uuid.uuid4().hex[:8]}"
                    venv_dir.rename(tombstone)
                staging_dir.rename(venv_dir)
                if tombstone is not None:
                    shutil.rmtree(tombstone, ignore_errors=True)
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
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


_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\Z")


def _touch_events_nofollow(events_path: Path) -> None:
    """Create or truncate events.ndjson with O_NOFOLLOW and 0o600 permissions."""
    events_path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(events_path, flags, 0o600)
    except OSError as exc:
        raise ProvrunError(f"cannot open events file safely: {exc}") from None
    os.close(fd)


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
    cur = python_bin
    seen_inodes: set[tuple[int, int]] = set()
    while cur.is_symlink() and len(seen_inodes) < 16:
        st = os.lstat(cur)
        key = (st.st_dev, st.st_ino)
        if key in seen_inodes:
            raise ProvrunError(f"symlink loop detected while resolving python binary: {cur}")
        seen_inodes.add(key)
        raw_target = Path(os.readlink(cur))
        nxt = raw_target if raw_target.is_absolute() else (cur.parent / raw_target)
        target_prefix = nxt.parent.parent
        _add_ro_bind(target_prefix.resolve(), target_prefix)
        cur = nxt
    _add_ro_bind(python_bin.parent.parent.resolve(), python_bin.parent.parent)
    return args


def _pythonpath_entries(code_mount: str, code_dir: Path) -> str:
    """Return colon-separated PYTHONPATH entries for a mounted code directory."""
    entries: list[str] = []
    if (code_dir / "src").is_dir():
        entries.append(f"{code_mount.rstrip('/')}/src")
    entries.append(code_mount.rstrip("/"))
    return ":".join(entries)


_RESERVED_MOUNT_PREFIXES: tuple[str, ...] = (
    "/code",
    "/input",
    "/output",
    "/scratch",
    "/paged",
    "/skills",
    "/context",
    "/workspace",
    "/tools",
    "/proc",
    "/dev",
    "/tmp",
    "/usr",
    "/etc",
    "/bin",
    "/sbin",
    "/lib",
    "/lib64",
    "/run/provrun-events",
    "/run/provrun-turns",
    "/run/mahacata",
)


def _paths_overlap(a: str, b: str) -> bool:
    """Return True when two normalized POSIX paths are equal or one nests inside the other."""
    return a == b or a.startswith(b + "/") or b.startswith(a + "/")


def _validate_sandbox_mount_target(
    raw: str,
    *,
    label: str,
    allow_internal: frozenset[str] = frozenset(),
) -> str:
    """Validate an absolute POSIX mount destination path inside a sandbox or container."""
    if not isinstance(raw, str):
        raise ProvrunError(f"{label} must be a safe absolute POSIX path without '..' or ':', got {raw!r}")
    clean = raw.strip()
    if (
        not clean.startswith("/")
        or clean.startswith("//")
        or any(ord(ch) <= 32 or ord(ch) == 127 or ch == ":" for ch in clean)
    ):
        raise ProvrunError(f"{label} must be a safe absolute POSIX path without '..' or ':', got {raw!r}")
    raw_parts = [p for p in clean.split("/") if p]
    if not raw_parts or any(p in (".", "..") for p in raw_parts):
        raise ProvrunError(f"{label} must be a safe absolute POSIX path without '..' or ':', got {raw!r}")
    norm = "/" + "/".join(raw_parts)
    if norm not in allow_internal and any(_paths_overlap(norm, reserved) for reserved in _RESERVED_MOUNT_PREFIXES):
        raise ProvrunError(f"{label} collides with reserved sandbox mount path: {norm!r}")
    return norm


def _validate_relay_idle_timeout(value: float) -> float:
    """Validate that relay_idle_timeout is a positive finite number of seconds."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ProvrunError(f"relay_idle_timeout must be a positive finite number, got {value!r}")
    return float(value)


def _write_broker_token_file(token: str) -> tuple[tempfile.TemporaryDirectory[str], Path]:
    """Write a short-lived broker bearer token into a 0o700 temp dir with mode 0o400."""
    tmp_dir = tempfile.TemporaryDirectory(prefix="mahacata-tok-")
    try:
        os.chmod(tmp_dir.name, 0o700)
        tok_file = Path(tmp_dir.name) / "broker.token"
        fd = os.open(str(tok_file), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400)
        try:
            view = memoryview(token.encode("utf-8"))
            written = 0
            while written < len(view):
                n = os.write(fd, view[written:])
                if n <= 0:
                    raise OSError("short write creating broker token file")
                written += n
        finally:
            os.close(fd)
        return tmp_dir, tok_file
    except BaseException:
        tmp_dir.cleanup()
        raise


def build_bwrap_command(
    *,
    entrypoint: tuple[str, ...],  # Worker command argv
    code_dir: Path | None = None,  # Optional host code package directory mounted read-only at /code
    input_dir: Path,  # Host staged /input directory mounted read-only at /input
    output_dir: Path,  # Host /output directory mounted read-write at /output
    scratch_dir: Path,  # Host /scratch directory mounted read-write at /scratch
    events_dir: Path | None = None,  # Optional host writable directory mounted at /run/provrun-events
    turns_dir: Path | None = None,  # Optional host read-only turns directory mounted at /run/provrun-turns
    skills_dir: Path | None = None,  # Optional host staged /skills directory mounted read-only at /skills
    paged_dir: Path | None = None,  # Optional host sibling /paged directory mounted read-only at /paged
    context_packs_dir: Path | None = None,  # Optional host staged /context/packs directory mounted read-only
    workspace_dir: Path | None = None,  # Optional host mutable /workspace directory mounted read-write
    tools_dir: Path | None = None,  # Optional host read-only /tools root (supersedes tools_bin_dir)
    agent_tools_dir: str = "/tools",  # Sandbox mount target for tools_dir
    tools_bin_dir: Path | None = None,  # Optional host read-only /tools/bin helper directory
    agent_tools_bin: str = "/tools/bin",  # Sandbox mount target for tools_bin_dir
    broker_socket_path: Path | None = None,  # Host Broker Gateway UDS bound at /run/mahacata/broker.sock
    agent_broker_socket: str = "/run/mahacata/broker.sock",  # Sandbox mount target for broker_socket_path
    broker_url: str | None = None,  # Optional Broker Gateway HTTP URL exposed via PROVRUN_BROKER_URL
    broker_token_file: Path | None = None,  # Read-only host token file bound at /run/mahacata/broker.token
    execution_id: str | None = None,  # Optional execution ID exposed via PROVRUN_EXECUTION_ID
    enable_loopback_relay: bool = False,  # When True with broker_socket_path, wrap with in-sandbox provrun-relay-exec
    relay_idle_timeout: float = _DEFAULT_RELAY_IDLE_TIMEOUT,  # Idle timeout (s) for in-sandbox loopback relay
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

    if code_dir is not None:
        cmd.extend(["--ro-bind", str(code_dir.resolve()), "/code"])
    cmd.extend(["--ro-bind", str(input_dir.resolve()), "/input"])
    if paged_dir is not None:
        cmd.extend(["--ro-bind", str(paged_dir.resolve()), "/paged"])
    if skills_dir is not None:
        cmd.extend(["--ro-bind", str(skills_dir.resolve()), "/skills"])
    if context_packs_dir is not None:
        cmd.extend(["--ro-bind", str(context_packs_dir.resolve()), "/context/packs"])
    clean_tools_dir = _validate_sandbox_mount_target(
        agent_tools_dir, label="agent_tools_dir", allow_internal=frozenset({"/tools"})
    )
    clean_tools_bin = _validate_sandbox_mount_target(
        agent_tools_bin, label="agent_tools_bin", allow_internal=frozenset({"/tools/bin"})
    )
    clean_broker_sock = _validate_sandbox_mount_target(
        agent_broker_socket, label="agent_broker_socket", allow_internal=frozenset({"/run/mahacata/broker.sock"})
    )
    eff_tools_mount = (
        clean_tools_dir if tools_dir is not None else (clean_tools_bin if tools_bin_dir is not None else None)
    )
    eff_agent_tools_bin = (
        f"{clean_tools_dir.rstrip('/')}/bin"
        if tools_dir is not None
        else (clean_tools_bin if tools_bin_dir is not None else None)
    )
    eff_agent_tools_py = f"{clean_tools_dir.rstrip('/')}/py" if tools_dir is not None else None
    eff_tools_label = "agent_tools_dir" if tools_dir is not None else "agent_tools_bin"
    if (
        eff_tools_mount is not None
        and broker_socket_path is not None
        and _paths_overlap(eff_tools_mount, clean_broker_sock)
    ):
        raise ProvrunError(
            f"{eff_tools_label} ({eff_tools_mount!r}) and agent_broker_socket ({clean_broker_sock!r}) must not overlap"
        )
    if (
        broker_socket_path is not None
        and broker_token_file is not None
        and _paths_overlap(clean_broker_sock, "/run/mahacata/broker.token")
    ):
        raise ProvrunError("agent_broker_socket must not collide with /run/mahacata/broker.token")
    for mount_lbl, mount_p in (
        ("code_dir", code_dir),
        ("input_dir", input_dir),
        ("output_dir", output_dir),
        ("scratch_dir", scratch_dir),
        ("skills_dir", skills_dir),
        ("paged_dir", paged_dir),
        ("context_packs_dir", context_packs_dir),
        ("workspace_dir", workspace_dir),
        ("tools_dir", tools_dir),
        ("tools_bin_dir", tools_bin_dir),
        ("broker_socket_path", broker_socket_path),
        ("broker_token_file", broker_token_file),
        ("turns_dir", turns_dir),
        ("venv_dir", venv_dir),
    ):
        if mount_p is not None and mount_p.is_symlink():
            raise ProvrunError(f"{mount_lbl} must not be a symlink: {mount_p}")
    if broker_token_file is not None and not broker_token_file.is_file():
        raise ProvrunError(f"broker_token_file must be a regular file: {broker_token_file}")
    events_path: Path | None = None
    if events_dir is not None:
        events_path = _validate_events_path(events_dir)
        if not events_path.exists():
            _touch_events_nofollow(events_path)
    if workspace_dir is not None:
        cmd.extend(["--bind", str(workspace_dir.resolve()), "/workspace"])
    cmd.extend(["--bind", str(output_dir.resolve()), "/output"])
    cmd.extend(["--bind", str(scratch_dir.resolve()), "/scratch"])
    if events_path is not None:
        cmd.extend(["--tmpfs", "/run/provrun-events"])
        cmd.extend(["--bind", str(events_path), "/run/provrun-events/events.ndjson"])
    if turns_dir is not None:
        cmd.extend(["--ro-bind", str(turns_dir.resolve()), "/run/provrun-turns"])
    tmpfs_dirs: list[str] = []
    if broker_socket_path is not None:
        sock_parent = str(PurePosixPath(clean_broker_sock).parent)
        if sock_parent != "/" and sock_parent not in tmpfs_dirs:
            if any(_paths_overlap(sock_parent, reserved) for reserved in _RESERVED_MOUNT_PREFIXES):
                if not (sock_parent == "/run/mahacata" and clean_broker_sock == "/run/mahacata/broker.sock"):
                    raise ProvrunError(
                        f"agent_broker_socket parent ({sock_parent!r}) overlaps reserved sandbox mount path"
                    )
            if eff_tools_mount is not None and _paths_overlap(sock_parent, eff_tools_mount):
                raise ProvrunError(
                    f"agent_broker_socket parent ({sock_parent!r}) overlaps {eff_tools_label} ({eff_tools_mount!r})"
                )
            tmpfs_dirs.append(sock_parent)
    if broker_token_file is not None and "/run/mahacata" not in tmpfs_dirs:
        tmpfs_dirs.append("/run/mahacata")
    for td in sorted(tmpfs_dirs, key=lambda p: (len(PurePosixPath(p).parts), p)):
        cmd.extend(["--tmpfs", td])
    if tools_dir is not None:
        _check_tools_subdirs_not_symlinks(tools_dir)
        cmd.extend(["--ro-bind", str(tools_dir.resolve()), clean_tools_dir])
    elif tools_bin_dir is not None:
        cmd.extend(["--ro-bind", str(tools_bin_dir.resolve()), clean_tools_bin])
    if broker_socket_path is not None:
        cmd.extend(["--bind", str(broker_socket_path.resolve()), clean_broker_sock])
    if broker_token_file is not None:
        cmd.extend(["--ro-bind", str(broker_token_file.resolve()), "/run/mahacata/broker.token"])
    chdir_target = "/code" if code_dir is not None else ("/workspace" if workspace_dir is not None else "/scratch")
    cmd.extend(["--chdir", chdir_target])

    path_parts = [str(py_bin.parent)]
    if eff_agent_tools_bin is not None:
        path_parts.append(eff_agent_tools_bin)
    path_parts.extend(["/usr/bin", "/bin"])
    use_in_ns_relay = bool(enable_loopback_relay and broker_socket_path is not None and not broker_url)
    relay_env_extra: dict[str, str] = {}
    if use_in_ns_relay:
        eff_idle = _validate_relay_idle_timeout(relay_idle_timeout)
        host_bin_dir = (tools_dir / "bin") if tools_dir is not None else tools_bin_dir
        if host_bin_dir is None:
            raise ProvrunError(
                "enable_loopback_relay requires tools_bin_dir or tools_dir containing provrun-relay-exec"
            )
        relay_host = host_bin_dir / RELAY_EXEC_BIN_NAME
        if relay_host.is_symlink() or not relay_host.is_file():
            raise ProvrunError(f"enable_loopback_relay requires regular {RELAY_EXEC_BIN_NAME} in {host_bin_dir}")
        relay_env_extra["PROVRUN_RELAY_IDLE_TIMEOUT"] = str(eff_idle)
    py_entries: list[str] = []
    if code_dir is not None:
        py_entries.append(_pythonpath_entries("/code", code_dir))
    if eff_agent_tools_py is not None:
        py_entries.append(eff_agent_tools_py)
    eff_pythonpath = ":".join(p for p in py_entries if p) or None
    env_vars = build_worker_base_env(
        home="/scratch",
        tmpdir="/tmp",
        input_dir="/input",
        output_dir="/output",
        scratch_dir="/scratch",
        request_path="/input/_request.json" if events_path is not None else None,
        events_out="/run/provrun-events/events.ndjson" if events_path is not None else None,
        path_env=":".join(path_parts),
        pythonpath=eff_pythonpath,
        skills_dir="/skills" if skills_dir is not None else None,
        paged_dir="/paged" if paged_dir is not None else None,
        context_packs_dir="/context/packs" if context_packs_dir is not None else None,
        workspace_dir="/workspace" if workspace_dir is not None else None,
        tools_dir=clean_tools_dir if tools_dir is not None else None,
        tools_bin_dir=eff_agent_tools_bin,
        broker_socket=clean_broker_sock if broker_socket_path is not None else None,
        broker_url=broker_url,
        broker_token_file="/run/mahacata/broker.token" if broker_token_file is not None else None,
        execution_id=execution_id,
        extra_env=extra_env,
        reserved_keys=frozenset(relay_env_extra) | _SANDBOX_RESERVED_MOUNT_ENV,
    )
    env_vars.update(relay_env_extra)
    for k, v in sorted(env_vars.items()):
        cmd.extend(["--setenv", k, v])

    cmd.append("--")
    resolved_ep = _resolve_python_entrypoint(entrypoint, python_bin=py_bin)
    if use_in_ns_relay:
        assert eff_agent_tools_bin is not None
        relay_script = f"{eff_agent_tools_bin.rstrip('/')}/{RELAY_EXEC_BIN_NAME}"
        cmd.extend([str(py_bin), relay_script, "--", *resolved_ep])
    else:
        cmd.extend(resolved_ep)
    return cmd


def _sbpl_quote_str(raw: str) -> str:
    """Escape a path string for a macOS Seatbelt SBPL double-quoted string literal."""
    if "\x00" in raw or "\n" in raw or "\r" in raw:
        raise RunSettingError(f"path contains unsupported control character for Seatbelt profile: {raw!r}")
    return raw.replace("\\", "\\\\").replace('"', '\\"')


def _sbpl_quote(path: Path) -> str:
    """Resolve and escape a filesystem path for a macOS Seatbelt SBPL string literal."""
    return _sbpl_quote_str(str(path.resolve()))


def _is_broad_read_root(path: Path, home_dir: Path) -> bool:
    """Return True when path is too broad (such as /, $HOME, or $HOME/.local) for Seatbelt subpath access."""
    if str(path) in _OVERLY_BROAD_READ_ROOTS or path == home_dir:
        return True
    return any(path == (home_dir / sub) for sub in _BROAD_HOME_SUBDIRS)


def _python_read_rules(
    python_bin: Path,
    *,
    venv_dir: Path | None,
    home_dir: Path,
) -> tuple[list[Path], list[Path]]:
    """Collect narrow Seatbelt read subpath directories and literal binaries for a Python interpreter."""
    subpaths: list[Path] = []
    literals: list[Path] = []
    seen_sub: set[Path] = set()
    seen_lit: set[Path] = set()

    def _add_subpath(root: Path) -> bool:
        """Record root as a read subpath when it exists and is narrower than broad OS/home roots."""
        if not root.is_dir() or _is_broad_read_root(root, home_dir):
            return False
        if root not in seen_sub:
            seen_sub.add(root)
            subpaths.append(root)
        return True

    def _add_bin(candidate: Path) -> None:
        """Allow the narrowest valid prefix, parent directory, or literal path for a Python binary."""
        if _add_subpath(candidate.parent.parent.resolve()):
            return
        if _add_subpath(candidate.parent.resolve()):
            return
        resolved = candidate.resolve()
        if resolved not in seen_lit:
            seen_lit.add(resolved)
            literals.append(resolved)

    if venv_dir is not None:
        _add_subpath(venv_dir.resolve())

    cur = python_bin
    visited: set[Path] = set()
    for _ in range(16):
        if cur in visited:
            break
        visited.add(cur)
        _add_bin(cur)
        if not cur.is_symlink():
            break
        raw_target = Path(os.readlink(cur))
        joined = raw_target if raw_target.is_absolute() else (cur.parent.resolve() / raw_target)
        cur = Path(os.path.normpath(joined))
    _add_bin(python_bin.resolve())

    cfg_root = venv_dir.resolve() if venv_dir is not None else python_bin.parent.parent.resolve()
    pyvenv_cfg = cfg_root / "pyvenv.cfg"
    if pyvenv_cfg.is_file():
        for line in pyvenv_cfg.read_text(encoding="utf-8", errors="replace").splitlines():
            key, sep, val = line.partition("=")
            if sep and key.strip().lower() == "home":
                raw_home = val.strip()
                if raw_home and "\x00" not in raw_home:
                    home_cand = Path(raw_home).expanduser()
                    if home_cand.is_absolute():
                        home_bin_dir = home_cand.resolve()
                        if home_bin_dir.is_dir():
                            _add_bin(home_bin_dir / "python")
                break
    return subpaths, literals


def build_sandbox_exec_command(
    *,
    entrypoint: tuple[str, ...],  # Worker command argv
    code_dir: Path | None = None,  # Optional host code directory allowed read-only
    input_dir: Path,  # Host staged input directory allowed read-only
    output_dir: Path,  # Host output directory allowed read-write
    scratch_dir: Path,  # Host scratch directory allowed read-write
    events_dir: Path | None = None,  # Optional host directory containing events.ndjson
    turns_dir: Path | None = None,  # Optional host turns directory allowed read-only
    skills_dir: Path | None = None,  # Optional staged skills directory allowed read-only
    paged_dir: Path | None = None,  # Optional sibling paged directory allowed read-only
    context_packs_dir: Path | None = None,  # Optional staged context packs directory allowed read-only
    workspace_dir: Path | None = None,  # Optional mutable workspace directory allowed read-write
    tools_dir: Path | None = None,  # Optional read-only /tools root (supersedes tools_bin_dir)
    tools_bin_dir: Path | None = None,  # Optional read-only /tools/bin helper directory
    broker_socket_path: Path | None = None,  # Optional host Broker Gateway Unix socket path
    broker_url: str | None = None,  # Optional Broker Gateway HTTP URL exposed via PROVRUN_BROKER_URL
    broker_token_file: Path | None = None,  # Optional 0o400 host token file path (never in spawn env)
    broker_tcp_port: int | None = None,  # Optional exact localhost TCP port allowed for host TcpToUdsRelay
    wrap_with_relay_exec: bool = False,  # When True, wrap entrypoint with staged provrun-relay-exec
    relay_env_only: bool = False,  # When True, pass --env-only so provrun-relay-exec never opens a TCP listener
    execution_id: str | None = None,  # Optional execution ID exposed via PROVRUN_EXECUTION_ID
    venv_dir: Path | None = None,  # Optional cached uv virtualenv allowed read-only
    extra_env: Mapping[str, str] | None = None,  # Optional non-secret / leased env vars for the worker
    sandbox_exec_bin: str = "/usr/bin/sandbox-exec",  # Path to macOS sandbox-exec
    python_executable: Path | None = None,  # Host Python used when venv_dir is None
) -> tuple[list[str], dict[str, str]]:  # (argv, clean_env) for macOS sandbox-exec
    """Construct a hardened macOS ``sandbox-exec`` command and clean environment."""
    if venv_dir is not None and venv_dir.is_symlink():
        raise ProvrunError(f"venv_dir must not be a symlink: {venv_dir}")
    if broker_token_file is not None:
        if broker_token_file.is_symlink():
            raise ProvrunError(f"broker_token_file must not be a symlink: {broker_token_file}")
        if not broker_token_file.is_file():
            raise ProvrunError(f"broker_token_file must be a regular file: {broker_token_file}")
    if broker_tcp_port is not None:
        if (
            isinstance(broker_tcp_port, bool)
            or not isinstance(broker_tcp_port, int)
            or not (1 <= broker_tcp_port <= 65535)
        ):
            raise ProvrunError(f"broker_tcp_port must be an integer between 1 and 65535, got {broker_tcp_port!r}")
    _check_tools_subdirs_not_symlinks(tools_dir)
    eff_host_tools_bin = (tools_dir / "bin") if tools_dir is not None else tools_bin_dir
    eff_host_tools_py = (tools_dir / "py") if tools_dir is not None else None
    if wrap_with_relay_exec:
        if eff_host_tools_bin is None:
            raise ProvrunError("wrap_with_relay_exec requires tools_bin_dir or tools_dir containing provrun-relay-exec")
        relay_host = eff_host_tools_bin / RELAY_EXEC_BIN_NAME
        if relay_host.is_symlink() or not relay_host.is_file():
            raise ProvrunError(f"wrap_with_relay_exec requires regular {RELAY_EXEC_BIN_NAME} in {eff_host_tools_bin}")
    py_bin = (
        (venv_dir / "bin" / "python") if venv_dir is not None else (python_executable or Path(sys.executable)).resolve()
    )
    if turns_dir is not None and turns_dir.is_symlink():
        raise ProvrunError(f"turns_dir must not be a symlink: {turns_dir}")
    events_path: Path | None = None
    if events_dir is not None:
        events_path = _validate_events_path(events_dir)
        if not events_path.exists():
            _touch_events_nofollow(events_path)
        events_path = events_path.resolve()

    home_dir = Path.home().resolve()
    if tools_bin_dir is not None and tools_bin_dir.is_symlink():
        raise ProvrunError(f"tools_bin_dir must not be a symlink: {tools_bin_dir}")
    worker_roots = [input_dir.resolve(), output_dir.resolve(), scratch_dir.resolve()]
    if code_dir is not None:
        worker_roots.insert(0, code_dir.resolve())
    tools_read_root = tools_dir if tools_dir is not None else tools_bin_dir
    for opt_root in (skills_dir, paged_dir, context_packs_dir, workspace_dir, tools_read_root, turns_dir):
        if opt_root is not None:
            worker_roots.append(opt_root.resolve())
    for worker_root in worker_roots:
        if _is_broad_read_root(worker_root, home_dir):
            raise RunSettingError(f"sandbox-exec refuses overly broad worker root: {worker_root}")

    py_subpaths, py_literals = _python_read_rules(py_bin, venv_dir=venv_dir, home_dir=home_dir)

    read_subpaths: list[str] = []
    seen_read_subpaths: set[str] = set()

    def _push_read_subpath(raw_path: str) -> None:
        """Record raw_path once in the ordered Seatbelt read subpath list."""
        if raw_path not in seen_read_subpaths:
            seen_read_subpaths.add(raw_path)
            read_subpaths.append(raw_path)

    for sys_root in _MACOS_SYSTEM_READ_ROOTS:
        _push_read_subpath(sys_root)
    for py_sub in py_subpaths:
        _push_read_subpath(str(py_sub))
    for worker_root in worker_roots:
        _push_read_subpath(str(worker_root))

    # macOS dyld / CoreFoundation opens literal "/" during startup; literal "/" grants no child access.
    read_rules_lines = ['  (literal "/")', *(f'  (subpath "{_sbpl_quote_str(p)}")' for p in read_subpaths)]
    for lit_path in py_literals:
        read_rules_lines.append(f'  (literal "{_sbpl_quote(lit_path)}")')
    if events_path is not None:
        read_rules_lines.append(f'  (literal "{_sbpl_quote(events_path)}")')
    if broker_token_file is not None:
        read_rules_lines.append(f'  (literal "{_sbpl_quote(broker_token_file)}")')
    read_rules = "\n".join(read_rules_lines)

    rw_subpaths = [output_dir, scratch_dir]
    if workspace_dir is not None:
        rw_subpaths.append(workspace_dir)
    rw_rules = "\n".join(f'  (subpath "{_sbpl_quote(p)}")' for p in rw_subpaths)
    broker_net_lines: list[str] = []
    if broker_socket_path is not None:
        if broker_socket_path.is_symlink():
            raise ProvrunError(f"broker_socket_path must not be a symlink: {broker_socket_path}")
        broker_net_lines.append(
            f'(allow network-outbound (remote unix-socket (path-literal "{_sbpl_quote(broker_socket_path)}")))\n'
        )
    if broker_tcp_port is not None:
        broker_net_lines.append(f'(allow network-outbound (remote tcp "localhost:{broker_tcp_port}"))\n')
    broker_net_rule = "".join(broker_net_lines)
    events_write_rule = (
        f'(allow file-write-data (literal "{_sbpl_quote(events_path)}"))\n' if events_path is not None else ""
    )
    profile = (
        "(version 1)\n"
        "(allow default)\n"
        "(deny network*)\n"
        f"{broker_net_rule}"
        "(deny file-link)\n"
        "(deny file-clone)\n"
        "(deny file-read-data)\n"
        "(allow file-read-data\n"
        f"{read_rules}\n"
        ")\n"
        "(deny file-write*)\n"
        "(allow file-write*\n"
        f"{rw_rules}\n"
        '  (literal "/dev/null")\n'
        ")\n"
        f"{events_write_rule}"
    )
    sb_path_parts = [str(py_bin.parent)]
    if eff_host_tools_bin is not None:
        sb_path_parts.append(str(eff_host_tools_bin.resolve()))
    sb_path_parts.extend(["/usr/bin", "/bin"])
    sb_py_entries: list[str] = []
    if code_dir is not None:
        sb_py_entries.append(_pythonpath_entries(str(code_dir.resolve()), code_dir))
    if eff_host_tools_py is not None:
        sb_py_entries.append(str(eff_host_tools_py.resolve()))
    eff_sb_pythonpath = ":".join(p for p in sb_py_entries if p) or None
    env_vars = build_worker_base_env(
        home=str(scratch_dir.resolve()),
        tmpdir=str(scratch_dir.resolve()),
        input_dir=str(input_dir.resolve()),
        output_dir=str(output_dir.resolve()),
        scratch_dir=str(scratch_dir.resolve()),
        request_path=str((input_dir / "_request.json").resolve()) if events_path is not None else None,
        events_out=str(events_path) if events_path is not None else None,
        path_env=":".join(sb_path_parts),
        pythonpath=eff_sb_pythonpath,
        skills_dir=str(skills_dir.resolve()) if skills_dir is not None else None,
        paged_dir=str(paged_dir.resolve()) if paged_dir is not None else None,
        context_packs_dir=str(context_packs_dir.resolve()) if context_packs_dir is not None else None,
        workspace_dir=str(workspace_dir.resolve()) if workspace_dir is not None else None,
        tools_dir=str(tools_dir.resolve()) if tools_dir is not None else None,
        tools_bin_dir=str(eff_host_tools_bin.resolve()) if eff_host_tools_bin is not None else None,
        broker_socket=str(broker_socket_path.resolve()) if broker_socket_path is not None else None,
        broker_url=broker_url,
        broker_token_file=str(broker_token_file.resolve()) if broker_token_file is not None else None,
        execution_id=execution_id,
        extra_env=extra_env,
        reserved_keys=_SANDBOX_RESERVED_MOUNT_ENV,
    )
    resolved_ep = _resolve_python_entrypoint(entrypoint, python_bin=py_bin)
    if wrap_with_relay_exec:
        assert eff_host_tools_bin is not None
        relay_script = str((eff_host_tools_bin / RELAY_EXEC_BIN_NAME).resolve())
        relay_flags = ["--env-only"] if relay_env_only else []
        wrapped_ep = [str(py_bin), relay_script, *relay_flags, "--", *resolved_ep]
    else:
        wrapped_ep = resolved_ep
    cmd = [sandbox_exec_bin, "-p", profile, "--", *wrapped_ep]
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
    paged_dir: Path | None = None,
    context_packs_dir: Path | None = None,
    workspace_dir: Path | None = None,
    tools_dir: Path | None = None,
    tools_bin_dir: Path | None = None,
    broker_socket_path: Path | None = None,
    broker_url: str | None = None,
    broker_token: str | None = None,
    broker_token_file: Path | None = None,
    wrap_with_relay_exec: bool = False,
    execution_id: str | None = None,
    venv_dir: Path | None,
    extra_env: Mapping[str, str] | None,
    python_executable: Path | None,
) -> tuple[list[str], dict[str, str]]:
    """Build a dev-only clean-env subprocess command without OS namespace isolation."""
    py_bin = (
        (venv_dir / "bin" / "python") if venv_dir is not None else (python_executable or Path(sys.executable)).resolve()
    )
    events_path = _validate_events_path(events_dir)
    _check_tools_subdirs_not_symlinks(tools_dir)
    eff_host_tools_bin = (tools_dir / "bin") if tools_dir is not None else tools_bin_dir
    eff_host_tools_py = (tools_dir / "py") if tools_dir is not None else None
    path_parts = [str(py_bin.parent)]
    if eff_host_tools_bin is not None:
        path_parts.append(str(eff_host_tools_bin.resolve()))
    path_parts.extend(["/usr/bin", "/bin"])
    un_py_entries = [_pythonpath_entries(str(code_dir.resolve()), code_dir)]
    if eff_host_tools_py is not None:
        un_py_entries.append(str(eff_host_tools_py.resolve()))
    env_vars = build_worker_base_env(
        home=str(scratch_dir.resolve()),
        tmpdir=str(scratch_dir.resolve()),
        input_dir=str(input_dir.resolve()),
        output_dir=str(output_dir.resolve()),
        scratch_dir=str(scratch_dir.resolve()),
        request_path=str((input_dir / "_request.json").resolve()),
        events_out=str(events_path.resolve()),
        path_env=":".join(path_parts),
        pythonpath=":".join(p for p in un_py_entries if p),
        skills_dir=str(skills_dir.resolve()) if skills_dir is not None else None,
        paged_dir=str(paged_dir.resolve()) if paged_dir is not None else None,
        context_packs_dir=str(context_packs_dir.resolve()) if context_packs_dir is not None else None,
        workspace_dir=str(workspace_dir.resolve()) if workspace_dir is not None else None,
        tools_dir=str(tools_dir.resolve()) if tools_dir is not None else None,
        tools_bin_dir=str(eff_host_tools_bin.resolve()) if eff_host_tools_bin is not None else None,
        broker_socket=str(broker_socket_path.resolve()) if broker_socket_path is not None else None,
        broker_url=broker_url,
        broker_token_file=str(broker_token_file.resolve()) if broker_token_file is not None else None,
        broker_token=broker_token,
        execution_id=execution_id,
        extra_env=extra_env,
        reserved_keys=_SANDBOX_RESERVED_MOUNT_ENV,
    )
    resolved_ep = _resolve_python_entrypoint(entrypoint, python_bin=py_bin)
    if wrap_with_relay_exec and eff_host_tools_bin is not None:
        relay_host = eff_host_tools_bin / RELAY_EXEC_BIN_NAME
        if relay_host.is_symlink() or not relay_host.is_file():
            raise ProvrunError(f"wrap_with_relay_exec requires regular {RELAY_EXEC_BIN_NAME} in {eff_host_tools_bin}")
        relay_script = str(relay_host.resolve())
        return [str(py_bin), relay_script, "--", *resolved_ep], env_vars
    return resolved_ep, env_vars


class SandboxDriver(ABC):
    """Base class for local worker sandbox drivers registered in ``SANDBOX_DRIVERS``."""

    name: str = ""
    is_isolated: bool = True
    needs_host_relay: bool = False
    supports_strict: bool = True
    requires_token_file: bool = True
    requires_tools_bin_for_token: bool = False

    def probe(self) -> SandboxProbeResult:  # Probe result indicating whether the driver can run on this host
        """Check whether this sandbox driver is available on the current host."""
        return SandboxProbeResult(ok=True)

    @abstractmethod
    def prepare_command(
        self,
        *,
        entrypoint: tuple[str, ...],  # Worker command argv
        code_dir: Path,  # Local verified or dev code directory
        run: RunSpec,  # Staged RunSpec holding input, output, scratch, and optional mounts
        events_dir: Path,  # Host worker_events directory
        eff_tools_bin: Path | None,  # Staged tools_bin directory when needed
        tok_file: Path | None,  # Per-run 0o400 broker token file when created
        execution_id: str | None,  # Execution identifier
        needs_relay: bool,  # Whether automatic loopback TCP relay is active
        relay_idle_timeout: float,  # Relay idle timeout in seconds
        venv_dir: Path | None,  # Cached uv virtualenv directory
        extra_env: Mapping[str, str] | None,  # Allowlisted extra environment variables
        probe_result: SandboxProbeResult,  # Preflight probe result for this driver
    ) -> tuple[list[str], dict[str, str], str | None, TcpToUdsRelay | None]:  # (argv, spawn_env, cwd, host_relay)
        """Build the subprocess command, environment, working directory, and optional host relay."""


SANDBOX_DRIVERS: dict[str, SandboxDriver] = {}


def register_sandbox_driver(
    driver: SandboxDriver,  # SandboxDriver instance to register under driver.name
) -> SandboxDriver:  # The registered driver instance
    """Register a local ``SandboxDriver`` instance under its normalized ``name``."""
    SANDBOX_DRIVERS[driver.name.strip().lower()] = driver
    return driver


def get_sandbox_driver(
    name: str,  # Driver name such as "bwrap", "sandbox_exec", or "none"
) -> SandboxDriver:  # Matching registered SandboxDriver instance
    """Look up a registered local ``SandboxDriver`` by ``name`` or raise ``RunSettingError``."""
    clean = name.strip().lower()
    driver = SANDBOX_DRIVERS.get(clean)
    if driver is None:
        raise RunSettingError(f"unsupported local sandbox driver {name!r}")
    return driver


class BwrapSandboxDriver(SandboxDriver):
    """Linux ``bwrap`` namespace isolation driver."""

    name = "bwrap"
    is_isolated = True
    needs_host_relay = False
    supports_strict = True
    requires_token_file = True
    requires_tools_bin_for_token = False

    def probe(self) -> SandboxProbeResult:  # Probe result indicating whether Linux bwrap is usable
        """Probe Linux ``bwrap`` namespace availability."""
        return probe_bwrap()

    def prepare_command(
        self,
        *,
        entrypoint: tuple[str, ...],  # Worker command argv
        code_dir: Path,  # Local verified or dev code directory
        run: RunSpec,  # Staged RunSpec holding input, output, scratch, and optional mounts
        events_dir: Path,  # Host worker_events directory
        eff_tools_bin: Path | None,  # Staged tools_bin directory when needed
        tok_file: Path | None,  # Per-run 0o400 broker token file when created
        execution_id: str | None,  # Execution identifier
        needs_relay: bool,  # Whether automatic loopback TCP relay is active
        relay_idle_timeout: float,  # Relay idle timeout in seconds
        venv_dir: Path | None,  # Cached uv virtualenv directory
        extra_env: Mapping[str, str] | None,  # Allowlisted extra environment variables
        probe_result: SandboxProbeResult,  # Preflight probe result for bwrap
    ) -> tuple[list[str], dict[str, str], str | None, TcpToUdsRelay | None]:  # (argv, spawn_env, cwd, host_relay)
        """Build the ``bwrap`` command with an in-namespace relay when requested."""
        if not probe_result.ok or not probe_result.binary:
            raise ProvrunError(f"bwrap sandbox preflight failed: {probe_result.error}. {probe_result.remediation}")
        argv = build_bwrap_command(
            entrypoint=entrypoint,
            code_dir=code_dir,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_dir=events_dir,
            skills_dir=run.skills_dir,
            paged_dir=run.paged_dir,
            context_packs_dir=run.context_packs_dir,
            workspace_dir=run.workspace_dir,
            tools_dir=run.tools_dir,
            agent_tools_dir=run.agent_tools_dir,
            tools_bin_dir=eff_tools_bin,
            agent_tools_bin=run.agent_tools_bin,
            broker_socket_path=run.broker_socket_path,
            agent_broker_socket=run.agent_broker_socket,
            broker_url=run.broker_url,
            broker_token_file=tok_file,
            execution_id=execution_id,
            enable_loopback_relay=needs_relay,
            relay_idle_timeout=relay_idle_timeout,
            venv_dir=venv_dir,
            extra_env=extra_env,
            bwrap_bin=probe_result.binary,
        )
        # bwrap --clearenv wipes child environment; pass a minimal env for bwrap itself.
        return argv, {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}, None, None


class SandboxExecDriver(SandboxDriver):
    """macOS ``sandbox-exec`` Seatbelt isolation driver."""

    name = "sandbox_exec"
    is_isolated = True
    needs_host_relay = True
    supports_strict = True
    requires_token_file = True
    requires_tools_bin_for_token = True

    def probe(self) -> SandboxProbeResult:  # Probe result indicating whether macOS sandbox-exec is usable
        """Probe macOS ``sandbox-exec`` Seatbelt support."""
        return probe_sandbox_exec()

    def prepare_command(
        self,
        *,
        entrypoint: tuple[str, ...],  # Worker command argv
        code_dir: Path,  # Local verified or dev code directory
        run: RunSpec,  # Staged RunSpec holding input, output, scratch, and optional mounts
        events_dir: Path,  # Host worker_events directory
        eff_tools_bin: Path | None,  # Staged tools_bin directory when needed
        tok_file: Path | None,  # Per-run 0o400 broker token file when created
        execution_id: str | None,  # Execution identifier
        needs_relay: bool,  # Whether automatic loopback TCP relay is active
        relay_idle_timeout: float,  # Relay idle timeout in seconds
        venv_dir: Path | None,  # Cached uv virtualenv directory
        extra_env: Mapping[str, str] | None,  # Allowlisted extra environment variables
        probe_result: SandboxProbeResult,  # Preflight probe result for sandbox-exec
    ) -> tuple[list[str], dict[str, str], str | None, TcpToUdsRelay | None]:  # (argv, spawn_env, cwd, host_relay)
        """Build the ``sandbox-exec`` command with a host-side loopback relay when requested."""
        if not probe_result.ok or not probe_result.binary:
            raise ProvrunError(f"sandbox-exec preflight failed: {probe_result.error}. {probe_result.remediation}")
        host_relay: TcpToUdsRelay | None = None
        eff_broker_url = run.broker_url
        eff_broker_sock = run.broker_socket_path
        eff_tcp_port: int | None = None
        if needs_relay:
            assert run.broker_socket_path is not None
            host_relay = TcpToUdsRelay(
                run.broker_socket_path,
                host="127.0.0.1",
                port=0,
                idle_timeout=relay_idle_timeout,
            ).start()
            eff_broker_url = host_relay.url
            eff_tcp_port = host_relay.bound_port
            eff_broker_sock = None
        try:
            argv, spawn_env = build_sandbox_exec_command(
                entrypoint=entrypoint,
                code_dir=code_dir,
                input_dir=run.input_dir,
                output_dir=run.output_dir,
                scratch_dir=run.scratch_dir,
                events_dir=events_dir,
                skills_dir=run.skills_dir,
                paged_dir=run.paged_dir,
                context_packs_dir=run.context_packs_dir,
                workspace_dir=run.workspace_dir,
                tools_dir=run.tools_dir,
                tools_bin_dir=eff_tools_bin,
                broker_socket_path=eff_broker_sock,
                broker_url=eff_broker_url,
                broker_token_file=tok_file,
                broker_tcp_port=eff_tcp_port,
                wrap_with_relay_exec=bool(needs_relay or tok_file is not None),
                relay_env_only=not needs_relay,
                execution_id=execution_id,
                venv_dir=venv_dir,
                extra_env=extra_env,
                sandbox_exec_bin=probe_result.binary,
            )
        except BaseException:
            if host_relay is not None:
                host_relay.close()
            raise
        return argv, spawn_env, str(code_dir.resolve()), host_relay


class UnisolatedSandboxDriver(SandboxDriver):
    """Dev-only clean-environment subprocess driver without OS namespace isolation."""

    name = "none"
    is_isolated = False
    needs_host_relay = True
    supports_strict = False
    requires_token_file = False
    requires_tools_bin_for_token = False

    def prepare_command(
        self,
        *,
        entrypoint: tuple[str, ...],  # Worker command argv
        code_dir: Path,  # Local verified or dev code directory
        run: RunSpec,  # Staged RunSpec holding input, output, scratch, and optional mounts
        events_dir: Path,  # Host worker_events directory
        eff_tools_bin: Path | None,  # Staged tools_bin directory when needed
        tok_file: Path | None,  # Per-run 0o400 broker token file when created
        execution_id: str | None,  # Execution identifier
        needs_relay: bool,  # Whether automatic loopback TCP relay is active
        relay_idle_timeout: float,  # Relay idle timeout in seconds
        venv_dir: Path | None,  # Cached uv virtualenv directory
        extra_env: Mapping[str, str] | None,  # Allowlisted extra environment variables
        probe_result: SandboxProbeResult,  # Preflight probe result (unused by unisolated mode)
    ) -> tuple[list[str], dict[str, str], str | None, TcpToUdsRelay | None]:  # (argv, spawn_env, cwd, host_relay)
        """Build an unisolated dev subprocess command with an optional host loopback relay."""
        host_relay: TcpToUdsRelay | None = None
        eff_broker_url = run.broker_url
        eff_broker_sock = run.broker_socket_path
        if needs_relay:
            assert run.broker_socket_path is not None
            host_relay = TcpToUdsRelay(
                run.broker_socket_path,
                host="127.0.0.1",
                port=0,
                idle_timeout=relay_idle_timeout,
            ).start()
            eff_broker_url = host_relay.url
            eff_broker_sock = None
        try:
            argv, spawn_env = _build_unisolated_command(
                entrypoint=entrypoint,
                code_dir=code_dir,
                input_dir=run.input_dir,
                output_dir=run.output_dir,
                scratch_dir=run.scratch_dir,
                events_dir=events_dir,
                skills_dir=run.skills_dir,
                paged_dir=run.paged_dir,
                context_packs_dir=run.context_packs_dir,
                workspace_dir=run.workspace_dir,
                tools_dir=run.tools_dir,
                tools_bin_dir=eff_tools_bin,
                broker_socket_path=eff_broker_sock,
                broker_url=eff_broker_url,
                broker_token=None if tok_file is not None else run.broker_token,
                broker_token_file=tok_file,
                wrap_with_relay_exec=needs_relay,
                execution_id=execution_id,
                venv_dir=venv_dir,
                extra_env=extra_env,
                python_executable=None,
            )
        except BaseException:
            if host_relay is not None:
                host_relay.close()
            raise
        return argv, spawn_env, str(code_dir.resolve()), host_relay


register_sandbox_driver(BwrapSandboxDriver())
register_sandbox_driver(SandboxExecDriver())
register_sandbox_driver(UnisolatedSandboxDriver())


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
    enable_loopback_relay: bool = True,  # Automatically start TcpToUdsRelay when broker_socket_path is set
    relay_idle_timeout: float = _DEFAULT_RELAY_IDLE_TIMEOUT,  # Idle timeout (s) for automatic sandbox relays
    execution_store: ExecutionStore | None = None,  # Optional ExecutionStore verifying exit-75 pauses
    attempt_id: str | None = None,  # Optional active attempt ID verified on exit-75 pauses
    fencing_epoch: int | None = None,  # Optional active fencing epoch verified on exit-75 pauses
    checkpoint: Mapping[str, Any] | None = None,  # Optional checkpoint object staged to /input/_checkpoint.json
    wait_response: Mapping[str, Any] | None = None,  # Optional resolved wait staged to /input/_wait_response.json
) -> WorkerRunResult:  # Validated output summary, parsed JSON, usage, and event count
    """Run one ``provrun-worker-v1`` process inside ``bwrap``, ``sandbox-exec``, or dev subprocess."""
    driver = get_sandbox_driver(sandbox)
    clean_sandbox = driver.name.strip().lower()
    if dirty and mode == "strict":
        raise RunSettingError("dirty local code (--code-dir) is forbidden in strict mode")
    if not driver.supports_strict and mode == "strict":
        raise RunSettingError(f"sandbox={clean_sandbox!r} is dev-only and forbidden in strict mode")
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
    eff_relay_idle = _validate_relay_idle_timeout(relay_idle_timeout)

    venv_dir = await asyncio.to_thread(
        ensure_uv_venv,
        code_dir,
        cache_root=venv_cache_root,
        lockfile=lockfile,
        expected_lockfile_sha256=expected_lockfile_sha256,
    )

    events_dir = ctx.folder / "worker_events"
    if events_dir.is_symlink():
        raise ProvrunError(f"worker events directory must not be a symlink: {events_dir}")
    events_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(events_dir, 0o700)
    events_path = _validate_events_path(events_dir)
    _touch_events_nofollow(events_path)

    await asyncio.to_thread(write_worker_request, run.input_dir, request)
    if checkpoint is not None or wait_response is not None:
        await asyncio.to_thread(
            write_worker_resume_files,
            run.input_dir,
            checkpoint=checkpoint,
            wait_response=wait_response,
        )

    token_tmp_dir: tempfile.TemporaryDirectory[str] | None = None
    tools_tmp_dir: tempfile.TemporaryDirectory[str] | None = None
    host_relay: TcpToUdsRelay | None = None
    try:
        needs_relay = bool(enable_loopback_relay and run.broker_socket_path is not None and not run.broker_url)
        eff_tools_bin = None if run.tools_dir is not None else run.tools_bin_dir
        if (
            (needs_relay or (driver.requires_tools_bin_for_token and run.broker_token))
            and run.tools_dir is None
            and eff_tools_bin is None
        ):
            tools_tmp_dir = tempfile.TemporaryDirectory(prefix="mahacata-tools-")
            eff_tools_bin = stage_tools_bin(Path(tools_tmp_dir.name) / "tools_bin")
        tok_file: Path | None = None
        if run.broker_token and (driver.requires_token_file or needs_relay):
            token_tmp_dir, tok_file = _write_broker_token_file(run.broker_token)

        probe_result = await asyncio.to_thread(driver.probe)
        argv, spawn_env, cwd, host_relay = driver.prepare_command(
            entrypoint=entrypoint,
            code_dir=code_dir,
            run=run,
            events_dir=events_dir,
            eff_tools_bin=eff_tools_bin,
            tok_file=tok_file,
            execution_id=request.execution_id or run.execution_id,
            needs_relay=needs_relay,
            relay_idle_timeout=eff_relay_idle,
            venv_dir=venv_dir,
            extra_env=extra_env,
            probe_result=probe_result,
        )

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
            if proc.returncode == EXIT_CODE_PAUSED:
                importer.poll(final=True)
                broker_sess = getattr(run, "broker_session", None)
                eff_pause_exec = (
                    broker_sess.effective_store_execution_id()
                    if broker_sess is not None and hasattr(broker_sess, "effective_store_execution_id")
                    else (request.execution_id or run.execution_id)
                )
                verified_wait = verify_host_pause_exit(
                    execution_store,
                    execution_id=eff_pause_exec,
                    attempt_id=attempt_id,
                    fencing_epoch=fencing_epoch,
                )
                if verified_wait is not None:
                    raise RunPausedSignal(
                        f"sandboxed worker paused on host-verified wait {verified_wait.wait_id}",
                        wait_id=verified_wait.wait_id,
                        reason="waiting_human",
                        pause_data={
                            "wait_id": verified_wait.wait_id,
                            "wait_key": verified_wait.wait_key,
                            "kind": verified_wait.kind,
                            "reason": "waiting_human",
                        },
                    )
                err_msg = (stderr_bytes or b"").decode("utf-8", errors="replace").strip()
                raise ProvrunError(
                    f"sandboxed worker exited with code {EXIT_CODE_PAUSED} without a host-verified active wait: "
                    f"{err_msg or 'no stderr'}"
                )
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
    finally:
        try:
            if host_relay is not None:
                with contextlib.suppress(Exception):
                    host_relay.close()
        finally:
            try:
                if token_tmp_dir is not None:
                    with contextlib.suppress(OSError):
                        token_tmp_dir.cleanup()
            finally:
                if tools_tmp_dir is not None:
                    with contextlib.suppress(OSError):
                        tools_tmp_dir.cleanup()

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
