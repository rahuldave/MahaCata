"""Visible runtime and container tool inventory (``runtime_inventory.json``).

Captures a structured, hash-verified snapshot of the OS, architecture,
interpreters, installed packages, ``PATH`` executables, and staged ``/tools``
manifest for Docker containers and local ``bwrap`` / ``sandbox-exec`` /
unisolated runtimes.

Immutable container inspection facts are cached on disk strictly under
``<cache_root>/inventory/docker/<image_id_hex>.json`` keyed by the resolved
immutable ``image_id`` (``^sha256:[0-9a-f]{64}\\Z``), disjoint from
``NodeBlobCache``. Per-run provenance fields (``image``, ``code_pkg``, and
``tools_manifest``) are never cached and are merged fresh on every run.
"""

from __future__ import annotations

import contextlib
import importlib.metadata
import json
import os
import platform
import re
import selectors
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import time
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from provcat.cache import default_root as default_provcat_cache
from provevi import sha256_bytes
from provevi.events import canonical as _canonical

from .errors import ProvrunError, RunSettingError

__all__ = [
    "DEFAULT_PROBE_TIMEOUT_SECONDS",
    "MAX_PROBE_OUTPUT_BYTES",
    "RUNTIME_INVENTORY_SCHEMA_VERSION",
    "build_docker_inventory_probe_command",
    "build_runtime_inventory",
    "code_pkg_inventory_section",
    "collect_docker_inventory_facts",
    "default_inventory_cache_root",
    "image_inventory_section",
    "inspect_docker_image_facts",
    "inspect_local_runtime_facts",
    "inventory_cache_path",
    "read_cached_docker_facts",
    "write_cached_docker_facts",
]

RUNTIME_INVENTORY_SCHEMA_VERSION: int = 1
DEFAULT_PROBE_TIMEOUT_SECONDS: float = 15.0
MAX_PROBE_OUTPUT_BYTES: int = 2 * 1024 * 1024

_IMAGE_ID_RE = re.compile(r"^sha256:([0-9a-f]{64})\Z")
_UID_GID_RE = re.compile(r"^([0-9]+):([0-9]+)\Z")
_MAX_PATH_EXECUTABLES = 4096


class _ProbeExecutionError(ProvrunError):
    """Internal error signaling that the offline Docker inventory probe subprocess failed."""


_PYTHON_PROBE_SNIPPET = (
    "import importlib.metadata, json, os, platform, shutil, subprocess, sys\n"
    "def _ver(cmd):\n"
    "    p = shutil.which(cmd[0])\n"
    "    if not p:\n"
    "        return None\n"
    "    try:\n"
    "        r = subprocess.run([p, *cmd[1:]], capture_output=True, text=True, timeout=3, check=False)\n"
    "        out = (r.stdout or r.stderr or '').strip().splitlines()\n"
    "        return out[0].strip() if out else None\n"
    "    except Exception:\n"
    "        return None\n"
    "pkgs = []\n"
    "seen = set()\n"
    "for d in importlib.metadata.distributions():\n"
    "    meta = d.metadata\n"
    "    if meta is None:\n"
    "        continue\n"
    "    name = (meta.get('Name') or '').strip()\n"
    "    ver = (meta.get('Version') or '').strip()\n"
    "    if name and (name.lower(), ver) not in seen:\n"
    "        seen.add((name.lower(), ver))\n"
    "        pkgs.append({'ecosystem': 'python', 'name': name, 'version': ver})\n"
    "pkgs.sort(key=lambda x: (x['name'].lower(), x['version']))\n"
    "exes = set()\n"
    "for d in (os.environ.get('PATH') or '').split(':'):\n"
    "    if not d or not os.path.isdir(d):\n"
    "        continue\n"
    "    try:\n"
    "        for entry in os.scandir(d):\n"
    "            try:\n"
    "                if entry.is_file() and os.access(entry.path, os.X_OK):\n"
    "                    safe_name = entry.name.encode('utf-8', 'surrogateescape').decode('utf-8', 'replace')\n"
    "                    exes.add(safe_name)\n"
    "            except OSError:\n"
    "                pass\n"
    "    except OSError:\n"
    "        pass\n"
    "doc = {\n"
    "    'os': platform.system().lower() or 'linux',\n"
    "    'arch': platform.machine().lower() or '',\n"
    "    'interpreters': {\n"
    "        'python3': platform.python_version(),\n"
    "        'bash': _ver(['bash', '--version']),\n"
    "        'node': _ver(['node', '--version']),\n"
    "    },\n"
    "    'packages': pkgs,\n"
    "    'path_executables': sorted(exes)[:4096],\n"
    "}\n"
    "print(json.dumps(doc, sort_keys=True))\n"
)

_DOCKER_PROBE_SHELL = (
    "if command -v python3 >/dev/null 2>&1; then "
    "exec python3 -c " + shlex.quote(_PYTHON_PROBE_SNIPPET) + "; "
    "fi; "
    "OS=$(uname -s 2>/dev/null | tr '[:upper:]' '[:lower:]'); "
    "ARCH=$(uname -m 2>/dev/null); "
    "BASH_V=$(bash --version 2>/dev/null | head -n 1 | tr '\"\\\\' '  '); "
    "NODE_V=$(node --version 2>/dev/null | head -n 1 | tr '\"\\\\' '  '); "
    'printf \'{"os":"%s","arch":"%s","interpreters":'
    '{"python3":null,"bash":%s,"node":%s},"packages":[],"path_executables":[]}\\n\' '
    '"$OS" "$ARCH" '
    '"$(if [ -n "$BASH_V" ]; then printf \'"%s"\' "$BASH_V"; else printf null; fi)" '
    '"$(if [ -n "$NODE_V" ]; then printf \'"%s"\' "$NODE_V"; else printf null; fi)"'
)


def default_inventory_cache_root() -> Path:  # Default root folder holding immutable runtime inventory cache files
    """Return the default cache directory for immutable runtime inspection facts."""
    override = (os.environ.get("PROVRUN_INVENTORY_CACHE") or "").strip()
    if override:
        raw = Path(override).expanduser()
        if raw.is_symlink():
            raise ProvrunError(f"inventory cache directory must not be a symlink: {raw}")
        return raw.resolve()
    raw = default_provcat_cache() / "inventory"
    if raw.is_symlink():
        raise ProvrunError(f"inventory cache directory must not be a symlink: {raw}")
    return raw.resolve()


def _validate_image_id(image_id: str) -> tuple[str, str]:
    """Validate immutable Docker ``image_id`` against ``^sha256:[0-9a-f]{64}\\Z`` and return ``(full, hex)``."""
    clean = image_id.strip() if isinstance(image_id, str) else ""
    match = _IMAGE_ID_RE.fullmatch(clean)
    if not match:
        raise ProvrunError(f"runtime inventory cache key requires immutable image_id sha256:<64 hex>, got {image_id!r}")
    return clean, match.group(1)


def _validate_probe_user(user: str | None, *, mode: str) -> str:
    """Validate numeric ``uid:gid`` for the offline Docker inventory probe and reject root in strict mode."""
    raw = f"{os.getuid()}:{os.getgid()}" if user is None else user.strip()
    match = _UID_GID_RE.fullmatch(raw)
    if not match:
        raise RunSettingError(f"inventory probe user must use numeric 'uid:gid' format, got {raw!r}")
    uid, gid = int(match.group(1)), int(match.group(2))
    if mode.strip().lower() == "strict" and (uid == 0 or gid == 0):
        raise RunSettingError(f"strict mode forbids running inventory probe as root user {raw!r}")
    return raw


def inventory_cache_path(
    image_id: str,  # Resolved immutable Docker image_id (sha256:<64 hex>)
    *,
    cache_root: Path | None = None,  # Optional override for the inventory cache root directory
) -> Path:  # Cache path <cache_root>/inventory/docker/<image_id_hex>.json
    """Return the validated disk cache path for immutable Docker container inspection facts."""
    _, hex_digest = _validate_image_id(image_id)
    if cache_root is not None:
        raw_base = Path(cache_root).expanduser()
        if raw_base.is_symlink():
            raise ProvrunError(f"inventory cache directory must not be a symlink: {raw_base}")
        base = raw_base.resolve()
    else:
        base = default_inventory_cache_root()
    return base / "docker" / f"{hex_digest}.json"


def _normalize_facts(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize and sanitize immutable runtime facts into deterministic schema-v1 fields."""
    raw_interp = raw.get("interpreters")
    interp_map = raw_interp if isinstance(raw_interp, Mapping) else {}
    interpreters: dict[str, str | None] = {
        "python3": str(interp_map["python3"]) if interp_map.get("python3") else None,
        "bash": str(interp_map["bash"]) if interp_map.get("bash") else None,
        "node": str(interp_map["node"]) if interp_map.get("node") else None,
    }
    for k, v in sorted(interp_map.items()):
        if isinstance(k, str) and k not in interpreters:
            interpreters[k] = str(v) if v else None

    packages: list[dict[str, str]] = []
    seen_pkgs: set[tuple[str, str, str]] = set()
    raw_pkgs = raw.get("packages")
    if isinstance(raw_pkgs, list):
        for item in raw_pkgs:
            if not isinstance(item, Mapping):
                continue
            eco = str(item.get("ecosystem") or "python").strip()
            name = str(item.get("name") or "").strip()
            ver = str(item.get("version") or "").strip()
            key = (eco, name.lower(), ver)
            if name and key not in seen_pkgs:
                seen_pkgs.add(key)
                packages.append({"ecosystem": eco, "name": name, "version": ver})
    packages.sort(key=lambda p: (p["ecosystem"], p["name"].lower(), p["version"]))

    raw_execs = raw.get("path_executables")
    execs = (
        sorted({str(x).strip() for x in raw_execs if isinstance(x, str) and x.strip()})[:_MAX_PATH_EXECUTABLES]
        if isinstance(raw_execs, list)
        else []
    )
    return {
        "os": str(raw.get("os") or "").strip().lower(),
        "arch": str(raw.get("arch") or "").strip(),
        "interpreters": interpreters,
        "packages": packages,
        "path_executables": execs,
    }


def _open_cache_dir_nofollow(docker_dir: Path, *, create: bool) -> int | None:
    """Open ``<cache_root>/docker`` validating each segment is not a symlink."""
    base = docker_dir.parent
    if base.is_symlink() or docker_dir.is_symlink():
        raise ProvrunError(f"inventory cache directory must not be a symlink: {docker_dir}")
    if create:
        base.mkdir(parents=True, exist_ok=True)
    elif not base.exists():
        return None
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        base_fd = os.open(str(base), dir_flags)
    except OSError as exc:
        raise ProvrunError(f"cannot open inventory cache root safely: {exc}") from None
    try:
        if create:
            with contextlib.suppress(FileExistsError):
                os.mkdir("docker", 0o700, dir_fd=base_fd)
        try:
            return os.open("docker", dir_flags, dir_fd=base_fd)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise ProvrunError(f"inventory cache docker directory must not be a symlink: {exc}") from None
    finally:
        os.close(base_fd)


def read_cached_docker_facts(
    image_id: str,  # Resolved immutable Docker image_id (sha256:<64 hex>)
    *,
    cache_root: Path | None = None,  # Optional override for the inventory cache root directory
) -> dict[str, Any] | None:  # Cached immutable facts dict, or None on cache miss
    """Read immutable container facts from disk using ``O_NOFOLLOW`` regular-file validation."""
    cache_file = inventory_cache_path(image_id, cache_root=cache_root)
    dir_fd = _open_cache_dir_nofollow(cache_file.parent, create=False)
    if dir_fd is None:
        return None
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        try:
            fd = os.open(cache_file.name, flags, dir_fd=dir_fd)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise ProvrunError(f"inventory cache entry must not be a symlink or unreadable: {exc}") from None
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise ProvrunError(f"inventory cache entry is not a regular file: {cache_file}")
            if st.st_size > MAX_PROBE_OUTPUT_BYTES:
                raise ProvrunError(f"inventory cache entry exceeds max size ({MAX_PROBE_OUTPUT_BYTES} bytes)")
            chunks: list[bytes] = []
            total = 0
            while True:
                chunk = os.read(fd, 65_536)
                if not chunk:
                    break
                total += len(chunk)
                if total > MAX_PROBE_OUTPUT_BYTES:  # pragma: no cover - concurrent growth guard
                    raise ProvrunError(f"inventory cache entry exceeds max size ({MAX_PROBE_OUTPUT_BYTES} bytes)")
                chunks.append(chunk)
            raw_bytes = b"".join(chunks)
        finally:
            os.close(fd)
    finally:
        os.close(dir_fd)
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(parsed, Mapping):
        return None
    return _normalize_facts(parsed)


def write_cached_docker_facts(
    image_id: str,  # Resolved immutable Docker image_id (sha256:<64 hex>)
    facts: Mapping[str, Any],  # Immutable container facts to persist on disk
    *,
    cache_root: Path | None = None,  # Optional override for the inventory cache root directory
) -> Path:  # Path to the atomically persisted 0o600 cache file
    """Persist immutable container facts via an ``O_EXCL | O_NOFOLLOW`` ``0o600`` temp file and atomic rename."""
    cache_file = inventory_cache_path(image_id, cache_root=cache_root)
    normalized = _normalize_facts(facts)
    encoded = (json.dumps(normalized, indent=2, sort_keys=True) + "\n").encode("utf-8")
    dir_fd = _open_cache_dir_nofollow(cache_file.parent, create=True)
    assert dir_fd is not None
    tmp_name = f".{cache_file.name}.{uuid.uuid4().hex[:10]}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(tmp_name, flags, 0o600, dir_fd=dir_fd)
        try:
            view = memoryview(encoded)
            written = 0
            while written < len(view):
                n = os.write(fd, view[written:])
                if n <= 0:  # pragma: no cover - defensive short-write guard
                    raise OSError("short write")
                written += n
            os.fchmod(fd, 0o600)
        finally:
            os.close(fd)
        try:
            os.replace(tmp_name, cache_file.name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        except BaseException:  # pragma: no cover - defensive cleanup on replace error
            with contextlib.suppress(OSError):
                os.unlink(tmp_name, dir_fd=dir_fd)
            raise
    finally:
        os.close(dir_fd)
    return cache_file


def build_docker_inventory_probe_command(
    image_id: str,  # Resolved immutable Docker image_id (sha256:<64 hex>)
    *,
    user: str | None = None,  # Numeric uid:gid for --user (defaults to host uid:gid)
    mode: str = "lenient",  # Evidence mode ("strict" rejects 0:0 root user)
    docker_bin: str = "docker",  # Path to the docker CLI binary
) -> list[str]:  # Hardened offline docker run argv for container inventory inspection
    """Build the hardened offline ``docker run`` command inspecting an immutable ``image_id``."""
    clean_id, _ = _validate_image_id(image_id)
    clean_user = _validate_probe_user(user, mode=mode)
    return [
        docker_bin,
        "run",
        "--rm",
        "--pull=never",
        "--network=none",
        "--read-only",
        "--entrypoint",
        "/bin/sh",
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,size=16m",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges:true",
        "--pids-limit=64",
        "--memory=256m",
        f"--user={clean_user}",
        clean_id,
        "-c",
        _DOCKER_PROBE_SHELL,
    ]


def _run_bounded_command(
    argv: Sequence[str],
    *,
    timeout: float,
    max_output_bytes: int,
) -> tuple[int, bytes, bytes]:
    """Run ``argv`` enforcing wall-clock timeout and a streaming stdout+stderr byte ceiling."""
    proc = subprocess.Popen(
        list(argv),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    assert proc.stdout is not None and proc.stderr is not None
    sel = selectors.DefaultSelector()
    sel.register(proc.stdout, selectors.EVENT_READ, data="out")
    sel.register(proc.stderr, selectors.EVENT_READ, data="err")
    out_chunks: list[bytes] = []
    err_chunks: list[bytes] = []
    total_bytes = 0
    deadline = time.monotonic() + max(0.1, float(timeout))

    def _kill_group() -> None:
        """Terminate the probe subprocess group on timeout or oversized output."""
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(proc.pid, signal.SIGKILL)
        with contextlib.suppress(Exception):
            proc.wait(timeout=2.0)

    try:
        while sel.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                _kill_group()
                raise ProvrunError(f"runtime inventory probe timed out after {timeout}s")
            events = sel.select(timeout=min(0.1, remaining))
            if not events:
                continue
            for key, _ in events:
                fh = key.fileobj
                chunk = os.read(fh.fileno(), 65_536)  # type: ignore[union-attr]
                if not chunk:
                    sel.unregister(fh)
                    continue
                total_bytes += len(chunk)
                if total_bytes > max_output_bytes:
                    _kill_group()
                    raise ProvrunError(f"runtime inventory probe output exceeded {max_output_bytes} bytes")
                if key.data == "out":
                    out_chunks.append(chunk)
                else:
                    err_chunks.append(chunk)
        remaining = max(0.05, deadline - time.monotonic())
        try:
            rc = proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired:  # pragma: no cover - EOF before exit timeout race
            _kill_group()
            raise ProvrunError(f"runtime inventory probe timed out after {timeout}s") from None
    except BaseException:
        if proc.poll() is None:  # pragma: no cover - defensive cleanup on interrupt
            _kill_group()
        raise
    finally:
        sel.close()
        with contextlib.suppress(OSError):
            proc.stdout.close()
        with contextlib.suppress(OSError):
            proc.stderr.close()
    return rc, b"".join(out_chunks), b"".join(err_chunks)


def inspect_docker_image_facts(
    image_id: str,  # Resolved immutable Docker image_id (sha256:<64 hex>)
    *,
    user: str | None = None,  # Numeric uid:gid for the probe container (defaults to host uid:gid)
    mode: str = "lenient",  # Evidence mode ("strict" rejects 0:0 root user)
    docker_bin: str | None = None,  # Optional explicit path to the docker CLI binary
    cache_root: Path | None = None,  # Optional override for the inventory cache root directory
    timeout: float = DEFAULT_PROBE_TIMEOUT_SECONDS,  # Probe wall-clock timeout in seconds
    max_output_bytes: int = MAX_PROBE_OUTPUT_BYTES,  # Streaming stdout+stderr ceiling in bytes
) -> dict[str, Any]:  # Normalized immutable container facts dict
    """Return cached or freshly probed immutable runtime facts for an immutable Docker ``image_id``."""
    clean_id, _ = _validate_image_id(image_id)
    _validate_probe_user(user, mode=mode)
    cached = read_cached_docker_facts(clean_id, cache_root=cache_root)
    if cached is not None:
        return cached
    binary = docker_bin or shutil.which("docker") or "docker"
    argv = build_docker_inventory_probe_command(clean_id, user=user, mode=mode, docker_bin=binary)
    rc, out_b, err_b = _run_bounded_command(argv, timeout=timeout, max_output_bytes=max_output_bytes)
    if rc != 0:
        detail = (err_b or out_b).decode("utf-8", errors="replace").strip()
        raise _ProbeExecutionError(f"docker runtime inventory probe failed (exit {rc}): {detail or 'no output'}")
    try:
        parsed = json.loads(out_b.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise _ProbeExecutionError(f"docker runtime inventory probe returned invalid JSON: {exc}") from None
    if not isinstance(parsed, Mapping):
        raise _ProbeExecutionError("docker runtime inventory probe must return a JSON object")
    facts = _normalize_facts(parsed)
    write_cached_docker_facts(clean_id, facts, cache_root=cache_root)
    return facts


def collect_docker_inventory_facts(
    image_id: str,  # Resolved immutable Docker image_id (sha256:<64 hex>)
    *,
    user: str | None = None,  # Numeric uid:gid for the probe container (defaults to host uid:gid)
    mode: str = "lenient",  # Evidence mode ("strict" rejects 0:0 root user)
    docker_bin: str | None = None,  # Optional explicit path to the docker CLI binary
    cache_root: Path | None = None,  # Optional override for the inventory cache root directory
    fallback_os: str = "linux",  # Fallback OS when a minimal/distroless image lacks /bin/sh
    fallback_arch: str = "",  # Fallback architecture when a minimal/distroless image lacks /bin/sh
    timeout: float = DEFAULT_PROBE_TIMEOUT_SECONDS,  # Probe wall-clock timeout in seconds
    max_output_bytes: int = MAX_PROBE_OUTPUT_BYTES,  # Streaming stdout+stderr ceiling in bytes
) -> dict[str, Any]:  # Normalized container facts dict (uncached fallback only on probe subprocess error)
    """Collect Docker container runtime facts, falling back only if the container lacks a runnable shell."""
    try:
        return inspect_docker_image_facts(
            image_id,
            user=user,
            mode=mode,
            docker_bin=docker_bin,
            cache_root=cache_root,
            timeout=timeout,
            max_output_bytes=max_output_bytes,
        )
    except _ProbeExecutionError:
        return _normalize_facts(
            {
                "os": fallback_os or "linux",
                "arch": fallback_arch or "",
                "interpreters": {"python3": None, "bash": None, "node": None},
                "packages": [],
                "path_executables": [],
            }
        )


def _probe_binary_version(cmd: Sequence[str], *, timeout: float = 3.0) -> str | None:
    """Return the first line of version output for ``cmd`` when present on PATH."""
    binary = shutil.which(cmd[0])
    if not binary:
        return None
    try:
        proc = subprocess.run([binary, *cmd[1:]], capture_output=True, text=True, timeout=timeout, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    lines = (proc.stdout or proc.stderr or "").strip().splitlines()
    return lines[0].strip() if lines else None


def _scan_path_executables(path_env: str | None = None) -> list[str]:
    """Collect sorted unique executable basenames visible on ``PATH``."""
    raw = os.environ.get("PATH", "") if path_env is None else path_env
    exes: set[str] = set()
    for folder in raw.split(os.pathsep):
        if not folder or not os.path.isdir(folder):
            continue
        try:
            with os.scandir(folder) as it:
                for entry in it:
                    with contextlib.suppress(OSError):
                        if entry.is_file() and os.access(entry.path, os.X_OK):
                            safe_name = entry.name.encode("utf-8", "surrogateescape").decode("utf-8", "replace")
                            exes.add(safe_name)
        except OSError:
            continue
    return sorted(exes)[:_MAX_PATH_EXECUTABLES]


def inspect_local_runtime_facts(
    *,
    venv_dir: Path | None = None,  # Optional cached uv virtualenv whose Python packages should be recorded
    python_executable: Path | None = None,  # Optional explicit Python interpreter path
    path_env: str | None = None,  # Optional PATH string to inspect for visible executables
    timeout: float = DEFAULT_PROBE_TIMEOUT_SECONDS,  # Timeout when probing a separate venv interpreter
) -> dict[str, Any]:  # Normalized local runtime facts dict
    """Collect OS, architecture, interpreter versions, Python packages, and ``PATH`` executables locally."""
    py_bin = (
        (venv_dir / "bin" / "python")
        if venv_dir is not None
        else (Path(python_executable) if python_executable is not None else Path(sys.executable))
    )
    same_interpreter = False
    with contextlib.suppress(OSError):
        same_interpreter = py_bin.resolve() == Path(sys.executable).resolve() and venv_dir is None

    if not same_interpreter and py_bin.exists():
        rc, out_b, _ = _run_bounded_command(
            [str(py_bin), "-c", _PYTHON_PROBE_SNIPPET],
            timeout=timeout,
            max_output_bytes=MAX_PROBE_OUTPUT_BYTES,
        )
        if rc == 0 and out_b.strip():
            with contextlib.suppress(UnicodeDecodeError, ValueError):
                parsed = json.loads(out_b.decode("utf-8"))
                if isinstance(parsed, Mapping):
                    facts = _normalize_facts(parsed)
                    if path_env is not None:
                        facts["path_executables"] = _scan_path_executables(path_env)
                    return facts

    pkgs: list[dict[str, str]] = []
    for dist in importlib.metadata.distributions():
        meta = dist.metadata
        if meta is None:
            continue
        name = (meta.get("Name") or "").strip()
        ver = (meta.get("Version") or "").strip()
        if name:
            pkgs.append({"ecosystem": "python", "name": name, "version": ver})
    return _normalize_facts(
        {
            "os": platform.system().lower() or "linux",
            "arch": platform.machine().lower() or "",
            "interpreters": {
                "python3": platform.python_version(),
                "bash": _probe_binary_version(["bash", "--version"]),
                "node": _probe_binary_version(["node", "--version"]),
            },
            "packages": pkgs,
            "path_executables": _scan_path_executables(path_env),
        }
    )


def image_inventory_section(
    *,
    uri: str | None = None,  # Catalog image:// URI or raw OCI reference
    digest: str | None = None,  # Pinned sha256 digest when available
    image_id: str | None = None,  # Resolved immutable Docker image_id
    image_manifest: Any = None,  # Optional provcat ImageManifest providing lineage fields
) -> dict[str, Any]:  # Frozen schema-v1 ``image`` section
    """Build the fresh per-run ``image`` section of ``runtime_inventory.json``."""
    lineage_obj = getattr(image_manifest, "lineage", None) if image_manifest is not None else None
    lineage = {
        "source_code": getattr(lineage_obj, "source_code", None),
        "dockerfile": getattr(lineage_obj, "dockerfile", None),
        "lockfile_sha256": getattr(lineage_obj, "lockfile_sha256", None),
        "base_image": getattr(lineage_obj, "base_image", None),
    }
    eff_uri = uri
    if eff_uri is None and image_manifest is not None:
        eff_uri = getattr(image_manifest, "pinned_uri", None) or getattr(image_manifest, "uri", None)
    eff_digest = digest
    if eff_digest is None and image_manifest is not None:
        eff_digest = getattr(image_manifest, "digest", None)
    return {
        "uri": eff_uri,
        "digest": eff_digest,
        "image_id": image_id,
        "lineage": lineage,
    }


def code_pkg_inventory_section(
    code_manifest: Any = None,  # Optional provrun CodeManifest
) -> dict[str, Any] | None:  # Frozen schema-v1 ``code_pkg`` section, or None when absent
    """Build the fresh per-run ``code_pkg`` section of ``runtime_inventory.json``."""
    if code_manifest is None:
        return None
    local_uv = getattr(code_manifest, "local_uv", None)
    lockfile = getattr(local_uv, "lockfile", None) if local_uv is not None else None
    return {
        "uri": getattr(code_manifest, "pinned_uri", None) or getattr(code_manifest, "uri", None) or None,
        "sha256": getattr(code_manifest, "sha256", None) or None,
        "lockfile": lockfile or None,
    }


def build_runtime_inventory(
    *,
    runtime_kind: str,  # Effective runtime kind ("docker", "bwrap", "sandbox_exec", or "none")
    facts: Mapping[str, Any],  # Immutable runtime facts (os, arch, interpreters, packages, path_executables)
    image: Mapping[str, Any] | None = None,  # Optional fresh per-run image metadata block
    code_pkg: Mapping[str, Any] | None = None,  # Optional fresh per-run code+pkg metadata block
    tools_manifest: Mapping[str, Any] | None = None,  # Optional staged /tools summary, or None when absent
) -> tuple[dict[str, Any], str]:  # (runtime_inventory_dict, canonical_sha256)
    """Assemble a schema-v1 ``runtime_inventory.json`` payload and return it with its canonical SHA-256."""
    norm_facts = _normalize_facts(facts)
    inventory: dict[str, Any] = {
        "schema_version": RUNTIME_INVENTORY_SCHEMA_VERSION,
        "runtime_kind": runtime_kind.strip().lower(),
        "image": dict(image) if image is not None else None,
        "code_pkg": dict(code_pkg) if code_pkg is not None else None,
        "os": norm_facts["os"],
        "arch": norm_facts["arch"],
        "interpreters": norm_facts["interpreters"],
        "packages": norm_facts["packages"],
        "path_executables": norm_facts["path_executables"],
        "tools_manifest": dict(tools_manifest) if tools_manifest is not None else None,
        "scanners": [],
    }
    digest = sha256_bytes(_canonical(inventory).encode("utf-8"))
    return inventory, digest
