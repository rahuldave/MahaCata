"""Persistent zero-credential sandbox execution for Code Mode turns.

``CodeSandboxSession`` implements the narrow ``CodeRunner`` protocol over
MahaCata's existing Linux ``bwrap``, macOS ``sandbox-exec``, and hardened
local Docker isolation drivers. Every turn executes under an ``asyncio.Lock``
with host-authoritative ``code_turn_id`` attribution on ``BrokerGatewaySession``,
bounded stdout/stderr streaming, and ``O_NOFOLLOW`` / ``O_EXCL`` tamper-isolated
logging into ``/scratch/turns/``.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import math
import os
import re
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from .docker_orchestrator import (
    DOCKER_SIDECAR_ALIAS,
    DOCKER_SIDECAR_PORT,
    _chmod_tree_no_symlinks,
    _create_internal_network,
    _force_remove_container,
    _remove_internal_network,
    _safe_container_name,
    _safe_sidecar_name,
    _start_and_wait_sidecar,
    _validate_container_user,
    build_docker_run_command,
    build_docker_sidecar_command,
    probe_docker,
)
from .errors import EXIT_CODE_PAUSED, ProvrunError, RunSettingError
from .mcp_cli import PID1_WAIT_BIN_NAME, TURN_EXEC_BIN_NAME, stage_tools_root
from .worker_protocol import verify_host_pause_exit
from .sandbox_uv import (
    TcpToUdsRelay,
    build_bwrap_command,
    build_sandbox_exec_command,
    probe_bwrap,
    probe_sandbox_exec,
)

if TYPE_CHECKING:
    from provevi import ProfilePolicy

    from .spec import RunSpec

__all__ = [
    "DEFAULT_CODE_MODE_INLINE_BYTES",
    "DEFAULT_CODE_MODE_MAX_OUTPUT_BYTES",
    "DEFAULT_CODE_MODE_MAX_TURNS",
    "DEFAULT_CODE_MODE_TURN_TIMEOUT_S",
    "VALID_CODE_LANGS",
    "CodeRunner",
    "CodeSandboxSession",
    "CodeTurnResult",
    "format_inline_turn_output",
]

VALID_CODE_LANGS: tuple[str, ...] = ("python", "bash")
DEFAULT_CODE_MODE_MAX_TURNS: int = 16
DEFAULT_CODE_MODE_TURN_TIMEOUT_S: float = 60.0
DEFAULT_CODE_MODE_INLINE_BYTES: int = 4096
DEFAULT_CODE_MODE_MAX_OUTPUT_BYTES: int = 16_777_216

_TURN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_STREAM_CHUNK_BYTES = 16_384
_HOST_TIMEOUT_GRACE_S = 5.0
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_O_DIRECTORY = getattr(os, "O_DIRECTORY", 0)


@dataclass(frozen=True)
class CodeTurnResult:
    """Tamper-isolated execution record returned for one Code Mode turn."""

    turn_id: str  # Unique turn identifier (for example "turn_1")
    turn_index: int  # 1-based sequential turn number within the session
    lang: str  # Turn language ("python" or "bash")
    exit_code: int  # Process exit code (negative for signals, 124 on timeout)
    timed_out: bool  # True when the turn exceeded its wall-clock timeout
    duration_ms: float  # Wall-clock execution time in milliseconds
    stdout: str  # Captured UTF-8 stdout (bounded by max_turn_output_bytes)
    stderr: str  # Captured UTF-8 stderr (bounded by max_turn_output_bytes)
    stdout_bytes: int  # Total stdout bytes observed from the process pipe
    stderr_bytes: int  # Total stderr bytes observed from the process pipe
    stdout_lines: int  # Number of lines in captured stdout
    stderr_lines: int  # Number of lines in captured stderr
    script_sha256: str  # SHA-256 hex digest of the host-written turn script bytes
    stdout_sha256: str  # SHA-256 hex digest of the captured stdout bytes
    stderr_sha256: str  # SHA-256 hex digest of the captured stderr bytes
    stdout_path: str | None  # Sandbox path to persisted stdout file, or None if refused
    stderr_path: str | None  # Sandbox path to persisted stderr file, or None if refused
    truncated_output: bool  # True when raw stdout+stderr exceeded max_turn_output_bytes
    truncated_inline: bool  # True when combined output exceeded inline_stdout_bytes
    inline_output: str  # Bounded output summary returned directly to the LLM
    container_recycled: bool = False  # True when Docker recycled the container after this turn
    warnings: tuple[str, ...] = ()  # Non-fatal host tamper or cleanup warnings
    paused: bool = False  # True when exit code 75 was verified against an active host provrun_waits row
    wait_id: str | None = None  # Active wait_id when paused is True
    wait_key: str | None = None  # Active wait_key when paused is True
    wait_kind: str | None = None  # Active wait kind when paused is True


@runtime_checkable
class CodeRunner(Protocol):
    """Narrow execution seam supporting sandboxed processes now and alternative runners later."""

    def __init__(self) -> None:  # Nothing; structural protocol interface
        """Structural protocol initializer."""
        ...

    async def start(self) -> None:  # Nothing; prepares sandbox runtime before turn 1
        """Prepare the underlying sandbox runtime for turn execution."""
        ...

    async def execute(
        self,
        turn_id: str,  # Unique turn identifier stamped on BrokerGateway observed calls
        code: str,  # Script source text to run inside the sandbox
        lang: str = "python",  # Script language ("python" or "bash")
        *,
        timeout_s: float | None = None,  # Optional per-turn wall-clock timeout override
    ) -> CodeTurnResult:  # Tamper-isolated execution record with bounded inline output
        """Execute one turn inside the sandbox and return its hashed result."""
        ...

    async def close(self) -> None:  # Nothing; releases sandbox resources
        """Tear down all runtime resources created by ``start()``."""
        ...


def _configured_broker_max_response_bytes() -> str | None:
    """Return host PROVRUN_BROKER_MAX_RESPONSE_BYTES when set to a positive integer."""
    raw = os.environ.get("PROVRUN_BROKER_MAX_RESPONSE_BYTES", "").strip()
    if not raw:
        return None
    try:
        val = int(raw)
    except ValueError:
        return None
    return str(val) if val > 0 else None


def _count_lines(text: str) -> int:
    """Return the line count of text (0 for empty string)."""
    return len(text.splitlines()) if text else 0


def _slice_utf8_prefix(text: str, max_bytes: int) -> str:
    """Return the longest UTF-8 prefix of text whose encoded size is <= max_bytes."""
    if max_bytes <= 0 or not text:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    return raw[:max_bytes].decode("utf-8", errors="ignore")


def _slice_utf8_suffix(text: str, max_bytes: int) -> str:
    """Return the longest UTF-8 suffix of text whose encoded size is <= max_bytes."""
    if max_bytes <= 0 or not text:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    return raw[-max_bytes:].decode("utf-8", errors="ignore")


def _head_tail_preview(text: str, budget_bytes: int) -> str:
    """Return a bounded head+tail slice of text strictly fitting within budget_bytes UTF-8 bytes."""
    if budget_bytes <= 0 or not text:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= budget_bytes:
        return text
    marker = "\n... [truncated; read full file in /scratch/turns] ...\n"
    marker_bytes = len(marker.encode("utf-8"))
    if budget_bytes < marker_bytes + 16:
        return _slice_utf8_prefix(text, budget_bytes)
    avail = budget_bytes - marker_bytes
    head_bytes = avail // 2
    tail_bytes = avail - head_bytes
    return f"{_slice_utf8_prefix(text, head_bytes)}{marker}{_slice_utf8_suffix(text, tail_bytes)}"


def format_inline_turn_output(
    *,
    exit_code: int,  # Process exit code
    timed_out: bool,  # Whether the turn hit its wall-clock timeout
    stdout: str,  # Captured stdout text
    stderr: str,  # Captured stderr text
    stdout_bytes: int,  # Total stdout bytes observed
    stderr_bytes: int,  # Total stderr bytes observed
    stdout_path: str | None,  # Sandbox path to full stdout file
    stderr_path: str | None,  # Sandbox path to full stderr file
    inline_cap_bytes: int,  # Maximum combined inline bytes before switching to head+tail preview
    truncated_output: bool,  # True when raw pipe output hit max_turn_output_bytes
) -> tuple[str, bool]:  # (formatted_inline_text, truncated_inline)
    """Format turn output for the LLM, returning full text under the cap or a bounded head+tail preview.

    When output is truncated, the metadata header and ``/scratch/turns`` pointers are always preserved
    even if ``inline_cap_bytes`` is smaller than the metadata block (in which case previews are omitted).
    """
    combined_bytes = stdout_bytes + stderr_bytes
    header_parts = [f"exit_code={exit_code}"]
    if timed_out:
        header_parts.append("timed_out=true")
    if truncated_output:
        header_parts.append("capture_truncated=true")
    header = " ".join(header_parts)

    if combined_bytes <= inline_cap_bytes and not truncated_output:
        sections = [header]
        if stdout:
            sections.append(f"--- stdout ---\n{stdout}")
        if stderr:
            sections.append(f"--- stderr ---\n{stderr}")
        full_text = "\n".join(sections)
        if len(full_text.encode("utf-8")) <= inline_cap_bytes or not (stdout or stderr):
            return full_text, False

    stdout_lines = _count_lines(stdout)
    stderr_lines = _count_lines(stderr)
    meta_lines = [
        header,
        f"stdout: {stdout_bytes} bytes ({stdout_lines} lines)" + (f" -> {stdout_path}" if stdout_path else ""),
        f"stderr: {stderr_bytes} bytes ({stderr_lines} lines)" + (f" -> {stderr_path}" if stderr_path else ""),
    ]
    meta_block = "\n".join(meta_lines)
    meta_bytes = len(meta_block.encode("utf-8"))
    if inline_cap_bytes <= meta_bytes:
        return meta_block, True
    sections = [meta_block]
    if stdout and stderr:
        labels_bytes = len("\n--- stdout preview ---\n".encode("utf-8")) + len(
            "\n--- stderr preview ---\n".encode("utf-8")
        )
        rem_budget = max(0, inline_cap_bytes - meta_bytes - labels_bytes)
        if rem_budget > 0:
            out_budget = (rem_budget * 2) // 3
            err_budget = rem_budget - out_budget
            if out_budget > 0:
                sections.append(f"--- stdout preview ---\n{_head_tail_preview(stdout, out_budget)}")
            if err_budget > 0:
                sections.append(f"--- stderr preview ---\n{_head_tail_preview(stderr, err_budget)}")
    elif stdout:
        label_bytes = len("\n--- stdout preview ---\n".encode("utf-8"))
        rem_budget = max(0, inline_cap_bytes - meta_bytes - label_bytes)
        if rem_budget > 0:
            sections.append(f"--- stdout preview ---\n{_head_tail_preview(stdout, rem_budget)}")
    elif stderr:
        label_bytes = len("\n--- stderr preview ---\n".encode("utf-8"))
        rem_budget = max(0, inline_cap_bytes - meta_bytes - label_bytes)
        if rem_budget > 0:
            sections.append(f"--- stderr preview ---\n{_head_tail_preview(stderr, rem_budget)}")
    return "\n".join(sections), True


def _write_exact_fd(fd: int, data: bytes) -> None:
    """Write all bytes in data to an open file descriptor."""
    view = memoryview(data)
    written = 0
    while written < len(view):
        n = os.write(fd, view[written:])
        if n <= 0:  # pragma: no cover - defensive short-write guard
            raise OSError("short write")
        written += n


def _write_scratch_turn_file_nofollow(
    scratch_dir: Path,
    filename: str,
    data: bytes,
    *,
    uid_differs: bool,
) -> tuple[bool, str | None]:
    """Safely write ``<scratch_dir>/turns/<filename>`` using O_DIRECTORY|O_NOFOLLOW and O_CREAT|O_EXCL|O_NOFOLLOW.

    Returns ``(ok, warning_or_None)``. Refuses to write through any symlink, FIFO, or pre-existing file.
    """
    dir_flags = os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW
    try:
        scratch_fd = os.open(str(scratch_dir), dir_flags)
    except OSError as exc:
        return False, f"cannot open scratch_dir safely for {filename}: {exc}"
    try:
        turns_mode = 0o755 if uid_differs else 0o700
        with contextlib.suppress(FileExistsError):
            os.mkdir("turns", turns_mode, dir_fd=scratch_fd)
        try:
            turns_fd = os.open("turns", dir_flags, dir_fd=scratch_fd)
        except OSError as exc:
            return False, f"refused to write {filename} through non-directory or symlink /scratch/turns: {exc}"
        try:
            st_dir = os.fstat(turns_fd)
            if not stat.S_ISDIR(st_dir.st_mode):  # pragma: no cover - O_DIRECTORY guarantees directory
                return False, f"refused to write {filename}: /scratch/turns is not a directory"
            file_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW
            try:
                fd = os.open(filename, file_flags, 0o600, dir_fd=turns_fd)
            except OSError as exc:
                return False, f"refused to overwrite or follow symlink/FIFO at /scratch/turns/{filename}: {exc}"
            try:
                st_file = os.fstat(fd)
                if not stat.S_ISREG(st_file.st_mode) or st_file.st_nlink != 1:  # pragma: no cover - O_CREAT|O_EXCL
                    with contextlib.suppress(OSError):
                        os.unlink(filename, dir_fd=turns_fd)
                    return False, f"refused to write non-regular file /scratch/turns/{filename}"
                _write_exact_fd(fd, data)
                os.fchmod(fd, 0o444 if uid_differs else 0o600)
            finally:
                os.close(fd)
            return True, None
        finally:
            os.close(turns_fd)
    finally:
        os.close(scratch_fd)


def _snapshot_tree_modes(root: Path) -> list[tuple[Path, int]]:
    """Record existing POSIX permission bits for non-symlink dirs/files under root."""
    saved: list[tuple[Path, int]] = []
    try:
        root_st = os.lstat(root)
    except OSError:
        return saved
    if stat.S_ISLNK(root_st.st_mode) or not stat.S_ISDIR(root_st.st_mode):
        return saved
    saved.append((root, stat.S_IMODE(root_st.st_mode)))
    for cur_dir, dirnames, filenames in os.walk(root, followlinks=False):
        cur_path = Path(cur_dir)
        kept: list[str] = []
        for dname in dirnames:
            dpath = cur_path / dname
            try:
                dst = os.lstat(dpath)
            except OSError:  # pragma: no cover - concurrent unlink race
                continue
            if not stat.S_ISLNK(dst.st_mode) and stat.S_ISDIR(dst.st_mode):
                kept.append(dname)
                saved.append((dpath, stat.S_IMODE(dst.st_mode)))
        dirnames[:] = kept
        for fname in filenames:
            fpath = cur_path / fname
            try:
                fst = os.lstat(fpath)
            except OSError:  # pragma: no cover - concurrent unlink race
                continue
            if not stat.S_ISLNK(fst.st_mode) and stat.S_ISREG(fst.st_mode):
                saved.append((fpath, stat.S_IMODE(fst.st_mode)))
    return saved


def _restore_tree_modes(saved: list[tuple[Path, int]]) -> None:
    """Restore saved POSIX modes without following symlinks (best effort)."""
    for path, mode in reversed(saved):
        try:
            st = os.lstat(path)
        except OSError:  # pragma: no cover - path removed during run
            continue
        if stat.S_ISLNK(st.st_mode):  # pragma: no cover - replaced by symlink during run
            continue
        with contextlib.suppress(OSError):
            os.chmod(path, mode)


def _write_turn_script_nofollow(
    turns_dir: Path,
    filename: str,
    script_bytes: bytes,
    *,
    uid_differs: bool,
) -> Path:
    """Create ``<turns_dir>/<filename>`` via O_CREAT|O_EXCL|O_NOFOLLOW with 0o444 (uid_differs) or 0o400."""
    dir_flags = os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW
    restore_ro = uid_differs
    if restore_ro:
        os.chmod(turns_dir, 0o755)
    try:
        dir_fd = os.open(str(turns_dir), dir_flags)
        try:
            file_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW
            fd = os.open(filename, file_flags, 0o600, dir_fd=dir_fd)
            try:
                _write_exact_fd(fd, script_bytes)
                os.fchmod(fd, 0o444 if uid_differs else 0o400)
            finally:
                os.close(fd)
        finally:
            os.close(dir_fd)
    finally:
        if restore_ro:
            os.chmod(turns_dir, 0o555)
    return turns_dir / filename


async def _read_bounded_stream(
    stream: asyncio.StreamReader | None,
    *,
    budget_state: list[int],  # [remaining_capture_bytes] shared across stdout and stderr
) -> tuple[bytes, int, bool]:  # (captured_bytes, total_bytes_seen, hit_cap)
    """Drain an async subprocess pipe while capping captured bytes in host RAM."""
    if stream is None:  # pragma: no cover - subprocess always opened with PIPE
        return b"", 0, False
    chunks: list[bytes] = []
    total_seen = 0
    hit_cap = False
    while True:
        piece = await stream.read(_STREAM_CHUNK_BYTES)
        if not piece:
            break
        total_seen += len(piece)
        rem = budget_state[0]
        if rem > 0:
            take = min(len(piece), rem)
            chunks.append(piece[:take])
            budget_state[0] -= take
            if take < len(piece):
                hit_cap = True
        else:
            hit_cap = True
    return b"".join(chunks), total_seen, hit_cap


def _docker_top_pid_count(docker_bin: str, container_name: str) -> int | None:
    """Return the number of running PIDs inside ``container_name`` via ``docker top``, or None on failure."""
    try:
        proc = subprocess.run(
            [docker_bin, "top", container_name, "-o", "pid"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    lines = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()]
    if not lines or lines[0].upper() != "PID":
        return None
    return len(lines) - 1


def _parse_uid_gid(user: str) -> tuple[int, int]:
    """Parse a validated numeric ``uid:gid`` string into integers."""
    uid_s, gid_s = user.split(":", 1)
    return int(uid_s), int(gid_s)


class CodeSandboxSession:
    """Persistent zero-credential sandbox session for Code Mode turns.

    Supports three isolation drivers:
    - ``"docker"``: one detached container running ``/tools/bin/provrun-pid1-wait`` on an
      ``--internal`` network with Stage 1 proxy sidecar, per-turn ``docker exec`` via
      ``provrun-turn-exec``, and out-of-band ``docker top`` leak detection with container recycle.
    - ``"bwrap"``: fresh Linux ``bwrap --unshare-user --unshare-net --unshare-pid`` per turn
      over persistent host ``/scratch``, ``/workspace``, and ``/output`` mounts.
    - ``"sandbox_exec"``: fresh macOS Seatbelt ``sandbox-exec`` per turn with a host
      ``TcpToUdsRelay`` bound to a single localhost port.
    """

    def __init__(
        self,
        run: RunSpec,  # Staged RunSpec holding /input, /output, /scratch, /tools, and broker coordinates
        *,
        runtime_kind: str,  # Isolation driver: "docker", "bwrap", or "sandbox_exec"
        policy: ProfilePolicy | None = None,  # Compiled ProfilePolicy providing Code Mode caps
        broker_session: Any = None,  # Optional host BrokerGatewaySession for authoritative code_turn_id stamping
        docker_bin: str | None = None,  # Optional override for docker CLI path
        bwrap_bin: str | None = None,  # Optional override for bwrap CLI path
        sandbox_exec_bin: str | None = None,  # Optional override for sandbox-exec CLI path
        python_executable: Path | None = None,  # Host Python interpreter for local bwrap/sandbox_exec turns
        venv_dir: Path | None = None,  # Optional cached uv virtualenv for code+pkg:// Code Mode runs
        image: str | None = None,  # Resolved OCI image ref or image_id (required when runtime_kind == "docker")
        user: str | None = None,  # Optional numeric uid:gid for Docker mode
        mode: str = "lenient",  # Evidence mode ("strict" or "lenient")
        memory_limit: str | None = "512m",  # Docker container --memory cap
        cpu_limit: str | None = None,  # Optional Docker container --cpus cap
        pids_limit: int = 128,  # Docker container --pids-limit cap
        sidecar_image: str | None = None,  # Optional explicit image for the Docker proxy sidecar
        pull_policy: str | None = None,  # Optional Docker --pull policy ("never", "missing", "always")
        execution_store: Any = None,  # Optional ExecutionStore verifying exit-75 pauses
        attempt_id: str | None = None,  # Optional active attempt ID verified on exit-75 pauses
        fencing_epoch: int | None = None,  # Optional active fencing epoch verified on exit-75 pauses
    ) -> None:
        clean_rt = runtime_kind.strip().lower()
        if clean_rt not in ("docker", "bwrap", "sandbox_exec"):
            raise RunSettingError(
                f"CodeSandboxSession runtime_kind must be 'docker', 'bwrap', or 'sandbox_exec', got {runtime_kind!r}"
            )
        if clean_rt == "docker" and not (isinstance(image, str) and image.strip()):
            raise RunSettingError("CodeSandboxSession runtime_kind='docker' requires a resolved container image")
        self.run = run
        self.runtime_kind = clean_rt
        self.policy = policy
        self._broker_session = broker_session
        self._docker_bin = docker_bin
        self._bwrap_bin = bwrap_bin
        self._sandbox_exec_bin = sandbox_exec_bin
        self._python_executable = (python_executable or Path(sys.executable)).resolve()
        self._venv_dir = venv_dir
        self._image = image.strip() if isinstance(image, str) else None
        self._user_arg = user
        self._mode = mode
        self._memory_limit = memory_limit
        self._cpu_limit = cpu_limit
        self._pids_limit = pids_limit
        self._sidecar_image = sidecar_image
        self._pull_policy = pull_policy
        self._execution_store = execution_store
        self._attempt_id = attempt_id
        self._fencing_epoch = fencing_epoch

        self.max_turns: int = policy.code_mode_max_turns if policy is not None else DEFAULT_CODE_MODE_MAX_TURNS
        self.default_timeout_s: float = (
            policy.code_mode_turn_timeout_s if policy is not None else DEFAULT_CODE_MODE_TURN_TIMEOUT_S
        )
        self.inline_stdout_bytes: int = (
            policy.code_mode_inline_stdout_bytes if policy is not None else DEFAULT_CODE_MODE_INLINE_BYTES
        )
        self.max_turn_output_bytes: int = (
            policy.code_mode_max_turn_output_bytes if policy is not None else DEFAULT_CODE_MODE_MAX_OUTPUT_BYTES
        )

        self._lock = asyncio.Lock()
        self._state_lock = threading.Lock()
        self._started = False
        self._closed = False
        self._aborted = False
        self._turn_counter = 0
        self._used_turn_ids: set[str] = set()

        self._turns_parent_tmp: tempfile.TemporaryDirectory[str] | None = None
        self._turns_dir: Path | None = None
        self._broker_tok_tmp: tempfile.TemporaryDirectory[str] | None = None
        self._broker_tok_file: Path | None = None
        self._tools_tmp: tempfile.TemporaryDirectory[str] | None = None
        self._eff_tools_dir: Path | None = None
        self._seatbelt_relay: TcpToUdsRelay | None = None
        self._seatbelt_tcp_port: int | None = None

        # Docker runtime state
        self._resolved_docker_bin: str | None = None
        self._resolved_bwrap_bin: str | None = None
        self._resolved_sandbox_exec_bin: str | None = None
        self._docker_user: str = f"{os.getuid()}:{os.getgid()}"
        self._uid_differs: bool = False
        self._saved_modes: list[tuple[Path, int]] = []
        self._internal_net: str | None = None
        self._sidecar_name: str | None = None
        self._container_name: str | None = None
        self._pending_containers: set[str] = set()
        self._container_gen: int = 0
        self._docker_broker_url: str | None = None

    @property
    def turn_count(self) -> int:  # Number of turns executed so far in this session
        """Return the number of turns executed in this session."""
        return self._turn_counter

    def reserve_turn_ids(
        self,
        turn_ids: Iterable[str],  # Restored turn identifiers (for example "turn_1") already present in /scratch/turns/
    ) -> None:
        """Reserve restored turn identifiers so resumed turns do not collide with prior ``O_EXCL`` turn logs.

        Identifiers matching the turn-ID pattern are added; other entries are ignored.
        """
        for raw_tid in turn_ids:
            if isinstance(raw_tid, str) and _TURN_ID_RE.fullmatch(raw_tid):
                self._used_turn_ids.add(raw_tid)

    @property
    def container_name(self) -> str | None:  # Active Docker container name, or None outside Docker mode
        """Return the active Docker container name when running in Docker mode."""
        return self._container_name

    @property
    def uid_differs(self) -> bool:  # True when the Docker container UID or GID differs from the host process
        """Return whether the active Docker sandbox runs under a different UID or GID than the host."""
        return self._uid_differs

    def _prepare_host_dirs_and_token(self) -> None:
        """Create host temp directories for turn scripts, broker token file, and /scratch/turns/."""
        self._turns_parent_tmp = tempfile.TemporaryDirectory(prefix="mahacata-turns-")
        os.chmod(self._turns_parent_tmp.name, 0o700)
        self._turns_dir = Path(self._turns_parent_tmp.name) / "turns"
        self._turns_dir.mkdir(mode=0o755 if self._uid_differs else 0o700)
        if self._uid_differs:
            os.chmod(self._turns_dir, 0o555)

        # Pre-create and verify <scratch_dir>/turns/ safely via O_DIRECTORY | O_NOFOLLOW
        dir_flags = os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW
        turns_mode = 0o755 if self._uid_differs else 0o700
        s_fd = os.open(str(self.run.scratch_dir), dir_flags)
        try:
            with contextlib.suppress(FileExistsError):
                os.mkdir("turns", turns_mode, dir_fd=s_fd)
            try:
                t_fd = os.open("turns", dir_flags, dir_fd=s_fd)
            except OSError as exc:
                raise ProvrunError(
                    f"refusing to use non-directory or symlink /scratch/turns in {self.run.scratch_dir}: {exc}"
                ) from exc
            try:
                os.fchmod(t_fd, turns_mode)
            finally:
                os.close(t_fd)
        finally:
            os.close(s_fd)

        # Ensure /tools root is staged if caller did not pre-stage it
        if self.run.tools_dir is not None:
            self._eff_tools_dir = self.run.tools_dir
        else:
            self._tools_tmp = tempfile.TemporaryDirectory(prefix="mahacata-cm-tools-")
            staged_root, _ = stage_tools_root(
                Path(self._tools_tmp.name) / "tools",
                tool_index=self.run.tool_index,
                python_executable=None if self.runtime_kind == "docker" else str(self._python_executable),
            )
            self._eff_tools_dir = staged_root

        # Create broker token file with strict permissions (never on argv or Config.Env)
        if self.run.broker_token:
            self._broker_tok_tmp = tempfile.TemporaryDirectory(prefix="mahacata-tok-")
            os.chmod(self._broker_tok_tmp.name, 0o700)
            tok_name = f"broker-{secrets.token_hex(16)}.token" if self.runtime_kind == "docker" else "broker.token"
            tok_file = Path(self._broker_tok_tmp.name) / tok_name
            tok_mode = 0o444 if self._uid_differs else 0o400
            fd = os.open(str(tok_file), os.O_WRONLY | os.O_CREAT | os.O_EXCL, tok_mode)
            try:
                _write_exact_fd(fd, self.run.broker_token.encode("utf-8"))
                os.fchmod(fd, tok_mode)
            finally:
                os.close(fd)
            self._broker_tok_file = tok_file

    def _start_docker_container(self) -> None:
        """Start one detached hardened Docker container running ``/tools/bin/provrun-pid1-wait``."""
        assert self._resolved_docker_bin is not None
        assert self._image is not None
        assert self._turns_dir is not None
        assert self._eff_tools_dir is not None
        docker_bin = self._resolved_docker_bin
        eff_exec_id = self.run.execution_id or f"run-{self.run.run_id}"
        base_name = _safe_container_name(eff_exec_id, self.run.run_id)
        with self._state_lock:
            if self._closed:
                raise ProvrunError("CodeSandboxSession is closed")
            self._container_gen += 1
            suffix = f"-g{self._container_gen}"
            c_name = f"{base_name[: max(1, 63 - len(suffix))]}{suffix}"
            self._pending_containers.add(c_name)
            inet_name = self._internal_net

        eff_net = "internal" if inet_name is not None else "none"
        argv = build_docker_run_command(
            image=self._image,
            entrypoint=(f"{self.run.agent_tools_dir.rstrip('/')}/bin/{PID1_WAIT_BIN_NAME}",),
            container_name=c_name,
            execution_id=eff_exec_id,
            run_id=self.run.run_id,
            input_dir=self.run.input_dir,
            output_dir=self.run.output_dir,
            scratch_dir=self.run.scratch_dir,
            events_file=None,
            turns_dir=self._turns_dir,
            detached=True,
            skills_dir=self.run.skills_dir,
            paged_dir=self.run.paged_dir,
            context_packs_dir=self.run.context_packs_dir,
            workspace_dir=self.run.workspace_dir,
            tools_dir=self._eff_tools_dir,
            agent_tools_dir=self.run.agent_tools_dir,
            broker_url=self._docker_broker_url,
            broker_token_file=self._broker_tok_file,
            wrap_with_relay_exec=False,
            network_mode=eff_net,
            internal_network_name=inet_name,
            user=self._docker_user,
            mode=self._mode,
            memory_limit=self._memory_limit,
            cpu_limit=self._cpu_limit,
            pids_limit=self._pids_limit,
            pull_policy=self._pull_policy,
            docker_bin=docker_bin,
        )
        try:
            proc = subprocess.run(argv, capture_output=True, text=True, timeout=60, check=False)
        except BaseException:
            with contextlib.suppress(Exception):
                _force_remove_container(docker_bin, c_name)
            with self._state_lock:
                self._pending_containers.discard(c_name)
                was_closed_exc = self._closed
            if was_closed_exc and inet_name is not None:
                with contextlib.suppress(Exception):
                    _remove_internal_network(docker_bin, inet_name)
            raise
        if proc.returncode != 0:
            with contextlib.suppress(Exception):
                _force_remove_container(docker_bin, c_name)
            with self._state_lock:
                self._pending_containers.discard(c_name)
                was_closed_rc = self._closed
            if was_closed_rc and inet_name is not None:
                with contextlib.suppress(Exception):
                    _remove_internal_network(docker_bin, inet_name)
            err = (proc.stderr or proc.stdout or "").strip()
            raise ProvrunError(f"failed to start Code Mode Docker container {c_name!r}: {err}")
        with self._state_lock:
            self._pending_containers.discard(c_name)
            was_closed = self._closed
            if not was_closed:
                self._container_name = c_name
        if was_closed:
            with contextlib.suppress(Exception):
                _force_remove_container(docker_bin, c_name)
            if inet_name is not None:
                with contextlib.suppress(Exception):
                    _remove_internal_network(docker_bin, inet_name)
            raise ProvrunError(f"CodeSandboxSession closed while starting container {c_name!r}")

    async def start(self) -> None:
        """Start the underlying sandbox runtime (idempotent if already started)."""
        if self._started:
            return
        if self._closed:
            raise ProvrunError("CodeSandboxSession cannot be restarted after close()")
        try:
            if self.runtime_kind == "docker":
                probe = await asyncio.to_thread(probe_docker, docker_bin=self._docker_bin)
                if not probe.ok or not probe.binary:
                    raise RunSettingError(f"docker preflight failed: {probe.error}. {probe.remediation}")
                self._resolved_docker_bin = probe.binary
                default_user = f"{os.getuid()}:{os.getgid()}"
                self._docker_user = _validate_container_user(self._user_arg or default_user, mode=self._mode)
                c_uid, c_gid = _parse_uid_gid(self._docker_user)
                self._uid_differs = (c_uid != os.getuid()) or (c_gid != os.getgid())
                self._prepare_host_dirs_and_token()
                if self._uid_differs:
                    ro_dirs = [
                        d
                        for d in (
                            self.run.input_dir,
                            self.run.skills_dir,
                            self.run.paged_dir,
                            self.run.context_packs_dir,
                            self._eff_tools_dir,
                        )
                        if d is not None
                    ]
                    rw_dirs = [
                        d for d in (self.run.output_dir, self.run.scratch_dir, self.run.workspace_dir) if d is not None
                    ]
                    for d in ro_dirs + rw_dirs:
                        self._saved_modes.extend(_snapshot_tree_modes(d))
                    for d in ro_dirs:
                        _chmod_tree_no_symlinks(d, dir_mode=0o755, file_mode=0o644, exec_file_mode=0o755)
                    dir_flags = os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW
                    for sticky_dir in (self.run.output_dir, self.run.scratch_dir):
                        d_fd = os.open(str(sticky_dir), dir_flags)
                        try:
                            os.fchmod(d_fd, 0o1777)
                        finally:
                            os.close(d_fd)
                    if self.run.workspace_dir is not None:
                        _chmod_tree_no_symlinks(
                            self.run.workspace_dir,
                            dir_mode=0o777,
                            file_mode=0o666,
                            exec_file_mode=0o777,
                        )
                    # Keep /scratch/turns readable by container and writable only by host (via O_NOFOLLOW)
                    s_fd = os.open(str(self.run.scratch_dir), dir_flags)
                    try:
                        t_fd = os.open("turns", dir_flags, dir_fd=s_fd)
                        try:
                            os.fchmod(t_fd, 0o755)
                        finally:
                            os.close(t_fd)
                    finally:
                        os.close(s_fd)

                eff_exec_id = self.run.execution_id or f"run-{self.run.run_id}"
                needs_sidecar = bool(self.run.broker_socket_path is not None and not self.run.broker_url)
                if needs_sidecar:
                    assert self.run.broker_socket_path is not None
                    assert self._eff_tools_dir is not None
                    self._internal_net = await asyncio.to_thread(
                        _create_internal_network, self._resolved_docker_bin, eff_exec_id
                    )
                    self._sidecar_name = _safe_sidecar_name(eff_exec_id, self.run.run_id)
                    sc_img = self._sidecar_image or self._image
                    assert sc_img is not None
                    sc_argv = build_docker_sidecar_command(
                        image=sc_img,
                        container_name=self._sidecar_name,
                        execution_id=eff_exec_id,
                        run_id=self.run.run_id,
                        internal_network_name=self._internal_net,
                        broker_socket_path=self.run.broker_socket_path,
                        tools_dir=self._eff_tools_dir,
                        agent_tools_dir=self.run.agent_tools_dir,
                        agent_broker_socket=self.run.agent_broker_socket,
                        pull_policy=self._pull_policy,
                        docker_bin=self._resolved_docker_bin,
                    )
                    await asyncio.to_thread(
                        _start_and_wait_sidecar, self._resolved_docker_bin, sc_argv, self._sidecar_name
                    )
                    self._docker_broker_url = f"http://{DOCKER_SIDECAR_ALIAS}:{DOCKER_SIDECAR_PORT}"
                else:
                    self._docker_broker_url = self.run.broker_url

                await asyncio.to_thread(self._start_docker_container)

            elif self.runtime_kind == "bwrap":
                probe = await asyncio.to_thread(probe_bwrap, bwrap_bin=self._bwrap_bin)
                if not probe.ok or not probe.binary:
                    raise RunSettingError(f"bwrap preflight failed: {probe.error}. {probe.remediation}")
                self._resolved_bwrap_bin = probe.binary
                self._prepare_host_dirs_and_token()

            else:  # sandbox_exec
                probe = await asyncio.to_thread(probe_sandbox_exec, sandbox_exec_bin=self._sandbox_exec_bin)
                if not probe.ok or not probe.binary:
                    raise RunSettingError(f"sandbox-exec preflight failed: {probe.error}. {probe.remediation}")
                self._resolved_sandbox_exec_bin = probe.binary
                self._prepare_host_dirs_and_token()
                if self.run.broker_socket_path is not None and not self.run.broker_url:
                    self._seatbelt_relay = TcpToUdsRelay(self.run.broker_socket_path)
                    self._seatbelt_tcp_port = self._seatbelt_relay.start()

            with self._state_lock:
                if self._closed:
                    raise ProvrunError("CodeSandboxSession closed during start()")
                self._started = True
        except BaseException:
            await self.close()
            raise

    def _build_docker_exec_command(self, *, script_name: str, lang: str, timeout_s: float) -> list[str]:
        """Build the per-turn ``docker exec`` command invoking ``provrun-turn-exec``."""
        assert self._resolved_docker_bin is not None
        assert self._container_name is not None
        tools_root = self.run.agent_tools_dir.rstrip("/")
        tools_bin = f"{tools_root}/bin"
        tools_py = f"{tools_root}/py"
        turn_exec = f"{tools_bin}/{TURN_EXEC_BIN_NAME}"
        interp = "python3" if lang == "python" else "bash"
        script_in_container = f"/run/provrun-turns/{script_name}"
        env_map: dict[str, str] = {
            "HOME": "/scratch",
            "TMPDIR": "/tmp",
            "PYTHONUNBUFFERED": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
            "PROVRUN_INPUT_DIR": "/input",
            "PROVRUN_OUTPUT_DIR": "/output",
            "PROVRUN_SCRATCH_DIR": "/scratch",
            "PROVRUN_TOOLS_DIR": tools_root,
            "PROVRUN_TOOLS_BIN_DIR": tools_bin,
            "PYTHONPATH": tools_py,
            "PATH": f"{tools_bin}:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        }
        if self._docker_broker_url:
            env_map["PROVRUN_BROKER_URL"] = self._docker_broker_url
        if self._broker_tok_file is not None:
            env_map["PROVRUN_BROKER_TOKEN_FILE"] = "/run/mahacata/broker.token"
        if self.run.execution_id:
            env_map["PROVRUN_EXECUTION_ID"] = self.run.execution_id
        if self.run.workspace_dir is not None:
            env_map["PROVRUN_WORKSPACE_DIR"] = "/workspace"
        if self.run.skills_dir is not None:
            env_map["PROVRUN_SKILLS_DIR"] = "/skills"
        if self.run.paged_dir is not None:
            env_map["PROVRUN_PAGED_DIR"] = "/paged"
        if self.run.context_packs_dir is not None:
            env_map["PROVRUN_CONTEXT_PACKS_DIR"] = "/context/packs"
        fwd_max_resp = _configured_broker_max_response_bytes()
        if fwd_max_resp is not None:
            env_map["PROVRUN_BROKER_MAX_RESPONSE_BYTES"] = fwd_max_resp

        workdir = "/workspace" if self.run.workspace_dir is not None else "/scratch"
        cmd: list[str] = [self._resolved_docker_bin, "exec", "-w", workdir]
        for k, v in sorted(env_map.items()):
            cmd.extend(["-e", f"{k}={v}"])
        cmd.extend(
            [
                self._container_name,
                turn_exec,
                "--timeout",
                f"{timeout_s:.3f}",
                "--",
                interp,
                script_in_container,
            ]
        )
        return cmd

    def _build_local_turn_command(
        self,
        *,
        script_path: Path,
        script_name: str,
        lang: str,
        timeout_s: float,
    ) -> tuple[list[str], dict[str, str] | None]:
        """Build a per-turn ``bwrap`` or ``sandbox-exec`` command invoking ``provrun-turn-exec``."""
        assert self._eff_tools_dir is not None
        assert self._turns_dir is not None
        py_bin = (self._venv_dir / "bin" / "python") if self._venv_dir is not None else self._python_executable
        fwd_max_resp = _configured_broker_max_response_bytes()
        turn_extra_env = {"PROVRUN_BROKER_MAX_RESPONSE_BYTES": fwd_max_resp} if fwd_max_resp is not None else None
        if self.runtime_kind == "bwrap":
            assert self._resolved_bwrap_bin is not None
            tools_bin = f"{self.run.agent_tools_dir.rstrip('/')}/bin"
            turn_exec = f"{tools_bin}/{TURN_EXEC_BIN_NAME}"
            interp = str(py_bin) if lang == "python" else (shutil.which("bash") or "/bin/bash")
            script_arg = f"/run/provrun-turns/{script_name}"
            entrypoint = (str(py_bin), turn_exec, "--timeout", f"{timeout_s:.3f}", "--", interp, script_arg)
            argv = build_bwrap_command(
                entrypoint=entrypoint,
                code_dir=None,
                input_dir=self.run.input_dir,
                output_dir=self.run.output_dir,
                scratch_dir=self.run.scratch_dir,
                events_dir=None,
                turns_dir=self._turns_dir,
                skills_dir=self.run.skills_dir,
                paged_dir=self.run.paged_dir,
                context_packs_dir=self.run.context_packs_dir,
                workspace_dir=self.run.workspace_dir,
                tools_dir=self._eff_tools_dir,
                agent_tools_dir=self.run.agent_tools_dir,
                broker_socket_path=self.run.broker_socket_path,
                agent_broker_socket=self.run.agent_broker_socket,
                broker_url=self.run.broker_url,
                broker_token_file=self._broker_tok_file,
                execution_id=self.run.execution_id,
                enable_loopback_relay=bool(self.run.broker_socket_path is not None and not self.run.broker_url),
                venv_dir=self._venv_dir,
                extra_env=turn_extra_env,
                bwrap_bin=self._resolved_bwrap_bin,
                python_executable=self._python_executable,
            )
            return argv, None

        # macOS sandbox-exec
        assert self._resolved_sandbox_exec_bin is not None
        turn_exec_host = str((self._eff_tools_dir / "bin" / TURN_EXEC_BIN_NAME).resolve())
        interp = str(py_bin) if lang == "python" else (shutil.which("bash") or "/bin/bash")
        entrypoint = (
            str(py_bin),
            turn_exec_host,
            "--timeout",
            f"{timeout_s:.3f}",
            "--",
            interp,
            str(script_path.resolve()),
        )
        eff_url = (
            f"http://127.0.0.1:{self._seatbelt_tcp_port}"
            if self._seatbelt_tcp_port is not None
            else self.run.broker_url
        )
        return build_sandbox_exec_command(
            entrypoint=entrypoint,
            code_dir=None,
            input_dir=self.run.input_dir,
            output_dir=self.run.output_dir,
            scratch_dir=self.run.scratch_dir,
            events_dir=None,
            turns_dir=self._turns_dir,
            skills_dir=self.run.skills_dir,
            paged_dir=self.run.paged_dir,
            context_packs_dir=self.run.context_packs_dir,
            workspace_dir=self.run.workspace_dir,
            tools_dir=self._eff_tools_dir,
            broker_socket_path=None if self._seatbelt_tcp_port is not None else self.run.broker_socket_path,
            broker_url=eff_url,
            broker_token_file=self._broker_tok_file,
            broker_tcp_port=self._seatbelt_tcp_port,
            wrap_with_relay_exec=False,
            execution_id=self.run.execution_id,
            venv_dir=self._venv_dir,
            extra_env=turn_extra_env,
            sandbox_exec_bin=self._resolved_sandbox_exec_bin,
            python_executable=self._python_executable,
        )

    async def execute(
        self,
        turn_id: str | None,  # Unique turn identifier (for example "turn_1"), or None to auto-allocate under lock
        code: str,  # Source code to run inside the sandbox
        lang: str = "python",  # Script language ("python" or "bash")
        *,
        timeout_s: float | None = None,  # Optional per-turn wall-clock timeout cap (clamped to policy)
    ) -> CodeTurnResult:  # Tamper-isolated execution record with hashed outputs and inline summary
        """Execute one turn sequentially under the session lock with host-authoritative turn attribution."""
        if not self._started or self._closed or self._aborted:
            raise ProvrunError("CodeSandboxSession must be started and open before execute()")
        explicit_turn_id: str | None = None
        if turn_id is not None:
            explicit_turn_id = turn_id.strip() if isinstance(turn_id, str) else ""
            if not _TURN_ID_RE.fullmatch(explicit_turn_id):
                raise RunSettingError(f"invalid code turn_id {turn_id!r}")
        clean_lang = lang.strip().lower() if isinstance(lang, str) else ""
        if clean_lang not in VALID_CODE_LANGS:
            raise RunSettingError(f"unsupported code language {lang!r}; allowed: {list(VALID_CODE_LANGS)}")
        if not isinstance(code, str):
            raise RunSettingError("code must be a string")

        eff_timeout = self.default_timeout_s
        if timeout_s is not None:
            if (
                isinstance(timeout_s, bool)
                or not isinstance(timeout_s, (int, float))
                or not math.isfinite(timeout_s)
                or timeout_s <= 0
            ):
                raise RunSettingError(f"timeout_s must be a positive finite number, got {timeout_s!r}")
            eff_timeout = min(float(timeout_s), self.default_timeout_s)

        async with self._lock:
            if not self._started or self._closed or self._aborted:
                raise ProvrunError("CodeSandboxSession must be started and open before execute()")
            if self._turn_counter >= self.max_turns:
                raise ProvrunError(f"Code Mode turn limit ({self.max_turns}) exceeded")
            if explicit_turn_id is not None:
                clean_turn_id = explicit_turn_id
            else:
                cand_idx = self._turn_counter + 1
                while f"turn_{cand_idx}" in self._used_turn_ids:
                    cand_idx += 1
                clean_turn_id = f"turn_{cand_idx}"
            if clean_turn_id in self._used_turn_ids:
                raise RunSettingError(f"duplicate code turn_id {clean_turn_id!r}")
            self._used_turn_ids.add(clean_turn_id)
            self._turn_counter += 1
            turn_index = self._turn_counter
            ext = "py" if clean_lang == "python" else "sh"
            script_name = f"{clean_turn_id}.{ext}"
            script_bytes = code.encode("utf-8")
            script_sha = hashlib.sha256(script_bytes).hexdigest()

            assert self._turns_dir is not None
            script_path = await asyncio.to_thread(
                _write_turn_script_nofollow,
                self._turns_dir,
                script_name,
                script_bytes,
                uid_differs=self._uid_differs,
            )

            if self.runtime_kind == "docker":
                argv = self._build_docker_exec_command(script_name=script_name, lang=clean_lang, timeout_s=eff_timeout)
                proc_env: dict[str, str] | None = None
            else:
                argv, proc_env = self._build_local_turn_command(
                    script_path=script_path,
                    script_name=script_name,
                    lang=clean_lang,
                    timeout_s=eff_timeout,
                )

            started_t = time.monotonic()
            timed_out = False
            exit_code = -1
            stdout_raw = b""
            stderr_raw = b""
            stdout_total = 0
            stderr_total = 0
            truncated_output = False
            warnings_list: list[str] = []
            recycled = False

            if self._broker_session is not None and hasattr(self._broker_session, "set_active_code_turn"):
                self._broker_session.set_active_code_turn(clean_turn_id)
            try:
                proc = await asyncio.create_subprocess_exec(
                    *argv,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=proc_env,
                    start_new_session=True,
                )
                budget = [self.max_turn_output_bytes]
                out_task = asyncio.create_task(_read_bounded_stream(proc.stdout, budget_state=budget))
                err_task = asyncio.create_task(_read_bounded_stream(proc.stderr, budget_state=budget))
                aborted = False
                try:
                    await asyncio.wait_for(proc.wait(), timeout=eff_timeout + _HOST_TIMEOUT_GRACE_S)
                    exit_code = int(proc.returncode if proc.returncode is not None else -1)
                    elapsed_s = time.monotonic() - started_t
                    timeout_slack = min(0.15, eff_timeout * 0.25)
                    if exit_code == 124 and elapsed_s >= max(0.0, eff_timeout - timeout_slack):
                        timed_out = True
                except asyncio.TimeoutError:
                    timed_out = True
                    exit_code = 124
                    if getattr(proc, "pid", None) is not None:
                        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                            os.killpg(proc.pid, signal.SIGKILL)
                    with contextlib.suppress(Exception):
                        await asyncio.wait_for(proc.wait(), timeout=3.0)
                except BaseException:
                    aborted = True
                    self._aborted = True
                    if proc.returncode is None:
                        if getattr(proc, "pid", None) is not None:
                            with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                                os.killpg(proc.pid, signal.SIGKILL)
                        else:
                            with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                                proc.kill()
                        with contextlib.suppress(Exception):
                            await asyncio.wait_for(proc.wait(), timeout=3.0)
                    out_task.cancel()
                    err_task.cancel()
                    with contextlib.suppress(BaseException):
                        await asyncio.gather(out_task, err_task, return_exceptions=True)
                    if self.runtime_kind == "docker" and self._container_name and self._resolved_docker_bin is not None:
                        cname_abort = self._container_name
                        self._container_name = None
                        with contextlib.suppress(Exception):
                            await asyncio.to_thread(_force_remove_container, self._resolved_docker_bin, cname_abort)
                    raise
                finally:
                    if self.runtime_kind == "sandbox_exec" and getattr(proc, "pid", None) is not None:
                        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                            os.killpg(proc.pid, signal.SIGKILL)
                    if not aborted:
                        try:
                            (
                                (stdout_raw, stdout_total, cap_o),
                                (stderr_raw, stderr_total, cap_e),
                            ) = await asyncio.wait_for(asyncio.gather(out_task, err_task), timeout=5.0)
                            truncated_output = cap_o or cap_e
                        except asyncio.TimeoutError:  # pragma: no cover - stuck pipe guard
                            out_task.cancel()
                            err_task.cancel()
                            with contextlib.suppress(BaseException):
                                await asyncio.gather(out_task, err_task, return_exceptions=True)
                        except BaseException:
                            out_task.cancel()
                            err_task.cancel()
                            with contextlib.suppress(BaseException):
                                await asyncio.gather(out_task, err_task, return_exceptions=True)
                            raise

                # Out-of-band Docker PID sweep: expect strictly 1 PID (provrun-pid1-wait).
                # Recycle on timeout, abnormal kill, or any residual process (for example setsid escape).
                if self.runtime_kind == "docker" and self._resolved_docker_bin and self._container_name:
                    pid_count = await asyncio.to_thread(
                        _docker_top_pid_count, self._resolved_docker_bin, self._container_name
                    )
                    need_recycle = timed_out or exit_code < 0 or exit_code >= 128 or pid_count is None or pid_count != 1
                    if need_recycle:
                        if pid_count is not None and pid_count > 1:
                            warnings_list.append(
                                f"container had {pid_count} running PIDs after turn {clean_turn_id}; recycled container"
                            )
                        old_name = self._container_name
                        self._container_name = None
                        try:
                            await asyncio.to_thread(_force_remove_container, self._resolved_docker_bin, old_name)
                            await asyncio.to_thread(self._start_docker_container)
                        except BaseException:
                            self._aborted = True
                            raise
                        recycled = True
            finally:
                if self._broker_session is not None and hasattr(self._broker_session, "set_active_code_turn"):
                    self._broker_session.set_active_code_turn(None)

            duration_ms = round((time.monotonic() - started_t) * 1000.0, 2)
            stdout_sha = hashlib.sha256(stdout_raw).hexdigest()
            stderr_sha = hashlib.sha256(stderr_raw).hexdigest()
            stdout_text = stdout_raw.decode("utf-8", errors="replace")
            stderr_text = stderr_raw.decode("utf-8", errors="replace")

            # Persist full captured outputs to /scratch/turns/ with O_NOFOLLOW + O_EXCL tamper resistance
            out_fname = f"{clean_turn_id}_stdout.txt"
            err_fname = f"{clean_turn_id}_stderr.txt"
            ok_o, warn_o = await asyncio.to_thread(
                _write_scratch_turn_file_nofollow,
                self.run.scratch_dir,
                out_fname,
                stdout_raw,
                uid_differs=self._uid_differs,
            )
            if warn_o:
                warnings_list.append(warn_o)
            ok_e, warn_e = await asyncio.to_thread(
                _write_scratch_turn_file_nofollow,
                self.run.scratch_dir,
                err_fname,
                stderr_raw,
                uid_differs=self._uid_differs,
            )
            if warn_e:
                warnings_list.append(warn_e)

            scratch_prefix = str(self.run.scratch_dir.resolve()) if self.runtime_kind == "sandbox_exec" else "/scratch"
            stdout_path = f"{scratch_prefix}/turns/{out_fname}" if ok_o else None
            stderr_path = f"{scratch_prefix}/turns/{err_fname}" if ok_e else None

            inline_output, truncated_inline = format_inline_turn_output(
                exit_code=exit_code,
                timed_out=timed_out,
                stdout=stdout_text,
                stderr=stderr_text,
                stdout_bytes=stdout_total,
                stderr_bytes=stderr_total,
                stdout_path=stdout_path,
                stderr_path=stderr_path,
                inline_cap_bytes=self.inline_stdout_bytes,
                truncated_output=truncated_output,
            )

            paused_flag = False
            paused_wait_id: str | None = None
            paused_wait_key: str | None = None
            paused_wait_kind: str | None = None
            if exit_code == EXIT_CODE_PAUSED and not timed_out:
                eff_store = self._execution_store or getattr(self._broker_session, "execution_store", None)
                if self._broker_session is not None and hasattr(self._broker_session, "effective_store_execution_id"):
                    eff_exec = self._broker_session.effective_store_execution_id()
                else:
                    eff_exec = getattr(self._broker_session, "execution_id", None) or self.run.execution_id
                eff_att = self._attempt_id
                if (
                    eff_att is None
                    and self._broker_session is not None
                    and hasattr(self._broker_session, "effective_attempt_id")
                ):
                    eff_att = self._broker_session.effective_attempt_id()
                eff_ep = self._fencing_epoch
                if eff_ep is None and self._broker_session is not None:
                    eff_ep = getattr(self._broker_session, "fencing_epoch", None)
                verified_wait = verify_host_pause_exit(
                    eff_store,
                    execution_id=eff_exec,
                    attempt_id=eff_att,
                    fencing_epoch=eff_ep,
                )
                if verified_wait is not None:
                    paused_flag = True
                    paused_wait_id = verified_wait.wait_id
                    paused_wait_key = verified_wait.wait_key
                    paused_wait_kind = verified_wait.kind

            return CodeTurnResult(
                turn_id=clean_turn_id,
                turn_index=turn_index,
                lang=clean_lang,
                exit_code=exit_code,
                timed_out=timed_out,
                duration_ms=duration_ms,
                stdout=stdout_text,
                stderr=stderr_text,
                stdout_bytes=stdout_total,
                stderr_bytes=stderr_total,
                stdout_lines=_count_lines(stdout_text),
                stderr_lines=_count_lines(stderr_text),
                script_sha256=script_sha,
                stdout_sha256=stdout_sha,
                stderr_sha256=stderr_sha,
                stdout_path=stdout_path,
                stderr_path=stderr_path,
                truncated_output=truncated_output,
                truncated_inline=truncated_inline,
                inline_output=inline_output,
                container_recycled=recycled,
                warnings=tuple(warnings_list),
                paused=paused_flag,
                wait_id=paused_wait_id,
                wait_key=paused_wait_key,
                wait_kind=paused_wait_kind,
            )

    async def close(self) -> None:
        """Tear down container, proxy sidecar, internal network, relays, and temp directories."""
        with self._state_lock:
            self._closed = True
            self._started = False
            pending_names = list(self._pending_containers)
            cname = self._container_name
            self._container_name = None
        try:
            if self._resolved_docker_bin is not None:
                names_to_rm = [n for n in dict.fromkeys(([cname] if cname else []) + pending_names) if n]
                for rm_name in names_to_rm:
                    await asyncio.to_thread(_force_remove_container, self._resolved_docker_bin, rm_name)
                if self._sidecar_name is not None:
                    sname = self._sidecar_name
                    self._sidecar_name = None
                    await asyncio.to_thread(_force_remove_container, self._resolved_docker_bin, sname)
                if self._internal_net is not None:
                    inet = self._internal_net
                    self._internal_net = None
                    await asyncio.to_thread(_remove_internal_network, self._resolved_docker_bin, inet)
            if self._seatbelt_relay is not None:
                relay = self._seatbelt_relay
                self._seatbelt_relay = None
                self._seatbelt_tcp_port = None
                with contextlib.suppress(Exception):
                    relay.stop()
        finally:
            if self._saved_modes:
                modes = list(self._saved_modes)
                self._saved_modes.clear()
                _restore_tree_modes(modes)
            for tmp_attr in ("_turns_parent_tmp", "_broker_tok_tmp", "_tools_tmp"):
                tmp_obj = getattr(self, tmp_attr, None)
                setattr(self, tmp_attr, None)
                if tmp_obj is not None:
                    with contextlib.suppress(OSError):
                        if tmp_attr == "_turns_parent_tmp" and self._turns_dir is not None and self._turns_dir.exists():
                            os.chmod(self._turns_dir, 0o700)
                        tmp_obj.cleanup()
            self._turns_dir = None
            self._broker_tok_file = None
            self._eff_tools_dir = None
