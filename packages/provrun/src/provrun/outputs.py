"""The outputter: record what a run hands back.

It walks ``/output`` with ``O_NOFOLLOW``, ``S_ISREG``, and ``st_nlink == 1``
checks, hashes each plain file directly from its open file descriptor, and
writes one ``output_artifact_created`` event for each. Any symlink, hardlink,
or special file fails the run before bytes are read.
"""

from __future__ import annotations

import difflib
import hashlib
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from .errors import ProvrunError

if TYPE_CHECKING:
    from .context import RunContext
    from .spec import RunSpec

__all__ = [
    "Artifact",
    "Outputter",
    "generate_workspace_patch",
    "open_regular_file_nofollow",
    "write_regular_file_nofollow",
]

_HASH_CHUNK_BYTES = 65_536
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_O_NONBLOCK = getattr(os, "O_NONBLOCK", 0)
_O_DIRECTORY = getattr(os, "O_DIRECTORY", 0)


def _validate_plain_dir_nofollow(root: Path, *, label: str) -> Path:
    """Verify ``root`` exists, is not a symlink, and is a plain directory."""
    try:
        st = os.lstat(root)
    except OSError as exc:
        raise ValueError(f"{label} directory {root} is not accessible: {exc}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise ValueError(f"{label} directory {root} must be a plain directory, not a symlink or special file")
    return root


def _open_dir_chain_nofollow(root: Path, rel_parts: tuple[str, ...], *, label: str) -> int:
    """Open ``root / rel_parts`` step-by-step using ``O_DIRECTORY | O_NOFOLLOW``."""
    _validate_plain_dir_nofollow(root, label=label)
    cur_fd = os.open(str(root), os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW)
    try:
        for part in rel_parts:
            if not part or part in (".", "..") or "/" in part or "\\" in part:
                raise ValueError(f"invalid relative path component {part!r} under {label}")
            next_fd = os.open(part, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=cur_fd)
            os.close(cur_fd)
            cur_fd = next_fd
        return cur_fd
    except BaseException:
        os.close(cur_fd)
        raise


def open_regular_file_nofollow(
    path: Path,  # Candidate regular file located inside root
    root: Path,  # Trusted host directory root that must contain path
    *,
    label: str = "output",  # Human-readable directory label used in error messages
) -> tuple[int, os.stat_result]:  # (open read-only file descriptor, fstat result)
    """Open a regular, non-hardlinked file under ``root`` using ``O_NOFOLLOW`` and ``fstat`` checks."""
    _validate_plain_dir_nofollow(root, label=label)
    try:
        rel = path.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"{path} escapes {label} root {root}") from exc
    parts = rel.parts
    if not parts or any(p in ("", ".", "..") for p in parts):
        raise ValueError(f"{path} is not a valid relative file under {label} root {root}")
    root_resolved = root.resolve()
    try:
        if not path.resolve().is_relative_to(root_resolved):
            raise ValueError(f"{path} resolves outside {label} root {root}")
    except OSError as exc:
        raise ValueError(f"{path} cannot be resolved under {label} root {root}: {exc}") from exc

    dir_fd = _open_dir_chain_nofollow(root, parts[:-1], label=label)
    try:
        fd = os.open(parts[-1], os.O_RDONLY | _O_NOFOLLOW | _O_NONBLOCK, dir_fd=dir_fd)
    except OSError as exc:
        raise ValueError(f"{path} is not a plain file; the {label} folder holds plain files only ({exc})") from exc
    finally:
        os.close(dir_fd)

    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError(f"{path} is not a plain file; the {label} folder holds plain files only")
        if st.st_nlink != 1:
            raise ValueError(f"{path} has multiple hard links; the {label} folder holds plain files only")
        return fd, st
    except BaseException:
        os.close(fd)
        raise


def write_regular_file_nofollow(
    path: Path,  # Destination regular file inside root (must not already exist or be a symlink)
    data: bytes,  # Raw bytes to write atomically via O_CREAT | O_EXCL | O_NOFOLLOW
    *,
    root: Path,  # Trusted host directory root that must contain path
    label: str = "output",  # Human-readable directory label used in error messages
    mode: int = 0o644,  # File permission bits for the newly created file
) -> None:
    """Create a new regular file inside ``root`` without following symlinks or overwriting existing files."""
    _validate_plain_dir_nofollow(root, label=label)
    try:
        rel = path.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"{path} escapes {label} root {root}") from exc
    parts = rel.parts
    if not parts or any(p in ("", ".", "..") for p in parts):
        raise ValueError(f"{path} is not a valid relative file under {label} root {root}")
    dir_fd = _open_dir_chain_nofollow(root, parts[:-1], label=label)
    try:
        fd = os.open(parts[-1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW, mode, dir_fd=dir_fd)
    finally:
        os.close(dir_fd)
    try:
        view = memoryview(data)
        written = 0
        while written < len(view):
            written += os.write(fd, view[written:])
    finally:
        os.close(fd)


def _read_fd_bytes(fd: int, *, max_bytes: int | None = None) -> bytes:
    """Read all bytes from an already-opened regular file descriptor with an optional cap."""
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = os.read(fd, _HASH_CHUNK_BYTES)
        if not chunk:
            break
        total += len(chunk)
        if max_bytes is not None and total > max_bytes:
            raise ValueError(f"file exceeds maximum allowed size of {max_bytes} bytes")
        chunks.append(chunk)
    return b"".join(chunks)


def _hash_fd(fd: int) -> tuple[str, int]:
    """Compute (sha256_hex, exact_byte_size) directly from an open regular file descriptor."""
    h = hashlib.sha256()
    size = 0
    while True:
        chunk = os.read(fd, _HASH_CHUNK_BYTES)
        if not chunk:
            break
        h.update(chunk)
        size += len(chunk)
    return h.hexdigest(), size


def _escape_patch_text(raw: str) -> str:
    """Escape CR, LF, NUL, and backslashes so untrusted names/targets cannot inject patch hunks."""
    return raw.replace("\\", "\\\\").replace("\r", "\\r").replace("\n", "\\n").replace("\x00", "\\x00")


def _has_patch_control_chars(raw: str) -> bool:
    """Return True when raw contains CR, LF, or NUL that could forge unified-diff headers."""
    return "\r" in raw or "\n" in raw or "\x00" in raw


def _scan_dir_for_patch(
    root: Path,
    *,
    label: str,
    max_file_bytes: int,
    allow_unsafe_notes: bool,
) -> tuple[dict[str, tuple[str, bytes | None]], list[str]]:
    """Walk ``root`` with ``followlinks=False`` + ``O_NOFOLLOW``, returning regular files and omitted notes."""
    _validate_plain_dir_nofollow(root, label=label)
    root_resolved = root.resolve()
    files: dict[str, tuple[str, bytes | None]] = {}
    notes: list[str] = []

    def _on_walk_error(err: OSError) -> None:
        """Handle unreadable directories during safe workspace walk."""
        raw_name = str(err.filename or "")
        try:
            rel_err = Path(raw_name).relative_to(root).as_posix() if raw_name else "<unknown>"
        except ValueError:
            rel_err = raw_name or "<unknown>"
        if allow_unsafe_notes:
            notes.append(f"# omitted unreadable directory: {_escape_patch_text(rel_err)}\n")
        else:
            raise ProvrunError(f"{label} directory is unreadable: {rel_err}: {err}") from err

    for dirpath, dirnames, filenames in os.walk(root, followlinks=False, onerror=_on_walk_error):
        cur = Path(dirpath)
        dirnames.sort()
        filenames.sort()

        kept_dirs: list[str] = []
        for dname in dirnames:
            dpath = cur / dname
            rel_d = dpath.relative_to(root).as_posix()
            st_d = os.lstat(dpath)
            if stat.S_ISLNK(st_d.st_mode):
                if allow_unsafe_notes:
                    target = os.readlink(dpath)
                    notes.append(f"# omitted symlink: {_escape_patch_text(rel_d)} -> {_escape_patch_text(target)}\n")
                else:
                    raise ProvrunError(f"{label} contains disallowed symlink directory: {rel_d!r}")
                continue
            if not stat.S_ISDIR(st_d.st_mode):
                if allow_unsafe_notes:
                    notes.append(f"# omitted unsafe entry: {_escape_patch_text(rel_d)}\n")
                else:
                    raise ProvrunError(f"{label} contains non-directory entry: {rel_d!r}")
                continue
            if not dpath.resolve().is_relative_to(root_resolved):
                raise ProvrunError(f"{label} directory escapes root: {rel_d!r}")
            kept_dirs.append(dname)
        dirnames[:] = kept_dirs

        for fname in filenames:
            fpath = cur / fname
            rel_f = fpath.relative_to(root).as_posix()
            st_f = os.lstat(fpath)
            if stat.S_ISLNK(st_f.st_mode):
                if allow_unsafe_notes:
                    target = os.readlink(fpath)
                    notes.append(f"# omitted symlink: {_escape_patch_text(rel_f)} -> {_escape_patch_text(target)}\n")
                    continue
                raise ProvrunError(f"{label} contains disallowed symlink: {rel_f!r}")
            if not stat.S_ISREG(st_f.st_mode) or st_f.st_nlink != 1:
                if allow_unsafe_notes:
                    notes.append(f"# omitted non-regular or hardlinked file: {_escape_patch_text(rel_f)}\n")
                    continue
                raise ProvrunError(f"{label} contains non-regular or hardlinked file: {rel_f!r}")
            if allow_unsafe_notes and _has_patch_control_chars(rel_f):
                notes.append(f"# omitted unsafe filename: {_escape_patch_text(rel_f)}\n")
                continue
            try:
                fd, f_st = open_regular_file_nofollow(fpath, root, label=label)
            except ValueError:
                if allow_unsafe_notes:
                    notes.append(f"# omitted unsafe entry: {_escape_patch_text(rel_f)}\n")
                    continue
                raise
            try:
                if f_st.st_size > max_file_bytes:
                    files[rel_f] = ("oversized", None)
                else:
                    raw = _read_fd_bytes(fd, max_bytes=max_file_bytes)
                    if b"\x00" in raw:
                        files[rel_f] = ("binary", raw)
                    else:
                        try:
                            raw.decode("utf-8")
                        except UnicodeDecodeError:
                            files[rel_f] = ("binary", raw)
                        else:
                            files[rel_f] = ("text", raw)
            finally:
                os.close(fd)
    return files, notes


def generate_workspace_patch(
    workspace_dir: Path,  # Mutable host /workspace directory written by the worker
    *,
    output_dir: Path,  # Host /output directory where workspace.patch is created safely
    baseline_dir: Path | None = None,  # Optional immutable baseline snapshot directory to diff against
    max_file_bytes: int = 2 * 1024 * 1024,  # Maximum per-file byte size included as text diff
    max_patch_bytes: int = 8 * 1024 * 1024,  # Maximum total patch size written to workspace.patch
) -> Path:  # Path to the newly created /output/workspace.patch file
    """Generate a unified diff of ``workspace_dir`` into ``output_dir / 'workspace.patch'`` without following links.

    Never executes ``git`` on untrusted workspace trees and never dereferences
    symlinks, hardlinks (``st_nlink != 1``), or special files inside ``/workspace``.
    """
    _validate_plain_dir_nofollow(output_dir, label="output")
    patch_path = output_dir / "workspace.patch"
    try:
        os.lstat(patch_path)
    except FileNotFoundError:
        pass
    else:
        raise ProvrunError("cannot export workspace.patch: /output/workspace.patch already exists")

    base_files: dict[str, tuple[str, bytes | None]] = {}
    if baseline_dir is not None:
        base_files, _ = _scan_dir_for_patch(
            baseline_dir,
            label="workspace baseline",
            max_file_bytes=max_file_bytes,
            allow_unsafe_notes=False,
        )
    ws_files, ws_notes = _scan_dir_for_patch(
        workspace_dir,
        label="workspace",
        max_file_bytes=max_file_bytes,
        allow_unsafe_notes=True,
    )

    out_chunks: list[str] = list(ws_notes)
    all_paths = sorted(set(base_files) | set(ws_files))
    for rel in all_paths:
        if _has_patch_control_chars(rel):
            out_chunks.append(f"# omitted unsafe filename: {_escape_patch_text(rel)}\n")
            continue
        in_base = rel in base_files
        in_ws = rel in ws_files
        if in_base and in_ws:
            b_kind, b_raw = base_files[rel]
            w_kind, w_raw = ws_files[rel]
            if b_kind == w_kind and b_raw == w_raw and b_raw is not None:
                continue
            if b_kind != "text" or w_kind != "text" or b_raw is None or w_raw is None:
                out_chunks.append(f"# binary or oversized file modified: {_escape_patch_text(rel)}\n")
                continue
            b_lines = b_raw.decode("utf-8").splitlines(keepends=True)
            w_lines = w_raw.decode("utf-8").splitlines(keepends=True)
            diff_lines = list(
                difflib.unified_diff(b_lines, w_lines, fromfile=f"a/{rel}", tofile=f"b/{rel}", lineterm="\n")
            )
            if diff_lines:
                out_chunks.extend(line if line.endswith("\n") else f"{line}\n" for line in diff_lines)
        elif in_ws:
            w_kind, w_raw = ws_files[rel]
            if w_kind != "text" or w_raw is None:
                out_chunks.append(f"# binary or oversized file added: {_escape_patch_text(rel)}\n")
                continue
            w_lines = w_raw.decode("utf-8").splitlines(keepends=True)
            diff_lines = list(difflib.unified_diff([], w_lines, fromfile="/dev/null", tofile=f"b/{rel}", lineterm="\n"))
            if diff_lines:
                out_chunks.extend(line if line.endswith("\n") else f"{line}\n" for line in diff_lines)
            else:
                out_chunks.append(f"--- /dev/null\n+++ b/{rel}\n")
        else:
            b_kind, b_raw = base_files[rel]
            if b_kind != "text" or b_raw is None:
                out_chunks.append(f"# binary or oversized file deleted: {_escape_patch_text(rel)}\n")
                continue
            b_lines = b_raw.decode("utf-8").splitlines(keepends=True)
            diff_lines = list(difflib.unified_diff(b_lines, [], fromfile=f"a/{rel}", tofile="/dev/null", lineterm="\n"))
            if diff_lines:
                out_chunks.extend(line if line.endswith("\n") else f"{line}\n" for line in diff_lines)
            else:
                out_chunks.append(f"--- a/{rel}\n+++ /dev/null\n")

    patch_bytes = "".join(out_chunks).encode("utf-8")
    if len(patch_bytes) > max_patch_bytes:
        note = f"\n# patch truncated at {max_patch_bytes} bytes\n".encode("utf-8")
        keep = max(0, max_patch_bytes - len(note))
        patch_bytes = patch_bytes[:keep].decode("utf-8", errors="ignore").encode("utf-8") + note
    try:
        write_regular_file_nofollow(patch_path, patch_bytes, root=output_dir, label="output")
    except (OSError, ValueError) as exc:
        raise ProvrunError(f"failed to write /output/workspace.patch safely: {exc}") from exc
    return patch_path


@dataclass(frozen=True)
class Artifact:
    """One file that a run handed back in its output folder."""

    path: Path  # Where the file is in the run folder
    uri: str  # Its URI in the bundle, <run URI>/output/<path in the output folder>
    sha256: str  # The SHA-256 of the file
    size: int  # Its size in bytes


class Outputter:
    """Records each file that a run leaves in its output folder."""

    def collect(
        self,
        ctx: RunContext,  # The run; its recorder takes one output_artifact_created for each file
        run: RunSpec,  # The run spec, whose output folder is read
    ) -> list[Artifact]:  # One artifact for each file, in path order
        """Hash each file in the output folder via ``O_NOFOLLOW`` and write its event.

        Raises ValueError for a symlink, hardlink, path escape, or any non-regular file.
        """
        out_root = _validate_plain_dir_nofollow(run.output_dir, label="output")
        root_resolved = out_root.resolve()
        candidate_files: list[Path] = []

        def _fail_walk_error(err: OSError) -> None:
            """Raise ValueError when an output directory cannot be walked."""
            raise ValueError(f"{err.filename} is unreadable; the output folder holds plain files only: {err}") from err

        for dirpath, dirnames, filenames in os.walk(out_root, followlinks=False, onerror=_fail_walk_error):
            cur = Path(dirpath)
            dirnames.sort()
            filenames.sort()
            for dname in dirnames:
                dpath = cur / dname
                st_d = os.lstat(dpath)
                if stat.S_ISLNK(st_d.st_mode) or not stat.S_ISDIR(st_d.st_mode):
                    raise ValueError(f"{dpath} is not a plain file; the output folder holds plain files only")
                if not dpath.resolve().is_relative_to(root_resolved):
                    raise ValueError(f"{dpath} escapes the output folder")
            for fname in filenames:
                fpath = cur / fname
                st_f = os.lstat(fpath)
                if stat.S_ISLNK(st_f.st_mode) or not stat.S_ISREG(st_f.st_mode):
                    raise ValueError(f"{fpath} is not a plain file; the output folder holds plain files only")
                if st_f.st_nlink != 1:
                    raise ValueError(f"{fpath} has multiple hard links; the output folder holds plain files only")
                candidate_files.append(fpath)

        artifacts: list[Artifact] = []
        for f in sorted(candidate_files, key=lambda p: p.relative_to(out_root).as_posix()):
            rel = f.relative_to(out_root).as_posix()
            uri = f"{ctx.run_uri}/output/{rel}"
            with ctx.recorder.step("output_artifact_created", self.__class__.__name__, refs=[uri]) as step:
                fd, _ = open_regular_file_nofollow(f, out_root, label="output")
                try:
                    digest, size = _hash_fd(fd)
                finally:
                    os.close(fd)
                step.data.update(path=f"{run.agent_output}/{rel}", sha256=digest, size=size)
            artifacts.append(Artifact(f, uri, digest, size))
        return artifacts
