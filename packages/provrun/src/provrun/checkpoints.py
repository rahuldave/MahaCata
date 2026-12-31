"""Host-confined checkpoint blobs and safe ``/scratch/turns`` and ``/workspace`` snapshots.

Checkpoints store serialized model message histories, Code Mode ``/scratch/turns/``
archives, and ``/workspace`` delta archives inside a host-only ``0o700`` directory
outside every sandbox mount. Every blob is written atomically as ``0o600`` and verified
by SHA-256 on read through ``O_NOFOLLOW`` handles.

Archive helpers enforce file count, uncompressed byte, and compressed archive size caps.
Snapshot helpers skip symlinks, hardlinks, and special files; restore helpers reject
non-regular tar entries, path traversal, and overwriting symlinks or non-regular targets.
They never invoke ``git`` on untrusted workspace trees. This module imports no ``pydantic`` or ``logfire``
packages at load time so ``import provrun`` preserves telemetry policy enforcement.
"""

from __future__ import annotations

import gzip
import io
import json
import os
import re
import stat
import tarfile
import uuid
import zlib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from provevi.events import canonical as _canonical
from provevi.events import sha256_bytes

from .errors import RunSettingError

__all__ = [
    "CHECKPOINT_BLOB_KINDS",
    "MAX_CHECKPOINT_MESSAGES_BYTES",
    "MAX_SNAPSHOT_ARCHIVE_BYTES",
    "MAX_SNAPSHOT_FILES",
    "MAX_SNAPSHOT_UNCOMPRESSED_BYTES",
    "WORKSPACE_DELTA_SCHEMA",
    "read_checkpoint_blob",
    "restore_scratch_turns",
    "restore_workspace_delta",
    "snapshot_scratch_turns",
    "snapshot_workspace_delta",
    "write_checkpoint_blob",
]

#: Allowed checkpoint blob prefixes inside ``checkpoint://<kind>.<sha256>.blob`` URIs.
CHECKPOINT_BLOB_KINDS: tuple[str, ...] = ("messages", "scratch", "workspace")
#: Maximum byte size accepted for a serialized checkpoint message history blob (32 MiB).
MAX_CHECKPOINT_MESSAGES_BYTES: int = 32 * 1024 * 1024
#: Maximum compressed byte size accepted for a scratch or workspace snapshot blob (32 MiB).
MAX_SNAPSHOT_ARCHIVE_BYTES: int = 32 * 1024 * 1024
#: Maximum total uncompressed file bytes accepted across one snapshot archive (64 MiB).
MAX_SNAPSHOT_UNCOMPRESSED_BYTES: int = 64 * 1024 * 1024
#: Maximum number of regular files accepted inside one snapshot archive.
MAX_SNAPSHOT_FILES: int = 4096
#: Schema tag written inside ``manifest.json`` for ``/workspace`` delta snapshot archives.
WORKSPACE_DELTA_SCHEMA: str = "provrun-workspace-delta-v1"

_CHECKPOINT_URI_RE = re.compile(r"^checkpoint://(messages|scratch|workspace)\.([0-9a-f]{64})\.blob\Z")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}\Z")
_DIR_OPEN_FLAGS = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
_FILE_READ_FLAGS = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
_FILE_CREATE_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
_DECOMPRESS_CHUNK_BYTES = 64 * 1024
_TAR_OVERHEAD_PER_FILE = 4096
_TAR_TRAILER_OVERHEAD = 64 * 1024
_MAX_WORKSPACE_MANIFEST_BYTES = 1 * 1024 * 1024


def _open_blob_dir_fd(blob_root: Path, *, create: bool) -> int:
    """Open ``blob_root`` with ``O_DIRECTORY | O_NOFOLLOW``, enforcing owner-only ``0o700`` permissions."""
    if blob_root.is_symlink():
        raise RunSettingError(f"checkpoint blob_root {blob_root} must not be a symlink")
    created = False
    if create and not blob_root.exists():
        try:
            blob_root.parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise RunSettingError(f"cannot create checkpoint blob_root {blob_root}: {exc}") from exc
        try:
            os.mkdir(blob_root, 0o700)
            created = True
        except FileExistsError:  # pragma: no cover - benign race with concurrent creator
            pass
        except OSError as exc:  # pragma: no cover - defensive OS guard
            raise RunSettingError(f"cannot create checkpoint blob_root {blob_root}: {exc}") from exc
    try:
        dir_fd = os.open(str(blob_root), _DIR_OPEN_FLAGS)
    except OSError as exc:
        raise RunSettingError(f"cannot open checkpoint blob_root {blob_root}: {exc}") from exc
    try:
        st = os.fstat(dir_fd)
        if not stat.S_ISDIR(st.st_mode):  # pragma: no cover - guarded by O_DIRECTORY on POSIX
            raise RunSettingError(f"checkpoint blob_root {blob_root} is not a directory")
        if os.name == "posix":
            if created:
                os.fchmod(dir_fd, 0o700)
                st = os.fstat(dir_fd)
            if st.st_uid != os.getuid():  # pragma: no cover - requires multi-user test host
                raise RunSettingError(f"checkpoint blob_root {blob_root} must be owned by current user")
            if stat.S_IMODE(st.st_mode) & 0o077:
                raise RunSettingError(
                    f"checkpoint blob_root {blob_root} has unsafe permissions {oct(stat.S_IMODE(st.st_mode))}; "
                    "expected 0o700"
                )
        return dir_fd
    except BaseException:  # pragma: no cover - defensive fd cleanup on fstat failure
        os.close(dir_fd)
        raise


def _open_plain_dir_fd(root_dir: Path, *, label: str) -> int:
    """Open ``root_dir`` with ``O_DIRECTORY | O_NOFOLLOW``, rejecting symlinks and non-directories."""
    if root_dir.is_symlink():
        raise RunSettingError(f"{label} directory {root_dir} must not be a symlink")
    try:
        dir_fd = os.open(str(root_dir), _DIR_OPEN_FLAGS)
    except OSError as exc:
        raise RunSettingError(f"cannot open {label} directory {root_dir}: {exc}") from exc
    try:
        st = os.fstat(dir_fd)
        if not stat.S_ISDIR(st.st_mode):  # pragma: no cover - guarded by O_DIRECTORY on POSIX
            raise RunSettingError(f"{label} path {root_dir} is not a directory")
        return dir_fd
    except BaseException:  # pragma: no cover - defensive fd cleanup on fstat failure
        os.close(dir_fd)
        raise


def _validate_positive_int(name: str, value: Any) -> int:
    """Require a positive non-bool integer and return it."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise RunSettingError(f"{name} must be a positive integer, got {value!r}")
    return value


def _validate_rel_path(rel: str, *, label: str) -> str:
    """Validate and normalize a confined POSIX relative file path, rejecting traversal and control chars."""
    if not isinstance(rel, str) or not rel:
        raise RunSettingError(f"{label} path must be a non-empty relative path")
    if "\x00" in rel or "\\" in rel or rel.startswith("/"):
        raise RunSettingError(f"{label} path {rel!r} must be a confined POSIX relative path")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in rel):
        raise RunSettingError(f"{label} path {rel!r} contains disallowed control characters")
    parts = rel.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise RunSettingError(f"{label} path {rel!r} contains disallowed path segment")
    return "/".join(parts)


def write_checkpoint_blob(
    blob_root: str | Path,  # Host-only 0o700 directory for checkpoint blobs
    *,
    kind: str,  # Blob kind: "messages", "scratch", or "workspace"
    data: bytes | bytearray,  # Raw bytes to persist
    max_bytes: int = MAX_CHECKPOINT_MESSAGES_BYTES,  # Maximum accepted blob byte size
) -> tuple[str, str]:  # (checkpoint://<kind>.<sha256>.blob URI, sha256_hex)
    """Atomically write a host-only ``0o600`` checkpoint blob and return its URI and SHA-256."""
    if kind not in CHECKPOINT_BLOB_KINDS:
        raise RunSettingError(f"checkpoint blob kind must be one of {CHECKPOINT_BLOB_KINDS}, got {kind!r}")
    if not isinstance(data, (bytes, bytearray)):
        raise RunSettingError(f"checkpoint blob data must be bytes, got {type(data).__name__}")
    cap = _validate_positive_int("max_bytes", max_bytes)
    raw = bytes(data)
    if len(raw) > cap:
        raise RunSettingError(f"checkpoint {kind} blob size {len(raw)} exceeds limit {cap} bytes")
    digest = sha256_bytes(raw)
    filename = f"{kind}.{digest}.blob"
    uri = f"checkpoint://{filename}"
    dir_fd = _open_blob_dir_fd(Path(blob_root), create=True)
    tmp_name = f".tmp-{kind}-{uuid.uuid4().hex}"
    tmp_created = False
    try:
        fd = os.open(tmp_name, _FILE_CREATE_FLAGS, 0o600, dir_fd=dir_fd)
        tmp_created = True
        try:
            if os.name == "posix":
                os.fchmod(fd, 0o600)
            view = memoryview(raw)
            written = 0
            while written < len(raw):
                written += os.write(fd, view[written:])
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp_name, filename, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        tmp_created = False
        try:
            os.fsync(dir_fd)
        except OSError:  # pragma: no cover - some filesystems disallow fsync on directory fds
            pass
    except OSError as exc:  # pragma: no cover - filesystem write/replace failure
        if tmp_created:
            try:
                os.unlink(tmp_name, dir_fd=dir_fd)
            except OSError:
                pass
        raise RunSettingError(f"cannot persist checkpoint {kind} blob: {exc}") from exc
    finally:
        os.close(dir_fd)
    return uri, digest


def read_checkpoint_blob(
    blob_root: str | Path,  # Host-only 0o700 directory for checkpoint blobs
    *,
    uri: str,  # checkpoint://<kind>.<sha256>.blob URI to read
    expected_sha256: str | None = None,  # Optional expected SHA-256 hex digest
    expected_kind: str | None = None,  # Optional expected blob kind ("messages", "scratch", or "workspace")
    max_bytes: int = MAX_CHECKPOINT_MESSAGES_BYTES,  # Maximum accepted blob byte size
) -> bytes:  # Verified raw blob bytes
    """Read and SHA-256-verify a checkpoint blob via ``O_NOFOLLOW`` inside ``blob_root``."""
    if not isinstance(uri, str):
        raise RunSettingError(f"checkpoint blob uri must be a string, got {type(uri).__name__}")
    match = _CHECKPOINT_URI_RE.fullmatch(uri)
    if match is None:
        raise RunSettingError(f"invalid checkpoint blob uri {uri!r}")
    kind, uri_digest = match.group(1), match.group(2)
    if expected_kind is not None:
        if expected_kind not in CHECKPOINT_BLOB_KINDS:
            raise RunSettingError(f"expected_kind must be one of {CHECKPOINT_BLOB_KINDS}, got {expected_kind!r}")
        if kind != expected_kind:
            raise RunSettingError(f"checkpoint blob uri {uri!r} has kind {kind!r}, expected {expected_kind!r}")
    if expected_sha256 is not None:
        if not isinstance(expected_sha256, str) or not _HEX64_RE.fullmatch(expected_sha256):
            raise RunSettingError(f"invalid expected_sha256 {expected_sha256!r}")
        if expected_sha256 != uri_digest:
            raise RunSettingError(
                f"checkpoint blob uri digest {uri_digest!r} does not match expected_sha256 {expected_sha256!r}"
            )
    cap = _validate_positive_int("max_bytes", max_bytes)
    filename = f"{kind}.{uri_digest}.blob"
    dir_fd = _open_blob_dir_fd(Path(blob_root), create=False)
    try:
        try:
            fd = os.open(filename, _FILE_READ_FLAGS, dir_fd=dir_fd)
        except OSError as exc:
            raise RunSettingError(f"cannot open checkpoint blob {uri!r}: {exc}") from exc
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise RunSettingError(f"checkpoint blob {uri!r} is not a regular file")
            if st.st_nlink != 1:
                raise RunSettingError(f"checkpoint blob {uri!r} must not be a hard link")
            if os.name == "posix":
                if st.st_uid != os.getuid():  # pragma: no cover - requires multi-user test host
                    raise RunSettingError(f"checkpoint blob {uri!r} must be owned by current user")
                if stat.S_IMODE(st.st_mode) & 0o077:
                    mode_str = oct(stat.S_IMODE(st.st_mode))
                    raise RunSettingError(f"checkpoint blob {uri!r} has unsafe permissions {mode_str}; expected 0o600")
            if st.st_size > cap:
                raise RunSettingError(f"checkpoint blob {uri!r} size {st.st_size} exceeds limit {cap} bytes")
            chunks: list[bytes] = []
            total = 0
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > cap:  # pragma: no cover - concurrent blob growth TOCTOU guard
                    raise RunSettingError(f"checkpoint blob {uri!r} exceeds limit {cap} bytes while reading")
                chunks.append(chunk)
        finally:
            os.close(fd)
    finally:
        os.close(dir_fd)
    raw = b"".join(chunks)
    actual_digest = sha256_bytes(raw)
    if actual_digest != uri_digest:
        raise RunSettingError(
            f"checkpoint blob {uri!r} failed SHA-256 verification: expected {uri_digest}, got {actual_digest}"
        )
    return raw


def _read_regular_file_at_fd(dir_fd: int, name: str, *, remaining_bytes: int, label: str) -> tuple[bytes, int] | None:
    """Open ``name`` relative to ``dir_fd`` with ``O_NOFOLLOW``; return ``(data, mode)`` or ``None`` for non-regular."""
    try:
        st_l = os.lstat(name, dir_fd=dir_fd)
    except FileNotFoundError:  # pragma: no cover - benign concurrent removal
        return None
    if stat.S_ISLNK(st_l.st_mode) or not stat.S_ISREG(st_l.st_mode):  # pragma: no cover - pre-filtered by walk
        return None
    if st_l.st_nlink != 1:  # pragma: no cover - pre-filtered by walk
        return None
    try:
        fd = os.open(name, _FILE_READ_FLAGS, dir_fd=dir_fd)
    except OSError:  # pragma: no cover - concurrent removal or permission race
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:  # pragma: no cover - TOCTOU guard
            return None
        if st.st_size > remaining_bytes:
            raise RunSettingError(f"{label} snapshot exceeded uncompressed byte limit")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            total += len(chunk)
            if total > remaining_bytes:  # pragma: no cover - concurrent file growth TOCTOU guard
                raise RunSettingError(f"{label} snapshot exceeded uncompressed byte limit")
            chunks.append(chunk)
        mode = stat.S_IMODE(st.st_mode) & 0o777
        return b"".join(chunks), mode
    finally:
        os.close(fd)


def _scan_regular_files_nofollow(
    root_fd: int,
    *,
    label: str,
    max_files: int,
    max_uncompressed_bytes: int,
) -> dict[str, tuple[bytes, int]]:
    """Recursively collect regular single-link files under ``root_fd`` without following symlinks."""
    entries: dict[str, tuple[bytes, int]] = {}
    total_bytes = 0

    def _walk(dir_fd: int, prefix: str) -> None:
        """Traverse subdirectories below ``dir_fd`` with ``O_NOFOLLOW`` and collect regular single-link files."""
        nonlocal total_bytes
        for name in sorted(os.listdir(dir_fd)):
            rel = f"{prefix}/{name}" if prefix else name
            try:
                st = os.lstat(name, dir_fd=dir_fd)
            except OSError:  # pragma: no cover - benign concurrent change
                continue
            if stat.S_ISLNK(st.st_mode):
                continue
            if stat.S_ISDIR(st.st_mode):
                try:
                    sub_fd = os.open(name, _DIR_OPEN_FLAGS, dir_fd=dir_fd)
                except OSError:  # pragma: no cover - concurrent removal or permission race
                    continue
                try:
                    _walk(sub_fd, rel)
                finally:
                    os.close(sub_fd)
                continue
            if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
                continue
            clean_rel = _validate_rel_path(rel, label=label)
            if len(entries) >= max_files:
                raise RunSettingError(f"{label} snapshot exceeded file limit ({max_files})")
            remaining = max_uncompressed_bytes - total_bytes
            loaded = _read_regular_file_at_fd(dir_fd, name, remaining_bytes=remaining, label=label)
            if loaded is None:  # pragma: no cover - concurrent change TOCTOU guard
                continue
            data, mode = loaded
            total_bytes += len(data)
            entries[clean_rel] = (data, mode)

    _walk(root_fd, "")
    return entries


def _build_deterministic_tar_gz(
    entries: Sequence[tuple[str, bytes, int]],
    *,
    max_archive_bytes: int,
    label: str,
) -> bytes:
    """Build a deterministic gzipped PAX tar archive from sorted ``(rel_path, data, mode)`` entries."""
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0) as gz:
        with tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tf:
            for rel, data, mode in sorted(entries, key=lambda item: item[0]):
                clean_rel = _validate_rel_path(rel, label=label)
                ti = tarfile.TarInfo(name=clean_rel)
                ti.size = len(data)
                ti.mtime = 0
                ti.uid = 0
                ti.gid = 0
                ti.uname = ""
                ti.gname = ""
                ti.mode = (mode & 0o777) or 0o644
                tf.addfile(ti, io.BytesIO(data))
    archive = buf.getvalue()
    if len(archive) > max_archive_bytes:
        raise RunSettingError(f"{label} snapshot archive size {len(archive)} exceeds limit {max_archive_bytes} bytes")
    return archive


def _decompress_gzip_bounded(archive_bytes: bytes, *, max_raw_bytes: int, label: str) -> bytes:
    """Decompress gzip bytes with a hard streaming cap to block zip-bomb memory exhaustion."""
    decomp = zlib.decompressobj(16 + zlib.MAX_WBITS)
    out = bytearray()
    view = memoryview(archive_bytes)
    pos = 0
    try:
        while pos < len(view):
            chunk = view[pos : pos + _DECOMPRESS_CHUNK_BYTES]
            pos += len(chunk)
            remaining = max_raw_bytes - len(out)
            piece = decomp.decompress(chunk, remaining + 1)
            out.extend(piece)
            if len(out) > max_raw_bytes:  # pragma: no cover - flush overflow already bounded by loop
                raise RunSettingError(f"{label} snapshot exceeds decompressed size limit")
            if decomp.eof:
                break
        if not decomp.eof:
            tail = decomp.flush(max(1, max_raw_bytes - len(out) + 1))
            out.extend(tail)
            if len(out) > max_raw_bytes:  # pragma: no cover - flush overflow already bounded by loop
                raise RunSettingError(f"{label} snapshot exceeds decompressed size limit")
            if not decomp.eof:
                raise RunSettingError(f"{label} snapshot gzip stream is truncated")
        if decomp.unused_data or pos < len(view):
            raise RunSettingError(f"{label} snapshot contains unexpected trailing bytes after gzip stream")
    except zlib.error as exc:
        raise RunSettingError(f"invalid gzip stream in {label} snapshot: {exc}") from exc
    return bytes(out)


def _extract_tar_gz_safe(
    archive_bytes: bytes,
    *,
    max_files: int,
    max_uncompressed_bytes: int,
    label: str,
) -> dict[str, tuple[bytes, int]]:
    """Decompress and validate a snapshot tar.gz archive into confined ``rel -> (bytes, mode)`` entries."""
    max_tar_bytes = max_uncompressed_bytes + (max_files * _TAR_OVERHEAD_PER_FILE) + _TAR_TRAILER_OVERHEAD
    tar_raw = _decompress_gzip_bounded(archive_bytes, max_raw_bytes=max_tar_bytes, label=label)
    entries: dict[str, tuple[bytes, int]] = {}
    total_bytes = 0
    try:
        with tarfile.open(fileobj=io.BytesIO(tar_raw), mode="r:") as tf:
            for member in tf.getmembers():
                if member.isdir():
                    _validate_rel_path(member.name.rstrip("/"), label=label)
                    continue
                if not member.isreg():
                    raise RunSettingError(f"{label} snapshot contains disallowed non-regular tar entry {member.name!r}")
                clean_rel = _validate_rel_path(member.name, label=label)
                if clean_rel in entries:
                    raise RunSettingError(f"{label} snapshot contains duplicate entry {clean_rel!r}")
                if len(entries) >= max_files:
                    raise RunSettingError(f"{label} snapshot exceeded file limit ({max_files})")
                if member.size < 0 or total_bytes + member.size > max_uncompressed_bytes:
                    raise RunSettingError(
                        f"{label} snapshot exceeded uncompressed byte limit ({max_uncompressed_bytes})"
                    )
                extracted = tf.extractfile(member)
                if extracted is None:  # pragma: no cover - guarded by member.isreg()
                    raise RunSettingError(f"{label} snapshot entry {clean_rel!r} has no file payload")
                data = extracted.read(member.size + 1)
                if len(data) != member.size:  # pragma: no cover - truncated tar member rejected by tarfile
                    raise RunSettingError(f"{label} snapshot entry {clean_rel!r} size mismatch")
                total_bytes += len(data)
                entries[clean_rel] = (data, member.mode & 0o777)
    except tarfile.TarError as exc:
        raise RunSettingError(f"invalid tar archive in {label} snapshot: {exc}") from exc
    return entries


def _open_or_create_subdir_chain(
    root_fd: int,
    parts: Sequence[str],
    *,
    create: bool,
    label: str,
    dir_mode: int = 0o700,
    widen_existing: bool = False,
) -> int | None:
    """Walk ``parts`` below ``root_fd`` using ``O_DIRECTORY | O_NOFOLLOW``, returning an owned fd or ``None``."""
    cur_fd = os.dup(root_fd)
    try:
        for part in parts:
            try:
                next_fd = os.open(part, _DIR_OPEN_FLAGS, dir_fd=cur_fd)
                if widen_existing and os.name == "posix":
                    try:
                        st = os.fstat(next_fd)
                        cur_mode = stat.S_IMODE(st.st_mode)
                        if st.st_uid == os.getuid() and (cur_mode & dir_mode) != dir_mode:
                            os.fchmod(next_fd, cur_mode | dir_mode)
                    except OSError:  # pragma: no cover - best-effort widen on existing host-owned dir
                        pass
            except FileNotFoundError:
                if not create:
                    os.close(cur_fd)
                    return None
                try:
                    os.mkdir(part, dir_mode, dir_fd=cur_fd)
                except FileExistsError:  # pragma: no cover - concurrent mkdir race
                    pass
                except OSError as exc:  # pragma: no cover - directory creation OS error
                    raise RunSettingError(f"cannot create directory {part!r} in {label}: {exc}") from exc
                try:
                    next_fd = os.open(part, _DIR_OPEN_FLAGS, dir_fd=cur_fd)
                except OSError as exc:  # pragma: no cover - directory open race after mkdir
                    raise RunSettingError(f"cannot open directory {part!r} in {label}: {exc}") from exc
                if os.name == "posix":
                    os.fchmod(next_fd, dir_mode)
            except OSError as exc:
                raise RunSettingError(f"cannot traverse {part!r} in {label} safely: {exc}") from exc
            os.close(cur_fd)
            cur_fd = next_fd
        return cur_fd
    except BaseException:
        os.close(cur_fd)
        raise


def _write_tree_nofollow(
    root_fd: int,
    entries: Mapping[str, tuple[bytes, int]],
    *,
    delete_paths: Sequence[str] = (),
    label: str,
    dir_mode: int = 0o700,
    min_file_mode: int = 0o600,
    exec_file_mode: int | None = None,
    widen_existing: bool = False,
) -> tuple[list[str], int]:
    """Apply deletions and atomic ``O_NOFOLLOW`` file writes below ``root_fd``."""
    deleted_count = 0
    file_targets = {_validate_rel_path(r, label=label) for r in entries}
    emptied_ancestors: set[str] = set()
    for rel in sorted(delete_paths):
        clean_rel = _validate_rel_path(rel, label=label)
        parts = clean_rel.split("/")
        parent_fd = _open_or_create_subdir_chain(root_fd, parts[:-1], create=False, label=label)
        if parent_fd is None:
            continue
        leaf = parts[-1]
        try:
            try:
                st = os.lstat(leaf, dir_fd=parent_fd)
            except FileNotFoundError:
                continue
            if stat.S_ISDIR(st.st_mode) and not stat.S_ISLNK(st.st_mode):
                raise RunSettingError(f"cannot delete directory {clean_rel!r} while restoring {label}")
            os.unlink(leaf, dir_fd=parent_fd)
            deleted_count += 1
            for depth in range(len(parts) - 1, 0, -1):
                anc = "/".join(parts[:depth])
                if any(anc == ft or anc.startswith(f"{ft}/") for ft in file_targets):
                    emptied_ancestors.add(anc)
        finally:
            os.close(parent_fd)

    # Remove empty directories that were vacated by deletions and are now replaced by regular files.
    for anc in sorted(emptied_ancestors, key=lambda p: (-p.count("/"), p)):
        anc_parts = anc.split("/")
        parent_fd = _open_or_create_subdir_chain(root_fd, anc_parts[:-1], create=False, label=label)
        if parent_fd is None:  # pragma: no cover - ancestor already removed
            continue
        try:
            try:
                os.rmdir(anc_parts[-1], dir_fd=parent_fd)
            except OSError:  # pragma: no cover - non-empty ancestor kept intact
                pass
        finally:
            os.close(parent_fd)

    restored: list[str] = []
    for rel in sorted(entries):
        clean_rel = _validate_rel_path(rel, label=label)
        data, mode = entries[rel]
        parts = clean_rel.split("/")
        parent_fd = _open_or_create_subdir_chain(
            root_fd, parts[:-1], create=True, label=label, dir_mode=dir_mode, widen_existing=widen_existing
        )
        assert parent_fd is not None
        leaf = parts[-1]
        tmp_name = f".tmp-restore-{uuid.uuid4().hex}"
        tmp_created = False
        try:
            try:
                st_existing = os.lstat(leaf, dir_fd=parent_fd)
            except FileNotFoundError:
                st_existing = None
            if st_existing is not None and (stat.S_ISLNK(st_existing.st_mode) or not stat.S_ISREG(st_existing.st_mode)):
                raise RunSettingError(f"refusing to overwrite non-regular file or symlink {clean_rel!r} in {label}")
            fd = os.open(tmp_name, _FILE_CREATE_FLAGS, 0o600, dir_fd=parent_fd)
            tmp_created = True
            try:
                view = memoryview(data)
                written = 0
                while written < len(data):
                    written += os.write(fd, view[written:])
                if os.name == "posix":
                    if exec_file_mode is not None:
                        safe_mode = exec_file_mode if (mode & 0o111) else min_file_mode
                    else:
                        safe_mode = ((mode & 0o777) | min_file_mode) if mode else min_file_mode
                    os.fchmod(fd, safe_mode)
            finally:
                os.close(fd)
            os.replace(tmp_name, leaf, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            tmp_created = False
            restored.append(clean_rel)
        except OSError as exc:  # pragma: no cover - filesystem write/replace failure
            if tmp_created:
                try:
                    os.unlink(tmp_name, dir_fd=parent_fd)
                except OSError:
                    pass
            raise RunSettingError(f"failed to restore {clean_rel!r} in {label}: {exc}") from exc
        finally:
            os.close(parent_fd)
    return restored, deleted_count


def snapshot_scratch_turns(
    scratch_dir: str | Path,  # Host /scratch directory containing an optional turns/ subdirectory
    blob_root: str | Path,  # Host-only 0o700 checkpoint blob directory
    *,
    max_files: int = MAX_SNAPSHOT_FILES,  # Maximum regular files captured from /scratch/turns/
    max_uncompressed_bytes: int = MAX_SNAPSHOT_UNCOMPRESSED_BYTES,  # Maximum uncompressed bytes across turns/
    max_archive_bytes: int = MAX_SNAPSHOT_ARCHIVE_BYTES,  # Maximum compressed snapshot archive size
) -> str | None:  # checkpoint://scratch.<sha256>.blob URI, or None when turns/ is absent or empty
    """Snapshot single-link files under ``<scratch_dir>/turns/`` into ``blob_root`` without following symlinks."""
    cap_files = _validate_positive_int("max_files", max_files)
    cap_raw = _validate_positive_int("max_uncompressed_bytes", max_uncompressed_bytes)
    cap_arc = _validate_positive_int("max_archive_bytes", max_archive_bytes)
    scratch_fd = _open_plain_dir_fd(Path(scratch_dir), label="scratch")
    try:
        try:
            turns_fd = os.open("turns", _DIR_OPEN_FLAGS, dir_fd=scratch_fd)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise RunSettingError(f"cannot open /scratch/turns safely: {exc}") from exc
        try:
            entries = _scan_regular_files_nofollow(
                turns_fd,
                label="scratch turns",
                max_files=cap_files,
                max_uncompressed_bytes=cap_raw,
            )
        finally:
            os.close(turns_fd)
    finally:
        os.close(scratch_fd)
    if not entries:
        return None
    archive = _build_deterministic_tar_gz(
        [(rel, data, mode) for rel, (data, mode) in entries.items()],
        max_archive_bytes=cap_arc,
        label="scratch turns",
    )
    uri, _digest = write_checkpoint_blob(blob_root, kind="scratch", data=archive, max_bytes=cap_arc)
    return uri


def restore_scratch_turns(
    scratch_dir: str | Path,  # Host /scratch directory receiving restored turns/ files
    blob_root: str | Path,  # Host-only 0o700 checkpoint blob directory
    *,
    snapshot_uri: str,  # checkpoint://scratch.<sha256>.blob URI to restore
    uid_differs: bool = False,  # Docker UID/GID differs from host; restores 0o755 dirs/execs and 0o644 files
    max_files: int = MAX_SNAPSHOT_FILES,  # Maximum regular files allowed in the archive
    max_uncompressed_bytes: int = MAX_SNAPSHOT_UNCOMPRESSED_BYTES,  # Maximum uncompressed bytes allowed
    max_archive_bytes: int = MAX_SNAPSHOT_ARCHIVE_BYTES,  # Maximum compressed archive bytes allowed
) -> list[str]:  # Sorted list of relative paths restored under <scratch_dir>/turns/
    """Verify and restore a ``/scratch/turns/`` snapshot blob into ``scratch_dir`` using ``O_NOFOLLOW``."""
    cap_files = _validate_positive_int("max_files", max_files)
    cap_raw = _validate_positive_int("max_uncompressed_bytes", max_uncompressed_bytes)
    cap_arc = _validate_positive_int("max_archive_bytes", max_archive_bytes)
    archive = read_checkpoint_blob(blob_root, uri=snapshot_uri, expected_kind="scratch", max_bytes=cap_arc)
    entries = _extract_tar_gz_safe(
        archive,
        max_files=cap_files,
        max_uncompressed_bytes=cap_raw,
        label="scratch turns",
    )
    dir_mode = 0o755 if uid_differs else 0o700
    min_file_mode = 0o644 if uid_differs else 0o600
    exec_file_mode = 0o755 if uid_differs else None
    scratch_fd = _open_plain_dir_fd(Path(scratch_dir), label="scratch")
    try:
        turns_fd = _open_or_create_subdir_chain(
            scratch_fd, ("turns",), create=True, label="scratch", dir_mode=dir_mode, widen_existing=uid_differs
        )
        assert turns_fd is not None
        try:
            restored, _deleted = _write_tree_nofollow(
                turns_fd,
                entries,
                label="scratch turns",
                dir_mode=dir_mode,
                min_file_mode=min_file_mode,
                exec_file_mode=exec_file_mode,
                widen_existing=uid_differs,
            )
        finally:
            os.close(turns_fd)
    finally:
        os.close(scratch_fd)
    return restored


def snapshot_workspace_delta(
    workspace_dir: str | Path,  # Mutable host /workspace directory to snapshot
    blob_root: str | Path,  # Host-only 0o700 checkpoint blob directory
    *,
    baseline_dir: str | Path | None = None,  # Optional immutable baseline directory for delta diffing
    max_files: int = MAX_SNAPSHOT_FILES,  # Maximum changed files captured in the delta
    max_uncompressed_bytes: int = MAX_SNAPSHOT_UNCOMPRESSED_BYTES,  # Maximum uncompressed bytes scanned
    max_archive_bytes: int = MAX_SNAPSHOT_ARCHIVE_BYTES,  # Maximum compressed snapshot archive size
) -> str | None:  # checkpoint://workspace.<sha256>.blob URI, or None when no files changed or were deleted
    """Snapshot added, content-modified, and deleted single-link files in ``workspace_dir`` vs ``baseline_dir``."""
    cap_files = _validate_positive_int("max_files", max_files)
    cap_raw = _validate_positive_int("max_uncompressed_bytes", max_uncompressed_bytes)
    cap_arc = _validate_positive_int("max_archive_bytes", max_archive_bytes)
    ws_fd = _open_plain_dir_fd(Path(workspace_dir), label="workspace")
    try:
        ws_entries = _scan_regular_files_nofollow(
            ws_fd,
            label="workspace",
            max_files=cap_files,
            max_uncompressed_bytes=cap_raw,
        )
    finally:
        os.close(ws_fd)

    base_entries: dict[str, tuple[bytes, int]] = {}
    if baseline_dir is not None:
        base_fd = _open_plain_dir_fd(Path(baseline_dir), label="workspace baseline")
        try:
            base_entries = _scan_regular_files_nofollow(
                base_fd,
                label="workspace baseline",
                max_files=cap_files,
                max_uncompressed_bytes=cap_raw,
            )
        finally:
            os.close(base_fd)

    changed: dict[str, tuple[bytes, int]] = {}
    for rel, (data, mode) in ws_entries.items():
        base_item = base_entries.get(rel)
        if base_item is None or base_item[0] != data:
            changed[rel] = (data, mode)
    deleted = sorted(rel for rel in base_entries if rel not in ws_entries)
    if not changed and not deleted:
        return None

    manifest_bytes = _canonical(
        {
            "schema": WORKSPACE_DELTA_SCHEMA,
            "files": sorted(changed),
            "deleted": deleted,
        }
    ).encode("utf-8")
    if len(manifest_bytes) > _MAX_WORKSPACE_MANIFEST_BYTES:
        raise RunSettingError(
            f"workspace delta manifest size {len(manifest_bytes)} exceeds limit {_MAX_WORKSPACE_MANIFEST_BYTES} bytes"
        )
    tar_entries: list[tuple[str, bytes, int]] = [("manifest.json", manifest_bytes, 0o600)]
    for rel in sorted(changed):
        data, mode = changed[rel]
        tar_entries.append((f"files/{rel}", data, mode))
    archive = _build_deterministic_tar_gz(tar_entries, max_archive_bytes=cap_arc, label="workspace delta")
    uri, _digest = write_checkpoint_blob(blob_root, kind="workspace", data=archive, max_bytes=cap_arc)
    return uri


def restore_workspace_delta(
    workspace_dir: str | Path,  # Mutable host /workspace directory receiving the restored delta
    blob_root: str | Path,  # Host-only 0o700 checkpoint blob directory
    *,
    snapshot_uri: str,  # checkpoint://workspace.<sha256>.blob URI to restore
    uid_differs: bool = False,  # Docker UID/GID differs from host; restores 0o777 dirs/execs and 0o666 files
    max_files: int = MAX_SNAPSHOT_FILES,  # Maximum files permitted in the archive
    max_uncompressed_bytes: int = MAX_SNAPSHOT_UNCOMPRESSED_BYTES,  # Maximum uncompressed bytes permitted
    max_archive_bytes: int = MAX_SNAPSHOT_ARCHIVE_BYTES,  # Maximum compressed archive bytes permitted
) -> tuple[list[str], int]:  # (sorted_restored_rel_paths, deleted_count)
    """Verify and apply a ``/workspace`` delta snapshot blob into ``workspace_dir`` using ``O_NOFOLLOW``."""
    cap_files = _validate_positive_int("max_files", max_files)
    cap_raw = _validate_positive_int("max_uncompressed_bytes", max_uncompressed_bytes)
    cap_arc = _validate_positive_int("max_archive_bytes", max_archive_bytes)
    archive = read_checkpoint_blob(blob_root, uri=snapshot_uri, expected_kind="workspace", max_bytes=cap_arc)
    # Allow 1 extra entry and separate manifest budget for manifest.json alongside workspace file payloads.
    raw_entries = _extract_tar_gz_safe(
        archive,
        max_files=cap_files + 1,
        max_uncompressed_bytes=cap_raw + _MAX_WORKSPACE_MANIFEST_BYTES,
        label="workspace delta",
    )
    manifest_item = raw_entries.get("manifest.json")
    if manifest_item is None:
        raise RunSettingError("workspace delta snapshot is missing manifest.json")
    if len(manifest_item[0]) > _MAX_WORKSPACE_MANIFEST_BYTES:
        raise RunSettingError("workspace delta snapshot manifest.json exceeds size limit")
    try:
        manifest = json.loads(manifest_item[0].decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise RunSettingError(f"workspace delta snapshot manifest.json is invalid JSON: {exc}") from exc
    if not isinstance(manifest, dict) or manifest.get("schema") != WORKSPACE_DELTA_SCHEMA:
        raise RunSettingError("workspace delta snapshot manifest.json has unsupported schema")
    declared_files = manifest.get("files")
    declared_deleted = manifest.get("deleted")
    if not isinstance(declared_files, list) or not isinstance(declared_deleted, list):
        raise RunSettingError("workspace delta snapshot manifest.json must declare list 'files' and 'deleted'")
    clean_declared_files = [_validate_rel_path(p, label="workspace delta file") for p in declared_files]
    clean_deleted = [_validate_rel_path(p, label="workspace delta deleted") for p in declared_deleted]
    if len(set(clean_declared_files)) != len(clean_declared_files):
        raise RunSettingError("workspace delta snapshot manifest.json contains duplicate file entries")
    if len(set(clean_deleted)) != len(clean_deleted):
        raise RunSettingError("workspace delta snapshot manifest.json contains duplicate deleted entries")
    if set(clean_declared_files) & set(clean_deleted):
        raise RunSettingError("workspace delta snapshot cannot both restore and delete the same path")

    restored_map: dict[str, tuple[bytes, int]] = {}
    restored_bytes = 0
    for key, val in raw_entries.items():
        if key == "manifest.json":
            continue
        if not key.startswith("files/"):
            raise RunSettingError(f"workspace delta snapshot contains unexpected entry {key!r}")
        rel = _validate_rel_path(key[len("files/") :], label="workspace delta file")
        restored_bytes += len(val[0])
        if restored_bytes > cap_raw:
            raise RunSettingError(f"workspace delta snapshot exceeded uncompressed byte limit ({cap_raw})")
        restored_map[rel] = val
    if set(restored_map) != set(clean_declared_files):
        raise RunSettingError("workspace delta snapshot archive entries do not match manifest.json files")

    dir_mode = 0o777 if uid_differs else 0o700
    min_file_mode = 0o666 if uid_differs else 0o600
    exec_file_mode = 0o777 if uid_differs else None
    ws_fd = _open_plain_dir_fd(Path(workspace_dir), label="workspace")
    try:
        if uid_differs and os.name == "posix":
            try:
                st = os.fstat(ws_fd)
                cur_mode = stat.S_IMODE(st.st_mode)
                if st.st_uid == os.getuid() and (cur_mode & dir_mode) != dir_mode:
                    os.fchmod(ws_fd, cur_mode | dir_mode)
            except OSError:  # pragma: no cover - best-effort widen on workspace root
                pass
        return _write_tree_nofollow(
            ws_fd,
            restored_map,
            delete_paths=clean_deleted,
            label="workspace",
            dir_mode=dir_mode,
            min_file_mode=min_file_mode,
            exec_file_mode=exec_file_mode,
            widen_existing=uid_differs,
        )
    finally:
        os.close(ws_fd)
