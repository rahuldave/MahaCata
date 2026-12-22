"""Lock-free content-addressed node blob cache and copy-on-write projection.

``NodeBlobCache`` implements ``Cache`` without host ``fcntl.flock`` locks so
multiple containers or worker processes on a node can share cached downloads
safely::

    <root>/blobs/sha256/<ab>/<cd>/<sha256>           immutable file blobs (mode 0444)
    <root>/trees/<kind>/<digest>/<name>              immutable read-only snapshots
    <root>/.provcat-node/folders/<key>/<ver_hash>/   immutable versioned folder installs
    <root>/.provcat-node/meta/<hash>.json            atomic file version -> blob records
    <root>/.provcat-node/done/<hash>.json            atomic folder version -> dir records
    <root>/.provcat-node/refs/<hash>.json            atomic pinned ref records
    <root>/.provcat-node/tmp/                        staging directory for atomic renames

Every file and folder is written immutably into a unique temporary path under
``.provcat-node/tmp`` and moved into place atomically so concurrent writers
never overwrite each other's bytes or delete an active peer directory.
``project_readonly`` and ``project_writable`` clone blobs into per-run staging
folders using copy-on-write where the filesystem supports it, and explicitly
reject symlinks and hardlinks (shared inodes).
"""

from __future__ import annotations

import contextlib
import errno
import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path

from .cache import (
    Cache,
    _bytes_of,
    _clone,
    _digest,
    _freeze,
    _remove,
    _sha256,
    _thaw,
    kind_of,
    tree_digest,
    tree_digest_or_none,
)
from .errors import StoreError
from .uri import _check_segment

__all__ = [
    "NodeBlobCache",
    "assert_distinct_inodes",
    "project_readonly",
    "project_writable",
]

NODE_META = ".provcat-node"
_SHA256_RE = re.compile(r"^[0-9a-f]{64}\Z")


def _file_identity(path: Path) -> tuple[int, int]:
    """Return the (device, inode) pair identifying a regular file on disk."""
    st = path.lstat()
    return (st.st_dev, st.st_ino)


def _reject_symlinks(path: Path) -> None:
    """Reject symlinks, missing paths, and special files before cloning or changing permissions."""
    if path.is_symlink():
        raise StoreError(f"{path} is a symbolic link; projection accepts plain files and folders only")
    if path.is_file():
        return
    if not path.is_dir():
        raise StoreError(f"{path} is not a plain file or folder")
    for p in path.rglob("*"):
        if p.is_symlink() or not (p.is_file() or p.is_dir()):
            raise StoreError(f"{p} is not a plain file or folder; projection accepts plain files and folders only")


def assert_distinct_inodes(
    src: Path,  # Source file or folder in the cache
    dest: Path,  # Projected copy or CoW clone in a run folder
) -> None:  # Returns when no file shares an inode; raises StoreError on hardlink, symlink, or kind mismatch
    """Verify that ``dest`` shares no file inode with ``src``, forbidding hardlinks and symlinks."""
    _reject_symlinks(src)
    _reject_symlinks(dest)
    if src.is_file() and dest.is_file():
        if _file_identity(src) == _file_identity(dest):
            raise StoreError(f"hardlink forbidden: {dest} shares inode with {src}")
        return
    if src.is_dir() and dest.is_dir():
        src_inodes = {_file_identity(p) for p in src.rglob("*") if p.is_file()}
        for p in dest.rglob("*"):
            if p.is_file() and _file_identity(p) in src_inodes:
                raise StoreError(f"hardlink forbidden: {p} shares inode with source tree {src}")
        return
    raise StoreError(f"cannot verify distinct inodes across mismatched types: {src} vs {dest}")


def project_readonly(
    src: Path,  # Source file or folder to project
    dest: Path,  # Destination path inside a run staging directory (must not already exist)
) -> str:  # Verified SHA-256 tree_digest of dest; raises StoreError on symlink, existing dest, or hardlink
    """Copy ``src`` to ``dest`` via copy-on-write when available, freeze read-only, and forbid hardlinks."""
    if dest.exists() or dest.is_symlink():
        raise StoreError(f"projection destination already exists: {dest}")
    _reject_symlinks(src)
    _clone(src, dest)
    assert_distinct_inodes(src, dest)
    digest = tree_digest(dest)
    _freeze(dest)
    return digest


def project_writable(
    src: Path,  # Source file or folder to project into a writable workspace
    dest: Path,  # Destination path inside a run workspace directory (must not already exist)
) -> None:  # Populates writable copy at dest; raises StoreError on symlink, existing dest, or hardlink
    """Copy ``src`` to ``dest`` via copy-on-write when available, make writable, and forbid hardlinks."""
    if dest.exists() or dest.is_symlink():
        raise StoreError(f"projection destination already exists: {dest}")
    _reject_symlinks(src)
    _clone(src, dest)
    assert_distinct_inodes(src, dest)
    _thaw(dest)


class NodeBlobCache(Cache):
    """Lock-free content-addressed node cache implementing ``Cache`` without ``fcntl.flock``.

    Blobs are stored once under ``blobs/sha256/<ab>/<cd>/<digest>`` with mode
    ``0o444`` and versioned folders live under immutable paths in
    ``.provcat-node/folders/``. Concurrent processes and containers on the same
    node share immutable blobs and folders safely without file locks.
    """

    lock_free: bool = True

    def __init__(
        self,
        root: str | Path,  # Node cache root directory on local storage
    ) -> None:
        self.root = Path(root).expanduser().resolve()

    def _tmpdir(self) -> Path:
        """Ensure and return the atomic staging temporary directory."""
        d = self.root / NODE_META / "tmp"
        d.mkdir(parents=True, exist_ok=True)
        return d

    def _record(self, kind: str, store: str, key: Iterable[str]) -> Path:
        """Return the JSON metadata file path for one store and key pair."""
        return self.root / NODE_META / kind / f"{_digest(store, key)}.json"

    def _write_atomic(
        self,
        dest: Path,
        fill: Callable[[Path], None],
    ) -> None:
        """Write to a unique temporary file and atomically replace dest."""
        tmp_path: Path | None = None
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=self._tmpdir(), prefix="f-")
            os.close(fd)
            tmp_path = Path(tmp)
            fill(tmp_path)
            if dest.is_dir() and not dest.is_symlink():
                self._move_aside(dest)
            os.replace(tmp_path, dest)
            tmp_path = None
        except OSError as exc:
            raise StoreError(f"cannot write {dest} in node cache: {exc}") from exc
        finally:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)

    @staticmethod
    def _read_json(path: Path) -> dict | None:
        """Read a JSON object from disk, returning None if missing or corrupt."""
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else None
        except (OSError, ValueError):
            return None

    def _write_json(self, path: Path, data: dict) -> None:
        """Atomically write a JSON mapping to disk."""
        self._write_atomic(path, lambda t: t.write_text(json.dumps(data), encoding="utf-8"))

    def _move_aside(self, target: Path) -> None:
        """Atomically move a corrupt or obsolete target into a tmp dir and remove it."""
        if target.is_symlink():
            target.unlink(missing_ok=True)
            return
        if target.is_dir():
            with contextlib.suppress(OSError):
                target.chmod(0o755)
        old_dir = Path(tempfile.mkdtemp(dir=self._tmpdir(), prefix="old-"))
        try:
            os.replace(target, old_dir / "x")
        except FileNotFoundError:
            return
        except OSError:
            _remove(target)
        finally:
            if (old_dir / "x").exists():
                _thaw(old_dir / "x")
            shutil.rmtree(old_dir, ignore_errors=True)

    # ---- content-addressed blobs ---------------------------------------------

    def blob_path(
        self,
        digest: str,  # 64-character lowercase hex SHA-256 digest
    ) -> Path:  # Sharded path blobs/sha256/<ab>/<cd>/<digest>
        """Return the sharded blob path for a validated SHA-256 digest."""
        if not isinstance(digest, str):
            raise StoreError(f"invalid SHA-256 blob digest {digest!r}")
        clean = digest.strip().lower()
        if not _SHA256_RE.fullmatch(clean):
            raise StoreError(f"invalid SHA-256 blob digest {digest!r}")
        return self.root / "blobs" / "sha256" / clean[:2] / clean[2:4] / clean

    def get_blob(
        self,
        digest: str,  # 64-character lowercase hex SHA-256 digest
    ) -> Path | None:  # Verified immutable blob Path, or None when absent or tampered
        """Return the cached blob path when present, non-symlink, and matching its SHA-256."""
        path = self.blob_path(digest)
        if path.is_symlink() or not path.is_file():
            return None
        try:
            if _sha256(path) != digest.strip().lower():
                return None
        except OSError:
            return None
        return path

    def _install_blob(self, fill: Callable[[Path], str]) -> tuple[Path, str]:
        """Stage a blob via fill(tmp_path) -> sha256 and atomically install it as 0o444."""
        tmp_path: Path | None = None
        try:
            fd, tmp = tempfile.mkstemp(dir=self._tmpdir(), prefix="b-")
            os.close(fd)
            tmp_path = Path(tmp)
            digest = fill(tmp_path)
            dest = self.blob_path(digest)
            existing = self.get_blob(digest)
            if existing is not None:
                return existing, digest
            dest.parent.mkdir(parents=True, exist_ok=True)
            tmp_path.chmod(0o444)
            if dest.is_dir() and not dest.is_symlink():
                self._move_aside(dest)
            os.replace(tmp_path, dest)
            tmp_path = None
            return dest, digest
        except OSError as exc:
            raise StoreError(f"cannot install blob in node cache: {exc}") from exc
        finally:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)

    def put_blob_bytes(
        self,
        data: bytes,  # Raw bytes to store content-addressed under blobs/sha256/
    ) -> tuple[Path, str]:  # (immutable 0o444 blob path, lowercase hex SHA-256 digest)
        """Store raw bytes atomically as an immutable ``0o444`` blob and return its path and SHA-256."""
        digest = hashlib.sha256(data).hexdigest()
        existing = self.get_blob(digest)
        if existing is not None:
            return existing, digest

        def _write(tmp: Path) -> str:
            """Write raw bytes to the staging file and return their SHA-256."""
            tmp.write_bytes(data)
            return digest

        return self._install_blob(_write)

    def put_blob(
        self,
        src: Path,  # Plain local file to hash and install into blobs/sha256/
    ) -> tuple[Path, str]:  # (immutable 0o444 blob path, lowercase hex SHA-256 digest)
        """Copy a plain file atomically into ``blobs/sha256/`` and return its path and SHA-256."""
        if src.is_symlink() or not src.is_file():
            raise StoreError(f"{src} must be a plain file to store in node blob cache")

        def _copy(tmp: Path) -> str:
            """Copy the source file to the staging file and return its SHA-256."""
            shutil.copyfile(src, tmp)
            return _sha256(tmp)

        return self._install_blob(_copy)

    # ---- Cache ABC implementation (lock-free, immutable storage) -------------

    def path(
        self,
        store: str,  # The store's name
        key: Iterable[str],  # The path segments under the store
    ) -> Path:  # Logical cache path under store/ for a store key
        """Return the logical store cache path of a store key."""
        return self.root.joinpath("store", _check_segment(store), *[_check_segment(k) for k in key])

    def get(
        self,
        store: str,  # The store's name
        key: list[str],  # The path segments under the store
        version: str | None,  # The version wanted; None accepts any cached version
    ) -> Path | None:  # Immutable verified blob path; None when missing, tampered, or another version
        """Return the content-verified immutable blob for a cached key and version."""
        record = self._record("meta", store, key)
        meta = self._read_json(record)
        if meta is None:
            return None
        if version is not None and meta.get("version") != version:
            return None
        want = meta.get("file")
        if not isinstance(want, dict):
            return None
        sha = want.get("sha256")
        size = want.get("size")
        if not isinstance(sha, str) or not _SHA256_RE.fullmatch(sha):
            return None
        blob = self.get_blob(sha)
        if blob is None:
            return None
        try:
            if blob.stat().st_size != size:
                return None
        except OSError:
            return None
        if _bytes_of(self._read_json(record)) != _bytes_of(meta):
            return None
        return blob

    def put(
        self,
        store: str,  # The store's name
        key: list[str],  # The path segments under the store
        fill: Callable[[Path], str | None],  # Writes the temporary file and may return its version
        version: str | None = None,  # The version to record when fill returns None
    ) -> Path:  # Immutable verified blob path under blobs/sha256/
        """Write a cached file as an immutable blob and atomically record its version without flock."""
        got: dict[str, object] = {}

        def _stage(tmp: Path) -> str:
            """Populate the temporary file, capture version and size, and return its SHA-256."""
            ver = fill(tmp) or version
            if ver is None:
                raise StoreError(f"no version for {self.path(store, key)}")
            got["version"] = ver
            got["size"] = tmp.stat().st_size
            return _sha256(tmp)

        blob, sha = self._install_blob(_stage)
        self._write_json(
            self._record("meta", store, key),
            {
                "store": store,
                "key": key,
                "version": got["version"],
                "file": {"size": got["size"], "sha256": sha},
            },
        )
        return blob

    def folder_done(
        self,
        store: str,  # The store's name
        key: list[str],  # The path segments of the folder
        version: str | None,  # The version wanted; None accepts any
    ) -> Path | None:  # The cached immutable folder when fetched whole at that version; else None
        """Find a folder that was fetched whole into an immutable versioned directory."""
        done = self._read_json(self._record("done", store, key))
        if done is None:
            return None
        if version is not None and done.get("version") != version:
            return None
        raw_path = done.get("path")
        p = Path(raw_path) if isinstance(raw_path, str) and raw_path else self.path(store, key)
        if p.is_symlink():
            return None
        try:
            resolved = p.resolve()
        except OSError:
            return None
        allowed_roots = (self.root / NODE_META / "folders", self.root / "store")
        if not any(resolved != ar and resolved.is_relative_to(ar) for ar in allowed_roots) or not resolved.is_dir():
            return None
        return resolved

    def covered(
        self,
        store: str,  # The store's name
        key: list[str],  # The path segments of the file or folder
        version: str,  # The version the whole folder must have been fetched at
        min_len: int,  # The shortest key prefix to check
    ) -> Path | None:  # The cached file or folder; None when no covering folder exists
        """Return the cached file or folder if an enclosing immutable folder was fetched whole."""
        for n in range(len(key), min_len - 1, -1):
            base = self.folder_done(store, key[:n], version)
            if base is not None:
                rel = [_check_segment(part) for part in key[n:]]
                candidate = base.joinpath(*rel) if rel else base
                if not candidate.is_symlink() and candidate.exists():
                    return candidate
        return None

    def mark_folder(
        self,
        store: str,  # The store's name
        key: list[str],  # The path segments of the folder
        version: str,  # The version it was fetched at
    ) -> None:  # Writes the atomic folder completion marker
        """Record that a folder was fetched whole at a version."""
        self._write_json(
            self._record("done", store, key),
            {"store": store, "key": key, "version": version, "path": str(self.path(store, key))},
        )

    def unmark_folder(
        self,
        store: str,  # The store's name
        key: list[str],  # The path segments of the folder
    ) -> None:  # Deletes the completion marker if present
        """Forget that a folder was fetched whole."""
        self._record("done", store, key).unlink(missing_ok=True)

    def prune(
        self,
        store: str,  # The store's name
        key: list[str],  # The path segments of the folder
        keep: set[tuple[str, ...]],  # Relative path tuples under the folder to keep
    ) -> None:  # Removes stale cached files and empty folders
        """Delete stale files under ``path(store, key)`` whose relative paths are not in keep."""
        base = self.path(store, key)
        if base.is_symlink() or not base.is_dir():
            return
        for f in sorted(base.rglob("*"), reverse=True):
            rel = f.relative_to(base).parts
            if f.is_symlink() or (f.is_file() and rel not in keep):
                f.unlink(missing_ok=True)
                self._record("meta", store, key + list(rel)).unlink(missing_ok=True)
            elif f.is_dir() and not any(f.iterdir()):
                with contextlib.suppress(OSError):
                    f.rmdir()

    @contextlib.contextmanager
    def lock(
        self,
        store: str,  # The store's name
        key: list[str],  # The path segments (unused; NodeBlobCache is lock-free)
    ) -> Iterator[None]:  # No-op context manager
        """Lock-free context manager; concurrency safety uses immutable content-addressed installs."""
        yield

    def _version_folder_path(self, store: str, key: list[str], version: str) -> Path:
        """Return the immutable directory path for one (store, key, version) folder install."""
        ver_hash = hashlib.sha256(version.encode("utf-8")).hexdigest()
        return self.root / NODE_META / "folders" / _digest(store, key) / ver_hash

    def install_folder(
        self,
        store: str,  # The store's name
        key: list[str],  # The path segments of the folder
        version: str,  # The version of the folder recorded once installed
        fill: Callable[[Path], None],  # Populates the temporary folder before atomic install
    ) -> Path:  # Immutable cached folder directory for this version
        """Build a folder with fill(tmp_dir) and install it immutably per version without flock."""
        hit = self.folder_done(store, key, version)
        if hit is not None:
            return hit
        dest = self._version_folder_path(store, key, version)
        tmp: Path | None = None
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest_ready = False
            try:
                st = os.lstat(dest)
            except FileNotFoundError:
                st = None
            if st is not None:
                if stat.S_ISDIR(st.st_mode):
                    dest_ready = True
                else:
                    try:
                        os.unlink(dest)
                    except FileNotFoundError:
                        pass
                    except OSError as exc:
                        if exc.errno not in (errno.EISDIR, errno.EPERM):
                            raise
                        try:
                            st_retry = os.lstat(dest)
                        except FileNotFoundError:
                            st_retry = None
                        if st_retry is not None and stat.S_ISDIR(st_retry.st_mode):
                            dest_ready = True
                        elif st_retry is not None:
                            raise
            if not dest_ready:
                tmp = Path(tempfile.mkdtemp(dir=self._tmpdir(), prefix="d-"))
                fill(tmp)
                try:
                    os.rename(tmp, dest)
                    tmp = None
                except OSError as exc:
                    if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST):
                        raise
                    try:
                        st_after = os.lstat(dest)
                    except FileNotFoundError:
                        raise exc from None
                    if not stat.S_ISDIR(st_after.st_mode):
                        raise
        except OSError as exc:
            raise StoreError(f"cannot write {dest} in node cache: {exc}") from exc
        finally:
            if tmp is not None:
                shutil.rmtree(tmp, ignore_errors=True)
        self._write_json(
            self._record("done", store, key),
            {"store": store, "key": key, "version": version, "path": str(dest)},
        )
        return dest

    def get_ref(
        self,
        store: str,  # The store's name
        name: list[str],  # The moving name segments
    ) -> str | None:  # The version it was pinned to; None when never pinned
        """Read the version that a moving name was last pinned to."""
        data = self._read_json(self._record("refs", store, name))
        return data.get("value") if data else None

    def set_ref(
        self,
        store: str,  # The store's name
        name: list[str],  # The moving name segments
        value: str,  # The fixed version it now points to
    ) -> None:  # Records the pinned ref atomically
        """Record the version that a moving name points at."""
        self._write_json(self._record("refs", store, name), {"store": store, "name": name, "value": value})

    def snapshot(
        self,
        src: Path,  # Local file or folder to snapshot
        name: str,  # Final path segment for the read-only snapshot entry
    ) -> tuple[Path, str]:  # (read-only snapshot path under trees/, SHA-256 tree digest)
        """Install blobs into ``blobs/sha256/`` and materialize a lock-free read-only snapshot under ``trees/``."""
        _check_segment(name)
        _reject_symlinks(src)
        tmp: Path | None = None
        staged: Path | None = None
        try:
            tmp = Path(tempfile.mkdtemp(dir=self._tmpdir(), prefix="s-"))
            staged = tmp / name
            _clone(src, staged)
            assert_distinct_inodes(src, staged)
            kind = kind_of(staged)
            digest = tree_digest(staged)
            if kind == "file":
                self.put_blob(staged)
            else:
                for entry in sorted(staged.rglob("*")):
                    if entry.is_file():
                        self.put_blob(entry)
            dest = self._install_tree(staged, kind, digest, name)
            return dest, digest
        except OSError as exc:
            raise StoreError(f"cannot write a snapshot of {src} in node cache: {exc}") from exc
        finally:
            if staged is not None and staged.exists():
                _thaw(staged)
            if tmp is not None:
                shutil.rmtree(tmp, ignore_errors=True)

    @staticmethod
    def _ensure_dir_frozen(dest: Path) -> None:
        """Idempotently ensure an installed snapshot directory is read-only (0o555)."""
        if dest.is_dir() and not dest.is_symlink():
            with contextlib.suppress(OSError):
                dest.chmod(0o555)

    @staticmethod
    def _is_valid_tree(dest: Path, kind: str, digest: str) -> bool:
        """Return True when dest exists (not a symlink) and matches expected kind and tree digest."""
        try:
            if dest.is_symlink() or not dest.exists():
                return False
            return kind_of(dest) == kind and tree_digest_or_none(dest) == digest
        except (OSError, StoreError):
            return False

    def _install_tree(self, staged: Path, kind: str, digest: str, name: str) -> Path:
        """Freeze staged entry and atomically move it into ``trees/<kind>/<digest>/<name>``."""
        dest = self.root / "trees" / kind / digest / name
        if self._is_valid_tree(dest, kind, digest):
            self._ensure_dir_frozen(dest)
            return dest
        dest.parent.mkdir(parents=True, exist_ok=True)
        _freeze(staged, top=False)
        for attempt in range(2):
            try:
                os.rename(staged, dest)
                self._ensure_dir_frozen(dest)
                return dest
            except OSError as exc:
                if self._is_valid_tree(dest, kind, digest):
                    self._ensure_dir_frozen(dest)
                    return dest
                if attempt == 0 and exc.errno in (errno.EEXIST, errno.ENOTEMPTY, errno.ENOTDIR, errno.EISDIR):
                    self._move_aside(dest)
                    continue
                raise
        raise StoreError(f"cannot install snapshot tree at {dest}")  # pragma: no cover - unreachable

    def materialize_from_blobs(
        self,
        name: str,  # Final path segment for the read-only snapshot entry
        kind: str,  # Entry kind: "file" or "folder"
        expected_digest: str,  # Expected SHA-256 tree_digest of the assembled snapshot
        files: Iterable[tuple[str, str]],  # Pairs of (relative_posix_path, blob_sha256)
        empty_dirs: Iterable[str] = (),  # Relative POSIX paths of empty subdirectories for folders
    ) -> Path:  # Verified read-only snapshot path under trees/<kind>/<expected_digest>/<name>
        """Assemble a verified read-only snapshot under ``trees/`` by CoW-cloning cached blobs."""
        _check_segment(name)
        if kind not in ("file", "folder"):
            raise StoreError(f"unsupported snapshot kind {kind!r}")
        if not isinstance(expected_digest, str):
            raise StoreError(f"invalid expected digest {expected_digest!r}")
        clean_digest = expected_digest.strip().lower()
        if not _SHA256_RE.fullmatch(clean_digest):
            raise StoreError(f"invalid expected digest {expected_digest!r}")
        dest = self.root / "trees" / kind / clean_digest / name
        if (
            dest.exists()
            and not dest.is_symlink()
            and kind_of(dest) == kind
            and tree_digest_or_none(dest) == clean_digest
        ):
            self._ensure_dir_frozen(dest)
            return dest
        tmp: Path | None = None
        staged: Path | None = None
        file_list = list(files)
        try:
            tmp = Path(tempfile.mkdtemp(dir=self._tmpdir(), prefix="m-"))
            staged = tmp / name
            if kind == "file":
                if len(file_list) != 1:
                    raise StoreError(f"file snapshot {name!r} requires exactly one blob, got {len(file_list)}")
                blob = self.get_blob(file_list[0][1])
                if blob is None:
                    raise StoreError(f"missing or corrupt blob {file_list[0][1]} for {name!r}")
                _clone(blob, staged)
                assert_distinct_inodes(blob, staged)
            else:
                staged.mkdir(parents=True, exist_ok=True)
                dir_parts_list: list[tuple[str, ...]] = []
                seen_dirs: set[tuple[str, ...]] = set()
                for rel_dir in empty_dirs:
                    if not isinstance(rel_dir, str) or not rel_dir or rel_dir.startswith("/") or rel_dir.endswith("/"):
                        raise StoreError(f"invalid relative directory path {rel_dir!r}")
                    parts = tuple(_check_segment(part) for part in rel_dir.split("/"))
                    dir_parts_list.append(parts)
                    for idx in range(1, len(parts) + 1):
                        seen_dirs.add(parts[:idx])
                file_entries: list[tuple[tuple[str, ...], str, str]] = []
                seen_files: set[tuple[str, ...]] = set()
                for rel_path, blob_sha in file_list:
                    if (
                        not isinstance(rel_path, str)
                        or not rel_path
                        or rel_path.startswith("/")
                        or rel_path.endswith("/")
                    ):
                        raise StoreError(f"invalid relative file path {rel_path!r}")
                    parts = tuple(_check_segment(part) for part in rel_path.split("/"))
                    if parts in seen_files:
                        raise StoreError(f"duplicate file path {rel_path!r} in snapshot {name!r}")
                    if parts in seen_dirs:
                        raise StoreError(f"path collision between file and folder at {rel_path!r}")
                    for idx in range(1, len(parts)):
                        prefix = parts[:idx]
                        if prefix in seen_files:
                            raise StoreError(f"path collision between file and folder at {'/'.join(prefix)!r}")
                        seen_dirs.add(prefix)
                    seen_files.add(parts)
                    file_entries.append((parts, rel_path, blob_sha))
                for parts in dir_parts_list:
                    staged.joinpath(*parts).mkdir(parents=True, exist_ok=True)
                for parts, rel_path, blob_sha in file_entries:
                    blob = self.get_blob(blob_sha)
                    if blob is None:
                        raise StoreError(f"missing or corrupt blob {blob_sha} for {rel_path!r}")
                    target = staged.joinpath(*parts)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    _clone(blob, target)
                    assert_distinct_inodes(blob, target)
            actual = tree_digest(staged)
            if actual != clean_digest:
                raise StoreError(f"materialized snapshot {name!r} digest {actual} != expected {clean_digest}")
            return self._install_tree(staged, kind, clean_digest, name)
        except OSError as exc:
            raise StoreError(f"cannot materialize snapshot {name!r} in node cache: {exc}") from exc
        finally:
            if staged is not None and staged.exists():
                _thaw(staged)
            if tmp is not None:
                shutil.rmtree(tmp, ignore_errors=True)
