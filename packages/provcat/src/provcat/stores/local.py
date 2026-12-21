"""The local file system for ``file:///absolute/path`` and rooted local stores.

Files are already local, so working-tree fetch returns the path itself and the
cache is not used. put writes a file through a temporary file in the same
folder, so a reader never sees half of it, and makes the folders it needs. The
file keeps the mode of the file it replaces. put replaces the file, so a hard
link to the old file keeps the old bytes, and put refuses to write over a link.

A crash can leave a temporary file named .NAME.XXXXXXXX beside it. The option
``root`` confines the store to one folder, making a URI path relative to that
folder. A path that leaves the root through a symbolic link is refused.

When ``root`` is set and ``versioned`` is true (the default), the store also
supports content-addressed folder commits under ``<root>/.provcat/``, matching
object-store commits (``commit``, ``pin``, ``log``, and ``?at=commit:<id>``).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote

from ..cache import Cache, find_twins
from ..errors import CommitsNotSupported, NotFound, NothingToCommit, StoreError, UriError
from ..uri import Selector, Uri, _check_segment
from . import CommitInfo, Entry, Store, register_driver

__all__ = []

META = ".provcat"
_FORMAT = "provcat-commit/1"
_COMMIT_ID = re.compile(r"[0-9a-f]{64}")
_NEVER = 10**15
_TRIES = 5


def _canonical(obj: dict) -> bytes:
    """Serialize a commit manifest to canonical UTF-8 JSON bytes."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _in_meta(key: str) -> bool:
    """Return True when a store-relative key is inside the .provcat metadata tree."""
    return key == META or key.startswith(META + "/") or f"/{META}/" in f"/{key}/"


def _sha256_file(path: Path) -> tuple[str, int]:
    """Compute SHA-256 hex digest and byte size of a regular file."""
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
            size += len(chunk)
    return h.hexdigest(), size


@register_driver
class LocalStore(Store):
    """Store driver for files and folders on the local file system."""

    driver = "file"
    is_local_file = True

    def option_types(self):
        """Return the configuration options accepted by LocalStore."""
        return {"root": str, "versioned": bool}

    def _is_versioned(self) -> bool:
        """Return True when this store has a root folder and folder commits enabled."""
        return bool(self.options.get("root")) and bool(self.options.get("versioned", True))

    @property
    def refs_in_path(self) -> bool:
        """Versioned rooted stores carry commit selectors in ?at=, like buckets."""
        return not self._is_versioned()

    @property
    def supports_commits(self) -> bool:
        """Return True when this local store supports commit() and log()."""
        return self._is_versioned()

    def _root_path(self) -> Path:
        """Return the resolved store root folder (requires root option)."""
        return Path(self.options["root"]).resolve()

    def _meta_root(self) -> Path:
        """Return the .provcat metadata directory under the store root."""
        return self._root_path() / META

    def _path_in_meta(self, p: Path) -> bool:
        """Return True when p resolves to or inside <root>/.provcat/ (blocks intra-root symlinks)."""
        if not self._is_versioned():
            return False
        meta = self._meta_root().resolve()
        try:
            resolved = p.resolve()
        except OSError:  # pragma: no cover - defensive broken-link guard
            return False
        return resolved == meta or resolved.is_relative_to(meta)

    def _rel_key(self, uri: Uri) -> str:
        """Return the POSIX relative path of uri inside a rooted store."""
        return "/".join(uri.segments)

    def _selector(self, uri: Uri) -> Selector:
        """Validate and return the commit selector on a versioned local URI."""
        if not self._is_versioned():
            raise UriError(f"{uri}: local files have no versions, so ?at= is not allowed")
        sel = uri.selector
        if sel is None or sel.kind != "commit":
            kind = sel.kind if sel is not None else None
            raise UriError(f"{uri}: a rooted file store supports only ?at=commit:ID, not {kind!r}")
        if not _COMMIT_ID.fullmatch(sel.value):
            raise UriError(f"{uri}: bad commit ID {sel.value!r}")
        return sel

    def _check_authority(self, uri: Uri) -> None:
        """Validate that a local file URI has empty or localhost authority."""
        if uri.authority not in ("", "localhost"):
            raise UriError(f"{uri}: a file URI has no host; write {uri.scheme}:///path")

    def locate(self, uri: Uri) -> Path:
        """Resolve a file URI to a local path, enforcing any configured root."""
        self._check_authority(uri)
        if uri.selector is not None:
            if not self._is_versioned():
                raise UriError(f"{uri}: local files have no versions, so ?at= is not allowed")
            raise UriError(f"{uri}: cannot map pinned commit URI directly to a mutable working path")
        root = self.options.get("root")
        if not root:
            return Path("/", *uri.segments)
        base = self._root_path()
        p = base.joinpath(*uri.segments)
        if not p.resolve().is_relative_to(base):
            raise UriError(f"{uri}: leaves the store root {base}")
        return p

    def _entry(self, uri: Uri, p: Path) -> Entry:
        """Build an Entry from local filesystem stat metadata."""
        st = p.stat()
        kind = "folder" if p.is_dir() else "file"
        return Entry(uri, kind, None if kind == "folder" else st.st_size, f"{st.st_mtime_ns}-{st.st_size}")

    def _load_manifest(self, uri: Uri, cid: str) -> dict:
        """Read and verify one commit manifest from .provcat/commits/<cid>.json."""
        where = self._meta_root() / "commits" / f"{cid}.json"
        if not where.is_file() or where.is_symlink():
            raise NotFound(f"{uri}: no commit {cid} in this store")
        try:
            data = where.read_bytes()
        except OSError as e:
            raise StoreError(f"{uri}: cannot read commit {cid}: {e}") from e
        if hashlib.sha256(data).hexdigest() != cid:
            raise StoreError(f"{uri}: commit {cid} does not match its ID; someone changed it")
        try:
            m = json.loads(data)
        except ValueError:
            raise StoreError(f"{uri}: commit {cid} is not JSON") from None
        if (
            not isinstance(m, dict)
            or m.get("format") != _FORMAT
            or not isinstance(m.get("files"), dict)
            or not isinstance(m.get("folder"), str)
        ):
            raise StoreError(f"{uri}: commit {cid} is not a provcat commit")
        return m

    def _commit_view(self, uri: Uri) -> tuple[dict, str]:
        """Return (manifest, relative_path_inside_committed_folder) for a pinned URI."""
        self._check_authority(uri)
        sel = self._selector(uri)
        key = self._rel_key(uri)
        m = self._load_manifest(uri, sel.value)
        folder = m["folder"]
        if folder and key != folder and not key.startswith(folder + "/"):
            raise NotFound(f"{uri}: commit {sel.value} is of {folder!r}, which does not hold {key!r}")
        rel = key[len(folder) :].lstrip("/") if folder else key
        return m, rel

    def _pinned_store(self, sel: Selector) -> str:
        """Return the cache namespace for one immutable local commit."""
        return f"{self.name}@{sel.kind}-{quote(sel.value, safe='')}"

    def _object_bytes(self, uri: Uri, sha256_hex: str) -> bytes:
        """Read and verify immutable blob bytes from .provcat/objects/<sha256>."""
        if not _COMMIT_ID.fullmatch(sha256_hex):
            raise StoreError(f"{uri}: invalid object hash {sha256_hex!r}")
        obj = self._meta_root() / "objects" / sha256_hex
        if not obj.is_file() or obj.is_symlink():
            raise StoreError(f"{uri}: committed object {sha256_hex} is missing from {META}/objects")
        try:
            raw = obj.read_bytes()
        except OSError as e:
            raise StoreError(f"{uri}: cannot read committed object {sha256_hex}: {e}") from e
        if hashlib.sha256(raw).hexdigest() != sha256_hex:
            raise StoreError(f"{uri}: committed object {sha256_hex} was modified")
        return raw

    def _stat_at(self, uri: Uri) -> Entry:
        """Describe a file or folder pinned to a commit selector."""
        m, rel = self._commit_view(uri)
        f = m["files"].get(rel)
        if f is not None:
            return Entry(uri, "file", f["size"], f["version"])
        if not rel or any(k.startswith(rel + "/") for k in m["files"]):
            return Entry(uri, "folder")
        raise NotFound(f"{uri}: not in commit {uri.selector.value}")

    def _list_at(self, uri: Uri) -> list[Entry]:
        """List direct entries inside a committed folder."""
        entry = self._stat_at(uri)
        if entry.kind == "file":
            raise NotFound(f"{uri}: is a file, not a folder")
        m, rel = self._commit_view(uri)
        prefix = rel + "/" if rel else ""
        out: list[Entry] = []
        folders: set[str] = set()
        for k, f in sorted(m["files"].items()):
            if not k.startswith(prefix):
                continue
            first, sep, _ = k[len(prefix) :].partition("/")
            if sep:
                if first not in folders:
                    folders.add(first)
                    out.append(Entry(uri.child(first), "folder"))
            else:
                out.append(Entry(uri.child(first), "file", f["size"], f["version"]))
        return out

    def _fetch_at(self, uri: Uri, cache: Cache) -> Path:
        """Materialize a committed file or folder into the pinned cache namespace."""
        sel = self._selector(uri)
        m, rel = self._commit_view(uri)
        store_ns = self._pinned_store(sel)
        key = list(uri.segments)
        f = m["files"].get(rel)
        if f is not None:
            version = f["version"]
            hit = cache.get(store_ns, key, version)
            if hit is not None:
                return hit
            raw = self._object_bytes(uri, version)

            def fill(tmp: Path) -> str:
                """Write verified committed file bytes into cache temporary path."""
                tmp.write_bytes(raw)
                return version

            return cache.put(store_ns, key, fill)
        return self._fetch_commit_folder(uri, m, rel, cache)

    def _fetch_commit_folder(self, uri: Uri, m: dict, rel: str, cache: Cache) -> Path:
        """Materialize every file in a committed folder into the pinned cache namespace."""
        sel = self._selector(uri)
        store_ns = self._pinned_store(sel)
        key = list(uri.segments)
        prefix = rel + "/" if rel else ""
        files = {k[len(prefix) :]: f for k, f in m["files"].items() if k.startswith(prefix)}
        if not files and rel:
            raise NotFound(f"{uri}: not in commit {sel.value}")
        twins = find_twins(tuple(n.split("/")) for n in files)
        if twins:
            raise StoreError(
                f"{uri}: {twins[0]!r} and {twins[1]!r} would be one name on a disk that ignores case or Unicode form"
            )
        hit = cache.folder_done(store_ns, key, sel.value)
        if hit is not None:
            return hit
        if getattr(cache, "lock_free", False):

            def _fill_local_commit(tmp_dir: Path) -> None:
                """Materialize all committed files into the lock-free temporary folder."""
                for name, f in sorted(files.items()):
                    parts = [_check_segment(part) for part in name.split("/")]
                    dest = tmp_dir.joinpath(*parts)
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_bytes(self._object_bytes(uri, f["version"]))

            return cache.install_folder(store_ns, key, sel.value, _fill_local_commit)
        try:
            with cache.lock(store_ns, key):
                cache.unmark_folder(store_ns, key)
                for name, f in sorted(files.items()):
                    child = key + name.split("/")
                    if cache.get(store_ns, child, f["version"]) is not None:
                        continue
                    raw = self._object_bytes(uri, f["version"])

                    def fill(tmp: Path, raw=raw, ver=f["version"]) -> str:
                        """Write one verified committed file into the cache."""
                        tmp.write_bytes(raw)
                        return ver

                    cache.put(store_ns, child, fill)
                cache.prune(store_ns, key, {tuple(n.split("/")) for n in files})
                folder = cache.path(store_ns, key)
                folder.mkdir(parents=True, exist_ok=True)
                cache.mark_folder(store_ns, key, sel.value)
                return folder
        except OSError as e:
            raise StoreError(f"cannot write {cache.path(store_ns, key)} in the cache: {e}") from e

    def _log_dir(self, folder: str) -> Path:
        """Return the .provcat/log/<folder-hash> directory for a folder key."""
        return self._meta_root() / "log" / hashlib.sha256(folder.encode("utf-8")).hexdigest()

    def _newest_commit(self, uri: Uri, folder: str) -> tuple[int, str] | None:
        """Return (commit_number, commit_id) of folder's newest commit, or None."""
        log_dir = self._log_dir(folder)
        if not log_dir.is_dir():
            return None
        entries = sorted(p for p in log_dir.iterdir() if p.is_file() and not p.is_symlink())
        if not entries:
            return None
        first = entries[0]
        if not first.name.isdigit():
            raise StoreError(f"{uri}: {first.name} is not a commit log entry; {META} is damaged")
        cid = first.read_text(encoding="utf-8", errors="replace").strip()
        if not _COMMIT_ID.fullmatch(cid):
            raise StoreError(f"{uri}: {first.name} does not hold a commit ID; {META} is damaged")
        return _NEVER - int(first.name), cid

    def _commit_time(self, uri: Uri, cid: str) -> datetime:
        """Read and validate the UTC timestamp recorded in a commit manifest."""
        text = self._load_manifest(uri, cid).get("time")
        if text is None:
            raise StoreError(f"{uri}: commit {cid} records no time")
        try:
            made = datetime.fromisoformat(str(text))
        except ValueError:
            raise StoreError(f"{uri}: commit {cid} has the time {text!r}, which is not a time") from None
        if made.tzinfo is None:
            raise StoreError(f"{uri}: commit {cid} has a time without a zone")
        return made

    def stat(self, uri: Uri, cache: Cache) -> Entry:
        """Describe one local file or folder (working tree or pinned commit)."""
        if uri.selector is not None:
            return self._stat_at(uri)
        p = self.locate(uri)
        if self._is_versioned() and (_in_meta(self._rel_key(uri)) or self._path_in_meta(p)):
            raise NotFound(f"{uri}: {META} is reserved for provcat commits")
        if not p.exists():
            raise NotFound(f"{uri}: {p} does not exist")
        return self._entry(uri, p)

    def list(self, uri: Uri, cache: Cache) -> list[Entry]:
        """List direct entries inside a local folder (working tree or pinned commit)."""
        if uri.selector is not None:
            return self._list_at(uri)
        p = self.locate(uri)
        if self._is_versioned() and (_in_meta(self._rel_key(uri)) or self._path_in_meta(p)):
            raise NotFound(f"{uri}: {META} is reserved for provcat commits")
        if not p.is_dir():
            raise NotFound(f"{uri}: {p} is not a folder")
        hide_meta = self._is_versioned()
        entries = []
        for c in sorted(p.iterdir()):
            if hide_meta and (c.name == META or self._path_in_meta(c)):
                continue
            try:
                child = uri.child(c.name)
                self.locate(child)
                entries.append(self._entry(child, c))
            except (UriError, OSError):
                continue  # a broken link, or a link out of the root
        return entries

    def fetch(self, uri: Uri, cache: Cache) -> Path:
        """Return the local path directly for working tree, or a cached snapshot for ?at=commit:."""
        if uri.selector is not None:
            return self._fetch_at(uri, cache)
        p = self.locate(uri)
        if self._is_versioned() and (_in_meta(self._rel_key(uri)) or self._path_in_meta(p)):
            raise NotFound(f"{uri}: {META} is reserved for provcat commits")
        if not p.exists():
            raise NotFound(f"{uri}: {p} does not exist")
        return p

    def pin(self, uri: Uri, cache: Cache) -> Uri:
        """Pin a committed local folder or file to its newest commit, or return uri if uncommitted."""
        if not self._is_versioned():
            if uri.selector is not None:
                raise UriError(f"{uri}: local files have no versions, so ?at= is not allowed")
            return uri
        self._check_authority(uri)
        if uri.selector is not None:
            self._stat_at(uri)
            return uri
        p = self.locate(uri)
        key = self._rel_key(uri)
        if _in_meta(key) or self._path_in_meta(p):
            raise NotFound(f"{uri}: {META} is reserved for provcat commits")
        parts = key.split("/") if key else []
        found: list[tuple[datetime, int, str]] = []
        for n in range(len(parts), -1, -1):
            newest = self._newest_commit(uri, "/".join(parts[:n]))
            if newest is not None:
                found.append((self._commit_time(uri, newest[1]), -n, newest[1]))
        is_existing_file = p.is_file() and not p.is_symlink()
        file_digest = _sha256_file(p)[0] if is_existing_file else None
        for _, _, cid in sorted(found, reverse=True):
            pinned = uri.with_selector(Selector("commit", cid))
            try:
                entry = self._stat_at(pinned)
            except NotFound:
                continue
            if is_existing_file and entry.kind == "file" and entry.version != file_digest:
                continue
            return pinned
        if p.exists():
            return uri
        raise NotFound(f"{uri}: {p} does not exist")

    def _store_object(self, src: Path, sha256_hex: str) -> None:
        """Copy src into .provcat/objects/<sha256> atomically if not already stored."""
        obj_dir = self._meta_root() / "objects"
        obj_dir.mkdir(parents=True, exist_ok=True)
        dest = obj_dir / sha256_hex
        if dest.is_file() and not dest.is_symlink():
            return
        fd, tmp = tempfile.mkstemp(dir=obj_dir, prefix=f".{sha256_hex[:12]}.")
        try:
            h = hashlib.sha256()
            with os.fdopen(fd, "wb") as out, src.open("rb") as f:
                while chunk := f.read(1 << 20):
                    h.update(chunk)
                    out.write(chunk)
                out.flush()
                os.fsync(out.fileno())
            if h.hexdigest() != sha256_hex:
                raise StoreError(f"{src}: file changed during commit; retry")
            os.chmod(tmp, 0o444)
            os.replace(tmp, dest)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise

    def _collect_commit_files(self, uri: Uri, folder_path: Path) -> dict[str, dict[str, object]]:
        """Walk folder_path, reject symlinks and invalid names, store blobs, and return file map."""
        base = self._root_path()
        files: dict[str, dict[str, object]] = {}
        for cur_root, dirs, names in os.walk(folder_path, followlinks=False):
            cur = Path(cur_root)
            kept_dirs: list[str] = []
            for d in sorted(dirs):
                if d == META:
                    continue
                dp = cur / d
                if dp.is_symlink():
                    raise StoreError(f"{uri}: cannot commit symbolic link {dp.relative_to(folder_path).as_posix()!r}")
                if not dp.resolve().is_relative_to(base):  # pragma: no cover - symlink-swap race guard
                    raise UriError(f"{uri}: leaves the store root {base}")
                kept_dirs.append(d)
            dirs[:] = kept_dirs
            for name in sorted(names):
                if name == META:
                    continue
                fp = cur / name
                rel = fp.relative_to(folder_path).as_posix()
                if fp.is_symlink():
                    raise StoreError(f"{uri}: cannot commit symbolic link {rel!r}")
                if not fp.is_file():
                    raise StoreError(f"{uri}: cannot commit non-regular file {rel!r}")
                if not fp.resolve().is_relative_to(base):  # pragma: no cover - symlink-swap race guard
                    raise UriError(f"{uri}: leaves the store root {base}")
                if any(ord(ch) < 32 or ord(ch) == 127 for ch in rel):
                    raise StoreError(f"{uri}: file name {rel!r} cannot be stored in a URI")
                digest, size = _sha256_file(fp)
                self._store_object(fp, digest)
                files[rel] = {"version": digest, "size": size}
        twins = find_twins(tuple(k.split("/")) for k in files)
        if twins:
            raise StoreError(
                f"{uri}: {twins[0]!r} and {twins[1]!r} would be one name on a disk that ignores case or Unicode form"
            )
        return files

    def _write_exclusive(self, path: Path, data: bytes) -> bool:
        """Create path with data exclusively; return False if path already exists."""
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o444)
        except FileExistsError:
            return False
        try:
            with os.fdopen(fd, "wb") as out:
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
        except BaseException:
            path.unlink(missing_ok=True)
            raise
        return True

    def commit(
        self,
        uri: Uri,  # Physical URI of a folder in a rooted local store, without ?at=
        message: str,  # Non-empty commit message
        metadata: dict[str, str] | None = None,  # Optional commit metadata key-value pairs
        allow_empty: bool = False,  # Commit even when files are identical to the previous commit
    ) -> Uri:  # Physical URI pinned to ?at=commit:<sha256>
        """Record an immutable content-addressed folder commit under ``<root>/.provcat/``."""
        if not self._is_versioned():
            raise CommitsNotSupported(f"{uri}: store {self.name} ({self.driver}) has no commits")
        if not message:
            raise UriError(f"{uri}: a commit needs a message")
        if uri.selector is not None:
            raise UriError(f"{uri}: commit a folder without ?at=")
        key = self._rel_key(uri)
        if _in_meta(key):
            raise UriError(f"{uri}: {META} holds provcat's commits; commit another folder")
        p = self.locate(uri)
        if self._path_in_meta(p):
            raise UriError(f"{uri}: {META} holds provcat's commits; commit another folder")
        if p.is_symlink():
            raise StoreError(f"{uri}: cannot commit a symbolic link")
        if p.is_file():
            raise UriError(f"{uri}: a file; commit the folder it is in")
        if not p.is_dir():
            raise NotFound(f"{uri}: {p} does not exist")
        for _ in range(_TRIES):
            last = self._newest_commit(uri, key)
            files = self._collect_commit_files(uri, p)
            if not files:
                raise StoreError(f"{uri}: no files to commit")
            if last and not allow_empty and self._load_manifest(uri, last[1])["files"] == files:
                raise NothingToCommit(f"{uri}: nothing to commit; no file changed since commit {last[1]}")
            number = last[0] + 1 if last else 1
            made = datetime.now(UTC)
            manifest = {
                "format": _FORMAT,
                "folder": key,
                "number": number,
                "parent": last[1] if last else None,
                "message": message,
                "metadata": {str(k): str(v) for k, v in (metadata or {}).items()},
                "time": made.isoformat(timespec="microseconds"),
                "files": files,
            }
            data = _canonical(manifest)
            cid = hashlib.sha256(data).hexdigest()
            commit_path = self._meta_root() / "commits" / f"{cid}.json"
            if not commit_path.exists():
                self._write_exclusive(commit_path, data)
            log_path = self._log_dir(key) / f"{_NEVER - number:015d}"
            if self._write_exclusive(log_path, (cid + "\n").encode("utf-8")):
                return uri.with_selector(Selector("commit", cid))
        raise StoreError(f"{uri}: too many concurrent commits; try again")  # pragma: no cover

    def log(
        self,
        uri: Uri,  # Physical URI of a folder in a rooted local store
        limit: int = 20,  # Maximum number of commits to return, newest first
    ) -> list[CommitInfo]:  # Commit records, newest first
        """List folder commits recorded under ``<root>/.provcat/``, newest first."""
        if not self._is_versioned():
            raise StoreError(f"{uri}: store {self.name} ({self.driver}) has no commit logs")
        self._check_authority(uri)
        key = self._rel_key(uri.without_selector())
        log_dir = self._log_dir(key)
        if not log_dir.is_dir() or limit <= 0:
            return []
        entries = sorted(p for p in log_dir.iterdir() if p.is_file() and not p.is_symlink())
        out: list[CommitInfo] = []
        for entry in entries[:limit]:
            if not entry.name.isdigit():
                raise StoreError(f"{uri}: {entry.name} is not a commit log entry; {META} is damaged")
            cid = entry.read_text(encoding="utf-8", errors="replace").strip()
            if not _COMMIT_ID.fullmatch(cid):
                raise StoreError(f"{uri}: {entry.name} does not hold a commit ID; {META} is damaged")
            m = self._load_manifest(uri, cid)
            out.append(
                CommitInfo(
                    id=cid,
                    message=str(m.get("message", "")),
                    time=str(m.get("time", "")),
                    parent=m.get("parent"),
                    metadata={str(k): str(v) for k, v in (m.get("metadata") or {}).items()},
                )
            )
        return out

    def put(self, uri: Uri, src: Path, cache: Cache) -> Entry:
        """Atomically copy a local source file to the URI destination."""
        p = self.locate(uri)
        if not uri.segments:
            raise UriError(f"{uri}: name a file to write")
        if self._is_versioned() and (_in_meta(self._rel_key(uri)) or self._path_in_meta(p)):
            raise UriError(f"{uri}: {META} is reserved for provcat commits")
        if p.is_dir():
            raise StoreError(f"{uri}: {p} is a folder")
        if p.is_symlink():
            raise StoreError(f"{uri}: {p} is a link; write to the file it names")
        try:
            p.parent.mkdir(parents=True, exist_ok=True)
            self.locate(uri)  # a folder made through a link must not leave the root
            if self._is_versioned() and self._path_in_meta(p):  # pragma: no cover - symlink-swap race guard
                raise UriError(f"{uri}: {META} is reserved for provcat commits")
            # The mode of the file it replaces, or the usual mode of a new file.
            mode = p.stat().st_mode & 0o7777 if p.exists() else 0o666 & ~_umask()
            fd, tmp = tempfile.mkstemp(dir=p.parent, prefix=f".{p.name}.")
            try:
                with os.fdopen(fd, "wb") as out, open(src, "rb") as f:
                    shutil.copyfileobj(f, out)
                    out.flush()
                    os.fsync(out.fileno())
                os.chmod(tmp, mode)
                os.replace(tmp, p)
            except BaseException:
                Path(tmp).unlink(missing_ok=True)
                raise
        except OSError as e:
            raise StoreError(f"{uri}: cannot write {p}: {e.strerror or e}") from e
        return self._entry(uri, p)

    def delete(self, uri: Uri, cache: Cache) -> None:
        """Delete a local file, refusing folders."""
        p = self.locate(uri)
        if self._is_versioned() and (_in_meta(self._rel_key(uri)) or self._path_in_meta(p)):
            raise UriError(f"{uri}: {META} is reserved for provcat commits")
        if not p.exists():
            raise NotFound(f"{uri}: {p} does not exist")
        if p.is_dir():
            raise StoreError(f"{uri}: {p} is a folder; delete does not remove folders")
        try:
            p.unlink()
        except OSError as e:
            raise StoreError(f"{uri}: cannot delete {p}: {e.strerror or e}") from e


def _umask() -> int:
    """Return the process file-creation mask without leaving it changed."""
    m = os.umask(0)
    os.umask(m)
    return m
