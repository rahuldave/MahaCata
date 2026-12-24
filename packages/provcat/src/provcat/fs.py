"""An fsspec file system over a Catalog. It needs ``provcat[fs]``.

```python
fs = catalog.fs()
with fs.open("data+table://acme/nlp/prod/corpora/wiki/part-0.csv") as f:
    rows = f.read()
with fsspec.open("data+table://acme/nlp/prod/corpora/wiki/part-0.csv") as f:
    ...
```

The file system is a thin adapter. Each method calls a Catalog method, so the
hooks of the app run at every spot, and the base cache is the only cache.
``catalog.fs()`` registers the logical schemes of the catalog as fsspec
protocols, so fsspec.open, and libraries built on fsspec, take logical URIs.
A scheme that fsspec already knows, such as ``s3`` or ``data``, is refused.
Physical URIs work through the file system object, but they are not
registered, so fsspec's own s3, gcs and file systems stay as they are.

Paths are whole URIs, with the scheme and any ``?at=``. A name from ``ls`` or
``find`` is a URI under the one that was listed, with any ``/`` in its
selector written ``%2F``. A path with ``?at=`` is taken as it is, not as a
glob pattern.

A writer puts its file at close. fsspec's text mode and compression close
the file even when a ``with`` block fails, so the partial file is put. Inside
``with fs.transaction:`` each write is put only when the block ends without
an error. fsspec's caching layers, such as ``simplecache::``, keep copies
that the hooks do not see, so do not use them over a catalog.
"""

from __future__ import annotations

import contextlib
import os
import shutil
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

__all__ = ["CatalogFileSystem", "CatalogTransaction", "SyncResult"]

try:
    from fsspec import AbstractFileSystem
    from fsspec.callbacks import DEFAULT_CALLBACK
    from fsspec.registry import _registry, known_implementations, register_implementation
    from fsspec.spec import Transaction
except ImportError as e:  # pragma: no cover - depends on the install
    raise ImportError("catalog.fs() needs fsspec: install provcat[fs]") from e

from .cache import META, _clone, _freeze, _thaw, find_twins, tree_digest
from .errors import ConfigError, NotFound, ResolveError, StoreError, UriError
from .stores import Entry
from .uri import Selector, Uri, parse

if TYPE_CHECKING:
    from .catalog import Catalog


@dataclass(frozen=True)
class SyncResult:
    """Result of syncing one catalog URI into a verified read-only local tree."""

    uri: str  # Original catalog URI that was synced
    pinned: str  # Pinned immutable URI returned by Catalog.snapshot
    path: Path  # Local destination file or directory made read-only
    digest: str  # Verified SHA-256 tree digest of the synced bytes
    kind: str  # Either "file" or "folder"


def _name(u: Uri) -> str:
    """The URI as a path: a "/" in the selector is written %2F, so that
    fsspec, which splits paths on "/", keeps the selector whole."""
    base, sep, query = str(u).partition("?")
    return base + sep + query.replace("/", "%2F")


def _missing(e: NotFound) -> FileNotFoundError:
    """Wrap a NotFound error as a FileNotFoundError for fsspec callers."""
    err = FileNotFoundError(str(e))
    err.__cause__ = e
    return err


def _who(catalog) -> str:
    """Format the app, principal, and tenant of a catalog for error messages."""
    c = catalog.context
    return f"app {c.app!r}, principal {c.principal!r} and tenant {c.tenant!r}"


def _is_glob(path: str) -> bool:
    """Return True if path contains glob metacharacters outside a ?at= selector."""
    base = path.partition("?at=")[0] if "?at=" in path else path
    return any(ch in base for ch in ("*", "?", "["))


def _check_upload_segment(seg: str, source: Path) -> None:
    """Reject reserved .provcat segments and control characters in upload paths."""
    if seg == META:
        raise UriError(f"{source}: reserved segment {META!r} cannot be uploaded")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in seg):
        raise UriError(f"{source}: control character in path segment {seg!r}")


def _copy_tree_writable(src: Path, dst: Path) -> None:
    """Copy a fetched folder tree into dst with writable files, skipping .provcat."""
    dst.mkdir(parents=True, exist_ok=True)
    for root, dirs, files in os.walk(src):
        dirs[:] = [d for d in sorted(dirs) if d != META]
        rel = Path(root).relative_to(src)
        target_dir = dst / rel
        target_dir.mkdir(parents=True, exist_ok=True)
        for fname in sorted(files):
            if fname == META:
                continue
            shutil.copyfile(Path(root) / fname, target_dir / fname)


class CatalogTransaction(Transaction):
    """Write transaction with optional atomic folder commit on clean exit.

    Works both as ``with fs.transaction:`` (defer file puts until exit) and as
    ``with fs.transaction(commit_folder=uri, message=...) as txn:`` (defer file
    puts and commit the folder on clean exit, setting ``txn.committed_uri``).
    """

    def __init__(
        self,
        fs: CatalogFileSystem,  # File system owning this transaction
        *,
        commit_folder: str | Uri | None = None,  # Optional folder URI to commit on clean exit
        message: str | None = None,  # Commit message when commit_folder is given
        metadata: dict[str, str] | None = None,  # Optional commit metadata key-value pairs
    ):
        super().__init__(fs)
        self.commit_folder = commit_folder
        self.message = message
        self.metadata = metadata
        self.committed_uri: str | None = None
        self._started_unentered: bool = False

    def __call__(
        self,
        *,
        commit_folder: str | Uri | None = None,  # Folder URI to commit once staged writes succeed
        message: str | None = None,  # Non-empty commit message when commit_folder is given
        metadata: dict[str, str] | None = None,  # Optional commit metadata key-value pairs
    ) -> CatalogTransaction:  # Configured transaction context manager
        """Configure a transaction that optionally commits a folder on clean exit."""
        if self.fs is None or self.fs._intrans:
            raise UriError("nested catalog transactions are not supported")
        if commit_folder is not None and not message:
            raise UriError(f"{commit_folder}: a transactional commit needs a message")
        return CatalogTransaction(self.fs, commit_folder=commit_folder, message=message, metadata=metadata)

    def start(self) -> None:
        """Start the transaction, refusing nested transactions."""
        if self.fs is None:
            raise UriError("nested catalog transactions are not supported")
        if self.fs._intrans:
            if self._started_unentered and self.fs._transaction is self and not self.files:
                self._started_unentered = False
                return
            raise UriError("nested catalog transactions are not supported")
        self.fs._transaction = self
        super().start()

    def complete(
        self,
        commit: bool = True,  # Put staged files and commit commit_folder when True; discard when False
    ) -> None:  # Finishes the transaction
        """Commit or discard deferred files, then commit commit_folder if configured."""
        fs = self.fs
        folder = self.commit_folder
        message = self.message
        metadata = self.metadata
        super().complete(commit=commit)
        if commit and folder is not None and fs is not None:
            assert message is not None
            self.committed_uri = fs.commit(folder, message, metadata=metadata)


class CatalogFileSystem(AbstractFileSystem):
    """fsspec over a Catalog. Use ``catalog.fs()`` to make one.

    The call is ``CatalogFileSystem(catalog=None, **kw)``; fsspec's metaclass
    hides it from the signature above.

    The keyword arguments, other than catalog, go to fsspec's
    AbstractFileSystem, as its storage options."""

    protocol = ("provcat",)
    root_marker = ""
    cachable = False
    transaction_type = CatalogTransaction
    _bound: Any = None

    def __init__(
        self,
        catalog: Catalog | None = None,  # Catalog to use; None takes the bound one or Catalog.open()
        **kw: Any,  # Options for fsspec's AbstractFileSystem
    ):
        super().__init__(**kw)
        if catalog is None:
            catalog = self._bound
        if catalog is None:
            from .catalog import Catalog

            catalog = Catalog.open()
        self.catalog = catalog

    def start_transaction(self) -> CatalogTransaction:  # Active write transaction context manager
        """Begin a write transaction, refusing nested transactions."""
        if self._intrans:
            raise UriError("nested catalog transactions are not supported")
        txn = super().start_transaction()
        txn._started_unentered = True
        return txn

    @classmethod
    def over(
        cls,
        catalog: Catalog,  # The catalog to read and write through
        register: bool = True,  # Make each logical scheme of the catalog an fsspec protocol that opens this catalog
        replace: bool = False,  # Take a scheme over from a catalog with another context or other hooks
    ) -> CatalogFileSystem:  # A file system over the catalog; ConfigError when a scheme clashes
        """Make a file system over a catalog; by default, register its logical schemes with fsspec.

        A later catalog with the same app, principal, tenant and hooks takes
        the scheme over. One with another context or other hooks is refused, so
        fsspec never runs one caller's reads through another's hooks. Use
        register=False instead, or replace=True when a notebook cell runs again."""
        if not register:
            return cls(catalog=catalog)
        schemes = tuple(sorted(getattr(catalog.resolver, "specs", {})))
        for s in schemes:
            current = _registry.get(s)
            ours = isinstance(current, type) and issubclass(current, CatalogFileSystem)
            if not ours and (current is not None or s in known_implementations):
                raise ConfigError(
                    f"the logical scheme {s!r} is already an fsspec protocol; rename the scheme to use it with fsspec"
                )
            before = getattr(current, "_bound", None) if ours else None
            if before is None or replace:
                continue
            if before.context != catalog.context:
                raise ConfigError(
                    f"the scheme {s!r} is registered by a catalog of {_who(before)}, and this one "
                    f"is of {_who(catalog)}; use fs(register=False), or fs(replace=True)"
                )
            if not before.hooks.same_as(catalog.hooks):
                raise ConfigError(
                    f"the scheme {s!r} is registered by a catalog with other hooks; "
                    f"use fs(register=False), or fs(replace=True)"
                )
        bound = type("BoundCatalogFileSystem", (cls,), {"_bound": catalog, "protocol": schemes or cls.protocol})
        for s in schemes:
            register_implementation(s, bound, clobber=True)
        return bound()

    @classmethod
    def _strip_protocol(cls, path):
        """Return paths unchanged because provcat keeps full URIs as paths."""
        if isinstance(path, list):
            return [cls._strip_protocol(p) for p in path]
        return str(path)

    def unstrip_protocol(
        self,
        name: str,  # A path, which is a whole URI
    ) -> str:  # The same path: it already has its scheme
        """Return the path unchanged, because a path here is a whole URI."""
        return name

    @staticmethod
    def _parent(path):
        """Return the parent URI string of a catalog path."""
        u = parse(path)
        if not u.segments:
            return _name(u)
        return _name(Uri(u.scheme, u.authority, u.segments[:-1], u.selector))

    def _info(self, name: str, e: Entry) -> dict:
        """Convert a store Entry into an fsspec info dictionary."""
        return {
            "name": name,
            "size": e.size or 0,
            "type": "file" if e.kind == "file" else "directory",
            "version": e.version,
            "uri": str(e.uri),
        }

    def _to_logical_pin(self, logical: Uri, pinned_phys: Uri) -> str:
        """Convert a pinned physical URI back to a portable pinned logical URI when possible."""
        if logical.scheme in self.catalog.stores:
            return _name(pinned_phys)
        if pinned_phys.selector is not None:
            candidate = logical.with_selector(pinned_phys.selector)
            try:
                if self.catalog.resolver.resolve(candidate).physical == pinned_phys:
                    return _name(candidate)
            except (ResolveError, UriError):
                pass
            return _name(pinned_phys)
        store = self.catalog.stores.get(pinned_phys.scheme)
        if (
            store is not None
            and getattr(store, "commit", None) is not None
            and getattr(store, "refs_in_path", False)
            and pinned_phys.segments
        ):
            candidate = logical.with_selector(Selector("commit", pinned_phys.segments[0]))
            try:
                if self.catalog.resolver.resolve(candidate).physical == pinned_phys:
                    return _name(candidate)
            except (ResolveError, UriError):
                pass
            return _name(pinned_phys)
        return _name(logical)

    def pin(
        self,
        path: str | Uri,  # A URI of a file or folder, logical or physical
    ) -> str:  # Pinned URI (?at=commit:<id> for folders, ?at=version:<id> for files)
        """Pin a file or folder URI to its immutable version or commit."""
        u = parse(self._strip_protocol(path))
        try:
            pinned_phys = self.catalog.pin(u)
        except NotFound as e:
            raise _missing(e) from e
        return self._to_logical_pin(u, pinned_phys)

    def commit(
        self,
        path: str | Uri,  # Folder URI on a branch to commit
        message: str,  # Non-empty commit message
        metadata: dict[str, str] | None = None,  # Optional commit metadata
    ) -> str:  # Portable pinned URI (?at=commit:<id>) for the committed folder
        """Commit a folder through Catalog.commit and return its pinned URI."""
        u = parse(self._strip_protocol(path))
        pinned_phys = self.catalog.commit(u, message, metadata=metadata)
        return self._to_logical_pin(u, pinned_phys)

    def info(
        self,
        path: str,  # A URI, logical or physical
        **kw: Any,  # Ignored; fsspec passes options here
    ) -> dict:  # name, size, type ("file" or "directory"), version and uri; FileNotFoundError when there is none
        """Describe one file or folder through Catalog.stat.

        provcat ignores the keyword arguments that fsspec passes."""
        u = parse(self._strip_protocol(path))
        try:
            return self._info(_name(u), self.catalog.stat(u))
        except NotFound as e:
            raise _missing(e) from e

    def ls(
        self,
        path: str,  # A URI, logical or physical
        detail: bool = True,  # Return the info dict of each entry, not only its name
        **kw: Any,  # Ignored; fsspec passes options here
    ) -> list:  # For a folder, its entries; for a file, the file itself. FileNotFoundError when there is none
        """List a folder through Catalog.list. Each name is a URI under path.

        Trailing slashes normalize cleanly, ?at= selectors stay on every child,
        and reserved .provcat metadata entries are hidden.
        provcat ignores the keyword arguments that fsspec passes."""
        u = parse(self._strip_protocol(path))
        norm = _name(u)
        try:
            here = self.catalog.stat(u)
            if here.kind == "file":
                out = [self._info(norm, here)]
            else:
                out = [
                    self._info(_name(u.child(e.uri.segments[-1])), e)
                    for e in self.catalog.list(u)
                    if e.uri.segments and e.uri.segments[-1] != META and META not in e.uri.segments
                ]
        except NotFound as e:
            raise _missing(e) from e
        return out if detail else [o["name"] for o in out]

    def walk(
        self,
        path: str,  # Folder URI to walk recursively
        maxdepth: int | None = None,  # Maximum depth to descend; None for unlimited
        topdown: bool = True,  # Yield parent folders before children when True
        on_error: Any = "omit",  # Error policy: "omit", "raise", or callable
        **kwargs: Any,  # Passed on to ls()
    ) -> Any:  # Iterator of (root, dirs, files) tuples preserving ?at= selectors
        """Walk a folder tree while preserving ?at= selectors on every yielded path."""
        if maxdepth is not None and maxdepth < 1:
            raise ValueError("maxdepth must be at least 1")
        raw = self._strip_protocol(path)
        norm_path = _name(parse(raw)) if "://" in raw and not _is_glob(raw) else raw
        full_dirs: dict[str, str] = {}
        dirs: dict[str, dict] = {}
        files: dict[str, dict] = {}
        detail = kwargs.pop("detail", False)
        try:
            listing = self.ls(norm_path, detail=True, **kwargs)
        except (FileNotFoundError, OSError) as e:
            if on_error == "raise":
                raise
            if callable(on_error):
                on_error(e)
            return

        for info in listing:
            pathname = info["name"]
            child_u = parse(pathname)
            seg_name = child_u.segments[-1] if child_u.segments else pathname.rsplit("/", 1)[-1]
            if info["type"] == "directory" and pathname != norm_path:
                full_dirs[seg_name] = pathname
                dirs[seg_name] = info
            elif pathname == norm_path:
                files[""] = info
            else:
                files[seg_name] = info

        out_dirs: Any = dirs if detail else list(dirs)
        out_files: Any = files if detail else list(files)
        if topdown:
            yield norm_path, out_dirs, out_files

        if maxdepth is not None:
            maxdepth -= 1
            if maxdepth < 1:
                if not topdown:
                    yield norm_path, out_dirs, out_files
                return

        for d in list(dirs):
            yield from self.walk(
                full_dirs[d],
                maxdepth=maxdepth,
                detail=detail,
                topdown=topdown,
                on_error=on_error,
                **kwargs,
            )

        if not topdown:
            yield norm_path, out_dirs, out_files

    def expand_path(
        self,
        path: str | list[str],  # A URI or glob pattern, or a list of them
        recursive: bool = False,  # Include everything under each folder
        maxdepth: int | None = None,  # How many levels deep a recursive expansion goes; None for all
        assume_literal: bool = False,  # Take the paths as they are, not as glob patterns; a path with ?at= always is
        **kw: Any,  # Passed on to fsspec
    ) -> list[str]:  # The matching paths
        """Expand glob patterns as fsspec does, except that a path with ?at= is taken literally.

        The other keyword arguments go on to fsspec's expand_path."""
        paths = path if isinstance(path, list) else [path]
        if any("?at=" in str(p) for p in paths):
            assume_literal = True  # "?" there starts a selector, not a pattern
        return super().expand_path(path, recursive=recursive, maxdepth=maxdepth, assume_literal=assume_literal, **kw)

    def _open(self, path, mode="rb", block_size=None, autocommit=True, cache_options=None, **kw):
        """Open a file through Catalog.open_file and translate NotFound errors."""
        path = self._strip_protocol(path)
        try:
            return self.catalog.open_file(path, mode, autocommit=autocommit)
        except NotFound as e:
            raise _missing(e) from e

    def get(
        self,
        rpath: str | list[str],  # Remote URI or list of URIs to fetch
        lpath: str | Path | list[str],  # Local destination file or directory
        recursive: bool = False,  # Fetch entire folder tree through Catalog.fetch when True
        callback: Any = DEFAULT_CALLBACK,  # fsspec progress callback
        maxdepth: int | None = None,  # Maximum depth for recursive non-folder globs
        **kwargs: Any,  # Forwarded to fsspec for glob/list calls
    ) -> None:  # Copies remote files or folders to local paths
        """Fetch a file or pinned folder tree to local disk through Catalog.fetch()."""
        if (
            maxdepth is None
            and isinstance(rpath, (str, Uri))
            and isinstance(lpath, (str, Path))
            and not _is_glob(str(rpath))
        ):
            u = parse(self._strip_protocol(str(rpath)))
            try:
                if not recursive and not self.catalog.offline and self.catalog.stat(u).kind == "folder":
                    return
                fetched = self.catalog.fetch(u)
            except NotFound as e:
                raise _missing(e) from e
            dst = Path(lpath)
            if fetched.is_dir():
                if recursive:
                    _copy_tree_writable(fetched, dst)
            else:
                target = dst / fetched.name if (dst.is_dir() or str(lpath).endswith("/")) else dst
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(fetched, target)
            return
        super().get(rpath, lpath, recursive=recursive, callback=callback, maxdepth=maxdepth, **kwargs)

    def _upload_file(self, src: Path, target: Uri) -> None:
        """Write one local file to target, deferring inside an active transaction."""
        if src.is_symlink():
            raise UriError(f"{src}: symlinks are not allowed in catalog uploads")
        if target.selector is not None and target.selector.kind != "branch":
            raise UriError(f"{target}: ?at={target.selector} names a fixed version; write to a branch")
        for seg in target.segments:
            _check_upload_segment(seg, src)
        if self._intrans:
            with src.open("rb") as inp, self.open(_name(target), "wb") as out:
                shutil.copyfileobj(inp, out)
        else:
            self.catalog.put(target, src)

    def put_file(
        self,
        lpath: str | Path,  # Local file path to upload
        rpath: str | Uri,  # Destination logical or physical URI on a branch
        callback: Any = DEFAULT_CALLBACK,  # fsspec progress callback (unused)
        **kwargs: Any,  # Unused fsspec keyword arguments
    ) -> None:  # Uploads one validated local file into the catalog
        """Upload one local file after checking symlinks, pinned selectors and segments."""
        src = Path(lpath)
        if src.is_symlink():
            raise UriError(f"{src}: symlinks are not allowed in catalog uploads")
        if src.is_dir():
            return
        u = parse(self._strip_protocol(str(rpath)))
        self._upload_file(src, u)

    @staticmethod
    def _collect_local_dir(
        src: Path,
        *,
        maxdepth: int | None,
        prefix: tuple[str, ...] = (),
    ) -> list[tuple[Path, tuple[str, ...]]]:
        """Walk one local directory safely without following symlinks, honoring maxdepth."""
        items: list[tuple[Path, tuple[str, ...]]] = []
        for root, dirs, files in os.walk(src, followlinks=False):
            root_path = Path(root)
            rel_dir_parts = () if root_path == src else root_path.relative_to(src).parts
            full_dir_depth = len(prefix) + len(rel_dir_parts)
            for d in list(dirs):
                if (root_path / d).is_symlink():
                    raise UriError(f"{root_path / d}: symlinks are not allowed in catalog uploads")
            dirs.sort()
            if maxdepth is not None and full_dir_depth + 1 >= maxdepth:
                dirs[:] = []
            for fname in sorted(files):
                fpath = root_path / fname
                if fpath.is_symlink():
                    raise UriError(f"{fpath}: symlinks are not allowed in catalog uploads")
                rel_parts = prefix + fpath.relative_to(src).parts
                if maxdepth is not None and len(rel_parts) > maxdepth:  # pragma: no cover - dirs pruned above
                    continue
                items.append((fpath, rel_parts))
        return items

    @staticmethod
    def _glob_base(pattern: str) -> Path:
        """Return the longest non-glob ancestor directory of a glob pattern."""
        p = Path(pattern)
        parts: list[str] = []
        for part in p.parts:
            if _is_glob(part):
                break
            parts.append(part)
        return Path(*parts) if parts else Path(".")

    @staticmethod
    def _assert_no_symlink_in_path(path: Path, stop_at: Path) -> None:
        """Reject symlinks anywhere along path from stop_at down to path."""
        cur = path
        while True:
            if cur.is_symlink():
                raise UriError(f"{cur}: symlinks are not allowed in catalog uploads")
            if cur == stop_at or cur.parent == cur:
                break
            cur = cur.parent

    def put(
        self,
        lpath: str | Path | list[str],  # Local file, directory, or list of paths to upload
        rpath: str | Uri | list[str],  # Destination logical or physical URI on a branch
        recursive: bool = False,  # Upload entire local folder tree when True
        callback: Any = DEFAULT_CALLBACK,  # fsspec progress callback
        maxdepth: int | None = None,  # Maximum depth for recursive or glob/list uploads
        **kwargs: Any,  # Forwarded to fsspec for glob/list calls
    ) -> None:  # Uploads validated local files into the catalog
        """Upload a local file or folder tree, rejecting symlinks, pinned targets and invalid keys."""
        if maxdepth is not None and maxdepth < 1:
            raise ValueError("maxdepth must be at least 1")
        if isinstance(lpath, (str, Path)) and isinstance(rpath, (str, Uri)) and not _is_glob(str(lpath)):
            src = Path(lpath)
            if not src.exists() and not src.is_symlink():
                raise FileNotFoundError(str(src))
            if src.is_symlink():
                raise UriError(f"{src}: symlinks are not allowed in catalog uploads")
            u = parse(self._strip_protocol(str(rpath)))
            if u.selector is not None and u.selector.kind != "branch":
                raise UriError(f"{u}: ?at={u.selector} names a fixed version; write to a branch")
            for seg in u.segments:
                _check_upload_segment(seg, src)
            if src.is_file():
                trailing_slash = str(rpath).split("?", 1)[0].endswith("/")
                target = u.child(src.name) if trailing_slash else u
                self._upload_file(src, target)
                return
            if not recursive:
                return
            plan: list[tuple[tuple[str, ...], Uri, Path]] = []
            for fpath, rel_parts in self._collect_local_dir(src, maxdepth=maxdepth):
                target = u
                for seg in rel_parts:
                    _check_upload_segment(seg, fpath)
                    target = target.child(seg)
                plan.append((rel_parts, target, fpath))
            twins = find_twins(parts for parts, _, _ in plan)
            if twins:
                raise UriError(f"{src}: case-colliding names {twins[0]!r} and {twins[1]!r} cannot be uploaded")
            for _, target, fpath in plan:
                self._upload_file(fpath, target)
            return

        # Validate list / glob uploads upfront (symlinks, pinned targets, segments, maxdepth, case-twins).
        import glob as _glob

        lpaths = [str(p) for p in lpath] if isinstance(lpath, (list, tuple)) else [str(lpath)]
        collected: list[tuple[Path, tuple[str, ...]]] = []
        seen_paths: set[Path] = set()

        def _add(fp: Path, rel_parts: tuple[str, ...]) -> None:
            """Record one local file and its target path segments once."""
            if fp not in seen_paths:
                seen_paths.add(fp)
                collected.append((fp, rel_parts))

        for lp in lpaths:
            if _is_glob(lp):
                base = self._glob_base(lp)
                if base.is_symlink():
                    raise UriError(f"{base}: symlinks are not allowed in catalog uploads")
                for m in sorted(_glob.glob(lp, recursive=recursive)):
                    mp = Path(m)
                    self._assert_no_symlink_in_path(mp, base)
                    try:
                        rel_to_base = mp.relative_to(base).parts
                    except ValueError:  # pragma: no cover - defensive relative_to fallback
                        rel_to_base = (mp.name,)
                    if mp.is_dir():
                        if not recursive:
                            continue
                        if maxdepth is not None and len(rel_to_base) >= maxdepth:
                            continue
                        for fp, rel_p in self._collect_local_dir(mp, maxdepth=maxdepth, prefix=rel_to_base):
                            _add(fp, rel_p)
                    elif mp.is_file():
                        if maxdepth is not None and len(rel_to_base) > maxdepth:
                            continue
                        _add(mp, rel_to_base)
            else:
                mp = Path(lp)
                if not mp.exists() and not mp.is_symlink():
                    raise FileNotFoundError(str(mp))
                if mp.is_symlink():
                    raise UriError(f"{mp}: symlinks are not allowed in catalog uploads")
                if mp.is_dir():
                    if recursive:
                        for fp, rel_p in self._collect_local_dir(mp, maxdepth=maxdepth):
                            _add(fp, rel_p)
                elif mp.is_file():
                    _add(mp, (mp.name,))

        if not collected:
            return
        if isinstance(rpath, (list, tuple)):
            if len(rpath) != len(collected):
                raise ValueError("rpath list length must match expanded local files")
            targets = [parse(self._strip_protocol(str(rp))) for rp in rpath]
        else:
            base_u = parse(self._strip_protocol(str(rpath)))
            trailing_slash = str(rpath).split("?", 1)[0].endswith("/")
            if (
                len(collected) == 1
                and not trailing_slash
                and not isinstance(lpath, (list, tuple))
                and not _is_glob(str(lpath))
            ):  # pragma: no cover - single non-glob file handled above
                targets = [base_u]
            else:
                targets = []
                for _, rel_parts in collected:
                    t = base_u
                    for seg in rel_parts:
                        if seg and seg not in {"/", "."}:
                            t = t.child(seg)
                    targets.append(t)
        for (src_p, _), tgt_u in zip(collected, targets, strict=True):
            if tgt_u.selector is not None and tgt_u.selector.kind != "branch":
                raise UriError(f"{tgt_u}: ?at={tgt_u.selector} names a fixed version; write to a branch")
            for seg in tgt_u.segments:
                _check_upload_segment(seg, src_p)
        twins = find_twins(tgt_u.segments for tgt_u in targets)
        if twins:
            raise UriError(f"{rpath}: case-colliding names {twins[0]!r} and {twins[1]!r} cannot be uploaded")
        for (src_p, _), tgt_u in zip(collected, targets, strict=True):
            self._upload_file(src_p, tgt_u)

    def copy(
        self,
        path1: str | list[str],  # Source URI or list of URIs
        path2: str | list[str],  # Destination URI or list of URIs on a branch
        recursive: bool = False,  # Copy entire folder trees recursively when True
        on_error: Any = None,  # Forwarded to fsspec for non-folder copies
        maxdepth: int | None = None,  # Maximum depth for recursive copies
        **kwargs: Any,  # Forwarded to fsspec
    ) -> None:  # Copies files or folders through the catalog
        """Copy a file or folder tree through the catalog, preserving source selectors."""
        if recursive and isinstance(path1, (str, Uri)) and isinstance(path2, (str, Uri)) and not _is_glob(str(path1)):
            src_u = parse(self._strip_protocol(str(path1)))
            dst_u = parse(self._strip_protocol(str(path2)))
            if dst_u.selector is not None and dst_u.selector.kind != "branch":
                raise UriError(f"{dst_u}: ?at={dst_u.selector} names a fixed version; write to a branch")
            if self.isdir(_name(src_u)):
                src_files = self.find(_name(src_u), maxdepth=maxdepth)
                base_len = len(src_u.segments)
                for sf in src_files:
                    sf_u = parse(sf)
                    target = dst_u
                    for seg in sf_u.segments[base_len:]:
                        target = target.child(seg)
                    self.cp_file(_name(sf_u), _name(target))
                return
        super().copy(path1, path2, recursive=recursive, on_error=on_error, maxdepth=maxdepth, **kwargs)

    def rm(
        self,
        path: str | list[str],  # File or folder URI(s) on a branch
        recursive: bool = False,  # Recursively delete all files under a folder when True
        maxdepth: int | None = None,  # Maximum recursion depth
    ) -> None:  # Deletes files; refuses deletion on pinned or fixed versions
        """Delete files or branch folders. Refuses deletion on pinned commit or version URIs."""
        paths = [path] if isinstance(path, (str, Uri)) else list(path)
        raw_paths: list[str] = []
        for p in paths:
            raw = self._strip_protocol(str(p))
            raw_paths.append(raw)
            if not _is_glob(raw):
                u = parse(raw)
                if u.selector is not None and u.selector.kind != "branch":
                    raise UriError(f"{u}: cannot delete a pinned or fixed version (?at={u.selector})")
        expand_target: str | list[str] = raw_paths[0] if isinstance(path, (str, Uri)) else raw_paths
        expanded = self.expand_path(expand_target, recursive=recursive, maxdepth=maxdepth)
        for p in reversed(expanded):
            if recursive:
                try:
                    if self.info(p)["type"] == "directory":
                        continue
                except FileNotFoundError:
                    continue
            self.rm_file(p)

    def rm_file(
        self,
        path: str,  # The URI of a file on a branch
    ) -> None:  # Deletes the file through Catalog.delete; a folder is left to go with its files
        """Delete one file. FileNotFoundError when there is none."""
        path = self._strip_protocol(path)
        try:
            self.catalog.delete(path)
        except NotFound as e:
            raise _missing(e) from e
        except StoreError:
            if self.info(path)["type"] != "directory":
                raise
            # A folder goes away with its files; rm(recursive=True) deletes them.

    def cp_file(
        self,
        path1: str,  # The URI of the file to copy
        path2: str,  # The URI to write the copy at, on a branch
        **kw: Any,  # Ignored; fsspec passes options here
    ) -> None:  # Writes the copy; it runs the spots of a read and a write
        """Copy a file by reading it through the catalog and writing it back.

        provcat ignores the keyword arguments that fsspec passes."""
        with (
            self.catalog.open_file(self._strip_protocol(path1)) as src,
            self.open(self._strip_protocol(path2), "wb") as dst,
        ):
            shutil.copyfileobj(src, dst)

    def mkdir(
        self,
        path: str,  # The URI of the folder
        create_parents: bool = True,  # Ignored
        **kw: Any,  # Ignored
    ) -> None:  # Does nothing
        """Do nothing: a folder exists when a file is in it.

        provcat ignores create_parents and the keyword arguments that fsspec passes."""
        pass  # a folder exists when a file is in it

    def makedirs(
        self,
        path: str,  # The URI of the folder
        exist_ok: bool = False,  # Ignored
    ) -> None:  # Does nothing
        """Do nothing: a folder exists when a file is in it."""
        pass

    def ukey(
        self,
        path: str,  # A URI, logical or physical
    ) -> str:  # The version that the store gives, or fsspec's own key when it gives none
        """A key that changes when the file changes."""
        return self.info(path).get("version") or super().ukey(path)

    def sync_readonly(
        self,
        rpath: str | Uri,  # Catalog URI of a file or folder to sync
        lpath: str | Path,  # Non-existent local destination path for the read-only copy
    ) -> SyncResult:  # Pinned URI, local path, verified SHA-256 tree digest and kind
        """Sync a catalog file or folder to a read-only local path and verify its SHA-256 digest."""
        raw = self._strip_protocol(str(rpath))
        if _is_glob(raw):
            raise UriError(f"{rpath}: glob patterns are not allowed in sync_readonly")
        u = parse(raw)
        dst = Path(lpath)
        if dst.is_symlink() or (
            dst.parent.is_symlink() and not (sys.platform == "darwin" and str(dst.parent) in ("/tmp", "/var", "/etc"))
        ):
            raise UriError(f"{dst}: symlinks are not allowed as sync targets")
        if dst.exists():
            raise FileExistsError(f"{dst}: sync target already exists")
        try:
            snap = self.catalog.snapshot(u)
        except NotFound as e:
            raise _missing(e) from e
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp_dir = Path(tempfile.mkdtemp(dir=dst.parent, prefix=".sync-"))
        tmp_target = tmp_dir / "payload"
        claimed_dir = False
        try:
            _clone(snap.path, tmp_target)
            actual_digest = tree_digest(tmp_target)
            if actual_digest != snap.digest:
                raise StoreError(f"{dst}: synced copy digest {actual_digest} does not match snapshot {snap.digest}")
            if tmp_target.is_dir():
                _freeze(tmp_target, top=False)
                tmp_target.chmod(0o755)
                os.mkdir(dst)
                claimed_dir = True
                os.rename(tmp_target, dst)
                claimed_dir = False
                dst.chmod(0o555)
            else:
                _freeze(tmp_target, top=True)
                os.link(tmp_target, dst)
                tmp_target.unlink()
        except BaseException:
            if claimed_dir:
                with contextlib.suppress(OSError):
                    dst.rmdir()
            raise
        finally:
            if tmp_target.exists() or tmp_target.is_symlink():
                _thaw(tmp_target)
            shutil.rmtree(tmp_dir, ignore_errors=True)
        return SyncResult(
            uri=str(snap.uri),
            pinned=str(snap.pinned),
            path=dst,
            digest=actual_digest,
            kind=snap.kind,
        )
