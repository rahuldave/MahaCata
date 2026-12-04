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

import shutil
from typing import TYPE_CHECKING, Any

__all__ = ["CatalogFileSystem"]

try:
    from fsspec import AbstractFileSystem
    from fsspec.registry import _registry, known_implementations, register_implementation
except ImportError as e:  # pragma: no cover - depends on the install
    raise ImportError("catalog.fs() needs fsspec: install provcat[fs]") from e

from .errors import ConfigError, NotFound, StoreError
from .stores import Entry
from .uri import Uri, parse

if TYPE_CHECKING:
    from .catalog import Catalog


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


class CatalogFileSystem(AbstractFileSystem):
    """fsspec over a Catalog. Use ``catalog.fs()`` to make one.

    The call is ``CatalogFileSystem(catalog=None, **kw)``; fsspec's metaclass
    hides it from the signature above.

    The keyword arguments, other than catalog, go to fsspec's
    AbstractFileSystem, as its storage options."""

    protocol = ("provcat",)
    root_marker = ""
    cachable = False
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

    def info(
        self,
        path: str,  # A URI, logical or physical
        **kw: Any,  # Ignored; fsspec passes options here
    ) -> dict:  # name, size, type ("file" or "directory"), version and uri; FileNotFoundError when there is none
        """Describe one file or folder through Catalog.stat.

        provcat ignores the keyword arguments that fsspec passes."""
        path = self._strip_protocol(path)
        try:
            return self._info(path, self.catalog.stat(path))
        except NotFound as e:
            raise _missing(e) from e

    def ls(
        self,
        path: str,  # A URI, logical or physical
        detail: bool = True,  # Return the info dict of each entry, not only its name
        **kw: Any,  # Ignored; fsspec passes options here
    ) -> list:  # For a folder, its entries; for a file, the file itself. FileNotFoundError when there is none
        """List a folder through Catalog.list. Each name is a URI under path.

        provcat ignores the keyword arguments that fsspec passes."""
        path = self._strip_protocol(path)
        u = parse(path)
        try:
            here = self.catalog.stat(u)
            if here.kind == "file":
                out = [self._info(path, here)]
            else:
                out = [self._info(_name(u.child(e.uri.segments[-1])), e) for e in self.catalog.list(u)]
        except NotFound as e:
            raise _missing(e) from e
        return out if detail else [o["name"] for o in out]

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
            self.catalog.open_file(self._strip_protocol(path2), "wb") as dst,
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
