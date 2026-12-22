"""The Catalog joins a configuration, a resolver, the stores and the cache.

    cat = Catalog.open()                       # provcat.yaml, PROVCAT_CONFIG or defaults
    cat.resolve("data+table://acme/shared/prod/agreements/qa_outputs?at=stage:production")
    path = cat.fetch("github://rahuldave/provcat/README.md?at=branch:main")

A catalog for one tenant, ``Catalog.open(tenant="acme")`` or PROVCAT_TENANT,
sees only the shared configuration and that tenant's part, and refuses the
logical URIs of other tenants.

A URI whose scheme is a store is already physical, so resolve returns it as it
is. A URI whose scheme is a logical scheme goes through the resolver once, and
the result must name a store.

Writes take a logical or a physical URI:

    cat.put("data+table://acme/shared/dev/agreements/qa_outputs/part-0.parquet", "out.parquet")
    pinned = cat.commit("data+table://acme/shared/dev/agreements/qa_outputs", "qa run 42")

A snapshot pins a URI, fetches the pinned version, and copies it into a
read-only folder of the cache named by its content:

    snap = cat.snapshot("data+table://acme/shared/prod/agreements/qa_outputs")
    snap.pinned, snap.path, snap.digest

A write goes to a branch, either a URI with no `?at=` (which writes to the
scheme's default branch) or one with `?at=branch:NAME`. Any other selector
names a fixed version, which cannot change, so it is refused.

Every method runs through a lifecycle spot, where the hooks of the app run
(see provcat.hooks). A caller can pass the hooks, as an orchestrator does, with
`Catalog(config, hooks=..., app=..., principal=...)`. Otherwise the app comes
from PROVCAT_APP, and its hooks from the proxy configuration. ``close`` runs
the session spot again.
"""

from __future__ import annotations

import copy
import os
import re
import tempfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

from . import hooks as _hooks
from .cache import Cache, LocalCache
from .config import ConfigSource, View, check, open_config, view
from .errors import CommitsNotSupported, ConfigError, ResolveError, StoreError, UriError
from .files import CatalogReader, CatalogWriter
from .hooks import Hooks, Proxy, Request
from .resolver import Resolution, Resolver, TemplateResolver
from .shared import DOCKER_HUB_ALIASES, normalize_registry_host
from .stores import DEFAULT_STORES, CommitInfo, Entry, Store, make_store
from .uri import Selector, Uri, parse

if TYPE_CHECKING:
    from .fs import CatalogFileSystem

__all__ = ["Catalog", "Snapshot"]

_PINNED_REF_RE = re.compile(r"^[0-9a-f]{40,64}\Z")


@dataclass(frozen=True)
class Snapshot:
    """A read-only copy of one pinned version of a file or a folder."""

    uri: Uri  # The URI as asked for, logical or physical
    pinned: Uri  # The physical URI, pinned to a fixed version; a file:// URI pins to itself
    path: Path  # The read-only copy, at .provcat/snapshots/KIND/DIGEST/NAME in the cache
    digest: str  # The SHA-256 of the file, or of the folder (see cache.tree_digest)
    kind: str  # "file" or "folder"


class Catalog:
    """Resolve, read and write catalog URIs, through the stores, the cache and the hooks.

    Most code opens one with ``Catalog.open``, which reads a configuration
    source. The constructor takes the configuration as a dict."""

    def __init__(
        self,
        config: dict | None = None,  # Configuration mapping; None uses default stores alone
        *,
        cache: Cache | None = None,  # Custom cache implementation; cannot be combined with cache_root
        cache_root: str | Path | None = None,  # Cache folder; None uses app, config, or default root
        offline: bool = False,  # Work from the cache alone; missing entries raise OfflineMiss
        resolver: Resolver | None = None,  # Logical URI resolver; None builds a TemplateResolver
        tenant: str | None = None,  # Tenant view to load; None uses the admin view
        app: str | None = None,  # App name for hooks; None uses PROVCAT_APP
        hooks: Hooks | Proxy | dict | None = None,  # Caller hooks run before process hooks
        principal: str | None = None,  # Principal name seen by hooks; None uses the process user
        credential_provider: Callable[[str], Mapping[str, Any] | None] | None = None,  # Optional store credentials
    ):
        tenant = tenant or None
        if hooks is not None or principal is not None:
            # A caller such as an orchestrator brings hooks or a principal; the process's hooks run last.
            proxy = _hooks.given(hooks, app)
            self.app = proxy.app
        else:
            proxy = _hooks.process_proxy(app)
            self.app = _hooks.process_app()
        cfg = check(config or {}, "config")
        self._tenant_registries: dict[str, dict[str, dict[str, Any]]] = {}
        if isinstance(cfg, View):
            if cfg.tenant != tenant:
                raise ConfigError(
                    f"this configuration is the view of {cfg.tenant or 'the admin'}, not of {tenant or 'the admin'}"
                )
            self._tenant_registries = {
                t: {h: dict(spec) for h, spec in regs.items()} for t, regs in cfg.tenant_registries.items()
            }
        elif "tenants" in cfg or "admin" in cfg:
            cfg = view(cfg, tenant)
            self._tenant_registries = {
                t: {h: dict(spec) for h, spec in regs.items()} for t, regs in cfg.tenant_registries.items()
            }
        elif tenant is not None:
            raise ConfigError(f"no tenant {tenant!r}: the configuration has no tenants section")
        self.tenant = tenant
        self.config = cfg
        self.config_source: ConfigSource | None = None
        self.offline = offline
        self.credential_provider = credential_provider
        stores = {**DEFAULT_STORES, **cfg.get("stores", {})}
        self.stores: dict[str, Store] = {
            n: make_store(n, s or {}, offline=offline, credential_provider=credential_provider)
            for n, s in stores.items()
        }
        self.resolver = resolver or TemplateResolver(
            cfg.get("schemes"), cfg.get("stages"), tenant, cfg.get("entries"), self._refs_in_path
        )
        for entry in getattr(self.resolver, "entries", {}).values():
            if entry.store not in self.stores and self.resolver.serves(entry.key):
                raise ConfigError(f"entries.{entry.key}: there is no store named {entry.store!r}")
        clash = [n for n in self.stores if self.resolver.handles(n)]
        if clash:
            raise ConfigError(f"{clash} are both stores and logical schemes; rename one")
        cache_cfg = cfg.get("cache", {})
        unknown = set(cache_cfg) - {"root"}
        if unknown:
            raise ConfigError(f"cache: unknown keys {sorted(unknown)}")
        if cache is not None and cache_root is not None:
            raise ConfigError("pass cache or cache_root, not both")
        # An explicit Cache, else LocalCache over --cache, app cache_root, or cache.root.
        self.cache: Cache = (
            cache if cache is not None else LocalCache(cache_root or proxy.cache_root or cache_cfg.get("root"))
        )
        self.hooks = proxy.hooks
        self.context = _hooks.context(proxy.app, tenant, principal)
        self._run("session", None, None, lambda r: None, event="open")

    def _refs_in_path(self, name: str) -> bool | None:
        """Whether store name keeps refs in its path; None for no such store."""
        store = self.stores.get(name)
        return None if store is None else getattr(store, "refs_in_path", True)

    def registry_config(
        self,
        host: str,  # Registry hostname (for example docker.io, ghcr.io, or localhost:5000)
        *,
        tenant: str | None = None,  # Optional tenant org when querying from an admin catalog view
    ) -> dict[str, Any] | None:  # Registry config copy, or None when unconfigured
        """Return the configured registry entry for ``host``, respecting tenant isolation."""
        norm = normalize_registry_host(host)

        def _lookup_registry(table: dict[str, Any] | None) -> dict[str, Any] | None:
            """Return a deep copy of the matching registry entry, checking legacy Docker Hub aliases."""
            if not isinstance(table, dict):
                return None
            keys = (norm, *sorted(DOCKER_HUB_ALIASES)) if norm == "docker.io" else (norm,)
            for key in keys:
                val = table.get(key)
                if isinstance(val, dict):
                    return copy.deepcopy(val)
            return None

        if self.tenant is not None:
            if tenant is not None and tenant != self.tenant:
                raise ResolveError(
                    f"catalog for tenant {self.tenant!r} cannot read registry config for tenant {tenant!r}"
                )
            return _lookup_registry(self.config.get("registries"))
        if tenant is not None:
            found = _lookup_registry(self._tenant_registries.get(tenant))
            if found is not None:
                return found
        return _lookup_registry(self.config.get("registries"))

    def close(self) -> None:  # Nothing; a hook at close may still raise
        """End the session: the hooks at the session spot see event close."""
        self._run("session", None, None, lambda r: None, event="close")

    def __enter__(self) -> Catalog:
        return self

    def __exit__(self, kind, err, tb) -> None:
        if kind is None:
            self.close()
            return
        try:
            self.close()
        except Exception:
            pass  # the error from the body matters more

    def _run(self, spot: str, logical: Uri | None, physical: Uri | None, work, **args):
        """Run a catalog operation through the configured hook chain for a spot."""
        return self.hooks.run(self.context, Request(spot, logical, physical, args), work)

    @classmethod
    def open(
        cls,
        spec: str | ConfigSource | None = None,  # YAML path, etcd URL, ConfigSource, or None for default
        *,
        tenant: str | None = None,  # Tenant name; None uses PROVCAT_TENANT or the admin view
        **kw: Any,  # Additional arguments forwarded to Catalog
    ) -> Catalog:  # A catalog over the configuration loaded for the tenant
        """Open a catalog over a configuration source, such as a YAML file, etcd, or the defaults.

        The other keyword arguments go to Catalog, such as offline, cache_root,
        cache, resolver, app, hooks, principal and credential_provider."""
        if tenant is None:
            tenant = os.environ.get("PROVCAT_TENANT")
        tenant = tenant or None
        source = spec if isinstance(spec, ConfigSource) else open_config(spec)
        cat = cls(source.load(tenant), tenant=tenant, **kw)
        cat.config_source = source
        return cat

    def resolve(
        self,
        uri: str | Uri,  # The URI to resolve, logical or physical
    ) -> Resolution:  # The logical URI, the physical URI it names, and the steps between
        """Find the physical URI that a URI names.

        A logical URI runs the resolve spot; a physical one is its own answer."""
        u = parse(uri)
        if u.scheme in self.stores:
            return Resolution(u, u)
        return self._run("resolve", u, None, lambda r: self._lookup(r.logical))

    def _lookup(self, u: Uri) -> Resolution:
        """Resolve a parsed URI against the configured stores and resolver."""
        if u.scheme in self.stores:
            return Resolution(u, u)
        if not self.resolver.handles(u.scheme):
            known = sorted(self.stores) + sorted(getattr(self.resolver, "specs", {}))
            raise ResolveError(f"unknown scheme {u.scheme!r}; known: {', '.join(known)}")
        res = self.resolver.resolve(u)
        if res.physical.scheme not in self.stores:
            raise ResolveError(
                f"{u} resolves to {res.physical}, but there is no store named "
                f"{res.physical.scheme!r}; add one to the configuration"
            )
        if res.ts_branch is not None and self.stores[res.physical.scheme].ts_names_branch:
            # A GitHub URI has no branch in its path, so the time carries it.
            sel = Selector("ts", f"{res.ts_branch}@{res.physical.selector.value}")
            physical = res.physical.with_selector(sel)
            res = replace(res, physical=physical, via=(*res.via, f"ts on branch {res.ts_branch} -> {physical}"))
        return res

    def _store(self, uri: str | Uri) -> tuple[Uri | None, Uri]:
        """The logical URI, or None for a physical one, and the physical URI."""
        u = parse(uri)
        return (None if u.scheme in self.stores else u), self.resolve(u).physical

    def _driver(self, u: Uri) -> Store:
        """Return the store driver registered for the URI scheme."""
        if u.scheme not in self.stores:
            raise ResolveError(f"{u}: there is no store named {u.scheme!r}")
        return self.stores[u.scheme]

    def _pin(self, logical: Uri | None, u: Uri) -> Uri:
        """Pin a physical URI through the pin hook spot."""
        return self._run("pin", logical, u, lambda r: self._driver(r.physical).pin(r.physical, self.cache))

    def _fetch(self, logical: Uri | None, u: Uri, pinned: bool = False) -> Path:
        """Fetch a physical URI into the cache, pinning first when required."""
        if not pinned and self._driver(u).fetch_pins:
            # This store pins inside fetch, so pin here first and let the
            # hooks at pin see the version.
            u = self._pin(logical, u)
        return self._run("fetch", logical, u, lambda r: self._driver(r.physical).fetch(r.physical, self.cache))

    def pin(
        self,
        uri: str | Uri,  # The URI to pin, logical or physical
    ) -> Uri:  # Physical URI pinned to a fixed version; StoreError if not pinnable
        """Resolve uri and replace its moving name with a fixed version. It runs the pin spot."""
        return self._pin(*self._store(uri))

    def issue_presigned_read(
        self,
        uri: str | Uri,  # Logical or physical URI of one file
        *,
        expires_seconds: int = 300,  # Lifetime of the presigned URL in seconds (1 to 86400)
    ) -> str:  # Short-lived HTTPS read URL issued by the backing store
        """Resolve uri and return a short-lived presigned read URL from its backing store. It runs the fetch spot."""
        logical, u = self._store(uri)
        return self._run(
            "fetch",
            logical,
            u,
            lambda r: self._driver(r.physical).issue_presigned_read(
                r.physical, self.cache, expires_seconds=expires_seconds
            ),
            presigned=True,
            expires_seconds=expires_seconds,
        )

    def issue_presigned_read_for_snapshot(
        self,
        snap: Snapshot,  # Verified Snapshot returned by Catalog.snapshot
        *,
        rel_path: str = "",  # Relative POSIX path inside a folder snapshot, or "" for a file snapshot
        expires_seconds: int = 300,  # Lifetime of the presigned URL in seconds (1 to 86400)
    ) -> str:  # Short-lived HTTPS read URL for the exact pinned snapshot file
        """Issue a presigned read URL for a pinned snapshot file while preserving logical URI hook context."""
        logical, resolved_base = self._store(snap.uri)
        target_physical = snap.pinned
        target_logical = logical
        expected_physical = resolved_base
        if rel_path:
            if snap.kind == "file":
                raise StoreError(f"rel_path {rel_path!r} is not allowed for file snapshot {snap.uri}")
            for part in rel_path.split("/"):
                target_physical = target_physical.child(part)
                expected_physical = expected_physical.child(part)
                if target_logical is not None:
                    target_logical = target_logical.child(part)
        if (
            target_physical.scheme != expected_physical.scheme
            or target_physical.authority != expected_physical.authority
        ):
            raise StoreError(f"snapshot pinned URI {target_physical} does not match resolved {expected_physical}")
        expected_segs = expected_physical.segments
        actual_segs = target_physical.segments
        refs_in_path = bool(getattr(self._driver(expected_physical), "refs_in_path", False))
        if refs_in_path:
            if target_physical.selector is not None:
                raise StoreError(f"snapshot pinned URI {target_physical} must not carry a ?at= selector")
            if not (actual_segs and _PINNED_REF_RE.fullmatch(actual_segs[0])):
                raise StoreError(f"snapshot pinned URI {target_physical} must carry a pinned commit ref")
            expect_exact_ref = bool(
                (expected_segs and _PINNED_REF_RE.fullmatch(expected_segs[0]))
                or (snap.uri.selector is not None and snap.uri.selector.kind == "commit")
            )
            same_path = actual_segs == expected_segs or (
                not expect_exact_ref
                and len(actual_segs) == len(expected_segs)
                and len(actual_segs) >= 2
                and actual_segs[1:] == expected_segs[1:]
            )
            if not same_path:
                raise StoreError(f"snapshot pinned URI {target_physical} does not match resolved {expected_physical}")
        else:
            if actual_segs != expected_segs:
                raise StoreError(f"snapshot pinned URI {target_physical} does not match resolved {expected_physical}")
            if target_physical.selector is None or target_physical.selector.kind not in ("version", "commit"):
                raise StoreError(
                    f"snapshot pinned URI {target_physical} must carry a pinned version: or commit: selector"
                )
            if (
                expected_physical.selector is not None
                and expected_physical.selector.kind in ("version", "commit")
                and target_physical.selector != expected_physical.selector
            ):
                raise StoreError(
                    f"snapshot pinned selector {target_physical.selector} does not match resolved "
                    f"{expected_physical.selector}"
                )
        return self._run(
            "fetch",
            target_logical,
            target_physical,
            lambda r: self._driver(r.physical).issue_presigned_read(
                r.physical, self.cache, expires_seconds=expires_seconds
            ),
            presigned=True,
            expires_seconds=expires_seconds,
        )

    def stat(
        self,
        uri: str | Uri,  # The URI of a file or a folder, logical or physical
    ) -> Entry:  # The file or the folder; NotFound when there is none
        """Describe one file or folder, including its kind, size and version. It runs the stat spot."""
        logical, u = self._store(uri)
        return self._run("stat", logical, u, lambda r: self._driver(r.physical).stat(r.physical, self.cache))

    def list(
        self,
        uri: str | Uri,  # The URI of a folder, logical or physical
    ) -> list[Entry]:  # The files and folders directly inside it
        """List a folder, one level deep. It runs the list spot."""
        logical, u = self._store(uri)
        return self._run("list", logical, u, lambda r: self._driver(r.physical).list(r.physical, self.cache))

    def fetch(
        self,
        uri: str | Uri,  # The URI of a file or a folder, logical or physical
    ) -> Path:  # A local path that holds it: a copy in the cache, or for file:// the file itself
        """Return a local path that holds the file or folder."""
        return self._fetch(*self._store(uri))

    def snapshot(
        self,
        uri: str | Uri,  # The URI of a file or a folder, logical or physical
    ) -> Snapshot:  # The pinned URI, the read-only copy, its digest and its kind
        """Pin a URI, fetch that version, and copy it into a read-only folder of the cache.

        No later fetch changes the copy. The URI must be pinnable, such as a file
        or folder in lakeFS or GitHub, a file in a versioned bucket, a folder
        with a provcat commit, or a local file or folder. The file store pins a URI to
        itself; the digest still names the bytes. An object store without
        versioning cannot pin, so it raises a StoreError. The pin and the fetch
        run their own spots inside the snapshot spot."""
        u = parse(uri)
        logical, physical = self._store(u)

        def work(r: Request) -> Snapshot:
            """Pin, fetch, and copy the target into a read-only snapshot."""
            pinned = self._pin(logical, r.physical)
            src = self._fetch(logical, pinned, pinned=True)
            name = pinned.segments[-1] if pinned.segments else (pinned.authority or "root")
            path, digest = self.cache.snapshot(src, name)
            return Snapshot(u, pinned, path, digest, "folder" if path.is_dir() else "file")

        return self._run("snapshot", logical, physical, work)

    def read(
        self,
        uri: str | Uri,  # The URI of a file, logical or physical
    ) -> bytes:  # The bytes of the file; IsADirectoryError for a folder
        """Fetch a file and return its bytes."""
        p = self.fetch(uri)
        if p.is_dir():
            raise IsADirectoryError(f"{uri} is a folder")
        return p.read_bytes()

    def open_file(
        self,
        uri: str | Uri,  # The URI of the file, logical or physical; a write takes a branch
        mode: str = "rb",  # "rb" to read, "wb" to write; any other mode raises ValueError
        autocommit: bool = True,  # For writes: True puts on close; False waits for commit()
    ) -> CatalogReader | CatalogWriter:  # A CatalogReader for "rb", a CatalogWriter for "wb"
        """Open a file to read ("rb") or to write ("wb").

        A read looks up and pins uri once, at open, and then reads only that
        version. It runs the pin and open spots, read_block for each read, and
        close with the byte ranges read. A write goes to a temporary file, and
        close runs the close spot around a put; with autocommit off, commit()
        does. Nothing is committed to the history of the store. If a hook at
        open refuses after the handle was made, the handle is dropped unseen."""
        u = parse(uri)
        made: list = []
        if mode == "rb":
            logical, physical = self._store(u)
            pinned = self._pin(logical, physical)

            def reader(r: Request) -> CatalogReader:
                """Fetch the pinned file and construct a tracked CatalogReader."""
                path = self._fetch(logical, r.physical, pinned=True)
                if path.is_dir():
                    raise IsADirectoryError(f"{u} is a folder")

                def block(start: int, length: int, read):
                    """Run a single block read through the read_block hook spot."""
                    return self._run("read_block", logical, r.physical, read, offset=start, length=length)

                def done(h: CatalogReader) -> None:
                    """Notify the close hook spot with the ranges read."""
                    self._run("close", logical, r.physical, lambda r2: None, mode="rb", ranges=h.ranges)

                made.append(CatalogReader(u, r.physical, path, block, done))
                return made[-1]

            return self._opened(made, "open", logical, pinned, reader, mode="rb")
        if mode == "wb":
            logical, physical = self._writable(u)

            def writer(r: Request) -> CatalogWriter:
                """Construct a CatalogWriter wired to put through the close hook spot."""

                def done(h: CatalogWriter, path: Path) -> None:
                    """Run the close hook spot and upload the staged file."""

                    def put(r2: Request):
                        """Upload the staged file and record the returned entries."""
                        h.entries = [self._put(logical, r2.physical, path)]
                        return h.entries

                    self._run("close", logical, r.physical, put, mode="wb")

                made.append(CatalogWriter(u, done, autocommit))
                return made[-1]

            return self._opened(made, "open", logical, physical, writer, mode="wb")
        raise ValueError(f"mode {mode!r}: provcat opens a file with rb or wb")

    def _opened(self, made: list, *run, **args):
        """Run the open hook spot and abandon created handles if an error occurs."""
        try:
            return self._run(*run, **args)
        except BaseException:
            for h in made:
                h.abandon()
            raise

    def fs(
        self,
        register: bool = True,  # Register the logical schemes of the catalog as fsspec protocols
        replace: bool = False,  # Take over a scheme registered by another catalog context or hooks
    ) -> CatalogFileSystem:  # A file system that reads and writes through this catalog
        """Make an fsspec file system over this catalog; it needs provcat[fs].

        Once the logical schemes are fsspec protocols, fsspec.open and pandas
        take logical URIs (see provcat.fs)."""
        from .fs import CatalogFileSystem

        return CatalogFileSystem.over(self, register=register, replace=replace)

    # Writes

    def _writable(self, uri: str | Uri) -> tuple[Uri | None, Uri]:
        """Resolve a URI for writing and refuse fixed version selectors."""
        u = parse(uri)
        if u.selector is not None and u.selector.kind != "branch":
            raise UriError(f"{u}: ?at={u.selector} names a fixed version; write to a branch")
        logical, physical = self._store(u)
        if physical.selector is not None and physical.selector.kind != "branch":
            raise UriError(f"{u} resolves to {physical}, a fixed version; write to a branch")
        if u.selector is not None and u.scheme != physical.scheme:
            # A scheme whose target has no {ref} drops the branch, so the
            # write would land on the default one.
            plain = self._lookup(Uri(u.scheme, u.authority, u.segments)).physical
            if plain == physical:
                raise UriError(
                    f"{u}: scheme {u.scheme!r} does not use the branch in ?at=, so the write would go to {physical}"
                )
        return logical, physical

    def _put(self, logical: Uri | None, u: Uri, f: Path) -> Entry:
        """Write a single local file to a physical URI through the put spot."""
        return self._run("put", logical, u, lambda r: self._driver(r.physical).put(r.physical, f, self.cache))

    def put(
        self,
        uri: str | Uri,  # Where to write, logical or physical, on a branch
        src: str | Path | bytes,  # A local file, a local folder, or the bytes to write
    ) -> list[Entry]:  # One Entry for each file written
        """Write a local file, a local folder or bytes at a URI on a branch.

        A folder is written file by file under the URI, and each file runs the
        put spot."""
        logical, u = self._writable(uri)
        if isinstance(src, bytes):
            with tempfile.TemporaryDirectory() as d:
                f = Path(d) / "data"
                f.write_bytes(src)
                return [self._put(logical, u, f)]
        src = Path(src)
        if src.is_file():
            return [self._put(logical, u, src)]
        if not src.is_dir():
            raise FileNotFoundError(f"{src} does not exist")
        # Every target first, so a name that no URI can hold fails before
        # anything is written.
        plan = []
        for f in sorted(p for p in src.rglob("*") if p.is_file()):
            target, name = u, logical
            for seg in f.relative_to(src).parts:
                target = target.child(seg)
                name = name.child(seg) if name else None
            plan.append((name, target, f))
        return [self._put(name, target, f) for name, target, f in plan]

    def delete(
        self,
        uri: str | Uri,  # The file to delete, logical or physical, on a branch
    ) -> None:  # Nothing; it runs the delete spot
        """Delete a file on a branch."""
        logical, u = self._writable(uri)
        self._run("delete", logical, u, lambda r: self._driver(r.physical).delete(r.physical, self.cache))

    def _history(self, spot: str, u: Uri, what: str) -> Store:
        """Return the store for a history operation or raise StoreError if unsupported."""
        store = self._driver(u)
        if getattr(store, spot, None) is None or (spot in ("commit", "log") and not store.supports_commits):
            exc_cls = CommitsNotSupported if spot in ("commit", "log") else StoreError
            raise exc_cls(f"{u}: store {store.name} ({store.driver}) has no {what}")
        return store

    def commit(
        self,
        uri: str | Uri,  # A URI on the branch to commit, logical or physical
        message: str,  # The commit message
        metadata: dict[str, str] | None = None,  # Key-value pairs stored with the commit
    ) -> Uri:  # The physical URI of uri, pinned to the new commit
        """Commit the branch that a URI is on. It runs the commit spot.

        The metadata records where the commit came from, and a logical URI adds
        provcat.uri. A store without commits raises StoreError."""
        logical, u = self._writable(uri)
        self._history("commit", u, "commits")
        meta = dict(metadata or {})
        if logical is not None:
            meta.setdefault("provcat.uri", str(logical))
        return self._run(
            "commit",
            logical,
            u,
            lambda r: self._driver(r.physical).commit(r.physical, r.args["message"], r.args["metadata"]),
            message=message,
            metadata=meta,
        )

    def branch(
        self,
        uri: str | Uri,  # A URI on the branch to make, logical or physical
        source: str,  # The branch, tag or commit that the new branch starts from
    ) -> Uri:  # The physical URI of the new branch
        """Make the branch that a URI names. A store without branches raises StoreError."""
        logical, u = self._writable(uri)
        self._history("branch", u, "branches")
        return self._run(
            "branch", logical, u, lambda r: self._driver(r.physical).branch(r.physical, r.args["source"]), source=source
        )

    def merge(
        self,
        uri: str | Uri,  # A URI on the branch to merge into, logical or physical
        source: str,  # The branch, tag or commit to merge from
        message: str = "",  # The message of the merge commit
        metadata: dict[str, str] | None = None,  # Key-value pairs stored with the merge commit
        strategy: str | None = None,  # How a conflict is settled: None fails, "source-wins" or "dest-wins"
    ) -> Uri:  # The physical URI of uri, pinned to the merge commit
        """Merge a branch, a tag or a commit into the branch that a URI is on.

        As with commit, a logical URI adds provcat.uri to the metadata. A store
        without merges raises StoreError."""
        logical, u = self._writable(uri)
        self._history("merge", u, "merges")
        meta = dict(metadata or {})
        if logical is not None:
            meta.setdefault("provcat.uri", str(logical))
        return self._run(
            "merge",
            logical,
            u,
            lambda r: self._driver(r.physical).merge(
                r.physical, r.args["source"], r.args["message"], r.args["metadata"], r.args["strategy"]
            ),
            source=source,
            message=message,
            metadata=meta,
            strategy=strategy,
        )

    def log(
        self,
        uri: str | Uri,  # Logical or physical URI on a store that records commits
        limit: int = 20,  # Maximum number of commits to return, newest first
    ) -> list[CommitInfo]:  # Commit records, newest first
        """List commits recorded for a URI, newest first.

        A store without commit logs raises StoreError."""
        logical, u = self._store(uri)
        self._history("log", u, "commit logs")
        return self._run(
            "log", logical, u, lambda r: self._driver(r.physical).log(r.physical, r.args["limit"]), limit=limit
        )
