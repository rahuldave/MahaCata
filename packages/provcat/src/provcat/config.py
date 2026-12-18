"""Configuration sources.

A configuration is a dict with up to eight sections:

- `stores`: named store instances, each `{driver: ..., <options>}`.
- `schemes`: logical URI schemes and their templates (see resolver.py).
- `stages`: stage pointers, `{logical-uri: {stage-name: "kind:value"}}`.
- `entries`: rules for one logical name or prefix, `{logical-uri: {target: ..., ref: ...}}`
  (see resolver.py).
- `projects`: cataloged project records, `{project-uri: {kind: ..., description: ..., ...}}`.
- `cache`: `{root: <folder>}`.
- `tenants`: `{name: {stores: ..., stages: ..., entries: ..., projects: ..., cache: ...}}`, the part of
  each tenant. The schemes are shared.
- `admin`: `{stores: ..., stages: ..., entries: ..., projects: ..., cache: ...}`, the part that only the
  admin sees, such as a store with keys that read every tenant's data.

The view of one tenant, which `ConfigSource.load(tenant)` gives, is the shared
sections and that tenant's part. With no tenant it is the admin's view, the
shared sections, the admin part and every tenant's part. A tenant may name only its own
stores, stages and entries, so that no tenant can take over another's. Each scheme that
names its tenant part, with `tenant: org`, says whose a URI is.

In etcd each tenant's part lives under ``<prefix>/tenants/<name>/<section>``,
``<prefix>/tenants/<name>/name`` marks the tenant, and ``<prefix>/tenants``
lists the names. The admin part lives under
``<prefix>/admin/<section>``. A reader for one tenant reads only the shared
keys and its own, so etcd's access control on key prefixes can keep the
tenants apart.

ConfigSource is the interface. ``load()`` returns the configuration with every
``${oc.env:VAR}`` filled in from the environment of the reader. ``raw()`` returns
it as written, with the ``${...}`` left in. ``config push`` copies the raw form,
so each reader of a shared etcd fills in its own environment.

YamlConfig reads a YAML file with PyYAML. EtcdConfig keeps each section as
JSON under ``<prefix>/<section>`` and talks to the etcd v3 HTTP gateway, so it
needs no etcd client library. ``save()`` replaces all sections in one etcd
transaction, and deletes the sections that the new configuration does not have.
"""

from __future__ import annotations

import base64
import contextlib
import fcntl
import json
import os
import re
import tempfile
import threading
import urllib.error
import urllib.request
from abc import ABC, abstractmethod
from collections.abc import Iterator
from pathlib import Path

from .errors import ConfigError

__all__ = [
    "View",
    "ConfigSource",
    "EmptyConfig",
    "YamlConfig",
    "EtcdConfig",
    "open_config",
    "validate_config",
    "config_delete_impact",
]

SECTIONS = ("stores", "schemes", "stages", "entries", "projects", "apps", "registries", "cache", "tenants", "admin")
TENANT_SECTIONS = ("stores", "stages", "entries", "projects", "apps", "registries", "cache")
DEFAULT_FILE = "provcat.yaml"
TENANT_NAME = re.compile(r"[a-z0-9]{1,20}")  # as the org in the example schemes
RESERVED_APP_NAMES = frozenset({"overview", "apps", "runs", "profile", "prompts", "skills", "answers", "permissions"})
_REGISTRY_HOST_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{0,252}(?::[0-9]{1,5})?\Z")
_REGISTRY_KEYS = frozenset({"credential_ref", "username", "username_ref", "mirrors", "insecure_http"})
_CRED_REF_RE = re.compile(r"^(?:env|local-vault|azure-kv|vault|role|auth-file):[^\s\x00-\x1f\x7f]+\Z")
_FORBIDDEN_REG_KEY_PARTS: tuple[str, ...] = (
    "token",
    "secret",
    "password",
    "passwd",
    "key",
    "bearer",
    "credential",
    "cookie",
    "value",
)
_MIRROR_ENTRY_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{0,252}(?::[0-9]{1,5})?(?:/[a-z0-9][a-z0-9._-]{0,127})*\Z")


class _FileLockState:
    """Per-path re-entrant thread lock and advisory flock descriptor state."""

    def __init__(self) -> None:
        self.rlock = threading.RLock()
        self.depth = 0
        self.fd: int | None = None
        self.waiters = 0


_LOCK_GUARD = threading.Lock()
_PATH_LOCKS: dict[Path, _FileLockState] = {}


def _has_interpolation(obj: object) -> bool:
    """Return True when obj or any nested value contains an OmegaConf interpolation marker."""
    if isinstance(obj, str):
        return "${" in obj
    if isinstance(obj, dict):
        return any(_has_interpolation(k) or _has_interpolation(v) for k, v in obj.items())
    if isinstance(obj, (list, tuple)):
        return any(_has_interpolation(v) for v in obj)
    return False


def _check_named_uris(
    items: dict,
    where: str,
    *,
    scheme: str,
    label: str,
    required_segments: int,
    shape: str,
    tenant: str | None = None,
    reserved_last: frozenset[str] = frozenset(),
) -> None:
    """Validate a projects or apps configuration section's URI keys, mappings and tenant ownership."""
    from .errors import UriError
    from .uri import parse

    prefix = f"{scheme}://"
    seen: set[str] = set()
    for key, value in items.items():
        if not isinstance(key, str) or not key.startswith(prefix):
            raise ConfigError(f"{where}: {label} key {key!r} must start with {prefix}")
        try:
            u = parse(key)
        except UriError as e:
            raise ConfigError(f"{where}: invalid {label} URI {key!r}: {e}") from e
        if u.selector is not None:
            raise ConfigError(f"{where}: {label} URI {key!r} must not carry a ?at= selector")
        if not u.authority or len(u.segments) != required_segments:
            raise ConfigError(f"{where}: {label} URI {key!r} must match {shape}")
        if reserved_last and u.segments[-1].lower() in reserved_last:
            raise ConfigError(f"{where}: {label} URI {key!r} uses reserved name {u.segments[-1]!r}")
        canon = str(u)
        if canon in seen:
            raise ConfigError(f"{where}: duplicate {label} URI {canon!r}")
        seen.add(canon)
        if not isinstance(value, dict):
            raise ConfigError(f"{where}: {label} {key!r} must be a mapping")
        if tenant is not None:
            if u.authority != tenant:
                raise ConfigError(f"{where}: the {label} {key!r} is not a URI of {tenant}")
            if _has_interpolation(value):
                raise ConfigError(f"{where}: the {label} {key!r} must not contain ${{...}} values")


def _check_projects(projects: dict, where: str, tenant: str | None = None) -> None:
    """Validate a projects configuration section (4-segment project://org/domain/env/project)."""
    _check_named_uris(
        projects,
        where,
        scheme="project",
        label="project",
        required_segments=3,
        shape="project://org/domain/env/project",
        tenant=tenant,
    )


def _check_apps(apps: dict, where: str, tenant: str | None = None) -> None:
    """Validate an apps configuration section (5-segment app://org/domain/env/project/app_name)."""
    _check_named_uris(
        apps,
        where,
        scheme="app",
        label="app",
        required_segments=4,
        shape="app://org/domain/env/project/app_name",
        tenant=tenant,
        reserved_last=RESERVED_APP_NAMES,
    )


def _check_registries(registries: dict, where: str, *, allow_interpolation: bool = True) -> None:
    """Validate a registries configuration mapping of registry hostnames to non-secret auth and mirror rules."""
    for host, raw in registries.items():
        if not isinstance(host, str) or not _REGISTRY_HOST_RE.fullmatch(host) or ".." in host:
            raise ConfigError(f"{where}: invalid registry host {host!r}; use a lowercase hostname with optional :port")
        if host in ("index.docker.io", "registry-1.docker.io"):
            raise ConfigError(
                f"{where}: use canonical 'docker.io' instead of legacy Docker Hub alias {host!r} in registries"
            )
        if not isinstance(raw, dict):
            raise ConfigError(f"{where}: registries.{host} must be a mapping")
        for key in raw:
            key_lower = str(key).lower()
            if key_lower not in _REGISTRY_KEYS and any(part in key_lower for part in _FORBIDDEN_REG_KEY_PARTS):
                raise ConfigError(
                    f"{where}: registries.{host} forbids raw secret key {key!r}; use credential_ref instead"
                )
        unknown = sorted(str(k) for k in raw if k not in _REGISTRY_KEYS)
        if unknown:
            raise ConfigError(f"{where}: registries.{host} has unknown keys: {unknown}")
        for ref_field in ("credential_ref", "username_ref"):
            val = raw.get(ref_field)
            if val is not None:
                if not isinstance(val, str) or not val.strip():
                    raise ConfigError(f"{where}: registries.{host}.{ref_field} must be null or a non-empty string")
                if not (allow_interpolation and _has_interpolation(val)):
                    if not _CRED_REF_RE.fullmatch(val.strip()):
                        raise ConfigError(
                            f"{where}: registries.{host}.{ref_field} must use env:, local-vault:, azure-kv:, "
                            "vault:, role:, or auth-file: (never a raw secret)"
                        )
        username = raw.get("username")
        if username is not None:
            if not isinstance(username, str) or not username.strip():
                raise ConfigError(f"{where}: registries.{host}.username must be null or a non-empty string")
        mirrors = raw.get("mirrors")
        if mirrors is not None:
            if not isinstance(mirrors, list):
                raise ConfigError(f"{where}: registries.{host}.mirrors must be a list of mirror prefixes")
            for idx, m in enumerate(mirrors):
                if not isinstance(m, str) or not m.strip():
                    raise ConfigError(f"{where}: registries.{host}.mirrors[{idx}] must be a non-empty string")
                if not (allow_interpolation and _has_interpolation(m)):
                    clean_m = m.strip().rstrip("/")
                    if "://" in clean_m or ".." in clean_m or not _MIRROR_ENTRY_RE.fullmatch(clean_m):
                        raise ConfigError(
                            f"{where}: registries.{host}.mirrors[{idx}] {m!r} must be a lowercase host or host/prefix"
                        )
        insecure = raw.get("insecure_http")
        if insecure is not None and not isinstance(insecure, bool):
            raise ConfigError(f"{where}: registries.{host}.insecure_http must be a boolean")


def check(cfg: object, where: str) -> dict:
    """Return cfg if it is a dict of known sections that hold dicts."""
    if cfg is None:
        return {}
    if not isinstance(cfg, dict):
        raise ConfigError(f"{where}: the top level must be a mapping")
    for key, value in cfg.items():
        if key not in SECTIONS:
            raise ConfigError(f"{where}: unknown section {key!r}; known: {', '.join(SECTIONS)}")
        if not isinstance(value, dict):
            raise ConfigError(f"{where}: section {key!r} must be a mapping")
    if "projects" in cfg:
        _check_projects(cfg["projects"], f"{where}: projects")
    if "apps" in cfg:
        _check_apps(cfg["apps"], f"{where}: apps")
    if "registries" in cfg:
        _check_registries(cfg["registries"], f"{where}: registries")
    parts = [(f"tenants.{n}", p) for n, p in cfg.get("tenants", {}).items()]
    for name in cfg.get("tenants", {}):
        if not isinstance(name, str) or not TENANT_NAME.fullmatch(name):
            raise ConfigError(f"{where}: tenant name {name!r} must be 1 to 20 lowercase letters and digits")
    if "admin" in cfg:
        parts.append(("admin", cfg["admin"]))
    for label, part in parts:
        if not isinstance(part, dict):
            raise ConfigError(f"{where}: {label} must be a mapping")
        for key, value in part.items():
            if key not in TENANT_SECTIONS:
                raise ConfigError(
                    f"{where}: {label}: unknown section {key!r}; it can have {', '.join(TENANT_SECTIONS)}"
                )
            if not isinstance(value, dict):
                raise ConfigError(f"{where}: {label}.{key} must be a mapping")
        if "projects" in part:
            _check_projects(part["projects"], f"{where}: {label}.projects")
        if "apps" in part:
            _check_apps(part["apps"], f"{where}: {label}.apps")
        if "registries" in part:
            _check_registries(part["registries"], f"{where}: {label}.registries")
    return cfg


def _owner(uri: str, schemes: dict) -> str | None:
    """The tenant a logical URI belongs to, if its scheme names a tenant part."""
    from .errors import UriError
    from .uri import parse

    try:
        u = parse(uri)
    except UriError:
        return None
    spec = schemes.get(u.scheme)
    if not isinstance(spec, dict) or not spec.get("tenant"):
        return None
    parts = spec.get("parts") or []
    if spec["tenant"] not in parts:
        return None
    given = (u.authority, *u.segments)
    i = parts.index(spec["tenant"])
    return given[i] if i < len(given) else None


def _check_part(cfg: dict, name: str, part: dict, where: str) -> None:
    """A tenant names only its own stores, stages and entries."""
    for store in part.get("stores", {}):
        if not str(store).endswith("-" + name):
            raise ConfigError(
                f"{where}: tenants.{name}: store {store!r} must end with -{name}, "
                f"as in lakefs-{name}, so it cannot pass for another tenant's"
            )
    schemes = cfg.get("schemes", {})
    for key in part.get("stages", {}):
        owner = _owner(str(key), schemes)
        if owner != name:
            raise ConfigError(f"{where}: tenants.{name}: the stage {key!r} is not a URI of {name}")
    for key, raw in part.get("entries", {}).items():
        if _owner(str(key), schemes) != name:
            raise ConfigError(f"{where}: tenants.{name}: the entry {key!r} is not a URI of {name}")
        target = raw.get("target") if isinstance(raw, dict) else None
        if not isinstance(target, str) or any("${" in str(v) for v in raw.values()):
            # The check reads the text before ${...} is filled in, so a filled-in
            # value could name any store.
            raise ConfigError(f"{where}: tenants.{name}: the entry {key!r} must have a target with no ${{...}} values")
        store, _, rest = target.partition("://")
        if not store.endswith("-" + name):
            raise ConfigError(
                f"{where}: tenants.{name}: the entry {key!r} must go to a store that ends with -{name}, not {store!r}"
            )
        place = rest.split("/", 1)[0].split("?", 1)[0]
        if place != name and not place.startswith(name + "-"):
            # As a template gives lakefs-{org}://{org}-data-..., so access
            # lists that grant acme-* keep holding.
            raise ConfigError(
                f"{where}: tenants.{name}: the entry {key!r} must go to a bucket or "
                f"repository named {name} or {name}-..., not {place!r}"
            )
    if "projects" in part:
        _check_projects(part["projects"], f"{where}: tenants.{name}", tenant=name)
    if "apps" in part:
        _check_apps(part["apps"], f"{where}: tenants.{name}", tenant=name)
    if "registries" in part:
        _check_registries(part["registries"], f"{where}: tenants.{name}.registries")


class View(dict):
    """A configuration dict cut down to one view, with a ``tenant`` attribute that says whose."""

    def __init__(
        self,
        cfg: dict,  # The sections of the view
        tenant: str | None,  # The tenant whose view it is; None for the admin's
        *,
        tenant_registries: dict[str, dict[str, dict]] | None = None,  # Per-tenant registries in admin view
    ):
        super().__init__(cfg)
        self.tenant = tenant
        self.tenant_registries: dict[str, dict[str, dict]] = (
            {t: {h: dict(v) for h, v in regs.items()} for t, regs in tenant_registries.items()}
            if tenant_registries
            else {}
        )


def _name(section: str, key: str) -> str:
    """The form in which two names are the same: a stage, entry, project or app key as the resolver
    reads it, so a trailing "/" or a percent-encoding is not a new name."""
    if section not in ("stages", "entries", "projects", "apps"):
        return key
    from .errors import UriError
    from .uri import parse

    try:
        return str(parse(key).without_selector())
    except UriError:
        return key  # the resolver refuses it later, with the reason


def view(cfg: dict, tenant: str | None = None, where: str = "config") -> View:
    """The configuration that a tenant sees, or with no tenant the admin's.
    The result has no tenants or admin section."""
    cfg = check(cfg, where)
    tenant = tenant or None
    tenants = cfg.get("tenants", {})
    if tenant is not None and tenant not in tenants:
        known = ", ".join(sorted(tenants)) or "none"
        raise ConfigError(f"{where}: no tenant {tenant!r}; tenants: {known}")
    out = {k: dict(v) for k, v in cfg.items() if k not in ("tenants", "admin")}
    if tenant is None:
        parts = [("admin", cfg.get("admin", {}))] + [(f"tenants.{n}", tenants[n]) for n in sorted(tenants)]
    else:
        parts = [(f"tenants.{tenant}", tenants[tenant])]
    tenant_registries: dict[str, dict[str, dict]] = {}
    for label, part in parts:
        if label != "admin":
            _check_part(cfg, label.split(".", 1)[1], part, where)
        for section in ("stores", "stages", "entries", "projects", "apps"):
            mine = out.setdefault(section, {})
            names = {_name(section, k) for k in mine}
            for key, value in part.get(section, {}).items():
                if _name(section, key) in names:
                    raise ConfigError(f"{where}: {label}.{section}.{key} is also named elsewhere")
                names.add(_name(section, key))
                mine[key] = value
        if "registries" in part:
            if tenant is not None:
                mine_regs = out.setdefault("registries", {})
                for host, spec in part["registries"].items():
                    mine_regs[host] = dict(spec)
            elif label == "admin":
                mine_regs = out.setdefault("registries", {})
                for host, spec in part["registries"].items():
                    mine_regs[host] = dict(spec)
            else:
                t_name = label.split(".", 1)[1]
                tenant_registries[t_name] = {host: dict(spec) for host, spec in part["registries"].items()}
        if "cache" in part and (label == "admin") == (tenant is None):
            out["cache"] = part["cache"]  # each view takes its own part's cache
    return View({k: v for k, v in out.items() if v or k in cfg}, tenant, tenant_registries=tenant_registries)


def _interpolate(cfg: dict, where: str) -> dict:
    """Resolve OmegaConf interpolations in a configuration mapping."""
    from omegaconf import OmegaConf
    from omegaconf.errors import OmegaConfBaseException

    try:
        return OmegaConf.to_container(OmegaConf.create(cfg), resolve=True)
    except (OmegaConfBaseException, ValueError) as e:
        raise ConfigError(f"{where}: {e}") from e


class ConfigSource(ABC):
    """The interface of a configuration source, describing where a configuration comes from.

    A source gives the configuration as written, ``raw()``, or as one tenant
    sees it, ``load()``."""

    location: str  # Where the configuration lives, as error messages name it: a path or an etcd:// URL

    @abstractmethod
    def raw(self) -> dict:  # The configuration as written, with every ${...} left in
        """Return the whole configuration as written."""

    def raw_for(
        self,
        tenant: str | None,  # The tenant to read for; None for the admin, who reads everything
    ) -> dict:  # The configuration as written, with the shared sections and the tenant's part
        """Read the configuration as written, for one tenant. A source may leave out other tenants."""
        return self.raw()

    def load(
        self,
        tenant: str | None = None,  # The tenant whose view to load; None for the admin's view
    ) -> View:  # The tenant's view, with every ${...} filled in
        """Load the configuration that a tenant sees, with its ${...} values filled in.

        The admin's view holds every tenant's part. The view is cut first, so
        a ${...} in another tenant's part is never read, and a tenant's part
        cannot reach into another part."""
        tenant = tenant or None
        cut = view(self.raw_for(tenant), tenant, self.location)
        interp_tenant_regs: dict[str, dict[str, dict]] = {}
        for t_name, regs in cut.tenant_registries.items():
            resolved_regs = _interpolate(dict(regs), f"{self.location}: tenants.{t_name}.registries")
            _check_registries(resolved_regs, f"{self.location}: tenants.{t_name}.registries", allow_interpolation=False)
            interp_tenant_regs[t_name] = resolved_regs
        resolved_cut = _interpolate(dict(cut), self.location)
        checked = check(resolved_cut, self.location)
        if "registries" in checked:
            _check_registries(checked["registries"], f"{self.location}: registries", allow_interpolation=False)
        return View(checked, tenant, tenant_registries=interp_tenant_regs)

    def save(
        self,
        cfg: dict,  # The whole configuration, as written
    ) -> None:  # Replaces the stored configuration
        """Replace the stored configuration. A source that cannot be written, as this one, raises ConfigError."""
        raise ConfigError(f"{self.location} is read-only")

    @contextlib.contextmanager
    def locked(self) -> Iterator[None]:  # Context manager yielding while the configuration lock is held
        """Hold an exclusive lock around read-modify-write when the source supports locking."""
        yield


class EmptyConfig(ConfigSource):
    """No configuration: the catalog has only the default stores."""

    location = "(built-in defaults)"

    def raw(self) -> dict:  # An empty configuration
        """Return an empty configuration."""
        return {}


class YamlConfig(ConfigSource):
    """Configuration in a YAML file, read with PyYAML.

    Writes are refused unless ``writable=True`` is passed explicitly.
    """

    def __init__(
        self,
        path: str | Path,  # The YAML file
        *,
        writable: bool = False,  # Allow atomic save() with a .bak backup when True
    ):
        self.path = Path(path)
        self.location = str(self.path)
        self.writable = writable

    def raw(self) -> dict:  # The configuration as the file holds it
        """Read and check the file. ConfigError when it is missing or bad."""
        import yaml

        if not self.path.is_file():
            raise ConfigError(f"config file not found: {self.path}")
        try:
            cfg = yaml.safe_load(self.path.read_text())
        except (yaml.YAMLError, OSError, UnicodeDecodeError) as e:
            raise ConfigError(f"{self.path}: {e}") from e
        return check(cfg, self.location)

    @contextlib.contextmanager
    def locked(self) -> Iterator[None]:  # Context manager yielding while the advisory file lock is held
        """Hold an exclusive advisory file lock on the sibling ``<filename>.lock`` file.

        Re-entrant within the same thread so read-modify-write callers can wrap
        ``raw()`` and ``save()`` while serializing concurrent threads and processes.
        """
        lock_path = self.path.with_name(self.path.name + ".lock")
        lock_key = lock_path.resolve()
        with _LOCK_GUARD:
            state = _PATH_LOCKS.get(lock_key)
            if state is None:
                state = _FileLockState()
                _PATH_LOCKS[lock_key] = state
            state.waiters += 1
        try:
            state.rlock.acquire()
            try:
                if state.depth == 0:
                    lock_path.parent.mkdir(parents=True, exist_ok=True)
                    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o666)
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX)
                    except BaseException:
                        os.close(fd)
                        raise
                    state.fd = fd
                state.depth += 1
                try:
                    yield
                finally:
                    state.depth -= 1
                    if state.depth == 0 and state.fd is not None:
                        fd = state.fd
                        state.fd = None
                        try:
                            fcntl.flock(fd, fcntl.LOCK_UN)
                        finally:
                            os.close(fd)
            finally:
                state.rlock.release()
        finally:
            with _LOCK_GUARD:
                state.waiters -= 1
                if state.waiters == 0 and _PATH_LOCKS.get(lock_key) is state:
                    del _PATH_LOCKS[lock_key]

    def save(
        self,
        cfg: dict,  # The whole configuration, as written
    ) -> None:  # Validates cfg, writes a .bak backup, and replaces the YAML file atomically
        """Validate and atomically write cfg when writable=True."""
        if not self.writable:
            raise ConfigError(f"{self.location} is read-only")
        import yaml

        checked = check(cfg, self.location)
        # Validate tenant isolation and section rules before touching disk.
        view(checked, None, self.location)

        def _plain(obj: object) -> object:
            """Recursively convert dict and list subclasses to plain Python containers."""
            if isinstance(obj, dict):
                return {k: _plain(v) for k, v in obj.items()}
            if isinstance(obj, list):
                return [_plain(v) for v in obj]
            return obj

        text = yaml.safe_dump(_plain(checked), sort_keys=False, allow_unicode=True)
        with self.locked():
            if self.path.is_symlink():
                raise ConfigError(f"{self.path}: refusing to overwrite symbolic link config")
            self.path.parent.mkdir(parents=True, exist_ok=True)
            existing_mode: int | None = None
            if self.path.exists():
                existing_mode = os.stat(self.path).st_mode & 0o777
            fd, tmp_name = tempfile.mkstemp(dir=self.path.parent, prefix=".provcat-", suffix=".tmp")
            tmp_path = Path(tmp_name)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as handle:
                    handle.write(text)
                    handle.flush()
                    os.fsync(handle.fileno())
                if existing_mode is not None:
                    os.chmod(tmp_path, existing_mode)
                if self.path.is_file():
                    bak_path = self.path.with_name(self.path.name + ".bak")
                    if bak_path.is_symlink():
                        raise ConfigError(f"{bak_path}: refusing to overwrite symbolic link backup")
                    bak_fd, bak_tmp_name = tempfile.mkstemp(dir=self.path.parent, prefix=".provcat-bak-", suffix=".tmp")
                    bak_tmp = Path(bak_tmp_name)
                    try:
                        with os.fdopen(bak_fd, "wb") as bak_handle:
                            bak_handle.write(self.path.read_bytes())
                            bak_handle.flush()
                            os.fsync(bak_handle.fileno())
                        if existing_mode is not None:
                            os.chmod(bak_tmp, existing_mode)
                        os.replace(bak_tmp, bak_path)
                    except BaseException:
                        bak_tmp.unlink(missing_ok=True)
                        raise
                os.replace(tmp_path, self.path)
            except BaseException:
                tmp_path.unlink(missing_ok=True)
                raise


class EtcdConfig(ConfigSource):
    """Configuration in etcd, addressed as ``etcd://host:port/prefix``."""

    def __init__(
        self,
        url: str,  # etcd://host:port/prefix; the port defaults to 2379, and the prefix may be empty
        timeout: float = 5.0,  # Seconds to wait for each request to etcd
    ):
        if not url.startswith("etcd://"):
            raise ConfigError(f"etcd config must start with etcd://, got {url!r}")
        hostport, _, prefix = url[len("etcd://") :].partition("/")
        if not hostport:
            raise ConfigError(f"no host in {url!r}")
        if ":" not in hostport:
            hostport += ":2379"
        self.base = f"http://{hostport}"
        self.prefix = "/" + prefix.strip("/") if prefix.strip("/") else ""
        self.location = url
        self.timeout = timeout

    def _call(self, op: str, body: dict) -> dict:
        """Send a JSON request to an etcd v3 KV gateway endpoint."""
        req = urllib.request.Request(
            f"{self.base}/v3/kv/{op}",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                out = json.loads(resp.read() or b"{}")
        except (urllib.error.URLError, OSError) as e:
            raise ConfigError(f"cannot reach etcd at {self.base}: {e}") from e
        except ValueError as e:
            raise ConfigError(f"etcd at {self.base} sent a reply that is not JSON: {e}") from e
        if not isinstance(out, dict):
            raise ConfigError(f"etcd at {self.base} sent an unexpected reply")
        return out

    @staticmethod
    def _b64(text: str) -> str:
        """Encode UTF-8 text as a base64 string for the etcd HTTP API."""
        return base64.b64encode(text.encode()).decode()

    def get(
        self,
        key: str,  # The full etcd key, prefix included
    ) -> str | None:  # The value stored under the key; None when there is none or it is empty
        """Read one key from etcd."""
        out = self._call("range", {"key": self._b64(key)})
        kvs = out.get("kvs") or []
        if not kvs:
            return None
        value = base64.b64decode(kvs[0].get("value", "")).decode()
        return value or None  # etcd leaves out an empty value; treat it as missing

    def _json(self, key: str):
        """Read and decode a JSON value stored under an etcd key."""
        raw = self.get(key)
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except json.JSONDecodeError as e:
            raise ConfigError(f"{self.location}: {key} is not JSON: {e}") from e

    def _tenant_names(self) -> list[str]:
        """Return the validated list of tenant names stored in etcd."""
        names = self._json(f"{self.prefix}/tenants")
        if names is None:
            return []
        if not isinstance(names, list) or not all(isinstance(n, str) and TENANT_NAME.fullmatch(n) for n in names):
            raise ConfigError(f"{self.location}: {self.prefix}/tenants must be a list of tenant names")
        return names

    def _tenant(self, name: str) -> dict | None:
        """A tenant's part, or None if there is no such tenant. The key
        <prefix>/tenants/<name>/name marks a tenant, even one with an empty part."""
        if self._json(f"{self.prefix}/tenants/{name}/name") != name:
            return None
        part = {}
        for section in TENANT_SECTIONS:
            value = self._json(f"{self.prefix}/tenants/{name}/{section}")
            if value is not None:
                part[section] = value
        return part

    def _admin(self) -> dict:
        """Read the admin configuration sections from etcd."""
        part = {}
        for section in TENANT_SECTIONS:
            value = self._json(f"{self.prefix}/admin/{section}")
            if value is not None:
                part[section] = value
        return part

    def _shared(self) -> dict:
        """Read the shared top-level configuration sections from etcd."""
        cfg = {}
        for section in SECTIONS:
            if section in ("tenants", "admin"):
                continue
            value = self._json(f"{self.prefix}/{section}")
            if value is not None:
                cfg[section] = value
        return cfg

    def raw(self) -> dict:  # The shared sections, every tenant's part and the admin part, checked
        """Read the whole configuration from etcd."""
        cfg = self._shared()
        names = self._tenant_names()
        if names:
            cfg["tenants"] = {n: self._tenant(n) or {} for n in names}
        admin = self._admin()
        if admin:
            cfg["admin"] = admin
        return check(cfg, self.location)

    def raw_for(
        self,
        tenant: str | None,  # The tenant to read for; None for the admin, who reads everything
    ) -> dict:  # The shared sections and the tenant's part alone, checked
        """Read only the shared keys and the tenant's, so etcd's access control can keep the tenants apart."""
        if tenant is None:
            return self.raw()
        # Only the shared keys and this tenant's, so that etcd's access control
        # can refuse a tenant the others' keys.
        if not TENANT_NAME.fullmatch(tenant):
            raise ConfigError(f"{self.location}: no tenant {tenant!r}")
        cfg = self._shared()
        part = self._tenant(tenant)
        cfg["tenants"] = {tenant: part} if part is not None else {}
        return check(cfg, self.location)

    def save(
        self,
        cfg: dict,  # The whole configuration, as written, with any ${...} left in
    ) -> None:  # Writes it to etcd
        """Replace every section in one etcd transaction, and delete the sections and tenants that cfg does not have.

        The configuration must load again for every tenant. ConfigError when etcd refuses."""
        cfg = check(cfg, "config to save")
        view(cfg, None, "config to save")  # every part must load again
        ops = []

        def put(key: str, value) -> None:
            """Append a put operation for a JSON-encoded etcd key."""
            ops.append({"request_put": {"key": self._b64(key), "value": self._b64(json.dumps(value, sort_keys=True))}})

        def drop(key: str) -> None:
            """Append a delete operation for an etcd key."""
            ops.append({"request_delete_range": {"key": self._b64(key)}})

        for section in SECTIONS:
            if section in ("tenants", "admin"):
                continue
            if section in cfg:
                put(f"{self.prefix}/{section}", cfg[section])
            else:
                drop(f"{self.prefix}/{section}")
        for section in TENANT_SECTIONS:
            if section in cfg.get("admin", {}):
                put(f"{self.prefix}/admin/{section}", cfg["admin"][section])
            else:
                drop(f"{self.prefix}/admin/{section}")
        tenants = cfg.get("tenants", {})
        for name in set(self._tenant_names()) - set(tenants):
            for section in (*TENANT_SECTIONS, "name"):
                drop(f"{self.prefix}/tenants/{name}/{section}")
        for name, part in tenants.items():
            put(f"{self.prefix}/tenants/{name}/name", name)
            for section in TENANT_SECTIONS:
                if section in part:
                    put(f"{self.prefix}/tenants/{name}/{section}", part[section])
                else:
                    drop(f"{self.prefix}/tenants/{name}/{section}")
        if tenants:
            put(f"{self.prefix}/tenants", sorted(tenants))
        else:
            drop(f"{self.prefix}/tenants")
        out = self._call("txn", {"success": ops})
        if out.get("succeeded") is False:
            raise ConfigError(f"etcd at {self.base} refused the update")


def open_config(
    spec: str | None = None,  # A YAML path or an etcd://host:port/prefix URL
    *,
    writable: bool = False,  # Allow atomic save() on YamlConfig when True
) -> ConfigSource:  # An EtcdConfig, a YamlConfig or an EmptyConfig
    """Pick a config source.

    The order is: the given spec, then PROVCAT_CONFIG, then ./provcat.yaml if it
    exists, then the built-in defaults. A spec that starts with etcd:// is etcd;
    anything else is a YAML path.
    """
    spec = spec or os.environ.get("PROVCAT_CONFIG")
    if not spec:
        return YamlConfig(DEFAULT_FILE, writable=writable) if Path(DEFAULT_FILE).is_file() else EmptyConfig()
    if spec.startswith("etcd://"):
        return EtcdConfig(spec)
    return YamlConfig(spec, writable=writable)


def _iter_strings(obj: object):
    """Yield every string value nested inside a mapping, list or tuple."""
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for val in obj.values():
            yield from _iter_strings(val)
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            yield from _iter_strings(item)


def _uri_matches_prefix(uri_str: str, prefix: str) -> bool:
    """Return True when uri_str equals prefix or sits under prefix by whole path segments."""
    clean_uri = uri_str.split("?", 1)[0].rstrip("/")
    clean_prefix = prefix.split("?", 1)[0].rstrip("/")
    return clean_uri == clean_prefix or clean_uri.startswith(clean_prefix + "/")


def _scheme_uses_store(target: str, store_name: str) -> bool:
    """Return True when a scheme target template directs URIs to store_name."""
    if not isinstance(target, str) or "://" not in target:
        return False
    scheme_part = target.split("://", 1)[0]
    if scheme_part == store_name:
        return True
    if "{" not in scheme_part:
        return False
    parts = re.split(r"\{[^{}]+\}", scheme_part)
    pattern = "[a-z0-9]+".join(re.escape(part) for part in parts)
    return re.fullmatch(pattern, store_name) is not None


def _all_config_containers(raw: dict) -> list[dict]:
    """Return top-level, admin and every tenant mapping in a raw configuration."""
    out: list[dict] = [raw]
    if isinstance(raw.get("admin"), dict):
        out.append(raw["admin"])
    for part in (raw.get("tenants") or {}).values():
        if isinstance(part, dict):
            out.append(part)
    return out


def validate_config(
    cfg: dict,  # Whole raw configuration mapping to validate before saving
    where: str = "config",  # Location label used in error messages
) -> dict:  # The validated raw configuration mapping
    """Validate sections, tenant isolation, stores, stages, schemes, entries and cache rules."""
    from .resolver import TemplateResolver
    from .stores import DEFAULT_STORES, DRIVERS, make_store
    from .uri import _SCHEME, parse, parse_selector

    checked = check(cfg, where)
    for scheme_name in checked.get("schemes") or {}:
        if not isinstance(scheme_name, str) or not _SCHEME.fullmatch(scheme_name):
            raise ConfigError(f"{where}: invalid scheme name {scheme_name!r}")

    tenant_views: list[str | None] = [None, *sorted((checked.get("tenants") or {}).keys())]
    for tenant_name in tenant_views:
        v = view(checked, tenant_name, where)
        stores_cfg = v.get("stores") or {}
        store_refs_in_path: dict[str, bool] = {
            name: DRIVERS[spec["driver"]].refs_in_path
            for name, spec in DEFAULT_STORES.items()
            if spec["driver"] in DRIVERS
        }
        for store_name, spec in stores_cfg.items():
            if not isinstance(store_name, str) or not _SCHEME.fullmatch(store_name):
                raise ConfigError(f"{where}: invalid store name {store_name!r}")
            if not isinstance(spec, dict):
                raise ConfigError(f"{where}: stores.{store_name} must be a mapping")
            if _has_interpolation(spec):
                driver = spec.get("driver", store_name)
                if isinstance(driver, str) and not _has_interpolation(driver):
                    if driver not in DRIVERS:
                        known = ", ".join(sorted(DRIVERS))
                        raise ConfigError(f"{where}: stores.{store_name}: unknown driver {driver!r}; known: {known}")
                    store_refs_in_path[store_name] = DRIVERS[driver].refs_in_path
            else:
                store_obj = make_store(store_name, dict(spec))
                store_refs_in_path[store_name] = getattr(store_obj, "refs_in_path", True)

        for stage_uri, stage_map in (v.get("stages") or {}).items():
            if not isinstance(stage_uri, str):
                raise ConfigError(f"{where}: stages key {stage_uri!r} must be a URI string")
            parsed_stage = parse(stage_uri)
            if parsed_stage.selector is not None:
                raise ConfigError(f"{where}: stages.{stage_uri}: stage keys must not carry ?at=")
            if not isinstance(stage_map, dict):
                raise ConfigError(f"{where}: stages.{stage_uri} must be a mapping")
            for stage_name, target in stage_map.items():
                if not isinstance(stage_name, str) or not stage_name:
                    raise ConfigError(f"{where}: stages.{stage_uri}: stage name must be a non-empty string")
                if not isinstance(target, str) or not target:
                    raise ConfigError(f"{where}: stages.{stage_uri}.{stage_name}: selector must be a non-empty string")
                if not _has_interpolation(target):
                    sel = parse_selector(target)
                    if sel.kind == "stage":
                        raise ConfigError(f"{where}: stages.{stage_uri}.{stage_name} points at another stage")
                    if parsed_stage.scheme == "image" and sel.kind != "commit":
                        raise ConfigError(
                            f"{where}: stages.{stage_uri}.{stage_name}: image:// stage targets must use commit:, "
                            f"got {target!r}"
                        )

        resolver = TemplateResolver(
            v.get("schemes"),
            v.get("stages"),
            v.tenant,
            v.get("entries"),
            lambda name, refs=store_refs_in_path: refs.get(name),
        )
        known_stores = set(DEFAULT_STORES) | set(stores_cfg)
        clash = sorted(name for name in known_stores if resolver.handles(name))
        if clash:
            raise ConfigError(f"{where}: {clash} are both stores and logical schemes; rename one")
        for entry in resolver.entries.values():
            if entry.store not in known_stores and resolver.serves(entry.key):
                raise ConfigError(f"{where}: entries.{entry.key}: there is no store named {entry.store!r}")

        cache_cfg = v.get("cache") or {}
        unknown_cache = set(cache_cfg) - {"root"}
        if unknown_cache:
            raise ConfigError(f"{where}: cache: unknown keys {sorted(unknown_cache)}")

    return checked


def config_delete_impact(
    raw: dict,  # Whole raw configuration mapping
    kind: str,  # Element kind: "entry", "stage", "scheme" or "store"
    key: str,  # Key being deleted in that section
    *,
    stage: str | None = None,  # Optional single stage name when kind is "stage"
    container: dict | None = None,  # Optional scoped mapping owning the element being deleted
) -> dict[str, list[str]]:  # Sorted lists of impacted schemes, entries, stages and projects
    """Compute schemes, entries, stages and projects that reference a config element to delete."""
    containers = _all_config_containers(raw)
    impacted_schemes: set[str] = set()
    impacted_entries: set[str] = set()
    impacted_stages: set[str] = set()
    impacted_projects: set[str] = set()
    impacted_apps: set[str] = set()

    if kind == "store":
        for s_name, s_spec in (raw.get("schemes") or {}).items():
            if isinstance(s_spec, dict) and _scheme_uses_store(s_spec.get("target", ""), key):
                impacted_schemes.add(str(s_name))
        store_prefix = f"{key}://"
        scheme_prefixes = tuple(f"{s}://" for s in impacted_schemes)
        for scope_map in containers:
            for e_uri, e_spec in (scope_map.get("entries") or {}).items():
                if isinstance(e_spec, dict) and str(e_spec.get("target") or "").startswith(store_prefix):
                    impacted_entries.add(str(e_uri))
        for scope_map in containers:
            for st_uri, st_map in (scope_map.get("stages") or {}).items():
                if any(_uri_matches_prefix(st_uri, e_uri) for e_uri in impacted_entries) or (
                    scheme_prefixes and st_uri.startswith(scheme_prefixes)
                ):
                    for st_name in st_map or {}:
                        impacted_stages.add(f"{st_uri}?at=stage:{st_name}")
            for p_uri, p_spec in (scope_map.get("projects") or {}).items():
                values = [str(p_uri), *_iter_strings(p_spec)]
                if any(
                    val.startswith(store_prefix)
                    or (scheme_prefixes and val.startswith(scheme_prefixes))
                    or any(_uri_matches_prefix(val, e_uri) for e_uri in impacted_entries)
                    for val in values
                ):
                    impacted_projects.add(str(p_uri))
            for a_uri, a_spec in (scope_map.get("apps") or {}).items():
                values = [str(a_uri), *_iter_strings(a_spec)]
                if any(
                    val.startswith(store_prefix)
                    or (scheme_prefixes and val.startswith(scheme_prefixes))
                    or any(_uri_matches_prefix(val, e_uri) for e_uri in impacted_entries)
                    for val in values
                ):
                    impacted_apps.add(str(a_uri))
    elif kind == "scheme":
        scheme_prefix = f"{key}://"
        for scope_map in containers:
            for e_uri in scope_map.get("entries") or {}:
                if str(e_uri).startswith(scheme_prefix):
                    impacted_entries.add(str(e_uri))
            for st_uri, st_map in (scope_map.get("stages") or {}).items():
                if str(st_uri).startswith(scheme_prefix):
                    for st_name in st_map or {}:
                        impacted_stages.add(f"{st_uri}?at=stage:{st_name}")
            for p_uri, p_spec in (scope_map.get("projects") or {}).items():
                values = [str(p_uri), *_iter_strings(p_spec)]
                if any(val.startswith(scheme_prefix) for val in values):
                    impacted_projects.add(str(p_uri))
            for a_uri, a_spec in (scope_map.get("apps") or {}).items():
                values = [str(a_uri), *_iter_strings(a_spec)]
                if any(val.startswith(scheme_prefix) for val in values):
                    impacted_apps.add(str(a_uri))
    elif kind == "entry":
        for scope_map in containers:
            for st_uri, st_map in (scope_map.get("stages") or {}).items():
                if _uri_matches_prefix(str(st_uri), key):
                    for st_name in st_map or {}:
                        impacted_stages.add(f"{st_uri}?at=stage:{st_name}")
            for p_uri, p_spec in (scope_map.get("projects") or {}).items():
                values = [str(p_uri), *_iter_strings(p_spec)]
                if any(_uri_matches_prefix(val, key) for val in values):
                    impacted_projects.add(str(p_uri))
            for a_uri, a_spec in (scope_map.get("apps") or {}).items():
                values = [str(a_uri), *_iter_strings(a_spec)]
                if any(_uri_matches_prefix(val, key) for val in values):
                    impacted_apps.add(str(a_uri))
    elif kind == "stage":
        if stage is not None:
            impacted_stages.add(f"{key}?at=stage:{stage}")
        else:
            owner_map = container if container is not None else raw
            stage_map = (owner_map.get("stages") or {}).get(key) or {}
            for st_name in stage_map:
                impacted_stages.add(f"{key}?at=stage:{st_name}")

    return {
        "schemes": sorted(impacted_schemes),
        "entries": sorted(impacted_entries),
        "stages": sorted(impacted_stages),
        "projects": sorted(impacted_projects),
        "apps": sorted(impacted_apps),
    }
