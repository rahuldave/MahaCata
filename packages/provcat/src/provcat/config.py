"""Configuration sources.

A configuration is a dict with up to eight sections:

- `stores`: named store instances, each `{driver: ..., <options>}`.
- `schemes`: logical URI schemes and their templates (see resolver.py).
- `stages`: stage pointers, `{logical-uri: {stage-name: "kind:value"}}`.
- `entries`: rules for one logical name or prefix, `{logical-uri: {target: ..., ref: ...}}`
  (see resolver.py).
- `apps`: cataloged application records, `{app-uri: {kind: ..., description: ..., ...}}`.
- `cache`: `{root: <folder>}`.
- `tenants`: `{name: {stores: ..., stages: ..., entries: ..., apps: ..., cache: ...}}`, the part of
  each tenant. The schemes are shared.
- `admin`: `{stores: ..., stages: ..., entries: ..., apps: ..., cache: ...}`, the part that only the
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
import json
import os
import re
import shutil
import tempfile
import urllib.error
import urllib.request
from abc import ABC, abstractmethod
from pathlib import Path

from .errors import ConfigError

__all__ = ["View", "ConfigSource", "EmptyConfig", "YamlConfig", "EtcdConfig", "open_config"]

SECTIONS = ("stores", "schemes", "stages", "entries", "projects", "apps", "cache", "tenants", "admin")
TENANT_SECTIONS = ("stores", "stages", "entries", "projects", "apps", "cache")
DEFAULT_FILE = "provcat.yaml"
TENANT_NAME = re.compile(r"[a-z0-9]{1,20}")  # as the org in the example schemes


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
    tenant: str | None = None,
) -> None:
    """Validate a projects or legacy apps configuration section's URI keys, mappings and tenant ownership."""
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
        if not u.authority or not u.segments:
            raise ConfigError(f"{where}: {label} URI {key!r} must include an org and name")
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


def _check_apps(apps: dict, where: str, tenant: str | None = None) -> None:
    """Validate a legacy apps configuration section."""
    _check_named_uris(apps, where, scheme="app", label="app", tenant=tenant)


def _check_projects(projects: dict, where: str, tenant: str | None = None) -> None:
    """Validate a projects configuration section."""
    _check_named_uris(projects, where, scheme="project", label="project", tenant=tenant)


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


class View(dict):
    """A configuration dict cut down to one view, with a ``tenant`` attribute that says whose."""

    def __init__(
        self,
        cfg: dict,  # The sections of the view
        tenant: str | None,  # The tenant whose view it is; None for the admin's
    ):
        super().__init__(cfg)
        self.tenant = tenant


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
        if "cache" in part and (label == "admin") == (tenant is None):
            out["cache"] = part["cache"]  # each view takes its own part's cache
    return View({k: v for k, v in out.items() if v or k in cfg}, tenant)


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
        return View(check(_interpolate(dict(cut), self.location), self.location), tenant)

    def save(
        self,
        cfg: dict,  # The whole configuration, as written
    ) -> None:  # Replaces the stored configuration
        """Replace the stored configuration. A source that cannot be written, as this one, raises ConfigError."""
        raise ConfigError(f"{self.location} is read-only")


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
        text = yaml.safe_dump(checked, sort_keys=False, allow_unicode=True)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.is_file():
            shutil.copy2(self.path, self.path.with_name(self.path.name + ".bak"))
        fd, tmp_name = tempfile.mkstemp(dir=self.path.parent, prefix=".provcat-", suffix=".tmp")
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(text)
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
) -> ConfigSource:  # An EtcdConfig, a YamlConfig or an EmptyConfig
    """Pick a config source.

    The order is: the given spec, then PROVCAT_CONFIG, then ./provcat.yaml if it
    exists, then the built-in defaults. A spec that starts with etcd:// is etcd;
    anything else is a YAML path.
    """
    spec = spec or os.environ.get("PROVCAT_CONFIG")
    if not spec:
        return YamlConfig(DEFAULT_FILE) if Path(DEFAULT_FILE).is_file() else EmptyConfig()
    if spec.startswith("etcd://"):
        return EtcdConfig(spec)
    return YamlConfig(spec)
