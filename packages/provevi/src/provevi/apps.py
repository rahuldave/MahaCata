"""Cataloged applications registered in provcat configuration (YAML or etcd).

Applications live under the ``apps`` section of provcat's configuration
(shared, ``tenants.<org>.apps`` or ``admin.apps``), keyed by logical URI such
as ``app://acme/risk/prod/revenue-assistant``, keeping application metadata out
of data stores::

    apps:
      "app://acme/risk/prod/revenue-assistant":
        kind: agent
        description: Revenue Q&A assistant over quarterly filings.
        owner: risk-ml@example.com
        default_experiment: experiment://acme/risk/prod/revenue/baseline
        canary_experiments:
          - experiment://acme/risk/prod/revenue/canary-v2
        experiments:
          - experiment://acme/risk/dev/revenue/eval-q4
        agents:
          - acme/risk/prod/revenue-agent
        entrypoint: runs/revenue.yaml
        supports_online: true

``list_apps`` and ``read_app`` read validated ``AppRecord`` objects from a
``Catalog``, a ``ConfigSource`` or a configuration mapping. ``write_app`` and
``delete_app`` persist changes through ``ConfigSource.save()``.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import yaml

from .errors import ProveviError
from .events import sha256_bytes

if TYPE_CHECKING:
    from provcat import Catalog, ConfigSource

__all__ = [
    "APP_KINDS",
    "AppManifest",
    "AppRecord",
    "delete_app",
    "list_apps",
    "read_app",
    "write_app",
]

#: Supported application kinds in provcat's ``apps`` configuration.
APP_KINDS: tuple[str, ...] = ("agent", "eval", "workflow", "service")

_KEYS = (
    "kind",
    "description",
    "owner",
    "default_experiment",
    "canary_experiments",
    "experiments",
    "agents",
    "entrypoint",
    "supports_online",
)


def _canonical_app_uri(uri: str) -> str:
    """Validate and canonicalize an ``app://org/.../name`` URI with no selector."""
    from provcat import UriError, parse

    if not isinstance(uri, str) or not uri.startswith("app://"):
        raise ProveviError(f"{uri!r} is not an app URI, which starts with app://")
    try:
        parsed = parse(uri)
    except UriError as exc:
        raise ProveviError(f"{uri!r} is not a valid app URI: {exc}") from exc
    if parsed.selector is not None:
        raise ProveviError(f"{uri}: app URIs must not carry a ?at= selector")
    if not parsed.authority or not parsed.segments:
        raise ProveviError(f"{uri}: an app URI must include an org and name")
    return str(parsed)


def _check_experiment_uri(uri: Any, label: str) -> str:
    """Validate one experiment:// URI (no selector) referenced by an AppManifest."""
    from provcat import UriError, parse

    if not isinstance(uri, str) or not uri.startswith("experiment://"):
        raise ProveviError(f"an app's {label} must be an experiment:// URI, not {uri!r}")
    try:
        parsed = parse(uri)
    except UriError as exc:
        raise ProveviError(f"an app's {label} is not a valid URI: {exc}") from exc
    if parsed.selector is not None:
        raise ProveviError(f"an app's {label} must not carry a ?at= selector: {uri!r}")
    if not parsed.authority or not parsed.segments:
        raise ProveviError(f"an app's {label} must include an org and name: {uri!r}")
    return str(parsed)


def _check_text_sequence(values: Any, name: str) -> tuple[str, ...]:
    """Validate that values is a list or tuple of non-empty strings."""
    if not isinstance(values, (list, tuple)):
        raise ProveviError(f"an app's {name} must be a list of texts")
    out: list[str] = []
    for item in values:
        if not isinstance(item, str) or not item.strip():
            raise ProveviError(f"an app's {name} must be a list of texts")
        out.append(item)
    return tuple(out)


@dataclass(frozen=True)
class AppManifest:
    """Metadata for one cataloged application stored in provcat configuration."""

    kind: str  # One of APP_KINDS ("agent", "eval", "workflow", "service")
    description: str  # Short summary of what the application does
    owner: str = ""  # Optional owning team or email
    default_experiment: str | None = None  # Optional baseline production experiment:// URI
    canary_experiments: tuple[str, ...] = field(default=())  # Optional active canary experiment:// URIs
    experiments: tuple[str, ...] = field(default=())  # Optional eval or research experiment:// URIs
    agents: tuple[str, ...] = field(default=())  # Optional agent class names linked to this app
    entrypoint: str = ""  # Optional single-line script or run file path
    supports_online: bool = False  # True when the application accepts an online execution mode

    def __post_init__(self) -> None:
        if self.kind not in APP_KINDS:
            raise ProveviError(f"an app's kind must be one of {', '.join(APP_KINDS)}, not {self.kind!r}")
        if not isinstance(self.description, str) or not self.description.strip():
            raise ProveviError("an app needs a description")
        if not isinstance(self.owner, str):
            raise ProveviError("an app's owner must be text")
        if self.default_experiment is not None:
            canon_default = _check_experiment_uri(self.default_experiment, "default_experiment")
            object.__setattr__(self, "default_experiment", canon_default)
        canaries = tuple(
            _check_experiment_uri(u, "canary_experiments")
            for u in _check_text_sequence(self.canary_experiments, "canary_experiments")
        )
        exps = tuple(
            _check_experiment_uri(u, "experiments") for u in _check_text_sequence(self.experiments, "experiments")
        )
        agents = _check_text_sequence(self.agents, "agents")
        if not isinstance(self.entrypoint, str) or any(ch in self.entrypoint for ch in ("\x00", "\r", "\n")):
            raise ProveviError("an app's entrypoint must be single-line text")
        if not isinstance(self.supports_online, bool):
            raise ProveviError("an app's supports_online must be true or false")
        object.__setattr__(self, "canary_experiments", canaries)
        object.__setattr__(self, "experiments", exps)
        object.__setattr__(self, "agents", agents)

    def to_dict(self) -> dict[str, Any]:  # Dictionary stored under apps.<uri> in catalog config
        """Return the application manifest as a plain dictionary."""
        out: dict[str, Any] = {
            "kind": self.kind,
            "description": self.description,
            "owner": self.owner,
            "default_experiment": self.default_experiment,
            "canary_experiments": list(self.canary_experiments),
            "experiments": list(self.experiments),
            "agents": list(self.agents),
            "entrypoint": self.entrypoint,
            "supports_online": self.supports_online,
        }
        return out

    def to_bytes(self) -> bytes:  # UTF-8 YAML bytes
        """Serialize this manifest as YAML with keys in a fixed order."""
        return yaml.safe_dump(self.to_dict(), sort_keys=False, allow_unicode=True).encode("utf-8")

    def digest(self) -> str:  # SHA-256 hex digest of canonical YAML bytes
        """Return the SHA-256 hex digest of this manifest."""
        return sha256_bytes(self.to_bytes())

    @classmethod
    def from_dict(
        cls,
        data: Any,  # Mapping loaded from catalog config or YAML
        where: str = "the app",  # Label used in error messages
    ) -> AppManifest:  # Validated AppManifest
        """Validate and build an ``AppManifest`` from a plain mapping."""
        if not isinstance(data, Mapping):
            raise ProveviError(f"{where} is not a mapping")
        unknown = sorted(set(data) - set(_KEYS), key=str)
        if unknown:
            raise ProveviError(f"{where} has unknown keys: {', '.join(map(str, unknown))}")
        for name in ("canary_experiments", "experiments", "agents"):
            if data.get(name) is not None and not isinstance(data[name], (list, tuple)):
                raise ProveviError(f"{where}: an app's {name} must be a list of texts")
        owner = data.get("owner")
        default_exp = data.get("default_experiment")
        if default_exp == "":
            default_exp = None
        entrypoint = data.get("entrypoint")
        supports_online = data.get("supports_online")
        try:
            return cls(
                kind=data.get("kind"),  # type: ignore[arg-type]
                description=data.get("description"),  # type: ignore[arg-type]
                owner="" if owner is None else owner,
                default_experiment=default_exp,
                canary_experiments=tuple(data.get("canary_experiments") or ()),
                experiments=tuple(data.get("experiments") or ()),
                agents=tuple(data.get("agents") or ()),
                entrypoint="" if entrypoint is None else entrypoint,
                supports_online=False if supports_online is None else supports_online,
            )
        except ProveviError as exc:
            raise ProveviError(f"{where}: {exc}") from None

    @classmethod
    def from_bytes(
        cls,
        raw: bytes,  # UTF-8 YAML bytes of an app manifest
        where: str = "the app",  # Label used in error messages
    ) -> AppManifest:  # Validated AppManifest
        """Parse and validate an application manifest from UTF-8 YAML bytes."""
        try:
            data = yaml.safe_load(raw.decode("utf-8"))
        except (UnicodeDecodeError, yaml.YAMLError) as exc:
            raise ProveviError(f"{where} is not YAML: {exc}") from exc
        return cls.from_dict(data, where)


@dataclass(frozen=True)
class AppRecord:
    """One cataloged application read from or written to provcat configuration."""

    uri: str  # Canonical app:// URI
    sha256: str  # SHA-256 hex digest of the canonical manifest
    app: AppManifest  # Parsed AppManifest
    tenant: str | None = None  # Owning tenant name, "admin", or None when shared

    def as_dict(self) -> dict[str, Any]:  # Plain dictionary ready for JSON serialization
        """Return a JSON-serializable view of this application record."""
        return {
            "uri": self.uri,
            "sha256": self.sha256,
            "tenant": self.tenant,
            "app": self.app.to_dict(),
        }


def _extract_view_and_raw(
    source: Catalog | ConfigSource | Mapping[str, Any],
    tenant: str | None = None,
) -> tuple[Mapping[str, Any], Mapping[str, Any] | None]:
    """Return (loaded_view, optional_raw_config) from a Catalog, ConfigSource or dict."""
    from provcat import Catalog, ConfigSource
    from provcat.config import view as config_view

    if isinstance(source, Catalog):
        if source.tenant is not None:
            if tenant is not None and tenant != source.tenant:
                raise ProveviError(f"catalog for tenant {source.tenant!r} cannot read apps for {tenant!r}")
            raw = source.config_source.raw_for(source.tenant) if source.config_source is not None else None
            return source.config, raw
        if tenant is not None:
            if source.config_source is None:
                raise ProveviError(f"catalog has no ConfigSource to scope apps to tenant {tenant!r}")
            return source.config_source.load(tenant), source.config_source.raw_for(tenant)
        raw = source.config_source.raw_for(None) if source.config_source is not None else None
        return source.config, raw
    if isinstance(source, ConfigSource):
        return source.load(tenant), source.raw_for(tenant)
    if isinstance(source, Mapping):
        if tenant is not None or "tenants" in source or "admin" in source:
            scoped = config_view(dict(source), tenant)
            return scoped, source
        return source, source
    raise ProveviError(f"cannot read apps from {type(source).__name__}")


def _app_owner(raw: Mapping[str, Any] | None, canon_uri: str) -> str | None:
    """Return 'admin', the tenant name that owns canon_uri, or None when shared."""
    if raw is None:
        return None
    admin_part = raw.get("admin")
    if isinstance(admin_part, Mapping):
        for k in admin_part.get("apps") or {}:
            if _safe_canon(k) == canon_uri:
                return "admin"
    for tenant_name, part in (raw.get("tenants") or {}).items():
        if isinstance(part, Mapping):
            for k in part.get("apps") or {}:
                if _safe_canon(k) == canon_uri:
                    return str(tenant_name)
    return None


def _safe_canon(uri: Any) -> str:
    """Canonicalize an app URI key when valid, returning the string unchanged otherwise."""
    try:
        return _canonical_app_uri(uri)
    except ProveviError:
        return str(uri)


def _matches_prefix(uri: str, prefix: str) -> bool:
    """Return True when uri equals prefix or sits under prefix by whole path segments."""
    clean_prefix = prefix.split("?", 1)[0].rstrip("/")
    return uri == clean_prefix or uri.startswith(clean_prefix + "/")


def list_apps(
    source: Catalog | ConfigSource | Mapping[str, Any],  # Catalog, ConfigSource or config mapping
    *,
    tenant: str | None = None,  # Optional tenant view when source is a ConfigSource
    prefix: str | None = None,  # Optional whole-segment app:// prefix filter
) -> list[AppRecord]:  # Sorted list of validated AppRecord entries
    """List cataloged applications defined in provcat configuration."""
    loaded, raw = _extract_view_and_raw(source, tenant=tenant)
    apps_cfg = loaded.get("apps") or {}
    records: list[AppRecord] = []
    for raw_uri, raw_manifest in sorted(apps_cfg.items(), key=lambda kv: _safe_canon(kv[0])):
        canon = _canonical_app_uri(raw_uri)
        if prefix is not None and not _matches_prefix(canon, prefix):
            continue
        manifest = AppManifest.from_dict(raw_manifest, canon)
        records.append(AppRecord(canon, manifest.digest(), manifest, tenant=_app_owner(raw, canon)))
    return records


def read_app(
    source: Catalog | ConfigSource | Mapping[str, Any],  # Catalog, ConfigSource or config mapping
    uri: str,  # app:// URI to look up
    *,
    tenant: str | None = None,  # Optional tenant view when source is a ConfigSource
) -> AppRecord:  # Validated AppRecord from provcat configuration
    """Read one cataloged application from provcat configuration."""
    canon = _canonical_app_uri(uri)
    loaded, raw = _extract_view_and_raw(source, tenant=tenant)
    apps_cfg = loaded.get("apps") or {}
    for raw_uri, raw_manifest in apps_cfg.items():
        if _safe_canon(raw_uri) == canon:
            manifest = AppManifest.from_dict(raw_manifest, canon)
            return AppRecord(canon, manifest.digest(), manifest, tenant=_app_owner(raw, canon))
    raise ProveviError(f"no app {canon} in catalog configuration")


def _config_source_of(source: Catalog | ConfigSource) -> ConfigSource:
    """Extract a writable ConfigSource from a ConfigSource or Catalog."""
    from provcat import Catalog, ConfigSource

    if isinstance(source, ConfigSource):
        return source
    if isinstance(source, Catalog):
        if source.config_source is None:
            raise ProveviError("this catalog has no writable ConfigSource; open it from YAML or etcd")
        return source.config_source
    raise ProveviError(f"cannot write apps to {type(source).__name__}")


def _bucket(raw: dict[str, Any], tenant: str | None) -> dict[str, Any]:
    """Return the mutable config section for shared (None), 'admin' or a tenant."""
    if not tenant:
        return raw
    if tenant == "admin":
        return raw.setdefault("admin", {})
    tenants = raw.setdefault("tenants", {})
    if tenant not in tenants or not isinstance(tenants[tenant], dict):
        tenants[tenant] = {}
    return tenants[tenant]


def write_app(
    source: Catalog | ConfigSource,  # Writable ConfigSource (YAML/etcd) or Catalog opened from one
    uri: str,  # Canonical app:// URI
    app: AppManifest,  # Validated application manifest to store
    *,
    tenant: str | None = None,  # None for shared (or catalog's tenant / existing owner), 'admin', or a tenant name
) -> AppRecord:  # Stored AppRecord with SHA-256 digest
    """Write or update one application record in provcat configuration (YAML or etcd)."""
    from provcat import Catalog

    canon = _canonical_app_uri(uri)
    if not isinstance(app, AppManifest):
        raise ProveviError("app must be an AppManifest")
    cfg_source = _config_source_of(source)
    if isinstance(source, Catalog) and source.tenant is not None:
        if tenant is not None and tenant != source.tenant:
            raise ProveviError(f"catalog for tenant {source.tenant!r} cannot write apps for {tenant!r}")
        tenant = source.tenant
    updated = copy.deepcopy(cfg_source.raw())
    existing_owner = _app_owner(updated, canon)
    target_owner = existing_owner if tenant is None and existing_owner is not None else tenant
    container = _bucket(updated, target_owner)
    apps_map = container.setdefault("apps", {})
    # Remove any non-canonical duplicate key in the same bucket (e.g. trailing slash).
    for old_key in [k for k in list(apps_map) if _safe_canon(k) == canon and k != canon]:
        del apps_map[old_key]
    apps_map[canon] = app.to_dict()
    cfg_source.save(updated)
    if isinstance(source, Catalog):
        source.config = cfg_source.load(source.tenant)
    return AppRecord(canon, app.digest(), app, tenant=target_owner)


def delete_app(
    source: Catalog | ConfigSource,  # Writable ConfigSource (YAML/etcd) or Catalog opened from one
    uri: str,  # app:// URI to remove
    *,
    tenant: str | None = None,  # Optional specific scope ('admin' or tenant name)
) -> str:  # Deleted canonical app:// URI
    """Delete an application record from provcat configuration (YAML or etcd)."""
    from provcat import Catalog

    canon = _canonical_app_uri(uri)
    cfg_source = _config_source_of(source)
    if isinstance(source, Catalog) and source.tenant is not None:
        if tenant is not None and tenant != source.tenant:
            raise ProveviError(f"catalog for tenant {source.tenant!r} cannot delete apps for {tenant!r}")
        tenant = source.tenant
    updated = copy.deepcopy(cfg_source.raw())
    if tenant is not None:
        if tenant == "admin":
            container = updated.get("admin")
        else:
            container = (updated.get("tenants") or {}).get(tenant)
        containers = [container] if isinstance(container, dict) else []
    else:
        containers = [updated]
        if isinstance(updated.get("admin"), dict):
            containers.append(updated["admin"])
        for part in (updated.get("tenants") or {}).values():
            if isinstance(part, dict):
                containers.append(part)

    removed = False
    for container in containers:
        apps_map = container.get("apps")
        if not isinstance(apps_map, dict):
            continue
        for key in [k for k in list(apps_map) if _safe_canon(k) == canon]:
            del apps_map[key]
            removed = True
        if not apps_map and "apps" in container:
            del container["apps"]
    if not removed:
        raise ProveviError(f"no app {canon} in catalog configuration")
    cfg_source.save(updated)
    if isinstance(source, Catalog):
        source.config = cfg_source.load(source.tenant)
    return canon
