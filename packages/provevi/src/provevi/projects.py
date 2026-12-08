"""Cataloged projects registered in provcat configuration (YAML or etcd).

Projects live under the ``projects`` section of provcat's configuration
(shared, ``tenants.<org>.projects`` or ``admin.projects``), keyed by logical
URI such as ``project://acme/risk/prod/revenue-assistant``. During migration,
``list_projects`` and ``read_project`` also read legacy ``apps`` entries.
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
    "PROJECT_KINDS",
    "ProjectManifest",
    "ProjectRecord",
    "delete_project",
    "list_projects",
    "read_project",
    "write_project",
]

#: Supported project kinds in provcat's ``projects`` configuration.
PROJECT_KINDS: tuple[str, ...] = ("agent", "eval", "workflow", "service")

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


def _canonical_project_uri(uri: str, *, allow_legacy_app: bool = False) -> str:
    """Validate and canonicalize a ``project://org/.../name`` URI with no selector."""
    from provcat import UriError, parse

    valid_prefix = isinstance(uri, str) and (
        uri.startswith("project://") or (allow_legacy_app and uri.startswith("app://"))
    )
    if not valid_prefix:
        raise ProveviError(f"{uri!r} is not a project URI, which starts with project://")
    try:
        parsed = parse(uri)
    except UriError as exc:
        raise ProveviError(f"{uri!r} is not a valid project URI: {exc}") from exc
    if parsed.selector is not None:
        raise ProveviError(f"{uri}: project URIs must not carry a ?at= selector")
    if not parsed.authority or not parsed.segments:
        raise ProveviError(f"{uri}: a project URI must include an org and name")
    return str(parsed)


def _check_experiment_uri(uri: Any, label: str) -> str:
    """Validate one experiment:// URI (no selector) referenced by a ProjectManifest."""
    from provcat import UriError, parse

    if not isinstance(uri, str) or not uri.startswith("experiment://"):
        raise ProveviError(f"a project's {label} must be an experiment:// URI, not {uri!r}")
    try:
        parsed = parse(uri)
    except UriError as exc:
        raise ProveviError(f"a project's {label} is not a valid URI: {exc}") from exc
    if parsed.selector is not None:
        raise ProveviError(f"a project's {label} must not carry a ?at= selector: {uri!r}")
    if not parsed.authority or not parsed.segments:
        raise ProveviError(f"a project's {label} must include an org and name: {uri!r}")
    return str(parsed)


def _check_text_sequence(values: Any, name: str) -> tuple[str, ...]:
    """Validate that values is a list or tuple of non-empty strings."""
    if not isinstance(values, (list, tuple)):
        raise ProveviError(f"a project's {name} must be a list of texts")
    out: list[str] = []
    for item in values:
        if not isinstance(item, str) or not item.strip():
            raise ProveviError(f"a project's {name} must be a list of texts")
        out.append(item)
    return tuple(out)


@dataclass(frozen=True)
class ProjectManifest:
    """Metadata for one cataloged project stored in provcat configuration."""

    kind: str  # One of PROJECT_KINDS ("agent", "eval", "workflow", "service")
    description: str  # Short summary of what the project does
    owner: str = ""  # Optional owning team or email
    default_experiment: str | None = None  # Optional baseline production experiment:// URI
    canary_experiments: tuple[str, ...] = field(default=())  # Optional active canary experiment:// URIs
    experiments: tuple[str, ...] = field(default=())  # Optional eval or research experiment:// URIs
    agents: tuple[str, ...] = field(default=())  # Optional agent class names linked to this project
    entrypoint: str = ""  # Optional single-line script or run file path
    supports_online: bool = False  # True when the project accepts an online execution mode

    def __post_init__(self) -> None:
        if self.kind not in PROJECT_KINDS:
            raise ProveviError(f"a project's kind must be one of {', '.join(PROJECT_KINDS)}, not {self.kind!r}")
        if not isinstance(self.description, str) or not self.description.strip():
            raise ProveviError("a project needs a description")
        if not isinstance(self.owner, str):
            raise ProveviError("a project's owner must be text")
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
            raise ProveviError("a project's entrypoint must be single-line text")
        if not isinstance(self.supports_online, bool):
            raise ProveviError("a project's supports_online must be true or false")
        object.__setattr__(self, "canary_experiments", canaries)
        object.__setattr__(self, "experiments", exps)
        object.__setattr__(self, "agents", agents)

    def to_dict(self) -> dict[str, Any]:  # Dictionary stored under projects.<uri> in catalog config
        """Return the project manifest as a plain dictionary."""
        return {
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
        where: str = "the project",  # Label used in error messages
    ) -> ProjectManifest:  # Validated ProjectManifest
        """Validate and build a ``ProjectManifest`` from a plain mapping."""
        if not isinstance(data, Mapping):
            raise ProveviError(f"{where} is not a mapping")
        unknown = sorted(set(data) - set(_KEYS), key=str)
        if unknown:
            raise ProveviError(f"{where} has unknown keys: {', '.join(map(str, unknown))}")
        for name in ("canary_experiments", "experiments", "agents"):
            if data.get(name) is not None and not isinstance(data[name], (list, tuple)):
                raise ProveviError(f"{where}: a project's {name} must be a list of texts")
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


@dataclass(frozen=True)
class ProjectRecord:
    """One cataloged project read from or written to provcat configuration."""

    uri: str  # Canonical project:// URI (or legacy app:// URI)
    sha256: str  # SHA-256 hex digest of the canonical manifest
    project: ProjectManifest  # Parsed ProjectManifest
    tenant: str | None = None  # Owning tenant name, "admin", or None when shared

    def as_dict(self) -> dict[str, Any]:  # Plain dictionary ready for JSON serialization
        """Return a JSON-serializable view of this project record."""
        manifest_dict = self.project.to_dict()
        return {
            "uri": self.uri,
            "sha256": self.sha256,
            "tenant": self.tenant,
            "project": manifest_dict,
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
                raise ProveviError(f"catalog for tenant {source.tenant!r} cannot read projects for {tenant!r}")
            raw = source.config_source.raw_for(source.tenant) if source.config_source is not None else None
            return source.config, raw
        if tenant is not None:
            if source.config_source is None:
                raise ProveviError(f"catalog has no ConfigSource to scope projects to tenant {tenant!r}")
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
    raise ProveviError(f"cannot read projects from {type(source).__name__}")


def _safe_canon(uri: Any) -> str:
    """Canonicalize a project or legacy app URI key when valid, else return its string."""
    try:
        return _canonical_project_uri(uri, allow_legacy_app=True)
    except ProveviError:
        return str(uri)


def _project_owner(raw: Mapping[str, Any] | None, canon_uri: str) -> str | None:
    """Return 'admin', the tenant name that owns canon_uri, or None when shared."""
    if raw is None:
        return None
    section = "apps" if canon_uri.startswith("app://") else "projects"
    admin_part = raw.get("admin")
    if isinstance(admin_part, Mapping):
        for k in admin_part.get(section) or {}:
            if _safe_canon(k) == canon_uri:
                return "admin"
    for tenant_name, part in (raw.get("tenants") or {}).items():
        if isinstance(part, Mapping):
            for k in part.get(section) or {}:
                if _safe_canon(k) == canon_uri:
                    return str(tenant_name)
    return None


def _matches_prefix(uri: str, prefix: str) -> bool:
    """Return True when uri equals prefix or sits under prefix by whole path segments."""
    clean_prefix = prefix.split("?", 1)[0].rstrip("/")
    return uri == clean_prefix or uri.startswith(clean_prefix + "/")


def list_projects(
    source: Catalog | ConfigSource | Mapping[str, Any],  # Catalog, ConfigSource or config mapping
    *,
    tenant: str | None = None,  # Optional tenant view when source is a ConfigSource
    prefix: str | None = None,  # Optional whole-segment project:// prefix filter
    include_legacy_apps: bool = True,  # When True, also include legacy apps: config records
) -> list[ProjectRecord]:  # Sorted list of validated ProjectRecord entries
    """List cataloged projects defined in provcat configuration."""
    loaded, raw = _extract_view_and_raw(source, tenant=tenant)
    merged: dict[str, Any] = {}
    if include_legacy_apps:
        for raw_uri, raw_manifest in (loaded.get("apps") or {}).items():
            merged[_canonical_project_uri(raw_uri, allow_legacy_app=True)] = raw_manifest
    for raw_uri, raw_manifest in (loaded.get("projects") or {}).items():
        merged[_canonical_project_uri(raw_uri)] = raw_manifest
    records: list[ProjectRecord] = []
    for canon, raw_manifest in sorted(merged.items(), key=lambda kv: kv[0]):
        if prefix is not None and not _matches_prefix(canon, prefix):
            continue
        manifest = ProjectManifest.from_dict(raw_manifest, canon)
        records.append(ProjectRecord(canon, manifest.digest(), manifest, tenant=_project_owner(raw, canon)))
    return records


def read_project(
    source: Catalog | ConfigSource | Mapping[str, Any],  # Catalog, ConfigSource or config mapping
    uri: str,  # project:// (or legacy app://) URI to look up
    *,
    tenant: str | None = None,  # Optional tenant view when source is a ConfigSource
) -> ProjectRecord:  # Validated ProjectRecord from provcat configuration
    """Read one cataloged project from provcat configuration."""
    canon = _canonical_project_uri(uri, allow_legacy_app=True)
    loaded, raw = _extract_view_and_raw(source, tenant=tenant)
    sections = ("apps", "projects") if canon.startswith("app://") else ("projects", "apps")
    for sec in sections:
        for raw_uri, raw_manifest in (loaded.get(sec) or {}).items():
            if _safe_canon(raw_uri) == canon:
                manifest = ProjectManifest.from_dict(raw_manifest, canon)
                return ProjectRecord(canon, manifest.digest(), manifest, tenant=_project_owner(raw, canon))
    if canon.startswith("project://"):
        legacy_alt = f"app://{canon.removeprefix('project://')}"
        for raw_uri, raw_manifest in (loaded.get("apps") or {}).items():
            if _safe_canon(raw_uri) == legacy_alt:
                manifest = ProjectManifest.from_dict(raw_manifest, legacy_alt)
                return ProjectRecord(legacy_alt, manifest.digest(), manifest, tenant=_project_owner(raw, legacy_alt))
    raise ProveviError(f"no project {canon} in catalog configuration")


def _config_source_of(source: Catalog | ConfigSource) -> ConfigSource:
    """Extract a writable ConfigSource from a ConfigSource or Catalog."""
    from provcat import Catalog, ConfigSource

    if isinstance(source, ConfigSource):
        return source
    if isinstance(source, Catalog):
        if source.config_source is None:
            raise ProveviError("this catalog has no writable ConfigSource; open it from YAML or etcd")
        return source.config_source
    raise ProveviError(f"cannot write projects to {type(source).__name__}")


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


def write_project(
    source: Catalog | ConfigSource,  # Writable ConfigSource (YAML/etcd) or Catalog opened from one
    uri: str,  # Canonical project:// URI
    project: ProjectManifest,  # Validated project manifest to store
    *,
    tenant: str | None = None,  # None for shared/existing owner, 'admin', or a tenant name
) -> ProjectRecord:  # Stored ProjectRecord with SHA-256 digest
    """Write or update one project record in provcat configuration (YAML or etcd)."""
    from provcat import Catalog

    canon = _canonical_project_uri(uri)
    if not isinstance(project, ProjectManifest):
        raise ProveviError("project must be a ProjectManifest")
    cfg_source = _config_source_of(source)
    if isinstance(source, Catalog) and source.tenant is not None:
        if tenant is not None and tenant != source.tenant:
            raise ProveviError(f"catalog for tenant {source.tenant!r} cannot write projects for {tenant!r}")
        tenant = source.tenant
    updated = copy.deepcopy(cfg_source.raw())
    existing_owner = _project_owner(updated, canon)
    target_owner = existing_owner if tenant is None and existing_owner is not None else tenant
    container = _bucket(updated, target_owner)
    projects_map = container.setdefault("projects", {})
    for old_key in [k for k in list(projects_map) if _safe_canon(k) == canon and k != canon]:
        del projects_map[old_key]
    projects_map[canon] = project.to_dict()
    cfg_source.save(updated)
    if isinstance(source, Catalog):
        source.config = cfg_source.load(source.tenant)
    return ProjectRecord(canon, project.digest(), project, tenant=target_owner)


def delete_project(
    source: Catalog | ConfigSource,  # Writable ConfigSource (YAML/etcd) or Catalog opened from one
    uri: str,  # project:// (or legacy app://) URI to remove
    *,
    tenant: str | None = None,  # Optional specific scope ('admin' or tenant name)
) -> str:  # Deleted canonical project:// URI
    """Delete a project record from provcat configuration (YAML or etcd)."""
    from provcat import Catalog

    canon = _canonical_project_uri(uri, allow_legacy_app=True)
    section = "apps" if canon.startswith("app://") else "projects"
    cfg_source = _config_source_of(source)
    if isinstance(source, Catalog) and source.tenant is not None:
        if tenant is not None and tenant != source.tenant:
            raise ProveviError(f"catalog for tenant {source.tenant!r} cannot delete projects for {tenant!r}")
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
        proj_map = container.get(section)
        if not isinstance(proj_map, dict):
            continue
        for key in [k for k in list(proj_map) if _safe_canon(k) == canon]:
            del proj_map[key]
            removed = True
        if not proj_map and section in container:
            del container[section]
    if not removed:
        raise ProveviError(f"no project {canon} in catalog configuration")
    cfg_source.save(updated)
    if isinstance(source, Catalog):
        source.config = cfg_source.load(source.tenant)
    return canon
