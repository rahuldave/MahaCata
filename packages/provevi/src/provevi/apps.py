"""Config-backed user-facing applications (``app://org/domain/env/project/app_name``).

Apps represent user-facing surfaces (web chat, CLI, API, MCP service) that live
inside one cataloged project (``project://org/domain/env/project``) and point to
one or more experiments inside that project. App records live in ``provcat``
configuration (YAML or etcd) under the ``apps`` section (shared, per-tenant or
``admin``), never in ``evidence.db`` or data stores.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import yaml

from .errors import ProveviError
from .events import sha256_bytes
from .experiments import project_of_experiment
from .projects import (
    _bucket,
    _check_experiment_uri,
    _check_text_sequence,
    _config_source_of,
    _extract_view_and_raw,
    _matches_prefix,
)

if TYPE_CHECKING:
    from provcat import Catalog, ConfigSource

__all__ = [
    "APP_STATUSES",
    "RESERVED_APP_NAMES",
    "AppManifest",
    "AppNotFound",
    "AppRecord",
    "delete_app",
    "list_apps",
    "project_of_app",
    "read_app",
    "write_app",
]


class AppNotFound(ProveviError):
    """Raised when a cataloged 5-segment app:// entry does not exist in configuration."""


#: Valid lifecycle statuses for cataloged user-facing apps.
APP_STATUSES: tuple[str, ...] = ("draft", "active", "paused", "retired")

#: Tab names reserved by the project UI that cannot be used as an ``app_name``.
RESERVED_APP_NAMES: frozenset[str] = frozenset(
    {"overview", "apps", "runs", "profile", "prompts", "skills", "answers", "permissions"}
)

_KEYS = (
    "name",
    "description",
    "owner",
    "status",
    "surfaces",
    "entrypoints",
    "default_experiment",
    "canary_experiments",
    "experiments",
    "profile_uri",
    "profile_pin",
    "input_schema",
    "ui_doc",
)

_MAX_START_FORM_BYTES = 64 * 1024


def _validate_start_form(
    input_schema: Any,
    ui_doc: Any,
) -> tuple[dict[str, Any] | None, str | None]:
    """Validate optional ``AppManifest`` start-form ``input_schema`` and ``ui_doc``."""
    clean_schema: dict[str, Any] | None = None
    if input_schema is not None:
        if not isinstance(input_schema, Mapping):
            raise ProveviError("an app's input_schema must be a JSON Schema mapping")
        try:
            raw_json = json.dumps(dict(input_schema), allow_nan=False, sort_keys=True)
        except (TypeError, ValueError) as exc:
            raise ProveviError(f"an app's input_schema must be finite JSON: {exc}") from None
        if len(raw_json.encode("utf-8")) > _MAX_START_FORM_BYTES:
            raise ProveviError(f"an app's input_schema exceeds {_MAX_START_FORM_BYTES} bytes")
        clean_schema = json.loads(raw_json)
        try:
            from provrun.errors import RunSettingError
            from provrun.hitl import validate_wait_schema
        except ImportError:  # pragma: no cover - provevi installed standalone without provrun
            pass
        else:
            try:
                clean_schema, _ = validate_wait_schema(clean_schema)
            except RunSettingError as exc:
                raise ProveviError(f"invalid app input_schema: {exc}") from None

    clean_ui_doc: str | None = None
    if ui_doc is not None:
        if not isinstance(ui_doc, str):
            raise ProveviError("an app's ui_doc must be text")
        if "\x00" in ui_doc:
            raise ProveviError("an app's ui_doc must not contain NUL bytes")
        if not ui_doc.strip():
            raise ProveviError("an app's ui_doc must not be empty")
        try:
            ui_doc_bytes = ui_doc.encode("utf-8")
        except UnicodeEncodeError:
            raise ProveviError("an app's ui_doc must be valid UTF-8 without lone surrogates") from None
        if len(ui_doc_bytes) > _MAX_START_FORM_BYTES:
            raise ProveviError(f"an app's ui_doc exceeds {_MAX_START_FORM_BYTES} bytes")
        clean_ui_doc = ui_doc
        try:
            from provrun.errors import RunSettingError
            from provrun.ui_doc import compile_ui_doc
        except ImportError:  # pragma: no cover - provevi installed standalone without provrun
            pass
        else:
            try:
                compile_ui_doc(clean_ui_doc, schema=clean_schema)
            except RunSettingError as exc:
                raise ProveviError(f"invalid app ui_doc: {exc}") from None

    return clean_schema, clean_ui_doc


def _canonical_app_uri(uri: str) -> str:
    """Validate and canonicalize a 5-segment ``app://org/domain/env/project/app_name`` URI."""
    from provcat import UriError, parse

    if not isinstance(uri, str) or not uri.startswith("app://"):
        raise ProveviError(f"{uri!r} is not an app URI, which starts with app://")
    try:
        parsed = parse(uri)
    except UriError as exc:
        raise ProveviError(f"{uri!r} is not a valid app URI: {exc}") from exc
    if parsed.selector is not None or "?" in uri:
        raise ProveviError(f"{uri}: app URIs must not carry a ?at= selector")
    if not parsed.authority or len(parsed.segments) != 4:
        raise ProveviError(f"{uri}: an app URI must match app://org/domain/env/project/app_name")
    if parsed.segments[-1].lower() in RESERVED_APP_NAMES:
        raise ProveviError(f"{uri}: app name {parsed.segments[-1]!r} is reserved")
    return str(parsed).rstrip("/")


def project_of_app(
    uri: str,  # 5-segment app://org/domain/env/project/app_name URI
) -> str:  # Owning canonical 4-segment project:// URI
    """Return the owning ``project://org/domain/env/project`` URI for a 5-segment ``app://`` URI."""
    from provcat import parse

    canon = _canonical_app_uri(uri)
    parsed = parse(canon)
    return f"project://{parsed.authority}/{'/'.join(parsed.segments[:3])}"


def _check_optional_profile(value: Any, label: str, *, allow_selector: bool) -> str | None:
    """Validate an optional profile:// URI or pinned profile URI."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ProveviError(f"an app's {label} must be text")
    cleaned = value.strip()
    if not cleaned:
        return None
    if not cleaned.startswith("profile://"):
        raise ProveviError(f"an app's {label} must start with profile://, not {value!r}")
    from provcat import UriError, parse

    try:
        parsed = parse(cleaned)
    except UriError as exc:
        raise ProveviError(f"an app's {label} is not a valid URI: {exc}") from exc
    if not allow_selector and (parsed.selector is not None or "?" in cleaned):
        raise ProveviError(f"an app's {label} must not carry a ?at= selector: {value!r}")
    if not parsed.authority or not parsed.segments:
        raise ProveviError(f"an app's {label} must include an org and name: {value!r}")
    return str(parsed) if allow_selector else str(parsed).rstrip("/")


@dataclass(frozen=True)
class AppManifest:
    """Metadata for one 5-segment user-facing app stored in provcat configuration."""

    name: str  # Human-readable display name of the app
    description: str = ""  # Short description of what the app serves
    owner: str = ""  # Optional owning team or email
    status: str = "draft"  # Lifecycle status: draft, active, paused, retired
    surfaces: tuple[str, ...] = field(default=())  # Access surfaces (e.g. web, cli, api, mcp)
    entrypoints: tuple[str, ...] = field(default=())  # CLI commands, endpoints or scripts
    default_experiment: str | None = None  # Optional default experiment:// URI inside the owning project
    canary_experiments: tuple[str, ...] = field(default=())  # Optional canary experiment:// URIs
    experiments: tuple[str, ...] = field(default=())  # Optional additional experiment:// URIs
    profile_uri: str | None = None  # Optional governance profile:// URI
    profile_pin: str | None = None  # Optional pinned governance profile://...?at=commit:... URI
    input_schema: dict[str, Any] | None = None  # Optional Draft 2020-12 JSON Schema for the app start form
    ui_doc: str | None = None  # Optional validated ui_doc Markdown for the app start form

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ProveviError("an app needs a non-empty name")
        if not isinstance(self.description, str):
            raise ProveviError("an app's description must be text")
        if not isinstance(self.owner, str):
            raise ProveviError("an app's owner must be text")
        if not isinstance(self.status, str) or self.status not in APP_STATUSES:
            raise ProveviError(f"an app's status must be one of {', '.join(APP_STATUSES)}, not {self.status!r}")
        surfaces = _check_text_sequence(self.surfaces, "surfaces")
        entrypoints = _check_text_sequence(self.entrypoints, "entrypoints")
        if any(any(ch in ep for ch in ("\x00", "\r", "\n")) for ep in entrypoints):
            raise ProveviError("an app's entrypoints must be single-line text")
        default_exp = (
            _check_experiment_uri(self.default_experiment, "default_experiment")
            if self.default_experiment is not None
            else None
        )
        canaries = tuple(
            _check_experiment_uri(u, "canary_experiments")
            for u in _check_text_sequence(self.canary_experiments, "canary_experiments")
        )
        exps = tuple(
            _check_experiment_uri(u, "experiments") for u in _check_text_sequence(self.experiments, "experiments")
        )
        prof_uri = _check_optional_profile(self.profile_uri, "profile_uri", allow_selector=False)
        prof_pin = _check_optional_profile(self.profile_pin, "profile_pin", allow_selector=True)
        if prof_uri is not None and prof_pin is not None:
            pin_base = prof_pin.split("?", 1)[0].rstrip("/")
            if pin_base != prof_uri:
                raise ProveviError(f"profile_pin {prof_pin!r} does not match profile_uri {prof_uri!r}")
        clean_schema, clean_ui_doc = _validate_start_form(self.input_schema, self.ui_doc)
        object.__setattr__(self, "name", self.name.strip())
        object.__setattr__(self, "surfaces", surfaces)
        object.__setattr__(self, "entrypoints", entrypoints)
        object.__setattr__(self, "default_experiment", default_exp)
        object.__setattr__(self, "canary_experiments", canaries)
        object.__setattr__(self, "experiments", exps)
        object.__setattr__(self, "profile_uri", prof_uri)
        object.__setattr__(self, "profile_pin", prof_pin)
        object.__setattr__(self, "input_schema", clean_schema)
        object.__setattr__(self, "ui_doc", clean_ui_doc)

    def to_dict(self) -> dict[str, Any]:  # Plain mapping stored under apps.<uri> in catalog config
        """Return the app manifest as a plain dictionary."""
        out: dict[str, Any] = {
            "name": self.name,
            "description": self.description,
            "owner": self.owner,
            "status": self.status,
            "surfaces": list(self.surfaces),
            "entrypoints": list(self.entrypoints),
            "default_experiment": self.default_experiment,
            "canary_experiments": list(self.canary_experiments),
            "experiments": list(self.experiments),
            "profile_uri": self.profile_uri,
            "profile_pin": self.profile_pin,
        }
        if self.input_schema is not None:
            out["input_schema"] = copy.deepcopy(self.input_schema)
        if self.ui_doc is not None:
            out["ui_doc"] = self.ui_doc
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
        for seq_key in ("surfaces", "entrypoints", "canary_experiments", "experiments"):
            if data.get(seq_key) is not None and not isinstance(data[seq_key], (list, tuple)):
                raise ProveviError(f"{where}: an app's {seq_key} must be a list of texts")
        default_exp = data.get("default_experiment")
        if default_exp == "":
            default_exp = None
        try:
            return cls(
                name=data.get("name"),  # type: ignore[arg-type]
                description="" if data.get("description") is None else data.get("description"),  # type: ignore[arg-type]
                owner="" if data.get("owner") is None else data.get("owner"),  # type: ignore[arg-type]
                status="draft" if data.get("status") is None else data.get("status"),  # type: ignore[arg-type]
                surfaces=tuple(data.get("surfaces") or ()),
                entrypoints=tuple(data.get("entrypoints") or ()),
                default_experiment=default_exp,
                canary_experiments=tuple(data.get("canary_experiments") or ()),
                experiments=tuple(data.get("experiments") or ()),
                profile_uri=data.get("profile_uri"),
                profile_pin=data.get("profile_pin"),
                input_schema=data.get("input_schema"),
                ui_doc=data.get("ui_doc"),
            )
        except ProveviError as exc:
            raise ProveviError(f"{where}: {exc}") from None


@dataclass(frozen=True)
class AppRecord:
    """One cataloged user-facing app read from or written to provcat configuration."""

    uri: str  # Canonical 5-segment app://org/domain/env/project/app_name URI
    project_uri: str  # Owning 4-segment project://org/domain/env/project URI
    sha256: str  # SHA-256 hex digest of the canonical manifest
    app: AppManifest  # Parsed AppManifest
    tenant: str | None = None  # Owning tenant name, "admin", or None when shared

    def as_dict(self) -> dict[str, Any]:  # Plain dictionary ready for JSON serialization
        """Return a JSON-serializable view of this app record."""
        d = self.app.to_dict()
        return {
            "app_uri": self.uri,
            "uri": self.uri,
            "project_uri": self.project_uri,
            "sha256": self.sha256,
            "tenant": self.tenant,
            "app": d,
            "input_schema": copy.deepcopy(self.app.input_schema),
            "ui_doc": self.app.ui_doc,
            **d,
        }


def _safe_canon_app(uri: Any) -> str:
    """Canonicalize an app URI key when valid, else return its string."""
    try:
        return _canonical_app_uri(uri)
    except ProveviError:
        return str(uri)


def _app_owner(raw: Mapping[str, Any] | None, canon_uri: str) -> str | None:
    """Return 'admin', the tenant name that owns canon_uri, or None when shared."""
    if raw is None:
        return None
    admin_part = raw.get("admin")
    if isinstance(admin_part, Mapping):
        for k in admin_part.get("apps") or {}:
            if _safe_canon_app(k) == canon_uri:
                return "admin"
    for tenant_name, part in (raw.get("tenants") or {}).items():
        if isinstance(part, Mapping):
            for k in part.get("apps") or {}:
                if _safe_canon_app(k) == canon_uri:
                    return str(tenant_name)
    return None


def _check_app_experiments_belong_to_project(app: AppManifest, project_uri: str, where: str) -> None:
    """Ensure every experiment referenced by an app belongs to its owning project."""
    exp_list: list[tuple[str, str]] = []
    if app.default_experiment:
        exp_list.append(("default_experiment", app.default_experiment))
    exp_list.extend(("canary_experiments", u) for u in app.canary_experiments)
    exp_list.extend(("experiments", u) for u in app.experiments)
    for label, exp_uri in exp_list:
        exp_proj = project_of_experiment(exp_uri)
        if exp_proj != project_uri:
            raise ProveviError(
                f"{where}: {label} {exp_uri!r} belongs to {exp_proj!r}, not owning project {project_uri!r}"
            )


def list_apps(
    source: Catalog | ConfigSource | Mapping[str, Any],  # Catalog, ConfigSource or config mapping
    *,
    project: str | None = None,  # Optional owning project:// URI filter
    status: str | None = None,  # Optional lifecycle status filter
    profile_uri: str | None = None,  # Optional bound profile:// URI filter
    tenant: str | None = None,  # Optional tenant view when source is a ConfigSource
    prefix: str | None = None,  # Optional whole-segment app:// prefix filter
) -> list[AppRecord]:  # Sorted list of validated AppRecord entries
    """List cataloged 5-segment apps defined in provcat configuration."""
    loaded, raw = _extract_view_and_raw(source, tenant=tenant)
    merged: dict[str, Any] = {}
    for raw_uri, raw_manifest in (loaded.get("apps") or {}).items():
        merged[_canonical_app_uri(raw_uri)] = raw_manifest
    clean_project = project.split("?", 1)[0].rstrip("/") if project else None
    clean_profile = profile_uri.split("?", 1)[0].rstrip("/") if profile_uri else None
    records: list[AppRecord] = []
    for canon, raw_manifest in sorted(merged.items(), key=lambda kv: kv[0]):
        if prefix is not None and not _matches_prefix(canon, prefix):
            continue
        proj_uri = project_of_app(canon)
        if clean_project is not None and proj_uri != clean_project:
            continue
        manifest = AppManifest.from_dict(raw_manifest, canon)
        if status is not None and manifest.status != status:
            continue
        if clean_profile is not None and manifest.profile_uri != clean_profile:
            continue
        records.append(AppRecord(canon, proj_uri, manifest.digest(), manifest, tenant=_app_owner(raw, canon)))
    return records


def read_app(
    source: Catalog | ConfigSource | Mapping[str, Any],  # Catalog, ConfigSource or config mapping
    uri: str,  # 5-segment app:// URI to look up
    *,
    tenant: str | None = None,  # Optional tenant view when source is a ConfigSource
) -> AppRecord:  # Validated AppRecord from provcat configuration
    """Read one cataloged 5-segment app from provcat configuration."""
    canon = _canonical_app_uri(uri)
    loaded, raw = _extract_view_and_raw(source, tenant=tenant)
    for raw_uri, raw_manifest in (loaded.get("apps") or {}).items():
        if _safe_canon_app(raw_uri) == canon:
            manifest = AppManifest.from_dict(raw_manifest, canon)
            return AppRecord(canon, project_of_app(canon), manifest.digest(), manifest, tenant=_app_owner(raw, canon))
    raise AppNotFound(f"no app {canon} in catalog configuration")


def write_app(
    source: Catalog | ConfigSource,  # Writable ConfigSource (YAML/etcd) or Catalog opened from one
    uri: str,  # Canonical 5-segment app://org/domain/env/project/app_name URI
    app: AppManifest,  # Validated app manifest to store
    *,
    tenant: str | None = None,  # None for shared/existing owner, 'admin', or a tenant name
) -> AppRecord:  # Stored AppRecord with SHA-256 digest
    """Write or update one 5-segment app record in provcat configuration (YAML or etcd)."""
    from provcat import Catalog

    canon = _canonical_app_uri(uri)
    proj_uri = project_of_app(canon)
    if not isinstance(app, AppManifest):
        raise ProveviError("app must be an AppManifest")
    _check_app_experiments_belong_to_project(app, proj_uri, canon)
    cfg_source = _config_source_of(source)
    if isinstance(source, Catalog) and source.tenant is not None:
        if tenant is not None and tenant != source.tenant:
            raise ProveviError(f"catalog for tenant {source.tenant!r} cannot write apps for {tenant!r}")
        tenant = source.tenant
    with cfg_source.locked():
        updated = copy.deepcopy(cfg_source.raw())
        existing_owner = _app_owner(updated, canon)
        target_owner = existing_owner if tenant is None and existing_owner is not None else tenant
        container = _bucket(updated, target_owner)
        apps_map = container.setdefault("apps", {})
        for old_key in [k for k in list(apps_map) if _safe_canon_app(k) == canon and k != canon]:
            del apps_map[old_key]
        apps_map[canon] = app.to_dict()
        cfg_source.save(updated)
    if isinstance(source, Catalog):
        source.config = cfg_source.load(source.tenant)
    return AppRecord(canon, proj_uri, app.digest(), app, tenant=target_owner)


def delete_app(
    source: Catalog | ConfigSource,  # Writable ConfigSource (YAML/etcd) or Catalog opened from one
    uri: str,  # 5-segment app:// URI to remove
    *,
    tenant: str | None = None,  # Optional specific scope ('admin' or tenant name)
) -> str:  # Deleted canonical app:// URI
    """Delete an app record from provcat configuration (YAML or etcd)."""
    from provcat import Catalog

    canon = _canonical_app_uri(uri)
    cfg_source = _config_source_of(source)
    if isinstance(source, Catalog) and source.tenant is not None:
        if tenant is not None and tenant != source.tenant:
            raise ProveviError(f"catalog for tenant {source.tenant!r} cannot delete apps for {tenant!r}")
        tenant = source.tenant
    with cfg_source.locked():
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
            for key in [k for k in list(apps_map) if _safe_canon_app(k) == canon]:
                del apps_map[key]
                removed = True
            if not apps_map and "apps" in container:
                del container["apps"]
        if not removed:
            raise AppNotFound(f"no app {canon} in catalog configuration")
        cfg_source.save(updated)
    if isinstance(source, Catalog):
        source.config = cfg_source.load(source.tenant)
    return canon
