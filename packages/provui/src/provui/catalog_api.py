"""Guarded Phase 2 API endpoints for provcat catalog, app:// manifests and lineage."""

from __future__ import annotations

import base64
import copy
import hashlib
import ipaddress
import itertools
import json
import re
import socket
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal
from urllib.parse import quote, urlsplit, urlunsplit

import yaml
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from provcat import (
    Catalog,
    ConfigError,
    ConfigSource,
    EtcdConfig,
    NotFound,
    OfflineMiss,
    ResolveError,
    StoreError,
    UriError,
    YamlConfig,
)
from provcat.config import view as config_view
from provcat.hooks import AccessDenied
from provcat.resolver import TemplateResolver
from provcat.stores import DEFAULT_STORES, Store, make_store
from provcat.uri import _SAFE, _SCHEME, parse, parse_selector
from provevi import (
    APP_STATUSES,
    AppManifest,
    ProjectManifest,
    ProveviError,
    SqliteStore,
    delete_app,
    delete_project,
    list_apps as list_config_apps,
    list_projects as list_config_projects,
    read_app,
    read_profile,
    read_profile_chain,
    read_project,
    resolve_profile,
    write_app,
    write_profile,
    write_project,
)
from provrun import (
    RunSettingError,
    parse_agent_manifest,
    parse_model_manifest,
    write_agent,
    write_model,
)
from provrun.access import Grant
from provrun.spec import load_yaml

from .broker import ActionRequest, PermissionBroker
from .errors import AccessForbiddenError
from .guard import api_router, current_grant, current_principal, require
from .identity import ROLES, Principal
from .tours import (
    get_tour,
    list_tours,
    tour_app_uri,
    tour_project_uri,
    tour_to_app_manifest,
    tour_to_project_manifest,
)

__all__ = ["catalog_api_router", "sanitize_store_options"]

_SECRET_TOKENS = ("secret", "token", "password", "passwd", "key", "auth", "credential", "sas", "cookie")
_MAX_PREVIEW_BYTES = 262_144
_DEFAULT_PREVIEW_BYTES = 65_536
_MAX_UPLOAD_BYTES = 2 * 1024 * 1024
_MAX_MANIFEST_BYTES = 512 * 1024
_MAX_MANIFEST_SCAN = 500
_MAX_APPS_SCAN = 200
_MAX_APPS_VISITS = 500
_RESERVED_APP_NAMES = frozenset({"overview", "apps", "runs", "profile", "prompts", "skills", "answers", "permissions"})
_INTERPOLATION_RE = re.compile(r"\$\{")
_PLACEHOLDER_RE = re.compile(r"\{([^{}]+)\}")
_APP_SEGMENT_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,62}$")
_WEB_STORE_DRIVERS = frozenset({"s3", "lakefs", "gcs", "azure", "github", "hf"})
_FORBIDDEN_WEB_STORE_OPTIONS = frozenset(
    {"driver", "root", "token_env", "connection_string_env", "profile", "use_gh_cli"}
)
_URL_STORE_OPTIONS = frozenset({"endpoint_url", "api_url", "endpoint", "account_url"})
_BLOCKED_HOSTS = frozenset({"localhost", "metadata.google.internal"})


def _redact_url_userinfo(value: str) -> str:
    """Strip embedded username or password from a URL string when present."""
    if "://" not in value or "@" not in value:
        return value
    parts = urlsplit(value)
    if parts.username is None and parts.password is None:
        return value
    host = parts.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    netloc = f"***@{host}:{parts.port}" if parts.port is not None else f"***@{host}"
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))


def sanitize_store_options(
    options: Mapping[str, Any],  # Raw store option mapping from provcat configuration
) -> dict[str, Any]:  # Safe copy with credentials, URL userinfo and local roots redacted
    """Redact credential-like options, URL userinfo and host root paths for UI display."""
    clean: dict[str, Any] = {}
    for key, val in options.items():
        lower = str(key).lower()
        if any(tok in lower for tok in _SECRET_TOKENS):
            clean[key] = "***"
        elif lower == "root":
            clean[key] = "(rooted)"
        elif isinstance(val, str):
            clean[key] = _redact_url_userinfo(val)
        elif isinstance(val, Mapping):
            clean[key] = sanitize_store_options(val)
        else:
            clean[key] = val
    return clean


def _reject_interpolations(value: Any, field_name: str) -> None:
    """Reject OmegaConf ${...} interpolation syntax in user-submitted config fields."""
    if isinstance(value, str):
        if _INTERPOLATION_RE.search(value):
            raise HTTPException(
                status_code=400,
                detail=f"{field_name}: OmegaConf interpolations (${{...}}) are not permitted via the web API",
            )
    elif isinstance(value, Mapping):
        for k, v in value.items():
            _reject_interpolations(k, field_name)
            _reject_interpolations(v, field_name)
    elif isinstance(value, list):
        for item in value:
            _reject_interpolations(item, field_name)


def _check_host_not_private(option_name: str, host: str) -> None:
    """Reject blocked hostnames and non-global or alternate-notation IP literals."""
    if host in _BLOCKED_HOSTS or host.endswith(".localhost"):
        raise HTTPException(status_code=400, detail=f"store option {option_name!r} targets a blocked host")
    addr: ipaddress.IPv4Address | ipaddress.IPv6Address | None = None
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        try:
            addr = ipaddress.IPv4Address(socket.inet_aton(host))
        except OSError:
            addr = None
    if addr is not None and (not addr.is_global or addr.is_multicast):
        raise HTTPException(status_code=400, detail=f"store option {option_name!r} targets a non-global address")


def _validate_web_store_options(driver: str, options: Mapping[str, Any]) -> dict[str, Any]:
    """Validate web-submitted store options against driver override, secret exfil and SSRF."""
    if driver not in _WEB_STORE_DRIVERS:
        allowed = ", ".join(sorted(_WEB_STORE_DRIVERS))
        raise HTTPException(
            status_code=400,
            detail=f"driver {driver!r} cannot be configured via the web API; allowed: {allowed}",
        )
    clean: dict[str, Any] = {}
    for key, val in options.items():
        lower = str(key).lower()
        if lower in _FORBIDDEN_WEB_STORE_OPTIONS:
            raise HTTPException(status_code=400, detail=f"store option {key!r} cannot be set via the web API")
        if lower in _URL_STORE_OPTIONS:
            if not isinstance(val, str) or not val:
                raise HTTPException(status_code=400, detail=f"store option {key!r} must be a non-empty URL")
            if "\\" in val or any(ord(ch) <= 0x20 or ord(ch) >= 0x7F for ch in val):
                raise HTTPException(status_code=400, detail=f"store option {key!r} contains invalid URL characters")
            check_val = val
            if lower == "account_url" and "{account}" in val:
                try:
                    raw_parts = urlsplit(val)
                except ValueError as exc:
                    raise HTTPException(
                        status_code=400, detail=f"store option {key!r} is not a valid URL: {exc}"
                    ) from None
                if (
                    not raw_parts.netloc.startswith("{account}.")
                    or "{account}" in raw_parts.netloc[len("{account}.") :]
                ):
                    raise HTTPException(
                        status_code=400,
                        detail="store option 'account_url' may use {account} only as the leading subdomain label",
                    )
                suffix_host = raw_parts.netloc[len("{account}.") :].split(":", 1)[0].lower().rstrip(".")
                if not suffix_host or "." not in suffix_host:
                    raise HTTPException(
                        status_code=400,
                        detail="store option 'account_url' requires a full domain suffix after {account}.",
                    )
                _check_host_not_private(key, suffix_host)
                check_val = val.replace("{account}", "acct")
            if "{" in check_val or "}" in check_val:
                raise HTTPException(status_code=400, detail=f"store option {key!r} must not contain template braces")
            try:
                parts = urlsplit(check_val)
                _ = parts.port
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=f"store option {key!r} is not a valid URL: {exc}") from None
            if "%" in parts.netloc or "@" in parts.netloc:
                raise HTTPException(
                    status_code=400, detail=f"store option {key!r} must not use percent-encoding or userinfo in host"
                )
            host = (parts.hostname or "").lower().rstrip(".")
            if parts.scheme not in ("http", "https") or not host:
                raise HTTPException(status_code=400, detail=f"store option {key!r} must be an http or https URL")
            _check_host_not_private(key, host)
        clean[key] = val
    return clean


def _canonical_uri_str(uri: str) -> str:
    """Canonicalize a catalog URI string (stripping whitespace/trailing slashes) for broker checks."""
    cleaned = uri.strip()
    try:
        return str(parse(cleaned))
    except UriError:
        return cleaned.rstrip("/") or cleaned


def _canonical_resource(kind: str, uri: str) -> str:
    """Normalize a catalog element identifier into its canonical broker resource string."""
    if kind == "store":
        return uri if uri.startswith("store:") else f"store:{uri}"
    if kind == "scheme":
        return uri if "://" in uri else f"{uri}://"
    return _canonical_uri_str(uri)


def _query_uri_resource(request: Request) -> str:
    """Extract and canonicalize the 'uri' query parameter for @require broker checks."""
    uri = request.query_params.get("uri")
    return _canonical_uri_str(uri) if uri else "*"


async def _read_json_body(request: Request) -> dict[str, Any]:
    """Parse a JSON object body from request without consuming FastAPI's cached body."""
    raw = await request.body()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


async def _post_element_resource(request: Request) -> str:
    """Extract the canonical broker resource from a POST /catalog/elements JSON body."""
    body = await _read_json_body(request)
    kind = body.get("kind")
    if kind in ("object", "stage") and isinstance(body.get("uri"), str) and body["uri"]:
        return _canonical_resource(kind, body["uri"])
    if kind == "entry" and isinstance(body.get("prefix"), str) and body["prefix"]:
        return _canonical_resource("entry", body["prefix"])
    if kind in ("scheme", "store") and isinstance(body.get("name"), str) and body["name"]:
        return _canonical_resource(kind, body["name"])
    return f"config:{kind}" if isinstance(kind, str) and kind else "config"


async def _body_uri_resource(request: Request) -> str:
    """Extract and canonicalize the target URI from a JSON POST body for @require checks."""
    body = await _read_json_body(request)
    uri = body.get("uri")
    if isinstance(uri, str) and uri:
        return _canonical_uri_str(uri)
    q_uri = request.query_params.get("uri")
    return _canonical_uri_str(q_uri) if q_uri else "*"


def _default_tour_org(principal: Principal | None) -> str:
    """Choose the default catalog org segment for registering built-in tour apps."""
    if principal is not None and isinstance(principal.org, str) and _APP_SEGMENT_RE.fullmatch(principal.org):
        return principal.org
    return "mahacata"


async def _register_tours_resource(request: Request) -> str:
    """Extract the target app:// scope from a POST /apps/tours JSON body."""
    body = await _read_json_body(request)
    principal: Principal | None = getattr(request.state, "principal", None)
    org = body.get("org") if isinstance(body.get("org"), str) and body["org"] else _default_tour_org(principal)
    team = body.get("team") if isinstance(body.get("team"), str) and body["team"] else "tours"
    env = body.get("env") if isinstance(body.get("env"), str) and body["env"] else "dev"
    if not all(_APP_SEGMENT_RE.fullmatch(seg) for seg in (org, team, env)):
        return "app://*"
    tour_ids = body.get("tour_ids")
    if (
        isinstance(tour_ids, list)
        and len(tour_ids) == 1
        and isinstance(tour_ids[0], str)
        and _APP_SEGMENT_RE.fullmatch(tour_ids[0])
    ):
        return f"app://{org}/{team}/{env}/{tour_ids[0]}"
    return f"app://{org}/{team}/{env}/*"


def _delete_element_resource(request: Request) -> str:
    """Extract the canonical broker resource for DELETE /catalog/elements."""
    kind = request.query_params.get("kind") or "uri"
    uri = request.query_params.get("uri") or "config"
    return _canonical_resource(kind, uri)


def _permissions_resource(request: Request) -> str:
    """Extract the canonical broker resource for GET /catalog/permissions."""
    kind = request.query_params.get("kind") or "uri"
    uri = request.query_params.get("uri") or "config"
    return _canonical_resource(kind, uri)


def _is_read_only_store(store: Store) -> bool:
    """Return True when a store driver does not implement put()."""
    return type(store).put is Store.put


def _is_unrooted_file_store(store: Store) -> bool:
    """Return True for a file driver store without a confined root directory."""
    return store.driver == "file" and not store.options.get("root")


def _store_capabilities(store: Store) -> dict[str, bool]:
    """Summarize read-only and history capabilities of a catalog store."""
    return {
        "read_only": _is_read_only_store(store),
        "supports_commits": callable(getattr(store, "commit", None)),
        "supports_branches": callable(getattr(store, "branch", None)),
        "supports_merges": callable(getattr(store, "merge", None)),
        "supports_log": callable(getattr(store, "log", None)),
    }


def _is_writable_source(source: ConfigSource) -> bool:
    """Return True when the configured provcat ConfigSource accepts save()."""
    return bool(getattr(source, "writable", False)) or isinstance(source, EtcdConfig)


def _source_display(source: ConfigSource) -> tuple[str, str]:
    """Return a safe (backend_kind, display_location) pair without leaking host paths."""
    if isinstance(source, EtcdConfig):
        return "etcd", _redact_url_userinfo(source.location)
    if isinstance(source, YamlConfig):
        return "yaml", source.path.name
    return "default", source.location


def _open_catalog(request: Request, principal: Principal, *, tenant: str | None = None) -> tuple[Catalog, Any]:
    """Load the tenant or admin view and open a fresh Catalog without PROVCAT_TENANT drift."""
    source: ConfigSource = request.app.state.catalog_source
    cache_root: Path | None = request.app.state.catalog_cache
    loaded_view = source.load(tenant)
    cat = Catalog(loaded_view, cache_root=cache_root, tenant=tenant, app="provui", principal=principal.actor)
    return cat, loaded_view


def _assert_safe_store(cat: Catalog, uri: str) -> tuple[Any, Store]:
    """Resolve uri and reject access to unrooted host file:// stores."""
    res = cat.resolve(uri)
    store = cat.stores[res.physical.scheme]
    if _is_unrooted_file_store(store):
        raise HTTPException(
            status_code=403,
            detail="unrooted file:// stores are not accessible via the web API; configure a rooted store",
        )
    return res, store


def _open_safe_catalog(request: Request, principal: Principal, *, tenant: str | None = None) -> tuple[Catalog, Any]:
    """Open a Catalog with every unrooted file:// store replaced by _BlockedFileStore."""
    from .worker import _BlockedFileStore, _is_unrooted_file

    cat, loaded_view = _open_catalog(request, principal, tenant=tenant)
    for name, st in list(cat.stores.items()):
        if _is_unrooted_file(st):
            cat.stores[name] = _BlockedFileStore(name, {})
    return cat, loaded_view


def _local_store_roots(cat: Catalog | None = None, source: ConfigSource | None = None) -> list[str]:
    """Collect rooted LocalStore host paths so _domain_errors() can scrub them from error text."""
    roots: set[str] = set()
    if cat is not None:
        for st in cat.stores.values():
            raw_root = getattr(st, "options", {}).get("root") if getattr(st, "driver", None) == "file" else None
            if isinstance(raw_root, str) and raw_root.strip():
                roots.add(raw_root)
                try:
                    roots.add(str(Path(raw_root).expanduser().resolve()))
                except OSError:  # pragma: no cover - defensive path resolution
                    pass
    if source is not None:
        try:
            raw_cfg = source.raw()
        except Exception:
            raw_cfg = {}
        for container in _all_containers(raw_cfg if isinstance(raw_cfg, Mapping) else {}):
            for st_spec in (container.get("stores") or {}).values():
                if isinstance(st_spec, Mapping) and st_spec.get("driver") == "file":
                    raw_root = st_spec.get("root")
                    if isinstance(raw_root, str) and raw_root.strip():
                        roots.add(raw_root)
                        try:
                            roots.add(str(Path(raw_root).expanduser().resolve()))
                        except OSError:  # pragma: no cover - defensive path resolution
                            pass
    return sorted(roots, key=len, reverse=True)


def _scrub_local_roots(message: str, roots: list[str]) -> str:
    """Replace any rooted LocalStore filesystem paths in message with <store-root>."""
    cleaned = message
    for root in roots:
        if root:
            cleaned = cleaned.replace(root, "<store-root>")
    return cleaned


@contextmanager
def _domain_errors(
    *,
    cat: Catalog | None = None,
    source: ConfigSource | None = None,
) -> Iterator[None]:
    """Translate provcat, provevi, provrun and directory errors into HTTPException, scrubbing local roots."""
    try:
        yield
    except NotFound as exc:
        roots = _local_store_roots(cat=cat, source=source)
        raise HTTPException(status_code=404, detail=_scrub_local_roots(str(exc), roots)) from None
    except AccessDenied as exc:
        roots = _local_store_roots(cat=cat, source=source)
        raise HTTPException(status_code=403, detail=_scrub_local_roots(str(exc), roots)) from None
    except OfflineMiss as exc:
        roots = _local_store_roots(cat=cat, source=source)
        raise HTTPException(status_code=503, detail=_scrub_local_roots(str(exc), roots)) from None
    except (
        IsADirectoryError,
        UriError,
        ConfigError,
        ResolveError,
        StoreError,
        ProveviError,
        RunSettingError,
    ) as exc:
        roots = _local_store_roots(cat=cat, source=source)
        raise HTTPException(status_code=400, detail=_scrub_local_roots(str(exc), roots)) from None


def _store_boundary(store: Store) -> str:
    """Build a non-secret summary of a store's storage boundary."""
    if store.driver == "file":
        return "rooted local folder" if store.options.get("root") else "unrooted local filesystem (blocked in web API)"
    endpoint = store.options.get("endpoint_url")
    if isinstance(endpoint, str) and endpoint:
        return f"{store.driver} @ {_redact_url_userinfo(endpoint)}"
    return f"{store.driver} store ({store.name})"


def _hook_summary(cat: Catalog) -> list[str]:
    """Summarize active provcat hook names configured on a Catalog."""
    names: list[str] = []
    for spot, funcs in cat.hooks.chains.items():
        for fn in funcs:
            label = getattr(fn, "__name__", type(fn).__name__)
            names.append(f"{spot}:{label}")
    return sorted(set(names))


def _section_owner(raw: dict[str, Any], section: str, key: str) -> str | None:
    """Return 'admin', the tenant name that defines key in section, or None for shared."""
    admin_part = raw.get("admin")
    if isinstance(admin_part, Mapping) and key in (admin_part.get(section) or {}):
        return "admin"
    for tenant_name, part in (raw.get("tenants") or {}).items():
        if isinstance(part, Mapping) and key in (part.get(section) or {}):
            return str(tenant_name)
    return None


def _target_bucket(raw: dict[str, Any], tenant: str | None) -> dict[str, Any]:
    """Return the mutable section mapping for shared (None), 'admin' or a tenant."""
    if not tenant:
        return raw
    if tenant == "admin":
        admin = raw.setdefault("admin", {})
        return admin
    tenants = raw.setdefault("tenants", {})
    if tenant not in tenants or not isinstance(tenants[tenant], dict):
        tenants[tenant] = {}
    return tenants[tenant]


def _all_containers(raw: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """Return top-level, admin and every tenant mapping in a raw config."""
    out: list[Mapping[str, Any]] = [raw]
    if isinstance(raw.get("admin"), Mapping):
        out.append(raw["admin"])
    for part in (raw.get("tenants") or {}).values():
        if isinstance(part, Mapping):
            out.append(part)
    return out


def _uri_matches_prefix(uri_str: str, prefix: str) -> bool:
    """Return True when uri_str equals prefix or sits under prefix by whole path segments."""
    clean_uri = uri_str.split("?", 1)[0].rstrip("/")
    clean_prefix = prefix.split("?", 1)[0].rstrip("/")
    return clean_uri == clean_prefix or clean_uri.startswith(clean_prefix + "/")


def _validate_and_save(source: ConfigSource, updated: dict[str, Any]) -> None:
    """Validate scheme/store names, stages, resolver rules and tenant views before saving."""
    for scheme_name in (updated.get("schemes") or {}).keys():
        if not isinstance(scheme_name, str) or not _SCHEME.fullmatch(scheme_name):
            raise ConfigError(f"invalid scheme name {scheme_name!r}")

    tenant_names: list[str | None] = [None, *sorted((updated.get("tenants") or {}).keys())]
    for tenant_name in tenant_names:
        checked_view = config_view(updated, tenant_name, source.location)
        stores_cfg = checked_view.get("stores") or {}
        for store_name, spec in stores_cfg.items():
            if not isinstance(store_name, str) or not _SCHEME.fullmatch(store_name):
                raise ConfigError(f"invalid store name {store_name!r}")
            if isinstance(spec, Mapping) and not any(
                isinstance(v, str) and _INTERPOLATION_RE.search(v) for v in spec.values()
            ):
                make_store(store_name, dict(spec))

        for stage_uri, stage_map in (checked_view.get("stages") or {}).items():
            parsed_stage_uri = parse(stage_uri)
            if parsed_stage_uri.selector is not None:
                raise ConfigError(f"stages.{stage_uri}: stage keys must not carry ?at=")
            for target in (stage_map or {}).values():
                parse_selector(str(target))

        resolver = TemplateResolver(
            checked_view.get("schemes"),
            checked_view.get("stages"),
            checked_view.tenant,
            checked_view.get("entries"),
        )
        known_stores = set(DEFAULT_STORES) | set(stores_cfg)
        clash = sorted(n for n in known_stores if resolver.handles(n))
        if clash:
            raise ConfigError(f"{clash} are both stores and logical schemes; rename one")
        for entry in resolver.entries.values():
            if entry.store not in known_stores and resolver.serves(entry.key):
                raise ConfigError(f"entries.{entry.key}: there is no store named {entry.store!r}")

    source.save(updated)


class ElementCreatePayload(BaseModel):
    """Request body for POST /api/v1/catalog/elements."""

    kind: Literal["entry", "stage", "scheme", "store", "object"]
    uri: str | None = None
    prefix: str | None = None
    name: str | None = None
    stage: str | None = None
    target: str | None = None
    ref: str | None = None
    tenant: str | None = None
    parts: list[str] = Field(default_factory=list)
    rest: str | None = None
    tenant_part: str | None = None
    match: dict[str, str] = Field(default_factory=dict)
    driver: str | None = None
    options: dict[str, Any] = Field(default_factory=dict)
    content: str | None = None
    content_b64: str | None = None


class CommitPayload(BaseModel):
    """Request body for POST /api/v1/catalog/commit."""

    uri: str
    message: str
    metadata: dict[str, str] = Field(default_factory=dict)


class BranchPayload(BaseModel):
    """Request body for POST /api/v1/catalog/branch."""

    uri: str
    source: str


class MergePayload(BaseModel):
    """Request body for POST /api/v1/catalog/merge."""

    uri: str
    source: str
    message: str = ""
    metadata: dict[str, str] = Field(default_factory=dict)
    strategy: str | None = None


class AppWritePayload(BaseModel):
    """Request body for POST /api/v1/apps."""

    uri: str
    kind: str
    description: str
    owner: str = ""
    default_experiment: str | None = None
    canary_experiments: list[str] = Field(default_factory=list)
    experiments: list[str] = Field(default_factory=list)
    agents: list[str] = Field(default_factory=list)
    entrypoint: str = ""
    supports_online: bool = False
    tenant: str | None = None


class RegisterTourAppsPayload(BaseModel):
    """Request body for POST /api/v1/apps/tours and POST /api/v1/projects/tours."""

    org: str | None = None
    team: str = "tours"
    env: str = "dev"
    tour_ids: list[str] | None = None
    tenant: str | None = None


class ProjectAppWritePayload(BaseModel):
    """Request body for POST /api/v1/projects/apps (user-facing app record in provevi_apps)."""

    app_uri: str
    project_uri: str
    name: str
    description: str = ""
    owner: str = ""
    profile_uri: str | None = None
    profile_pin: str | None = None
    surfaces: list[str] = Field(default_factory=list)
    entrypoints: list[str] = Field(default_factory=list)
    status: str = "draft"


class ModelWritePayload(BaseModel):
    """Request body for POST /api/v1/models (structured spec or raw model.yaml)."""

    uri: str
    spec: dict[str, Any] | None = None
    yaml_text: str | None = Field(default=None, alias="yaml")
    message: str = "commit model"

    model_config = {"populate_by_name": True}


class AgentManifestWritePayload(BaseModel):
    """Request body for POST /api/v1/agents/manifests (structured spec or raw agent.yaml)."""

    uri: str
    spec: dict[str, Any] | None = None
    yaml_text: str | None = Field(default=None, alias="yaml")
    message: str = "commit agent"

    model_config = {"populate_by_name": True}


class ProfileWritePayload(BaseModel):
    """Request body for POST /api/v1/profiles (structured spec or raw profile.yaml)."""

    uri: str
    spec: dict[str, Any] | None = None
    yaml_text: str | None = Field(default=None, alias="yaml")
    message: str = "update profile"

    model_config = {"populate_by_name": True}


class ProfilePreviewPayload(BaseModel):
    """Request body for POST /api/v1/profiles/preview (dry-run inheritance preview)."""

    uri: str
    spec: dict[str, Any] | None = None
    yaml_text: str | None = Field(default=None, alias="yaml")

    model_config = {"populate_by_name": True}


def _extract_manifest_doc(spec: dict[str, Any] | None, yaml_text: str | None, label: str) -> dict[str, Any]:
    """Extract and validate a manifest mapping from JSON spec or raw YAML (<= 512 KiB, no ${...})."""
    if spec is not None and yaml_text is not None:
        raise HTTPException(status_code=400, detail=f"{label}: provide either spec or yaml, not both")
    if yaml_text is not None:
        if len(yaml_text.encode("utf-8")) > _MAX_MANIFEST_BYTES:
            raise HTTPException(status_code=400, detail=f"{label}: YAML payload exceeds 512 KiB limit")
        _reject_interpolations(yaml_text, label)
        try:
            parsed = load_yaml(yaml_text)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"{label}: invalid YAML: {exc}") from None
        if not isinstance(parsed, dict):
            raise HTTPException(status_code=400, detail=f"{label}: YAML document must be a mapping")
        _reject_interpolations(parsed, label)
        return parsed
    if spec is not None:
        raw_bytes = json.dumps(spec, default=str).encode("utf-8")
        if len(raw_bytes) > _MAX_MANIFEST_BYTES:
            raise HTTPException(status_code=400, detail=f"{label}: spec payload exceeds 512 KiB limit")
        _reject_interpolations(spec, label)
        return dict(spec)
    raise HTTPException(status_code=400, detail=f"{label}: either spec or yaml is required")


def _parse_manifest_uri(
    raw_uri: str,
    *,
    scheme: str,
    filename: str,
    allow_selector: bool,
) -> tuple[str, str, str, Any]:
    """Parse a model://, agent:// or profile:// URI into (folder_uri, file_uri_with_sel, file_base, parsed_folder)."""
    cleaned = raw_uri.strip()
    if "#" in cleaned:
        raise HTTPException(status_code=400, detail=f"{scheme} URI must not contain a fragment")
    if not allow_selector and "?" in cleaned:
        raise HTTPException(status_code=400, detail=f"{scheme} URI must not carry a ?at= selector")
    try:
        parsed = parse(cleaned)
    except UriError as exc:
        raise HTTPException(status_code=400, detail=f"invalid {scheme}:// URI: {exc}") from None
    if parsed.scheme != scheme:
        raise HTTPException(status_code=400, detail=f"URI must start with {scheme}://")
    if not parsed.authority or not parsed.segments:
        raise HTTPException(status_code=400, detail=f"{scheme}:// URI must include an org and path segments")
    base_str = str(parsed.with_selector(None)).rstrip("/")
    last_seg = parsed.segments[-1]
    if last_seg.lower().endswith((".yaml", ".yml")):
        if last_seg != filename:
            raise HTTPException(status_code=400, detail=f"{scheme}:// URI must name the folder or {filename}")
        folder_uri = base_str[: -(len(filename) + 1)]
        parsed_folder = parse(folder_uri)
        if not parsed_folder.authority or not parsed_folder.segments:
            raise HTTPException(status_code=400, detail=f"{scheme}:// URI must include an org and path segments")
    else:
        folder_uri = base_str
        parsed_folder = parsed.with_selector(None)
    file_base = f"{folder_uri}/{filename}"
    if parsed.selector is not None:
        _, _, qs = cleaned.partition("?")
        file_with_sel = f"{file_base}?{qs}" if qs else file_base
    else:
        file_with_sel = file_base
    return folder_uri, file_with_sel, file_base, parsed_folder


def _selectorless_manifest_resource(raw: str | None, scheme: str, filename: str) -> str:
    """Normalize a query/body manifest URI into a selectorless folder resource for @require."""
    if not isinstance(raw, str) or not raw.strip():
        return f"{scheme}://*"
    cleaned = raw.strip().split("?", 1)[0].split("#", 1)[0].rstrip("/")
    try:
        parsed = parse(cleaned)
        base = str(parsed.with_selector(None)).rstrip("/")
        if parsed.segments and parsed.segments[-1].lower() == filename.lower():
            base = base[: -(len(parsed.segments[-1]) + 1)]
        return base or f"{scheme}://*"
    except UriError:
        return _canonical_uri_str(cleaned)


def _manifest_query_resource(scheme: str, filename: str):
    """Build a @require resource extractor for GET manifest show routes."""

    def _extract(request: Request) -> str:
        """Extract the selectorless manifest folder URI from the query string."""
        return _selectorless_manifest_resource(request.query_params.get("uri"), scheme, filename)

    return _extract


def _manifest_body_resource(scheme: str, filename: str):
    """Build a @require resource extractor for POST manifest write/preview routes."""

    async def _extract(request: Request) -> str:
        """Extract the selectorless manifest folder URI from the JSON request body."""
        body = await _read_json_body(request)
        raw = body.get("uri") if isinstance(body.get("uri"), str) else None
        return _selectorless_manifest_resource(raw, scheme, filename)

    return _extract


def _dep_broker_resources(raw_ref: str, *, manifest_file: str | None) -> tuple[str, list[str]]:
    """Return ``(selectorless_canonical_uri, broker_resources_to_check)`` normalizing trailing manifest filenames."""
    p = parse(raw_ref)
    sel_less = str(p.with_selector(None)).rstrip("/")
    if not manifest_file:
        return sel_less, [sel_less]
    if p.segments and p.segments[-1].lower() == manifest_file.lower():
        folder = sel_less[: -(len(p.segments[-1]) + 1)]
    else:
        folder = sel_less
    file_base = f"{folder}/{manifest_file}"
    return folder, list(dict.fromkeys([folder, file_base]))


async def _models_list_resource(request: Request) -> str:
    """Extract tenant or org-scoped model:// resource for GET /api/v1/models."""
    raw_tenant = request.query_params.get("tenant")
    if raw_tenant and _APP_SEGMENT_RE.fullmatch(raw_tenant.strip()):
        return f"model://{raw_tenant.strip()}/*"
    principal: Principal | None = getattr(request.state, "principal", None)
    if principal is not None and isinstance(principal.org, str) and _APP_SEGMENT_RE.fullmatch(principal.org):
        return f"model://{principal.org}/*"
    return "model://*"


async def _agents_list_resource(request: Request) -> str:
    """Extract tenant or org-scoped agent:// resource for GET /api/v1/agents/manifests."""
    raw_tenant = request.query_params.get("tenant")
    if raw_tenant and _APP_SEGMENT_RE.fullmatch(raw_tenant.strip()):
        return f"agent://{raw_tenant.strip()}/*"
    principal: Principal | None = getattr(request.state, "principal", None)
    if principal is not None and isinstance(principal.org, str) and _APP_SEGMENT_RE.fullmatch(principal.org):
        return f"agent://{principal.org}/*"
    return "agent://*"


async def _project_query_resource(request: Request) -> str:
    """Extract canonical project_uri query parameter or org-scoped app:// prefix for @require."""
    raw = request.query_params.get("project_uri")
    if raw and raw.strip():
        return _canonical_uri_str(raw.strip())
    principal: Principal | None = getattr(request.state, "principal", None)
    if principal is not None and isinstance(principal.org, str) and _APP_SEGMENT_RE.fullmatch(principal.org):
        return f"app://{principal.org}/*"
    return "app://*"


async def _projects_list_resource(request: Request) -> str:
    """Extract prefix or org-scoped project:// resource for GET /api/v1/projects."""
    raw_prefix = request.query_params.get("prefix")
    if raw_prefix and raw_prefix.strip():
        return _canonical_uri_str(raw_prefix.strip())
    raw_tenant = request.query_params.get("tenant")
    if raw_tenant and _APP_SEGMENT_RE.fullmatch(raw_tenant.strip()):
        return f"project://{raw_tenant.strip()}/*"
    principal: Principal | None = getattr(request.state, "principal", None)
    if principal is not None and isinstance(principal.org, str) and _APP_SEGMENT_RE.fullmatch(principal.org):
        return f"project://{principal.org}/*"
    return "project://*"


async def _profiles_list_resource(request: Request) -> str:
    """Extract tenant or org-scoped profile:// resource for GET /api/v1/profiles."""
    raw_tenant = request.query_params.get("tenant")
    if raw_tenant and _APP_SEGMENT_RE.fullmatch(raw_tenant.strip()):
        return f"profile://{raw_tenant.strip()}/*"
    principal: Principal | None = getattr(request.state, "principal", None)
    if principal is not None and isinstance(principal.org, str) and _APP_SEGMENT_RE.fullmatch(principal.org):
        return f"profile://{principal.org}/*"
    return "profile://*"


def _strict_selectorless_uri(raw: str, *, schemes: tuple[str, ...], label: str) -> str:
    """Parse and validate a selectorless logical URI, raising HTTP 400 on invalid input."""
    cleaned = raw.strip()
    if "?" in cleaned or "#" in cleaned:
        raise HTTPException(status_code=400, detail=f"{label} must not carry a ?at= selector or fragment")
    try:
        parsed = parse(cleaned)
    except UriError as exc:
        raise HTTPException(status_code=400, detail=f"{label} is not a valid URI: {exc}") from None
    if parsed.scheme not in schemes:
        expected = " or ".join(f"{s}://" for s in schemes)
        raise HTTPException(status_code=400, detail=f"{label} must start with {expected}")
    if parsed.selector is not None:
        raise HTTPException(status_code=400, detail=f"{label} must not carry a ?at= selector")
    if not parsed.authority or not parsed.segments:
        raise HTTPException(status_code=400, detail=f"{label} must include an org and name")
    return str(parsed).rstrip("/")


async def _project_app_body_resource(request: Request) -> str:
    """Extract selectorless canonical app_uri from a JSON body for @require checks."""
    body = await _read_json_body(request)
    raw = body.get("app_uri")
    if isinstance(raw, str) and raw.strip():
        cleaned = raw.strip().split("?", 1)[0].split("#", 1)[0]
        return _canonical_uri_str(cleaned)
    return "app://*"


async def _register_project_tours_resource(request: Request) -> str:
    """Extract the target project:// scope from a POST /projects/tours JSON body."""
    body = await _read_json_body(request)
    principal: Principal | None = getattr(request.state, "principal", None)
    org = body.get("org") if isinstance(body.get("org"), str) and body["org"] else _default_tour_org(principal)
    team = body.get("team") if isinstance(body.get("team"), str) and body["team"] else "tours"
    env = body.get("env") if isinstance(body.get("env"), str) and body["env"] else "dev"
    if not all(_APP_SEGMENT_RE.fullmatch(seg) for seg in (org, team, env)):
        return "project://*"
    tour_ids = body.get("tour_ids")
    if (
        isinstance(tour_ids, list)
        and len(tour_ids) == 1
        and isinstance(tour_ids[0], str)
        and _APP_SEGMENT_RE.fullmatch(tour_ids[0])
    ):
        return f"project://{org}/{team}/{env}/{tour_ids[0]}"
    return f"project://{org}/{team}/{env}/*"


def _scheme_static_root(spec: Mapping[str, Any]) -> str | None:
    """Return the static physical URI prefix before the first full-segment placeholder, if any."""
    parts = list(spec.get("parts") or [])
    target = str(spec.get("target") or "").split("?", 1)[0]
    default_ref = spec.get("ref")
    if parts and target and "{ref}" in target and isinstance(default_ref, str) and "{" not in default_ref:
        target = target.replace("{ref}", default_ref)
    if "://" not in target or "{" not in target:
        return None
    scheme_part, rest = target.split("://", 1)
    if "{" in scheme_part or "}" in scheme_part:
        return None
    authority, sep, path_part = rest.partition("/")
    if not sep or "{" in authority or "}" in authority:
        return None
    prefix_segs: list[str] = []
    for seg in path_part.split("/"):
        if "{" in seg or "}" in seg:
            if not _PLACEHOLDER_RE.fullmatch(seg):
                return None
            break
        if seg:
            prefix_segs.append(seg)
    if not authority:
        static_root = f"{scheme_part}:///{'/'.join(prefix_segs)}" if prefix_segs else f"{scheme_part}://"
    else:
        static_root = (
            f"{scheme_part}://{authority}/{'/'.join(prefix_segs)}" if prefix_segs else f"{scheme_part}://{authority}"
        )
    try:
        parse(static_root)
    except UriError:
        return None
    return static_root


def _encode_logical_uri(scheme: str, segments: tuple[str, ...]) -> str:
    """Encode logical URI segments safely with provcat's URI character rules."""
    return f"{scheme}://" + "/".join(quote(seg, safe=_SAFE) for seg in segments)


def _known_part_values(
    cat: Catalog,
    loaded_view: Mapping[str, Any],
    scheme_name: str,
    spec: Mapping[str, Any],
    parts: list[str],
    tenant_part: str | None,
    *,
    default_org: str | None = None,
) -> dict[str, list[str]]:
    """Infer candidate values for scheme parts from tenant, tenants, projects, entries and stages."""
    known_tenants: set[str] = set()
    if cat.tenant is not None:
        known_tenants.add(cat.tenant)
    else:
        raw_tenants = loaded_view.get("tenants")
        if isinstance(raw_tenants, Mapping):
            for key in raw_tenants:
                if isinstance(key, str) and key.strip():
                    known_tenants.add(key.strip())
        elif isinstance(raw_tenants, (list, tuple, set)):
            for item in raw_tenants:
                if isinstance(item, str) and item.strip():
                    known_tenants.add(item.strip())
        for section in ("projects", "apps", "entries", "stages"):
            sec_map = loaded_view.get(section)
            if not isinstance(sec_map, Mapping):
                continue
            for uri_key in sec_map:
                try:
                    parsed = parse(str(uri_key))
                except UriError:
                    continue
                if parsed.authority:
                    known_tenants.add(parsed.authority)
        if not known_tenants and default_org and default_org.strip():
            known_tenants.add(default_org.strip())

    vals: dict[str, set[str]] = {p: set() for p in parts}
    tenant_idx = parts.index(tenant_part) if tenant_part in parts else None

    raw_defaults = spec.get("defaults")
    if isinstance(raw_defaults, Mapping):
        for p in parts:
            dval = raw_defaults.get(p)
            if isinstance(dval, str) and dval.strip() and "{" not in dval:
                if cat.tenant is not None and p == tenant_part and dval.strip() != cat.tenant:
                    continue
                vals[p].add(dval.strip())

    for section in ("entries", "stages"):
        sec_map = loaded_view.get(section)
        if not isinstance(sec_map, Mapping):
            continue
        for uri_key in sec_map:
            try:
                parsed = parse(str(uri_key))
            except UriError:
                continue
            if parsed.scheme != scheme_name or not parsed.authority:
                continue
            segs = (parsed.authority, *parsed.segments)
            if cat.tenant is not None and tenant_idx is not None and len(segs) > tenant_idx:
                if segs[tenant_idx] != cat.tenant:
                    continue
            for idx, p in enumerate(parts):
                if idx < len(segs) and segs[idx]:
                    vals[p].add(segs[idx])

    for section in ("projects", "apps"):
        sec_map = loaded_view.get(section)
        if not isinstance(sec_map, Mapping):
            continue
        for uri_key in sec_map:
            try:
                parsed = parse(str(uri_key))
            except UriError:
                continue
            if not parsed.authority:
                continue
            if cat.tenant is not None and parsed.authority != cat.tenant:
                continue
            proj_segs = (parsed.authority, *parsed.segments)
            mapped: dict[str, str] = {"org": proj_segs[0]}
            if tenant_part:
                mapped[tenant_part] = proj_segs[0]
            if len(proj_segs) > 1:
                mapped["team"] = proj_segs[1]
                mapped["domain"] = proj_segs[1]
            if len(proj_segs) > 2:
                mapped["env"] = proj_segs[2]
            if len(proj_segs) > 3:
                mapped["project"] = proj_segs[3]
            for p, v in mapped.items():
                if p in vals and v:
                    vals[p].add(v)

    if tenant_part in vals:
        if cat.tenant is not None:
            vals[tenant_part] = {cat.tenant}
        else:
            vals[tenant_part] |= known_tenants
    if "org" in vals and not vals["org"]:
        vals["org"] |= known_tenants

    return {p: sorted(v) for p, v in vals.items()}


def _descend_physical_target(
    cat: Catalog,
    scheme_name: str,
    parts: list[str],
    tenant_part: str | None,
    rest_name: str | None,
    static_root: str,
    target_resolved: str,
    fixed_parts: Mapping[str, str],
    known_vals: Mapping[str, list[str]],
    *,
    visit_budget: int,
    max_results: int = _MAX_MANIFEST_SCAN,
) -> tuple[list[tuple[str, tuple[str, ...]]], bool, int, bool, list[str]]:
    """Descend present placeholders under static_root and reconstruct any omitted scheme parts."""
    try:
        parsed_root = parse(static_root)
    except UriError:
        return [], False, 0, False, []
    store = cat.stores.get(parsed_root.scheme)
    if store is None or _is_unrooted_file_store(store):
        return [], False, 0, False, []

    tail = target_resolved[len(static_root) :] if target_resolved.startswith(static_root) else ""
    parts_set = set(parts)
    steps: list[tuple[str, str]] = []
    for seg in (s for s in tail.split("/") if s):
        if rest_name and seg == f"{{{rest_name}}}":
            break
        if "{" in seg or "}" in seg:
            match = _PLACEHOLDER_RE.fullmatch(seg)
            if match and match.group(1) in parts_set:
                steps.append(("part", match.group(1)))
            else:
                return [], False, 0, False, []
        else:
            steps.append(("literal", seg))

    present = {val for kind, val in steps if kind == "part"} | set(fixed_parts.keys())
    missing_parts = [p for p in parts if p not in present]
    unresolved = [p for p in missing_parts if not known_vals.get(p)]
    if unresolved:
        return [], False, 0, False, unresolved

    missing_combos: list[tuple[str, ...]] = (
        list(itertools.islice(itertools.product(*(known_vals[p] for p in missing_parts)), 64))
        if missing_parts
        else [()]
    )

    stack: list[tuple[str, int, dict[str, str]]] = [(static_root, 0, dict(fixed_parts))]
    visits = 0
    found: list[tuple[str, tuple[str, ...]]] = []
    seen: set[str] = set()
    hit_cap = False
    while stack and visits < visit_budget and len(found) < max_results:
        visits += 1
        cur_uri, step_idx, collected = stack.pop()
        if step_idx == len(steps):
            if len(steps) == 0:
                try:
                    cat.list(cur_uri)
                except (NotFound, StoreError, UriError, ResolveError, OfflineMiss, AccessDenied, ConfigError):
                    try:
                        cat.stat(cur_uri)
                    except (NotFound, StoreError, UriError, ResolveError, OfflineMiss, AccessDenied, ConfigError):
                        continue
            for combo in missing_combos:
                full = dict(collected)
                for mp, mv in zip(missing_parts, combo, strict=True):
                    full[mp] = mv
                segs_tuple = tuple(full[p] for p in parts)
                logical_uri = _encode_logical_uri(scheme_name, segs_tuple)
                if logical_uri not in seen:
                    if len(found) >= max_results:
                        hit_cap = True
                        break
                    seen.add(logical_uri)
                    found.append((logical_uri, segs_tuple))
            continue
        step_kind, step_val = steps[step_idx]
        if step_kind == "literal":
            next_uri = f"{cur_uri.rstrip('/')}/{quote(step_val, safe=_SAFE)}"
            stack.append((next_uri, step_idx + 1, collected))
            continue
        try:
            children = cat.list(cur_uri)
        except (NotFound, StoreError, UriError, ResolveError, OfflineMiss, AccessDenied, ConfigError):
            continue
        has_more = step_idx + 1 < len(steps)
        for child in children:
            if not child.uri.segments:
                continue
            seg = child.uri.segments[-1]
            if seg == ".provcat":
                continue
            if cat.tenant is not None and tenant_part == step_val and seg != cat.tenant:
                continue
            if has_more and child.kind != "folder":
                continue
            stack.append((str(child.uri), step_idx + 1, {**collected, step_val: seg}))

    return found, bool(stack) or hit_cap, visits, True, []


def _enumerate_scheme_roots(
    cat: Catalog,
    loaded_view: Mapping[str, Any],
    scheme_name: str,
    spec: Mapping[str, Any],
    *,
    default_org: str | None = None,
    warnings: list[str] | None = None,
    visit_budget: int | None = None,
    max_results: int = _MAX_MANIFEST_SCAN,
) -> tuple[list[tuple[str, tuple[str, ...]]], bool, int]:
    """Enumerate logical root URIs for one scheme, handling omitted parts and authority placeholders."""
    parts = list(spec.get("parts") or [])
    if not parts:
        return [], False, 0
    budget = _MAX_APPS_VISITS if visit_budget is None else visit_budget
    tenant_part = spec.get("tenant") if isinstance(spec.get("tenant"), str) else None
    rest_name = spec.get("rest") if isinstance(spec.get("rest"), str) else None
    raw_target = str(spec.get("target") or "").split("?", 1)[0]
    default_ref = spec.get("ref")
    target_resolved = (
        raw_target.replace("{ref}", default_ref)
        if raw_target and "{ref}" in raw_target and isinstance(default_ref, str) and "{" not in default_ref
        else raw_target
    )
    known_vals = _known_part_values(cat, loaded_view, scheme_name, spec, parts, tenant_part, default_org=default_org)
    static_root = _scheme_static_root(spec)

    if static_root is not None:
        found, truncated, used, ok, unresolved = _descend_physical_target(
            cat,
            scheme_name,
            parts,
            tenant_part,
            rest_name,
            static_root,
            target_resolved,
            {},
            known_vals,
            visit_budget=budget,
            max_results=max_results,
        )
        if not ok and warnings is not None:
            if unresolved:
                joined_missing = ", ".join(unresolved)
                warnings.append(
                    f"scheme '{scheme_name}': omitted part(s) {joined_missing} could not be inferred for discovery"
                )
            else:
                try:
                    st = cat.stores.get(parse(static_root).scheme)
                except UriError:  # pragma: no cover - _scheme_static_root already validates static_root
                    st = None
                if st is not None and _is_unrooted_file_store(st):
                    warnings.append(f"scheme '{scheme_name}': unrooted file store cannot be enumerated")
                elif st is None:
                    warnings.append(f"scheme '{scheme_name}': backing store for {static_root!r} is not configured")
                else:
                    warnings.append(
                        f"scheme '{scheme_name}': target {spec.get('target')!r} could not be enumerated automatically"
                    )
        return found, truncated, used

    # Authority or store-scheme placeholders (e.g. lakefs://{org}-{domain}/{ref}/{env}/{path})
    if "://" in target_resolved:
        scheme_tpl, rest_tpl = target_resolved.split("://", 1)
        auth_tpl, _, _ = rest_tpl.partition("/")
        head_names = list(dict.fromkeys(_PLACEHOLDER_RE.findall(f"{scheme_tpl}://{auth_tpl}")))
        if head_names and all(h in parts and known_vals.get(h) for h in head_names):
            all_found: list[tuple[str, tuple[str, ...]]] = []
            seen: set[str] = set()
            total_visits = 0
            truncated = False
            any_ok = False
            for combo in itertools.islice(itertools.product(*(known_vals[h] for h in head_names)), 64):
                remaining = max(0, budget - total_visits)
                remaining_results = max(0, max_results - len(all_found))
                if remaining <= 0 or remaining_results <= 0:
                    truncated = True
                    break
                fixed = dict(zip(head_names, combo, strict=True))
                concrete = target_resolved
                for k, v in fixed.items():
                    concrete = concrete.replace(f"{{{k}}}", v)
                sub_spec = {**spec, "target": concrete}
                sub_root = _scheme_static_root(sub_spec)
                if sub_root is None and "{" not in concrete and "}" not in concrete:
                    try:
                        parse(concrete)
                        sub_root = concrete
                    except UriError:
                        sub_root = None
                if sub_root is None:
                    continue
                found_sub, trunc_sub, used_sub, ok_sub, _ = _descend_physical_target(
                    cat,
                    scheme_name,
                    parts,
                    tenant_part,
                    rest_name,
                    sub_root,
                    concrete,
                    fixed,
                    known_vals,
                    visit_budget=remaining,
                    max_results=remaining_results,
                )
                total_visits += used_sub
                if trunc_sub:
                    truncated = True
                if ok_sub:
                    any_ok = True
                for item in found_sub:
                    if item[0] not in seen:
                        if len(all_found) >= max_results:  # pragma: no cover - bounded by remaining_results
                            truncated = True
                            break
                        seen.add(item[0])
                        all_found.append(item)
            if not any_ok and warnings is not None:
                warnings.append(
                    f"scheme '{scheme_name}': target {spec.get('target')!r} "
                    "could not be enumerated from known tenants or projects"
                )
            return all_found, truncated, total_visits

    if warnings is not None:
        warnings.append(
            f"scheme '{scheme_name}': target {spec.get('target')!r} "
            "has no static root and cannot be enumerated automatically"
        )
    return [], False, 0


def _discover_catalog_items(
    cat: Catalog,
    loaded_view: Mapping[str, Any],
    scheme_filter: str | None,
    *,
    default_org: str | None = None,
    warnings: list[str] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool]:
    """Discover real cataloged data objects and folders across entries, schemes and stages."""
    stages_by_uri: dict[str, list[str]] = {}
    for uri_key, stage_map in (loaded_view.get("stages") or {}).items():
        canon_stage = str(parse(uri_key).without_selector())
        stages_by_uri[canon_stage] = sorted(set(stages_by_uri.get(canon_stage, ())) | set((stage_map or {}).keys()))
    items: dict[str, dict[str, Any]] = {}
    roots: dict[str, dict[str, Any]] = {}
    visits = 0
    truncated = False

    def _record_item(uri_str: str, parent_uri: str | None) -> dict[str, Any] | None:
        """Resolve, stat and record one discovered catalog item."""
        nonlocal visits, truncated
        if len(items) >= _MAX_APPS_SCAN or visits >= _MAX_APPS_VISITS:
            truncated = True
            return None
        try:
            parsed = parse(uri_str)
            canon_uri = str(parsed.without_selector())
            if parsed.scheme in ("app", "project") or (not scheme_filter and parsed.scheme in ("experiment", "run")):
                return None
            if scheme_filter and parsed.scheme != scheme_filter:
                return None
            if canon_uri in items:
                return items[canon_uri]
            visits += 1
            res, store = _assert_safe_store(cat, canon_uri)
            entry = cat.stat(canon_uri)
        except (HTTPException, NotFound, StoreError, UriError, ResolveError, OfflineMiss, AccessDenied, ConfigError):
            return None
        name = parsed.segments[-1] if parsed.segments else parsed.authority
        item = {
            "uri": canon_uri,
            "scheme": parsed.scheme,
            "name": name,
            "parent_uri": parent_uri,
            "physical": str(res.physical),
            "kind": entry.kind,
            "size": entry.size,
            "version": entry.version,
            "store": store.name,
            "driver": store.driver,
            "read_only": _is_read_only_store(store),
            "stages": stages_by_uri.get(canon_uri, []),
        }
        items[canon_uri] = item
        return item

    def _expand_folder(folder_uri: str, scheme_name: str, source_kind: str) -> None:
        """List direct children of a catalog folder root into discovered items."""
        nonlocal visits, truncated
        roots.setdefault(
            folder_uri,
            {
                "uri": folder_uri,
                "scheme": scheme_name,
                "label": folder_uri.split("://", 1)[1],
                "kind": "folder",
                "source": source_kind,
            },
        )
        if visits >= _MAX_APPS_VISITS or len(items) >= _MAX_APPS_SCAN:
            truncated = True
            return
        visits += 1
        try:
            children = cat.list(folder_uri)
        except (NotFound, StoreError, UriError, ResolveError, OfflineMiss, AccessDenied, ConfigError):
            return
        for child in children:
            if child.uri.segments:
                seg = child.uri.segments[-1]
                if seg == ".provcat":
                    continue
                child_logical = f"{folder_uri.rstrip('/')}/{quote(seg, safe=_SAFE)}"
                _record_item(child_logical, folder_uri)

    # 1. Explicit entries
    for entry_prefix in sorted((loaded_view.get("entries") or {}).keys()):
        item = _record_item(entry_prefix, None)
        if item is not None and item["kind"] == "folder":
            _expand_folder(item["uri"], item["scheme"], "entry")

    # 2. Logical schemes (handling omitted parts and authority placeholders)
    for scheme_name, spec in sorted((loaded_view.get("schemes") or {}).items()):
        if (
            scheme_name in ("app", "project")
            or (not scheme_filter and scheme_name in ("experiment", "run"))
            or (scheme_filter and scheme_name != scheme_filter)
        ):
            continue
        if len(items) >= _MAX_APPS_SCAN or visits >= _MAX_APPS_VISITS:
            truncated = True
            break
        remaining = max(0, _MAX_APPS_VISITS - visits)
        discovered_roots, scheme_trunc, used = _enumerate_scheme_roots(
            cat,
            loaded_view,
            scheme_name,
            spec,
            default_org=default_org,
            warnings=warnings,
            visit_budget=remaining,
        )
        visits += used
        if scheme_trunc:
            truncated = True
        for candidate, collected in discovered_roots:
            if len(items) >= _MAX_APPS_SCAN or visits >= _MAX_APPS_VISITS:
                truncated = True
                break
            item = _record_item(candidate, None)
            if item is not None and item["kind"] == "folder":
                if spec.get("rest"):
                    _expand_folder(candidate, scheme_name, "scheme")
                else:
                    roots.setdefault(
                        candidate,
                        {
                            "uri": candidate,
                            "scheme": scheme_name,
                            "label": "/".join(collected),
                            "kind": "folder",
                            "source": "scheme",
                        },
                    )

    # 3. Staged URIs not already discovered
    for stage_uri in sorted(stages_by_uri):
        _record_item(stage_uri, None)

    sorted_items = sorted(items.values(), key=lambda x: (x["scheme"], x["uri"]))
    sorted_roots = sorted(roots.values(), key=lambda x: (x["scheme"], x["uri"]))
    return sorted_items, sorted_roots, truncated


def _discover_manifest_folders(
    cat: Catalog,
    loaded_view: Mapping[str, Any],
    scheme: str,
    filename: str,
    *,
    default_org: str | None = None,
    warnings: list[str] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool]:
    """Bounded recursive discovery of folders containing ``filename`` under ``scheme://``."""
    fs = cat.fs(register=False)
    items: dict[str, dict[str, Any]] = {}
    roots: dict[str, dict[str, Any]] = {}
    truncated = False
    candidate_roots: list[tuple[str, str]] = []

    def _record_folder(folder_uri: str, parent_uri: str | None) -> None:
        """Record one discovered manifest folder URI if within the scan cap."""
        nonlocal truncated
        if len(items) >= _MAX_MANIFEST_SCAN:
            truncated = True
            return
        try:
            parsed = parse(folder_uri)
            canon_folder = str(parsed.without_selector()).rstrip("/")
            if parsed.scheme != scheme or not parsed.authority or not parsed.segments:
                return
            if canon_folder in items:
                return
            file_uri = f"{canon_folder}/{filename}"
            res, store = _assert_safe_store(cat, file_uri)
        except (HTTPException, NotFound, StoreError, UriError, ResolveError, OfflineMiss, AccessDenied, ConfigError):
            return
        items[canon_folder] = {
            "uri": canon_folder,
            "file_uri": file_uri,
            "scheme": scheme,
            "name": parsed.segments[-1],
            "parent_uri": parent_uri,
            "physical": str(res.physical),
            "store": store.name,
            "driver": store.driver,
            "read_only": _is_read_only_store(store),
        }

    # 1. Explicit entries matching scheme
    for entry_key in sorted((loaded_view.get("entries") or {}).keys()):
        try:
            parsed_entry = parse(entry_key)
        except UriError:
            continue
        if parsed_entry.scheme != scheme:
            continue
        canon_entry = str(parsed_entry.without_selector()).rstrip("/")
        if canon_entry.endswith(f"/{filename}"):
            _record_folder(canon_entry[: -(len(filename) + 1)], None)
        else:
            candidate_roots.append((canon_entry, "entry"))

    # 2. Logical scheme roots respecting present parts, omitted parts, authority placeholders and tenant
    spec = (loaded_view.get("schemes") or {}).get(scheme)
    if isinstance(spec, Mapping):
        discovered_roots, scheme_trunc, _ = _enumerate_scheme_roots(
            cat,
            loaded_view,
            scheme,
            spec,
            default_org=default_org,
            warnings=warnings,
            visit_budget=_MAX_APPS_VISITS,
        )
        if scheme_trunc:
            truncated = True
        for root_uri, _ in discovered_roots:
            if len(candidate_roots) >= _MAX_MANIFEST_SCAN:
                truncated = True
                break
            candidate_roots.append((root_uri, "scheme"))

    # 3. Recursively find manifest files beneath each discovered root using CatalogFS.find()
    seen_roots: set[str] = set()
    for root_uri, source_kind in candidate_roots:
        if root_uri in seen_roots:
            continue
        if len(seen_roots) >= _MAX_MANIFEST_SCAN:
            truncated = True
            break
        seen_roots.add(root_uri)
        roots.setdefault(
            root_uri,
            {
                "uri": root_uri,
                "scheme": scheme,
                "label": root_uri.split("://", 1)[1],
                "kind": "folder",
                "source": source_kind,
            },
        )
        if len(items) >= _MAX_MANIFEST_SCAN:
            truncated = True
            break
        try:
            _assert_safe_store(cat, root_uri)
            found_paths = fs.find(root_uri, maxdepth=8)
        except (
            HTTPException,
            FileNotFoundError,
            OSError,
            NotFound,
            StoreError,
            UriError,
            ResolveError,
            OfflineMiss,
            AccessDenied,
            ConfigError,
        ):
            continue
        for raw_path in sorted(found_paths):
            if "/.provcat/" in raw_path or raw_path.endswith("/.provcat"):
                continue
            clean_path = raw_path.split("?", 1)[0].rstrip("/")
            if clean_path.endswith(f"/{filename}"):
                folder_uri = clean_path[: -(len(filename) + 1)]
                _record_folder(folder_uri, root_uri)
                if len(items) >= _MAX_MANIFEST_SCAN:
                    truncated = True
                    break

    sorted_items = sorted(items.values(), key=lambda x: x["uri"])
    sorted_roots = sorted(roots.values(), key=lambda x: x["uri"])
    return sorted_items, sorted_roots, truncated


def _list_commits_if_supported(cat: Catalog, store: Store, folder_uri: str, *, limit: int = 25) -> list[dict[str, Any]]:
    """Return folder commits when the backing store supports log(), else []."""
    if not _store_capabilities(store)["supports_log"]:
        return []
    try:
        return [c.as_dict() for c in cat.log(folder_uri, limit=limit)]
    except (NotFound, StoreError, UriError, OfflineMiss, ResolveError):
        return []


def _can_read_run_id(broker: PermissionBroker, principal: Principal, store: SqliteStore, run_id: str) -> bool:
    """Check PermissionBroker run.read across a run's canonical URI and owning experiment/project/app."""
    row = store.run(run_id)
    resources: list[str] = [run_id, f"run://{run_id}"]
    if row is not None:
        if row.get("org") and row.get("domain") and row.get("env"):
            resources.append(f"run://{row['org']}/{row['domain']}/{row['env']}/{run_id}")
        exp_id = row.get("experiment_id")
        if isinstance(exp_id, str) and exp_id.strip():
            resources.append(f"experiment://{exp_id.strip().lstrip('/')}")
        for key in ("project_uri", "app_uri"):
            val = row.get(key)
            if isinstance(val, str) and val.strip():
                resources.append(val.split("?", 1)[0].rstrip("/"))
    return all(
        broker.decide_action(ActionRequest(principal=principal, action="run.read", resource=res)).granted
        for res in dict.fromkeys(resources)
    )


def _sanitized_run_summary(store: SqliteStore, run_id: str) -> dict[str, Any] | None:
    """Return a non-secret run summary dict from SQLite without host folder paths."""
    row = store.run(run_id)
    if row is None:
        return None
    return {
        "run_id": row["run_id"],
        "status": row["status"],
        "actor": row["actor"],
        "org": row["org"],
        "domain": row["domain"],
        "env": row["env"],
        "mode": row["mode"],
        "agent_id": row["agent_id"],
        "spec_sha256": row["spec_sha256"],
        "experiment_id": row["experiment_id"],
        "experiment_pin": row["experiment_pin"],
        "project_uri": row.get("project_uri"),
        "app_uri": row.get("app_uri"),
        "profile_pin": row.get("profile_pin"),
        "started_at": row["started_at"],
        "ended_at": row["ended_at"],
    }


def _permissions_matrix(broker: PermissionBroker, resource: str, *, read_only: bool) -> dict[str, Any]:
    """Build a PermissionBroker effective-permissions block for registry detail views."""
    return {
        "resource": resource,
        "broker": broker.name,
        "read_only": read_only,
        "effective": [entry.as_dict() for entry in broker.effective_permissions(resource, ROLES, read_only=read_only)],
    }


def _model_manifest_to_dict(manifest: Any) -> dict[str, Any]:
    """Serialize a provrun.models.ModelManifest to a JSON-friendly dictionary."""
    ep = manifest.endpoint
    return {
        "uri": manifest.uri,
        "provider": manifest.provider,
        "pinned_model_id": manifest.pinned_model_id,
        "backend": manifest.backend,
        "endpoint": {
            "kind": ep.kind,
            "base_url": ep.base_url,
            "region": ep.region,
            "deployment_name": ep.deployment_name,
            "api_version": ep.api_version,
            "credential_ref": ep.credential_ref,
        },
        "limits": dict(manifest.limits),
        "pricing_usd_per_1m": dict(manifest.pricing_usd_per_1m),
        "policy": {
            "allowed_envs": list(manifest.allowed_envs),
            "data_classification_max": manifest.data_classification_max,
        },
        "allowed_envs": list(manifest.allowed_envs),
        "data_classification_max": manifest.data_classification_max,
        "pinned_uri": manifest.pinned_uri,
        "sha256": manifest.sha256,
    }


def _agent_manifest_to_dict(manifest: Any) -> dict[str, Any]:
    """Serialize a provrun.models.AgentManifest to a JSON-friendly dictionary."""
    return {
        "uri": manifest.uri,
        "model": manifest.model,
        "system_prompt": manifest.system_prompt,
        "skills": list(manifest.skills),
        "tools": list(manifest.tools),
        "output_schema": manifest.output_schema,
        "limits": dict(manifest.limits),
        "pinned_uri": manifest.pinned_uri,
        "sha256": manifest.sha256,
    }


def catalog_api_router() -> APIRouter:  # Guarded APIRouter for Phase 2 catalog, apps and lineage endpoints
    """Build the guarded /api/v1 router for provcat, app:// manifests and lineage."""
    router = api_router(tags=["catalog"])

    @router.get("/catalog/config")
    @require("catalog.read", resource="config")
    async def catalog_config(
        request: Request,
        tenant: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return configured stores, schemes, entries, stages and tenant view metadata."""
        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors():
            raw = source.raw()
            cat, loaded_view = _open_catalog(request, principal, tenant=tenant)

        stores_out = []
        for name in sorted(cat.stores):
            store = cat.stores[name]
            stores_out.append(
                {
                    "name": name,
                    "driver": store.driver,
                    "built_in": name in DEFAULT_STORES and name not in (loaded_view.get("stores") or {}),
                    "tenant": _section_owner(raw, "stores", name),
                    "options": sanitize_store_options(store.options),
                    "boundary": _store_boundary(store),
                    **_store_capabilities(store),
                }
            )

        schemes_out = [
            {
                "name": name,
                "parts": list(spec.get("parts") or []),
                "rest": spec.get("rest"),
                "target": spec.get("target"),
                "ref": spec.get("ref"),
                "tenant": spec.get("tenant"),
                "match": dict(spec.get("match") or {}),
            }
            for name, spec in sorted((loaded_view.get("schemes") or {}).items())
        ]

        entries_out = [
            {
                "prefix": prefix_key,
                "target": spec.get("target"),
                "ref": spec.get("ref"),
                "tenant": _section_owner(raw, "entries", prefix_key),
            }
            for prefix_key, spec in sorted((loaded_view.get("entries") or {}).items())
        ]

        stages_out = []
        for uri_key, mapping in sorted((loaded_view.get("stages") or {}).items()):
            owner = _section_owner(raw, "stages", uri_key)
            for stage_name, target_val in sorted((mapping or {}).items()):
                stages_out.append(
                    {
                        "uri": uri_key,
                        "stage": stage_name,
                        "target": target_val,
                        "tenant": owner,
                    }
                )

        visible_tenants = [tenant] if tenant else sorted((raw.get("tenants") or {}).keys())
        backend, display_location = _source_display(source)
        return {
            "backend": backend,
            "location": display_location,
            "writable": _is_writable_source(source),
            "tenant": loaded_view.tenant,
            "tenants": visible_tenants,
            "stores": stores_out,
            "schemes": schemes_out,
            "entries": entries_out,
            "stages": stages_out,
            "hooks": _hook_summary(cat),
            "grant_id": grant.id,
        }

    @router.get("/catalog/items")
    @require("catalog.read", resource="*")
    async def catalog_items(
        request: Request,
        scheme: str | None = Query(default=None),
        tenant: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List discovered cataloged data objects and browseable folders across configured schemes."""
        source: ConfigSource = request.app.state.catalog_source
        broker: PermissionBroker = request.app.state.broker
        warnings: list[str] = []
        with _domain_errors(source=source):
            cat, loaded_view = _open_safe_catalog(request, principal, tenant=tenant)
            raw_items, raw_roots, truncated = _discover_catalog_items(
                cat, loaded_view, scheme, default_org=principal.org, warnings=warnings
            )
        items = [
            item
            for item in raw_items
            if broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=str(item["uri"]))
            ).granted
        ]
        roots = [
            root
            for root in raw_roots
            if broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=str(root["uri"]))
            ).granted
        ]
        backend, display_location = _source_display(source)
        return {
            "backend": backend,
            "location": display_location,
            "writable": _is_writable_source(source),
            "schemes": sorted(k for k in (loaded_view.get("schemes") or {}) if k not in ("app", "project")),
            "items": items,
            "roots": roots,
            "truncated": truncated,
            "warnings": warnings,
            "grant_id": grant.id,
        }

    @router.get("/catalog/resolve")
    @require("catalog.resolve", resource=_query_uri_resource)
    async def catalog_resolve(
        request: Request,
        uri: str = Query(..., min_length=1),
        pin: bool = Query(default=False),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Resolve a logical or physical URI and return its resolution trace and optional pin."""
        with _domain_errors():
            cat, _ = _open_catalog(request, principal)
            res = cat.resolve(uri)
        store = cat.stores[res.physical.scheme]
        pinned_str: str | None = None
        pin_error: str | None = None
        if pin:
            if _is_unrooted_file_store(store):
                pin_error = "unrooted file:// stores cannot be pinned via the web API"
            else:
                with _domain_errors():
                    try:
                        pinned_str = str(cat.pin(uri))
                    except (NotFound, StoreError, UriError, OfflineMiss, ResolveError) as exc:
                        pin_error = str(exc)
        return {
            "logical": str(res.logical),
            "physical": str(res.physical),
            "via": list(res.via),
            "pinned": pinned_str,
            "pin_error": pin_error,
            "store": store.name,
            "driver": store.driver,
            **_store_capabilities(store),
            "grant_id": grant.id,
        }

    @router.get("/catalog/ls")
    @require("catalog.read", resource=_query_uri_resource)
    async def catalog_ls(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List direct child entries under a catalog folder URI."""
        with _domain_errors():
            cat, _ = _open_catalog(request, principal)
            res, _ = _assert_safe_store(cat, uri)
            entries = cat.list(uri)
        return {
            "uri": uri,
            "physical": str(res.physical),
            "entries": [
                {
                    "uri": str(entry.uri),
                    "name": entry.uri.segments[-1] if entry.uri.segments else entry.uri.authority,
                    "kind": entry.kind,
                    "size": entry.size,
                    "version": entry.version,
                }
                for entry in entries
            ],
            "grant_id": grant.id,
        }

    @router.get("/catalog/stat")
    @require("catalog.read", resource=_query_uri_resource)
    async def catalog_stat(
        request: Request,
        uri: str = Query(..., min_length=1),
        include_log: bool = Query(default=True),
        log_limit: int = Query(default=20, ge=1, le=100),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return metadata, store capabilities and optional commit log for one catalog URI."""
        with _domain_errors():
            cat, _ = _open_catalog(request, principal)
            res, store = _assert_safe_store(cat, uri)
            entry = cat.stat(uri)
        caps = _store_capabilities(store)
        commits: list[dict[str, Any]] = []
        log_error: str | None = None
        if include_log and caps["supports_log"]:
            with _domain_errors():
                try:
                    commits = [c.as_dict() for c in cat.log(uri, limit=log_limit)]
                except (NotFound, StoreError, UriError, OfflineMiss, ResolveError) as exc:
                    log_error = str(exc)
        return {
            "uri": uri,
            "physical": str(res.physical),
            "kind": entry.kind,
            "size": entry.size,
            "version": entry.version,
            "store": store.name,
            "driver": store.driver,
            "commits": commits,
            "log_error": log_error,
            **caps,
            "grant_id": grant.id,
        }

    @router.get("/catalog/cat")
    @require("catalog.read", resource=_query_uri_resource)
    async def catalog_cat(
        request: Request,
        uri: str = Query(..., min_length=1),
        max_bytes: int = Query(default=_DEFAULT_PREVIEW_BYTES, ge=1, le=_MAX_PREVIEW_BYTES),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Read a bounded byte preview of a catalog file URI."""
        with _domain_errors():
            cat, _ = _open_catalog(request, principal)
            res, _ = _assert_safe_store(cat, uri)
            with cat.open_file(uri, "rb") as handle:
                raw = handle.read(max_bytes + 1)
        truncated = len(raw) > max_bytes
        sample = raw[:max_bytes]
        digest = hashlib.sha256(sample).hexdigest()
        try:
            text: str | None = sample.decode("utf-8")
            is_text = True
            content_b64: str | None = None
        except UnicodeDecodeError:
            text = None
            is_text = False
            content_b64 = base64.b64encode(sample).decode("ascii")
        return {
            "uri": uri,
            "physical": str(res.physical),
            "bytes_read": len(sample),
            "truncated": truncated,
            "is_text": is_text,
            "text": text,
            "content_b64": content_b64,
            "sample_sha256": digest,
            "complete_sha256": None if truncated else digest,
            "grant_id": grant.id,
        }

    @router.get("/catalog/permissions")
    @require("catalog.read", resource=_permissions_resource)
    async def catalog_permissions(
        request: Request,
        uri: str = Query(default="config", min_length=1),
        kind: Literal["uri", "store", "scheme", "entry", "stage"] = Query(default="uri"),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return live broker effective permissions, active scope and policy placeholder."""
        source: ConfigSource = request.app.state.catalog_source
        broker: PermissionBroker = request.app.state.broker
        with _domain_errors():
            raw = source.raw()
            cat, _ = _open_catalog(request, principal)

        canonical = _canonical_resource(kind, uri)
        config_writable = _is_writable_source(source)
        read_only = False
        store_info: dict[str, Any] | None = None
        tenant_owner: str | None = None

        store_key = uri.removeprefix("store:")
        if kind == "store" and store_key in cat.stores:
            store = cat.stores[store_key]
            if _is_unrooted_file_store(store):
                raise HTTPException(
                    status_code=403,
                    detail="unrooted file:// stores are not accessible via the web API; configure a rooted store",
                )
            read_only = _is_read_only_store(store)
            tenant_owner = _section_owner(raw, "stores", store_key)
            store_info = {"name": store.name, "driver": store.driver, "boundary": _store_boundary(store)}
        elif kind == "uri":
            with _domain_errors():
                try:
                    res, store = _assert_safe_store(cat, uri)
                    read_only = _is_read_only_store(store)
                    store_info = {"name": store.name, "driver": store.driver, "boundary": _store_boundary(store)}
                    tenant_owner = _section_owner(raw, "stores", store.name)
                except (UriError, ResolveError, ConfigError, StoreError):
                    read_only = False
        elif kind in ("entry", "stage"):
            read_only = not config_writable
            tenant_owner = _section_owner(raw, "entries" if kind == "entry" else "stages", uri)
            with _domain_errors():
                try:
                    res = cat.resolve(uri)
                    store = cat.stores[res.physical.scheme]
                    store_info = {"name": store.name, "driver": store.driver, "boundary": _store_boundary(store)}
                except (UriError, ResolveError, ConfigError, StoreError):
                    store_info = None
        elif kind == "scheme":
            read_only = not config_writable
            scheme_cfg = (raw.get("schemes") or {}).get(uri)
            if isinstance(scheme_cfg, Mapping):
                tenant_owner = scheme_cfg.get("tenant")

        effective = [entry.as_dict() for entry in broker.effective_permissions(canonical, ROLES, read_only=read_only)]
        return {
            "resource": canonical,
            "kind": kind,
            "broker": broker.name,
            "read_only": read_only,
            "effective": effective,
            "scope": {
                "tenant": tenant_owner,
                "store": store_info,
                "hooks": _hook_summary(cat),
                "config_writable": config_writable,
            },
            "policy_rules": [],
            "policy_placeholder": (
                f"No explicit element ACL rules configured; broker uses default policy ({broker.name})."
            ),
            "grant_id": grant.id,
        }

    @router.post("/catalog/elements")
    @require("catalog.write", resource=_post_element_resource)
    async def create_catalog_element(
        payload: ElementCreatePayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Add or update a catalog config element (entry, stage, scheme, store) or upload an object."""
        if payload.kind == "object":
            if not payload.uri:
                raise HTTPException(status_code=400, detail="object upload requires uri")
            if payload.content_b64 is not None:
                try:
                    raw_bytes = base64.b64decode(payload.content_b64, validate=True)
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail=f"invalid content_b64: {exc}") from None
            elif payload.content is not None:
                raw_bytes = payload.content.encode("utf-8")
            else:
                raise HTTPException(status_code=400, detail="object upload requires content or content_b64")
            if len(raw_bytes) > _MAX_UPLOAD_BYTES:
                raise HTTPException(status_code=413, detail="object payload exceeds 2 MiB web upload limit")
            with _domain_errors():
                cat, _ = _open_catalog(request, principal)
                res, store = _assert_safe_store(cat, payload.uri)
                if _is_read_only_store(store):
                    raise HTTPException(status_code=400, detail=f"store {store.name} ({store.driver}) is read-only")
                written = cat.put(payload.uri, raw_bytes)
                entry = written[0]
            return {
                "kind": "object",
                "uri": payload.uri,
                "physical": str(res.physical),
                "size": entry.size,
                "version": entry.version,
                "sha256": hashlib.sha256(raw_bytes).hexdigest(),
                "grant_id": grant.id,
            }

        source: ConfigSource = request.app.state.catalog_source
        if not _is_writable_source(source):
            raise HTTPException(status_code=400, detail=f"catalog config {source.location} is read-only")

        _reject_interpolations(payload.model_dump(), "payload")

        if payload.kind == "entry":
            if not payload.prefix or not payload.target:
                raise HTTPException(status_code=400, detail="entry requires prefix and target")
            with request.app.state.config_lock, _domain_errors():
                updated = copy.deepcopy(source.raw())
                bucket = _target_bucket(updated, payload.tenant)
                entries = bucket.setdefault("entries", {})
                entry_val: dict[str, Any] = {"target": payload.target}
                if payload.ref:
                    entry_val["ref"] = payload.ref
                entries[payload.prefix] = entry_val
                _validate_and_save(source, updated)
            return {"kind": "entry", "prefix": payload.prefix, "grant_id": grant.id}

        if payload.kind == "stage":
            if not payload.uri or not payload.stage or not payload.target:
                raise HTTPException(status_code=400, detail="stage requires uri, stage and target")
            with request.app.state.config_lock, _domain_errors():
                updated = copy.deepcopy(source.raw())
                bucket = _target_bucket(updated, payload.tenant)
                stages = bucket.setdefault("stages", {})
                uri_stages = stages.setdefault(payload.uri, {})
                uri_stages[payload.stage] = payload.target
                _validate_and_save(source, updated)
            return {"kind": "stage", "uri": payload.uri, "stage": payload.stage, "grant_id": grant.id}

        if payload.kind == "scheme":
            if not payload.name or not payload.parts or not payload.target:
                raise HTTPException(status_code=400, detail="scheme requires name, parts and target")
            spec: dict[str, Any] = {"parts": list(payload.parts), "target": payload.target}
            if payload.rest:
                spec["rest"] = payload.rest
            if payload.ref:
                spec["ref"] = payload.ref
            if payload.tenant_part:
                spec["tenant"] = payload.tenant_part
            if payload.match:
                spec["match"] = dict(payload.match)
            with request.app.state.config_lock, _domain_errors():
                updated = copy.deepcopy(source.raw())
                updated.setdefault("schemes", {})[payload.name] = spec
                _validate_and_save(source, updated)
            return {"kind": "scheme", "name": payload.name, "grant_id": grant.id}

        # payload.kind == "store"
        if not payload.name or not payload.driver:
            raise HTTPException(status_code=400, detail="store requires name and driver")
        clean_options = _validate_web_store_options(payload.driver, payload.options)
        with request.app.state.config_lock, _domain_errors():
            updated = copy.deepcopy(source.raw())
            bucket = _target_bucket(updated, payload.tenant)
            stores = bucket.setdefault("stores", {})
            stores[payload.name] = {**clean_options, "driver": payload.driver}
            _validate_and_save(source, updated)
        return {"kind": "store", "name": payload.name, "grant_id": grant.id}

    @router.delete("/catalog/elements")
    @require("catalog.delete", resource=_delete_element_resource)
    async def delete_catalog_element(
        request: Request,
        kind: Literal["entry", "stage", "scheme", "store", "object"] = Query(...),
        uri: str = Query(..., min_length=1),
        stage: str | None = Query(default=None),
        tenant: str | None = Query(default=None),
        dry_run: bool = Query(default=False),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Delete a catalog config element (with optional dry_run preview) or a stored object."""
        if kind == "object":
            with _domain_errors():
                cat, _ = _open_catalog(request, principal)
                res, store = _assert_safe_store(cat, uri)
                if _is_read_only_store(store):
                    raise HTTPException(status_code=400, detail=f"store {store.name} ({store.driver}) is read-only")
                if dry_run:
                    return {
                        "dry_run": True,
                        "kind": "object",
                        "target": uri,
                        "affected": [str(res.physical)],
                        "grant_id": grant.id,
                    }
                cat.delete(uri)
            return {"dry_run": False, "kind": "object", "deleted": uri, "grant_id": grant.id}

        source: ConfigSource = request.app.state.catalog_source
        if not dry_run and not _is_writable_source(source):
            raise HTTPException(status_code=400, detail=f"catalog config {source.location} is read-only")

        with request.app.state.config_lock, _domain_errors():
            raw = source.raw()
            updated = copy.deepcopy(raw)
            section_map = {"entry": "entries", "stage": "stages", "scheme": "schemes", "store": "stores"}
            section = section_map[kind]
            owner = tenant if tenant is not None else _section_owner(updated, section, uri)
            if owner == "admin":
                container = updated.get("admin")
                if not isinstance(container, dict):
                    raise HTTPException(status_code=404, detail="admin section not found")
            elif owner is not None and owner != "":
                tenants_map = updated.get("tenants") or {}
                if owner not in tenants_map or not isinstance(tenants_map[owner], dict):
                    raise HTTPException(status_code=404, detail=f"tenant {owner!r} not found")
                container = tenants_map[owner]
            else:
                container = updated
            items = container.get(section) or {}

            if kind == "stage":
                if not stage:
                    raise HTTPException(status_code=400, detail="deleting a stage requires the stage query parameter")
                uri_stages = items.get(uri)
                if not isinstance(uri_stages, dict) or stage not in uri_stages:
                    raise HTTPException(status_code=404, detail=f"stage {stage!r} not found for {uri}")
                affected = [f"{uri}?at=stage:{stage}"]
                if dry_run:
                    return {"dry_run": True, "kind": kind, "target": uri, "affected": affected, "grant_id": grant.id}
                del uri_stages[stage]
                if not uri_stages:
                    del items[uri]
            else:
                if uri not in items:
                    raise HTTPException(status_code=404, detail=f"{kind} {uri!r} not found")
                affected = [uri]
                containers = _all_containers(updated)
                if kind == "entry":
                    for scope_map in containers:
                        for s_uri, s_map in (scope_map.get("stages") or {}).items():
                            if _uri_matches_prefix(s_uri, uri):
                                affected.extend(f"{s_uri}?at=stage:{s_name}" for s_name in (s_map or {}))
                elif kind == "scheme":
                    scheme_prefix = f"{uri}://"
                    for scope_map in containers:
                        affected.extend(
                            e_uri for e_uri in (scope_map.get("entries") or {}) if e_uri.startswith(scheme_prefix)
                        )
                        affected.extend(
                            s_uri for s_uri in (scope_map.get("stages") or {}) if s_uri.startswith(scheme_prefix)
                        )
                elif kind == "store":
                    store_prefix = f"{uri}://"
                    for scope_map in containers:
                        for e_uri, e_spec in (scope_map.get("entries") or {}).items():
                            if isinstance(e_spec, Mapping) and str(e_spec.get("target") or "").startswith(store_prefix):
                                affected.append(e_uri)
                if dry_run:
                    return {"dry_run": True, "kind": kind, "target": uri, "affected": affected, "grant_id": grant.id}
                del items[uri]

            _validate_and_save(source, updated)
        return {"dry_run": False, "kind": kind, "deleted": uri, "stage": stage, "grant_id": grant.id}

    @router.post("/catalog/commit")
    @require("catalog.write", resource=_body_uri_resource)
    async def catalog_commit(
        payload: CommitPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Commit a folder on a commit-capable store and return its pinned URI."""
        with _domain_errors():
            cat, _ = _open_catalog(request, principal)
            _assert_safe_store(cat, payload.uri)
            pinned = cat.commit(payload.uri, payload.message, payload.metadata or None)
        return {"uri": payload.uri, "pinned": str(pinned), "grant_id": grant.id}

    @router.post("/catalog/branch")
    @require("catalog.write", resource=_body_uri_resource)
    async def catalog_branch(
        payload: BranchPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Create a new branch on a branch-capable catalog store."""
        with _domain_errors():
            cat, _ = _open_catalog(request, principal)
            _assert_safe_store(cat, payload.uri)
            created = cat.branch(payload.uri, payload.source)
        return {"uri": payload.uri, "physical": str(created), "grant_id": grant.id}

    @router.post("/catalog/merge")
    @require("catalog.write", resource=_body_uri_resource)
    async def catalog_merge(
        payload: MergePayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Merge a source ref into the branch named by uri on a lakeFS store."""
        with _domain_errors():
            cat, _ = _open_catalog(request, principal)
            _assert_safe_store(cat, payload.uri)
            merged = cat.merge(
                payload.uri,
                payload.source,
                payload.message,
                payload.metadata or None,
                payload.strategy,
            )
        return {"uri": payload.uri, "pinned": str(merged), "grant_id": grant.id}

    @router.get("/apps")
    @require("catalog.read", resource="app://*")
    async def list_apps(
        request: Request,
        prefix: str | None = Query(default=None),
        tenant: str | None = Query(default=None),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List cataloged applications registered in provcat configuration (YAML or etcd)."""
        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors():
            records = list_config_apps(source, tenant=tenant, prefix=prefix)
        return {
            "configured": True,
            "writable": _is_writable_source(source),
            "apps": [rec.as_dict() for rec in records],
            "errors": [],
            "grant_id": grant.id,
        }

    @router.get("/apps/show")
    @require("catalog.read", resource=_query_uri_resource)
    async def show_app(
        request: Request,
        uri: str = Query(..., min_length=1),
        tenant: str | None = Query(default=None),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one cataloged application from provcat configuration."""
        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors():
            try:
                rec = read_app(source, uri, tenant=tenant)
            except ProveviError as exc:
                if "no app " in str(exc):
                    raise HTTPException(status_code=404, detail=str(exc)) from None
                raise
        return {"app": rec.as_dict(), "commits": [], "grant_id": grant.id}

    @router.post("/apps")
    @require("catalog.write", resource=_body_uri_resource)
    async def upsert_app(
        payload: AppWritePayload,
        request: Request,
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Write or update one application record in provcat configuration (YAML or etcd)."""
        source: ConfigSource = request.app.state.catalog_source
        if not _is_writable_source(source):
            _, label = _source_display(source)
            raise HTTPException(status_code=400, detail=f"catalog config {label} is read-only")
        _reject_interpolations(payload.model_dump(), "app")
        with request.app.state.config_lock, _domain_errors():
            manifest = AppManifest(
                kind=payload.kind,
                description=payload.description,
                owner=payload.owner,
                default_experiment=payload.default_experiment or None,
                canary_experiments=tuple(payload.canary_experiments),
                experiments=tuple(payload.experiments),
                agents=tuple(payload.agents),
                entrypoint=payload.entrypoint,
                supports_online=payload.supports_online,
            )
            written = write_app(source, payload.uri, manifest, tenant=payload.tenant)
        return {"app": written.as_dict(), "grant_id": grant.id}

    @router.delete("/apps")
    @require("catalog.delete", resource=_query_uri_resource)
    async def remove_app(
        request: Request,
        uri: str = Query(..., min_length=1),
        tenant: str | None = Query(default=None),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Delete one application record from provcat configuration (YAML or etcd)."""
        source: ConfigSource = request.app.state.catalog_source
        if not _is_writable_source(source):
            _, label = _source_display(source)
            raise HTTPException(status_code=400, detail=f"catalog config {label} is read-only")
        with request.app.state.config_lock, _domain_errors():
            try:
                deleted = delete_app(source, uri, tenant=tenant)
            except ProveviError as exc:
                if "no app " in str(exc):
                    raise HTTPException(status_code=404, detail=str(exc)) from None
                raise
        return {"deleted": deleted, "grant_id": grant.id}

    @router.post("/apps/tours")
    @require("catalog.write", resource=_register_tours_resource)
    async def register_tour_apps(
        request: Request,
        payload: RegisterTourAppsPayload | None = None,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Register allowlisted MahaCata tutorials and tours in provcat's apps configuration."""
        source: ConfigSource = request.app.state.catalog_source
        if not _is_writable_source(source):
            _, label = _source_display(source)
            raise HTTPException(status_code=400, detail=f"catalog config {label} is read-only")
        body = payload or RegisterTourAppsPayload()
        _reject_interpolations(body.model_dump(), "tours")
        org = body.org if body.org is not None else _default_tour_org(principal)
        if body.tour_ids is None:
            selected = list_tours()
        else:
            if not body.tour_ids:
                raise HTTPException(status_code=400, detail="tour_ids must contain at least one tour identifier")
            seen_ids: set[str] = set()
            selected = []
            for tid in body.tour_ids:
                if tid in seen_ids:
                    continue
                seen_ids.add(tid)
                entry = get_tour(tid)
                if entry is None:
                    raise HTTPException(status_code=404, detail=f"unknown tour: {tid}")
                selected.append(entry)

        broker: PermissionBroker = request.app.state.broker
        planned: list[tuple[str, AppManifest]] = []
        with _domain_errors():
            for entry in selected:
                try:
                    uri = tour_app_uri(entry, org=org, team=body.team, env=body.env)
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail=str(exc)) from None
                item_grant = broker.decide_action(
                    ActionRequest(principal=principal, action="catalog.write", resource=uri)
                )
                if not item_grant.granted:
                    raise AccessForbiddenError(item_grant)
                manifest = tour_to_app_manifest(entry, owner=principal.actor or "mahacata")
                _reject_interpolations(manifest.to_dict(), uri)
                planned.append((uri, manifest))

        with request.app.state.config_lock, _domain_errors():
            updated = copy.deepcopy(source.raw())
            registered: list[dict[str, Any]] = []
            changed = False
            for uri, manifest in planned:
                existing_owner = _section_owner(updated, "apps", uri)
                target_owner = existing_owner if body.tenant is None and existing_owner is not None else body.tenant
                bucket = _target_bucket(updated, target_owner)
                apps_map = bucket.setdefault("apps", {})
                desired = manifest.to_dict()
                if apps_map.get(uri) != desired:
                    apps_map[uri] = desired
                    changed = True
                registered.append({"uri": uri, "sha256": manifest.digest(), "tenant": target_owner, "app": desired})
            if changed:
                _validate_and_save(source, updated)
        return {
            "registered": registered,
            "count": len(registered),
            "org": org,
            "team": body.team,
            "env": body.env,
            "grant_id": grant.id,
        }

    @router.get("/projects")
    @require("catalog.read", resource=_projects_list_resource)
    async def list_projects_route(
        request: Request,
        prefix: str | None = Query(default=None),
        tenant: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List cataloged projects (including legacy apps) filtered by PermissionBroker."""
        source: ConfigSource = request.app.state.catalog_source
        broker: PermissionBroker = request.app.state.broker
        with _domain_errors():
            records = list_config_projects(source, tenant=tenant, prefix=prefix)
        allowed = [
            rec.as_dict()
            for rec in records
            if broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=rec.uri)).granted
        ]
        return {
            "configured": True,
            "writable": _is_writable_source(source),
            "projects": allowed,
            "errors": [],
            "grant_id": grant.id,
        }

    @router.get("/projects/show")
    @require("catalog.read", resource=_query_uri_resource)
    async def show_project_route(
        request: Request,
        uri: str = Query(..., min_length=1),
        tenant: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one cataloged project (or legacy app) from provcat configuration."""
        source: ConfigSource = request.app.state.catalog_source
        broker: PermissionBroker = request.app.state.broker
        with _domain_errors(source=source):
            try:
                rec = read_project(source, uri, tenant=tenant)
            except ProveviError as exc:
                if "no project " in str(exc):
                    raise HTTPException(status_code=404, detail=str(exc)) from None
                raise
        if rec.uri != _canonical_uri_str(uri):
            alt_grant = broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=rec.uri)
            )
            if not alt_grant.granted:
                raise AccessForbiddenError(alt_grant)
        return {"project": rec.as_dict(), "commits": [], "grant_id": grant.id}

    @router.post("/projects")
    @require("catalog.write", resource=_body_uri_resource)
    async def upsert_project_route(
        payload: AppWritePayload,
        request: Request,
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Write or update one project record in provcat configuration (YAML or etcd)."""
        source: ConfigSource = request.app.state.catalog_source
        if not _is_writable_source(source):
            _, label = _source_display(source)
            raise HTTPException(status_code=400, detail=f"catalog config {label} is read-only")
        _reject_interpolations(payload.model_dump(), "project")
        with request.app.state.config_lock, _domain_errors():
            manifest = ProjectManifest(
                kind=payload.kind,
                description=payload.description,
                owner=payload.owner,
                default_experiment=payload.default_experiment or None,
                canary_experiments=tuple(payload.canary_experiments),
                experiments=tuple(payload.experiments),
                agents=tuple(payload.agents),
                entrypoint=payload.entrypoint,
                supports_online=payload.supports_online,
            )
            written = write_project(source, payload.uri, manifest, tenant=payload.tenant)
        return {"project": written.as_dict(), "grant_id": grant.id}

    @router.delete("/projects")
    @require("catalog.delete", resource=_query_uri_resource)
    async def remove_project_route(
        request: Request,
        uri: str = Query(..., min_length=1),
        tenant: str | None = Query(default=None),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Delete one project record (or legacy app) from provcat configuration."""
        source: ConfigSource = request.app.state.catalog_source
        if not _is_writable_source(source):
            _, label = _source_display(source)
            raise HTTPException(status_code=400, detail=f"catalog config {label} is read-only")
        with request.app.state.config_lock, _domain_errors():
            try:
                deleted = delete_project(source, uri, tenant=tenant)
            except ProveviError as exc:
                if "no project " in str(exc):
                    raise HTTPException(status_code=404, detail=str(exc)) from None
                raise
        return {"deleted": deleted, "grant_id": grant.id}

    @router.post("/projects/tours")
    @require("catalog.write", resource=_register_project_tours_resource)
    async def register_tour_projects(
        request: Request,
        payload: RegisterTourAppsPayload | None = None,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Register allowlisted MahaCata tutorials and tours in provcat's projects configuration."""
        source: ConfigSource = request.app.state.catalog_source
        if not _is_writable_source(source):
            _, label = _source_display(source)
            raise HTTPException(status_code=400, detail=f"catalog config {label} is read-only")
        body = payload or RegisterTourAppsPayload()
        _reject_interpolations(body.model_dump(), "tours")
        org = body.org if body.org is not None else _default_tour_org(principal)
        if body.tour_ids is None:
            selected = list_tours()
        else:
            if not body.tour_ids:
                raise HTTPException(status_code=400, detail="tour_ids must contain at least one tour identifier")
            seen_ids: set[str] = set()
            selected = []
            for tid in body.tour_ids:
                if tid in seen_ids:
                    continue
                seen_ids.add(tid)
                entry = get_tour(tid)
                if entry is None:
                    raise HTTPException(status_code=404, detail=f"unknown tour: {tid}")
                selected.append(entry)

        broker: PermissionBroker = request.app.state.broker
        planned: list[tuple[str, ProjectManifest]] = []
        with _domain_errors():
            for entry in selected:
                try:
                    uri = tour_project_uri(entry, org=org, team=body.team, env=body.env)
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail=str(exc)) from None
                item_grant = broker.decide_action(
                    ActionRequest(principal=principal, action="catalog.write", resource=uri)
                )
                if not item_grant.granted:
                    raise AccessForbiddenError(item_grant)
                manifest = tour_to_project_manifest(entry, owner=principal.actor or "mahacata")
                _reject_interpolations(manifest.to_dict(), uri)
                planned.append((uri, manifest))

        with request.app.state.config_lock, _domain_errors():
            updated = copy.deepcopy(source.raw())
            registered: list[dict[str, Any]] = []
            changed = False
            for uri, manifest in planned:
                existing_owner = _section_owner(updated, "projects", uri)
                target_owner = existing_owner if body.tenant is None and existing_owner is not None else body.tenant
                bucket = _target_bucket(updated, target_owner)
                proj_map = bucket.setdefault("projects", {})
                desired = manifest.to_dict()
                if proj_map.get(uri) != desired:
                    proj_map[uri] = desired
                    changed = True
                registered.append({"uri": uri, "sha256": manifest.digest(), "tenant": target_owner, "project": desired})
            if changed:
                _validate_and_save(source, updated)
        return {
            "registered": registered,
            "count": len(registered),
            "org": org,
            "team": body.team,
            "env": body.env,
            "grant_id": grant.id,
        }

    @router.get("/projects/apps")
    @require("catalog.read", resource=_project_query_resource)
    async def list_project_apps(
        request: Request,
        project_uri: str | None = Query(default=None),
        status: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List user-facing app records from provevi_apps filtered by PermissionBroker."""
        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            return {"configured": False, "apps": [], "grant_id": grant.id}
        broker: PermissionBroker = request.app.state.broker
        with _domain_errors():
            rows = store.apps(project_uri=project_uri or None, status=status or None)
        allowed = [
            row
            for row in rows
            if broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=_canonical_uri_str(row["app_uri"]))
            ).granted
            and broker.decide_action(
                ActionRequest(
                    principal=principal, action="catalog.read", resource=_canonical_uri_str(row["project_uri"])
                )
            ).granted
        ]
        return {"configured": True, "apps": allowed, "grant_id": grant.id}

    @router.get("/projects/apps/show")
    @require("catalog.read", resource=_query_uri_resource)
    async def show_project_app(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one user-facing provevi_apps record, its bound profile (or inline redaction) and runs."""
        from provevi.profiles import _split_profile_folder_and_file

        canon_app = _strict_selectorless_uri(uri, schemes=("app",), label="uri")
        parsed_app = parse(canon_app)
        if len(parsed_app.segments) != 4:
            raise HTTPException(
                status_code=400,
                detail=f"app_uri must have 5 segments (app://org/team/env/project/app_name): {canon_app!r}",
            )
        if parsed_app.segments[-1] in _RESERVED_APP_NAMES:
            raise HTTPException(
                status_code=400,
                detail=f"app_name {parsed_app.segments[-1]!r} is a reserved tab name",
            )
        derived_proj = f"project://{parsed_app.authority}/{'/'.join(parsed_app.segments[:3])}"
        broker: PermissionBroker = request.app.state.broker
        for res_uri in (canon_app, derived_proj):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_uri))
            if not chk.granted:
                raise AccessForbiddenError(chk)

        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=503, detail="evidence store is not configured")
        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            row = store.app(canon_app)
        if row is None:
            raise HTTPException(status_code=404, detail=f"no app {canon_app!r} in evidence store")
        actual_proj = _canonical_uri_str(str(row["project_uri"]))
        if actual_proj != derived_proj:
            chk_actual = broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=actual_proj)
            )
            if not chk_actual.granted:
                raise AccessForbiddenError(chk_actual)

        project_summary: dict[str, Any] | None = None
        try:
            proj_rec = read_project(source, actual_proj)
        except (ProveviError, UriError, ConfigError):
            proj_rec = None
        if proj_rec is not None:
            if proj_rec.uri != actual_proj:
                alt_proj_grant = broker.decide_action(
                    ActionRequest(principal=principal, action="catalog.read", resource=proj_rec.uri)
                )
                if not alt_proj_grant.granted:
                    raise AccessForbiddenError(alt_proj_grant)
            project_summary = proj_rec.as_dict()

        runs_out: list[dict[str, Any]] = []
        with _domain_errors(source=source):
            for rid in reversed(store.runs_of_app(canon_app)):
                if _can_read_run_id(broker, principal, store, rid):
                    item = _sanitized_run_summary(store, rid)
                    if item is not None:
                        runs_out.append(item)

        profile_block: dict[str, Any] | None = None
        bound_prof_uri = row.get("profile_uri")
        if isinstance(bound_prof_uri, str) and bound_prof_uri.strip():
            prof_folder = bound_prof_uri.split("?", 1)[0].rstrip("/")
            prof_file = f"{prof_folder}/profile.yaml"
            prof_allowed = all(
                broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=r)).granted
                for r in (prof_folder, prof_file)
            )
            if not prof_allowed:
                profile_block = {"uri": prof_folder, "status": "redacted"}
            else:
                try:
                    cat, _ = _open_safe_catalog(request, principal)

                    def _auth_bound_node(node_uri: str) -> None:
                        """Authorize every ancestor before resolving physical store."""
                        nf, nfile = _split_profile_folder_and_file(node_uri)
                        nfile_base = f"{nf}/profile.yaml"
                        for res_u in (nf, nfile_base):
                            ng = broker.decide_action(
                                ActionRequest(principal=principal, action="catalog.read", resource=res_u)
                            )
                            if not ng.granted:
                                raise AccessForbiddenError(ng)
                        _assert_safe_store(cat, nf)
                        _assert_safe_store(cat, nfile)

                    target_read = row.get("profile_pin") or prof_folder
                    chain_res = read_profile_chain(cat, target_read, on_visit=_auth_bound_node)
                    latest_pin: str | None = None
                    try:
                        _, prof_store = _assert_safe_store(cat, prof_folder)
                        commits = _list_commits_if_supported(cat, prof_store, prof_folder, limit=1)
                        if commits and commits[0].get("id"):
                            latest_pin = f"{prof_folder}?at=commit:{commits[0]['id']}"
                        else:
                            latest_pin = cat.fs(register=False).pin(prof_folder)
                    except Exception:
                        latest_pin = None
                    pinned_val = row.get("profile_pin")
                    pin_drift = bool(pinned_val and latest_pin and pinned_val != latest_pin)
                    profile_block = {
                        "uri": prof_folder,
                        "status": "resolved",
                        "profile_pin": pinned_val,
                        "latest_pin": latest_pin,
                        "pin_drift": pin_drift,
                        "resolution": chain_res.resolution.as_dict(),
                        "warnings": list(chain_res.resolution.warnings),
                        "chain": [n.as_dict() for n in chain_res.chain],
                    }
                except AccessForbiddenError:
                    profile_block = {"uri": prof_folder, "status": "redacted"}
                except (HTTPException, ProveviError, UriError, ResolveError, StoreError, NotFound, ConfigError) as exc:
                    detail_msg = exc.detail if isinstance(exc, HTTPException) else str(exc)
                    profile_block = {
                        "uri": prof_folder,
                        "status": "error",
                        "error": _scrub_local_roots(str(detail_msg), _local_store_roots(source=source)),
                    }

        return {
            "app": row,
            "project": project_summary,
            "profile": profile_block,
            "runs": runs_out,
            "permissions": {
                "app": _permissions_matrix(broker, canon_app, read_only=False),
                "project": _permissions_matrix(broker, actual_proj, read_only=not _is_writable_source(source)),
            },
            "grant_id": grant.id,
        }

    @router.post("/projects/apps")
    @require("catalog.write", resource=_project_app_body_resource)
    async def upsert_project_app(
        payload: ProjectAppWritePayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Create or update one user-facing app record under a project in provevi_apps."""
        ro_store: SqliteStore | None = request.app.state.evidence_store
        if ro_store is None:
            raise HTTPException(status_code=503, detail="evidence store is not configured")
        canon_app = _strict_selectorless_uri(payload.app_uri, schemes=("app",), label="app_uri")
        parsed_app = parse(canon_app)
        if len(parsed_app.segments) != 4:
            raise HTTPException(
                status_code=400,
                detail=f"app_uri must have 5 segments (app://org/team/env/project/app_name): {canon_app!r}",
            )
        if parsed_app.segments[-1] in _RESERVED_APP_NAMES:
            raise HTTPException(
                status_code=400,
                detail=f"app_name {parsed_app.segments[-1]!r} is a reserved tab name",
            )
        if payload.status not in APP_STATUSES:
            raise HTTPException(
                status_code=400, detail=f"status must be one of {', '.join(APP_STATUSES)}, got {payload.status!r}"
            )
        canon_proj = _strict_selectorless_uri(payload.project_uri, schemes=("project", "app"), label="project_uri")
        broker: PermissionBroker = request.app.state.broker
        app_grant = broker.decide_action(ActionRequest(principal=principal, action="catalog.write", resource=canon_app))
        if not app_grant.granted:
            raise AccessForbiddenError(app_grant)
        proj_grant = broker.decide_action(
            ActionRequest(principal=principal, action="catalog.write", resource=canon_proj)
        )
        if not proj_grant.granted:
            raise AccessForbiddenError(proj_grant)
        prof_base: str | None = None
        if payload.profile_uri:
            prof_base = _strict_selectorless_uri(payload.profile_uri, schemes=("profile",), label="profile_uri")
            prof_grant = broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=prof_base)
            )
            if not prof_grant.granted:
                raise AccessForbiddenError(prof_grant)
        clean_profile_pin: str | None = None
        if payload.profile_pin:
            try:
                parsed_pin = parse(payload.profile_pin.strip())
            except UriError as exc:
                raise HTTPException(status_code=400, detail=f"profile_pin is not a valid URI: {exc}") from None
            if parsed_pin.scheme != "profile":
                raise HTTPException(status_code=400, detail="profile_pin must start with profile://")
            if not parsed_pin.authority or not parsed_pin.segments:
                raise HTTPException(status_code=400, detail="profile_pin must include an org and name")
            pin_base = str(parsed_pin.with_selector(None)).rstrip("/")
            if prof_base is not None and pin_base != prof_base:
                raise HTTPException(status_code=400, detail="profile_pin does not match profile_uri")
            pin_grant = broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=pin_base)
            )
            if not pin_grant.granted:
                raise AccessForbiddenError(pin_grant)
            clean_profile_pin = str(parsed_pin)
        with _domain_errors(source=request.app.state.catalog_source):
            w_store = SqliteStore(ro_store.path, create=True)
            record = w_store.upsert_app(
                app_uri=canon_app,
                project_uri=canon_proj,
                name=payload.name,
                description=payload.description,
                owner=payload.owner or principal.actor,
                profile_uri=prof_base,
                profile_pin=clean_profile_pin,
                surfaces=payload.surfaces,
                entrypoints=payload.entrypoints,
                status=payload.status,
            )
        return {"app": record, "grant_id": grant.id}

    @router.delete("/projects/apps")
    @require("catalog.delete", resource=_query_uri_resource)
    async def delete_project_app(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Delete one user-facing app record from provevi_apps."""
        ro_store: SqliteStore | None = request.app.state.evidence_store
        if ro_store is None:
            raise HTTPException(status_code=503, detail="evidence store is not configured")
        canon_app = _strict_selectorless_uri(uri, schemes=("app",), label="uri")
        parsed_app = parse(canon_app)
        broker: PermissionBroker = request.app.state.broker
        pre_checks = [canon_app]
        if len(parsed_app.segments) == 4:
            pre_checks.append(f"project://{parsed_app.authority}/{'/'.join(parsed_app.segments[:3])}")
        for res_u in pre_checks:
            del_grant = broker.decide_action(
                ActionRequest(principal=principal, action="catalog.delete", resource=res_u)
            )
            if not del_grant.granted:
                raise AccessForbiddenError(del_grant)
        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            existing = ro_store.app(canon_app)
        if existing is None:
            raise HTTPException(status_code=404, detail=f"no app {canon_app!r} in evidence store")
        actual_proj = _canonical_uri_str(existing["project_uri"])
        if actual_proj not in pre_checks:
            proj_grant = broker.decide_action(
                ActionRequest(principal=principal, action="catalog.delete", resource=actual_proj)
            )
            if not proj_grant.granted:
                raise AccessForbiddenError(proj_grant)
        with _domain_errors(source=source):
            w_store = SqliteStore(ro_store.path, create=True)
            w_store.delete_app(canon_app)
        return {"deleted": existing["app_uri"], "grant_id": grant.id}

    @router.get("/models")
    @require("catalog.read", resource=_models_list_resource)
    async def list_models_route(
        request: Request,
        provider: str | None = Query(default=None),
        env: str | None = Query(default=None),
        q: str | None = Query(default=None),
        tenant: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List registered model:// manifests with pricing, policy and broker-filtered usage stats."""
        broker: PermissionBroker = request.app.state.broker
        store: SqliteStore | None = request.app.state.evidence_store
        source: ConfigSource = request.app.state.catalog_source
        warnings: list[str] = []
        with _domain_errors(source=source):
            cat, loaded_view = _open_safe_catalog(request, principal, tenant=tenant)
            folders, roots, truncated = _discover_manifest_folders(
                cat, loaded_view, "model", "model.yaml", default_org=principal.org, warnings=warnings
            )

        fs = cat.fs(register=False)
        prov_filter = provider.strip().lower() if isinstance(provider, str) and provider.strip() else None
        env_filter = env.strip().lower() if isinstance(env, str) and env.strip() else None
        q_filter = q.strip().lower() if isinstance(q, str) and q.strip() else None
        out_models: list[dict[str, Any]] = []

        for item in folders:
            folder_uri = item["uri"]
            file_uri = item["file_uri"]
            if not all(
                broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=r)).granted
                for r in (folder_uri, file_uri)
            ):
                continue
            entry: dict[str, Any] = {
                "uri": folder_uri,
                "name": item["name"],
                "store": item["store"],
                "driver": item["driver"],
                "read_only": item["read_only"],
                "valid": False,
                "error": None,
                "provider": None,
                "pinned_model_id": None,
                "backend": None,
                "endpoint_kind": None,
                "credential_ref": None,
                "pricing_usd_per_1m": {},
                "allowed_envs": [],
                "data_classification_max": None,
                "sha256": None,
                "run_count": 0,
                "exact_run_count": 0,
                "pinned_id_run_count": 0,
                "cost_usd": 0.0,
            }
            try:
                _assert_safe_store(cat, file_uri)
                with fs.open(file_uri, "rb") as fh:
                    raw = fh.read()
                manifest = parse_model_manifest(raw, uri=folder_uri)
                entry.update(
                    {
                        "valid": True,
                        "provider": manifest.provider,
                        "pinned_model_id": manifest.pinned_model_id,
                        "backend": manifest.backend,
                        "endpoint_kind": manifest.endpoint.kind,
                        "credential_ref": manifest.endpoint.credential_ref,
                        "pricing_usd_per_1m": dict(manifest.pricing_usd_per_1m),
                        "allowed_envs": list(manifest.allowed_envs),
                        "data_classification_max": manifest.data_classification_max,
                        "sha256": manifest.sha256,
                    }
                )
            except Exception as exc:
                entry["error"] = _scrub_local_roots(str(exc), _local_store_roots(cat=cat, source=source))

            if store is not None:
                parsed_f = parse(folder_uri)
                m_org = parsed_f.authority
                m_env = parsed_f.segments[1] if len(parsed_f.segments) >= 2 else None
                run_groups = store.runs_of_model(
                    folder_uri,
                    pinned_model_id=entry["pinned_model_id"],
                    org=m_org,
                    env=m_env,
                )
                exact_ok = [rid for rid in run_groups["exact_uri"] if _can_read_run_id(broker, principal, store, rid)]
                pinned_ok = [
                    rid for rid in run_groups["pinned_model_id"] if _can_read_run_id(broker, principal, store, rid)
                ]
                usage = store.model_usage([*exact_ok, *pinned_ok])
                entry["exact_run_count"] = len(exact_ok)
                entry["pinned_id_run_count"] = len(pinned_ok)
                entry["run_count"] = len(exact_ok) + len(pinned_ok)
                entry["cost_usd"] = usage["cost_usd"]

            if prov_filter and (str(entry.get("provider") or "").lower() != prov_filter):
                continue
            if env_filter:
                envs_lower = [e.lower() for e in entry.get("allowed_envs") or []]
                if envs_lower and env_filter not in envs_lower:
                    continue
            if q_filter:
                hay = " ".join(
                    str(v or "")
                    for v in (
                        entry["uri"],
                        entry["provider"],
                        entry["pinned_model_id"],
                        entry["backend"],
                        entry["endpoint_kind"],
                    )
                ).lower()
                if q_filter not in hay:
                    continue
            out_models.append(entry)

        allowed_roots = [
            root
            for root in roots
            if broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=root["uri"])
            ).granted
        ]
        return {
            "models": out_models,
            "roots": allowed_roots,
            "truncated": truncated,
            "warnings": warnings,
            "grant_id": grant.id,
        }

    @router.get("/models/show")
    @require("catalog.read", resource=_manifest_query_resource("model", "model.yaml"))
    async def show_model_route(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one model:// manifest, commit history, permissions and broker-filtered lineage runs."""
        folder_uri, file_with_sel, file_base, parsed_folder = _parse_manifest_uri(
            uri, scheme="model", filename="model.yaml", allow_selector=True
        )
        broker: PermissionBroker = request.app.state.broker
        for res_uri in (folder_uri, file_base):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_uri))
            if not chk.granted:
                raise AccessForbiddenError(chk)

        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_safe_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, folder_store = _assert_safe_store(cat, folder_uri)
            _, file_store = _assert_safe_store(cat, file_with_sel)
            fs = cat.fs(register=False)
            try:
                with fs.open(file_with_sel, "rb") as fh:
                    raw_bytes = fh.read()
            except (FileNotFoundError, NotFound) as exc:
                raise HTTPException(
                    status_code=404,
                    detail=_scrub_local_roots(
                        f"no model manifest at {folder_uri}: {exc}", _local_store_roots(cat=cat, source=source)
                    ),
                ) from None
            try:
                pinned_uri = fs.pin(file_with_sel)
            except Exception:
                pinned_uri = file_with_sel

        raw_yaml = raw_bytes.decode("utf-8", errors="replace")
        digest = hashlib.sha256(raw_bytes).hexdigest()
        model_dict: dict[str, Any] | None = None
        valid = True
        parse_error: str | None = None
        pinned_model_id: str | None = None
        try:
            manifest = parse_model_manifest(raw_bytes, uri=folder_uri, pinned_uri=pinned_uri)
            model_dict = _model_manifest_to_dict(manifest)
            pinned_model_id = manifest.pinned_model_id
        except RunSettingError as exc:
            valid = False
            parse_error = str(exc)

        commits = _list_commits_if_supported(cat, folder_store, folder_uri)
        caps = _store_capabilities(file_store)
        writable = not caps["read_only"]

        exact_runs: list[dict[str, Any]] = []
        pinned_id_runs: list[dict[str, Any]] = []
        usage: dict[str, Any] = {
            "run_count": 0,
            "call_count": 0,
            "cost_usd": 0.0,
            "input_tokens": 0,
            "output_tokens": 0,
            "cached_tokens": 0,
        }
        store: SqliteStore | None = request.app.state.evidence_store
        if store is not None:
            m_org = parsed_folder.authority
            m_env = parsed_folder.segments[1] if len(parsed_folder.segments) >= 2 else None
            with _domain_errors(cat=cat, source=source):
                run_groups = store.runs_of_model(folder_uri, pinned_model_id=pinned_model_id, org=m_org, env=m_env)
                exact_ok = [rid for rid in run_groups["exact_uri"] if _can_read_run_id(broker, principal, store, rid)]
                pinned_ok = [
                    rid for rid in run_groups["pinned_model_id"] if _can_read_run_id(broker, principal, store, rid)
                ]
                usage = store.model_usage([*exact_ok, *pinned_ok])
                for rid in reversed(exact_ok):
                    row_s = _sanitized_run_summary(store, rid)
                    if row_s is not None:
                        exact_runs.append(row_s)
                for rid in reversed(pinned_ok):
                    row_s = _sanitized_run_summary(store, rid)
                    if row_s is not None:
                        pinned_id_runs.append(row_s)

        return {
            "uri": folder_uri,
            "pinned": pinned_uri,
            "sha256": digest,
            "valid": valid,
            "error": parse_error,
            "model": model_dict,
            "raw_yaml": raw_yaml,
            "commits": commits,
            "writable": writable,
            "capabilities": caps,
            "permissions": _permissions_matrix(broker, folder_uri, read_only=not writable),
            "runs": {"exact_uri": exact_runs, "pinned_model_id": pinned_id_runs},
            "usage": usage,
            "grant_id": grant.id,
        }

    @router.post("/models")
    @require("catalog.write", resource=_manifest_body_resource("model", "model.yaml"))
    async def write_model_route(
        payload: ModelWritePayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Validate, write and commit a model:// manifest via write_model()."""
        folder_uri, _, file_base, _ = _parse_manifest_uri(
            payload.uri, scheme="model", filename="model.yaml", allow_selector=False
        )
        broker: PermissionBroker = request.app.state.broker
        for res_uri in (folder_uri, file_base):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.write", resource=res_uri))
            if not chk.granted:
                raise AccessForbiddenError(chk)
        doc = _extract_manifest_doc(payload.spec, payload.yaml_text, "model")

        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_safe_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, folder_store = _assert_safe_store(cat, folder_uri)
            if _is_read_only_store(folder_store):
                raise HTTPException(
                    status_code=400, detail=f"store {folder_store.name} ({folder_store.driver}) is read-only"
                )
            _, file_store = _assert_safe_store(cat, file_base)
            if _is_read_only_store(file_store):
                raise HTTPException(
                    status_code=400, detail=f"store {file_store.name} ({file_store.driver}) is read-only"
                )
            pinned, digest = write_model(cat, folder_uri, doc, message=payload.message)
            with cat.fs(register=False).open(file_base, "rb") as fh:
                saved = parse_model_manifest(fh.read(), uri=folder_uri, pinned_uri=pinned)
        return {
            "uri": folder_uri,
            "pinned": pinned,
            "sha256": digest,
            "model": _model_manifest_to_dict(saved),
            "grant_id": grant.id,
        }

    @router.get("/agents/manifests")
    @require("catalog.read", resource=_agents_list_resource)
    async def list_agent_manifests_route(
        request: Request,
        q: str | None = Query(default=None),
        tenant: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List registered agent:// manifests filtered per item by PermissionBroker."""
        broker: PermissionBroker = request.app.state.broker
        source: ConfigSource = request.app.state.catalog_source
        warnings: list[str] = []
        with _domain_errors(source=source):
            cat, loaded_view = _open_safe_catalog(request, principal, tenant=tenant)
            folders, roots, truncated = _discover_manifest_folders(
                cat, loaded_view, "agent", "agent.yaml", default_org=principal.org, warnings=warnings
            )

        fs = cat.fs(register=False)
        q_filter = q.strip().lower() if isinstance(q, str) and q.strip() else None
        out_agents: list[dict[str, Any]] = []

        for item in folders:
            folder_uri = item["uri"]
            file_uri = item["file_uri"]
            if not all(
                broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=r)).granted
                for r in (folder_uri, file_uri)
            ):
                continue
            entry: dict[str, Any] = {
                "uri": folder_uri,
                "name": item["name"],
                "store": item["store"],
                "driver": item["driver"],
                "read_only": item["read_only"],
                "valid": False,
                "error": None,
                "model": None,
                "system_prompt": None,
                "skills_count": 0,
                "skills": [],
                "tools": [],
                "limits": {},
                "has_output_schema": False,
                "sha256": None,
            }
            try:
                _assert_safe_store(cat, file_uri)
                with fs.open(file_uri, "rb") as fh:
                    raw = fh.read()
                manifest = parse_agent_manifest(raw, uri=folder_uri)
                entry.update(
                    {
                        "valid": True,
                        "model": manifest.model,
                        "system_prompt": manifest.system_prompt,
                        "skills_count": len(manifest.skills),
                        "skills": list(manifest.skills),
                        "tools": list(manifest.tools),
                        "limits": dict(manifest.limits),
                        "has_output_schema": manifest.output_schema is not None,
                        "sha256": manifest.sha256,
                    }
                )
            except Exception as exc:
                entry["error"] = _scrub_local_roots(str(exc), _local_store_roots(cat=cat, source=source))

            if q_filter:
                hay = " ".join(
                    str(v or "") for v in (entry["uri"], entry["model"], " ".join(entry.get("tools") or []))
                ).lower()
                if q_filter not in hay:
                    continue
            out_agents.append(entry)

        allowed_roots = [
            root
            for root in roots
            if broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=root["uri"])
            ).granted
        ]
        return {
            "agents": out_agents,
            "roots": allowed_roots,
            "truncated": truncated,
            "warnings": warnings,
            "grant_id": grant.id,
        }

    @router.get("/agents/manifests/show")
    @require("catalog.read", resource=_manifest_query_resource("agent", "agent.yaml"))
    async def show_agent_manifest_route(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one agent:// manifest, its dependency graph (with inline redaction) and lineage runs."""
        folder_uri, file_with_sel, file_base, parsed_folder = _parse_manifest_uri(
            uri, scheme="agent", filename="agent.yaml", allow_selector=True
        )
        broker: PermissionBroker = request.app.state.broker
        for res_uri in (folder_uri, file_base):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_uri))
            if not chk.granted:
                raise AccessForbiddenError(chk)

        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_safe_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, folder_store = _assert_safe_store(cat, folder_uri)
            _, file_store = _assert_safe_store(cat, file_with_sel)
            fs = cat.fs(register=False)
            try:
                with fs.open(file_with_sel, "rb") as fh:
                    raw_bytes = fh.read()
            except (FileNotFoundError, NotFound) as exc:
                raise HTTPException(
                    status_code=404,
                    detail=_scrub_local_roots(
                        f"no agent manifest at {folder_uri}: {exc}", _local_store_roots(cat=cat, source=source)
                    ),
                ) from None
            try:
                pinned_uri = fs.pin(file_with_sel)
            except Exception:
                pinned_uri = file_with_sel

        raw_yaml = raw_bytes.decode("utf-8", errors="replace")
        digest = hashlib.sha256(raw_bytes).hexdigest()
        agent_dict: dict[str, Any] | None = None
        valid = True
        parse_error: str | None = None
        dependencies: list[dict[str, Any]] = []

        def _inspect_dep(
            raw_ref: str, *, kind: str, expected_scheme: str, manifest_file: str | None = None
        ) -> dict[str, Any]:
            """Build one dependency node with broker-first inline redaction or literal status."""
            if not raw_ref.startswith(f"{expected_scheme}://"):
                return {"value": raw_ref, "kind": kind, "status": "literal"}
            try:
                p = parse(raw_ref)
                canon_dep, check_resources = _dep_broker_resources(raw_ref, manifest_file=manifest_file)
            except UriError:
                return {"uri": raw_ref, "kind": kind, "status": "missing"}
            if not all(
                broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=r)).granted
                for r in check_resources
            ):
                return {"uri": canon_dep, "kind": kind, "status": "redacted"}
            try:
                _assert_safe_store(cat, raw_ref)
                if manifest_file and fs.isdir(raw_ref):
                    target_check = str(p.child(manifest_file))
                    _assert_safe_store(cat, target_check)
                    if not fs.exists(target_check):
                        return {"uri": raw_ref, "canonical_uri": canon_dep, "kind": kind, "status": "missing"}
                elif not fs.exists(raw_ref):
                    return {"uri": raw_ref, "canonical_uri": canon_dep, "kind": kind, "status": "missing"}
            except Exception:
                return {"uri": raw_ref, "canonical_uri": canon_dep, "kind": kind, "status": "missing"}
            return {
                "uri": raw_ref,
                "canonical_uri": canon_dep,
                "kind": kind,
                "status": "pinned" if p.selector is not None else "unpinned",
            }

        try:
            manifest = parse_agent_manifest(raw_bytes, uri=folder_uri, pinned_uri=pinned_uri)
            agent_dict = _agent_manifest_to_dict(manifest)
            dependencies.append(
                _inspect_dep(manifest.model, kind="model", expected_scheme="model", manifest_file="model.yaml")
            )
            if manifest.system_prompt:
                dependencies.append(_inspect_dep(manifest.system_prompt, kind="prompt", expected_scheme="prompt"))
            for sk in manifest.skills:
                dependencies.append(_inspect_dep(sk, kind="skill", expected_scheme="skill"))
        except RunSettingError as exc:
            valid = False
            parse_error = str(exc)

        commits = _list_commits_if_supported(cat, folder_store, folder_uri)
        caps = _store_capabilities(file_store)
        writable = not caps["read_only"]

        runs_out: list[dict[str, Any]] = []
        store: SqliteStore | None = request.app.state.evidence_store
        if store is not None:
            class_id = f"{parsed_folder.authority}/{'/'.join(parsed_folder.segments)}"
            matched_rids: set[str] = set()
            with _domain_errors(cat=cat, source=source):
                matched_rids.update(store.runs_of_agent(class_id))
                for ev_row in store._query("SELECT run_id, data FROM provevi_events WHERE type = 'run_created'"):
                    try:
                        ev_data = json.loads(ev_row["data"]) if isinstance(ev_row["data"], str) else {}
                    except ValueError:
                        continue
                    if isinstance(ev_data, dict):
                        au = ev_data.get("agent_uri")
                        ap = ev_data.get("agent_pinned")
                        if (isinstance(au, str) and au.split("?", 1)[0].rstrip("/") == folder_uri) or (
                            isinstance(ap, str) and ap.split("?", 1)[0].rstrip("/") == folder_uri
                        ):
                            matched_rids.add(str(ev_row["run_id"]))
                for rid in sorted(matched_rids, reverse=True):
                    if _can_read_run_id(broker, principal, store, rid):
                        row_s = _sanitized_run_summary(store, rid)
                        if row_s is not None:
                            runs_out.append(row_s)

        return {
            "uri": folder_uri,
            "pinned": pinned_uri,
            "sha256": digest,
            "valid": valid,
            "error": parse_error,
            "agent": agent_dict,
            "raw_yaml": raw_yaml,
            "commits": commits,
            "dependencies": dependencies,
            "runs": runs_out,
            "writable": writable,
            "capabilities": caps,
            "permissions": _permissions_matrix(broker, folder_uri, read_only=not writable),
            "grant_id": grant.id,
        }

    @router.post("/agents/manifests")
    @require("catalog.write", resource=_manifest_body_resource("agent", "agent.yaml"))
    async def write_agent_manifest_route(
        payload: AgentManifestWritePayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Validate, authorize linked URIs, write and commit an agent:// manifest via write_agent()."""
        folder_uri, _, file_base, parsed_folder = _parse_manifest_uri(
            payload.uri, scheme="agent", filename="agent.yaml", allow_selector=False
        )
        if parsed_folder.authority == "observed":
            raise HTTPException(
                status_code=400, detail="agent:// URI org 'observed' is reserved for observed SQLite agent routes"
            )
        broker: PermissionBroker = request.app.state.broker
        for res_uri in (folder_uri, file_base):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.write", resource=res_uri))
            if not chk.granted:
                raise AccessForbiddenError(chk)
        doc = _extract_manifest_doc(payload.spec, payload.yaml_text, "agent")

        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            preview_bytes = yaml.safe_dump(doc, sort_keys=False, allow_unicode=True).encode("utf-8")
            parsed_manifest = parse_agent_manifest(preview_bytes, uri=folder_uri)

        # Authorize catalog.read on every referenced model://, prompt:// and skill:// URI before resolving.
        ref_uris: list[tuple[str, str]] = []
        if parsed_manifest.model.startswith("model://"):
            ref_uris.append(("model", parsed_manifest.model))
        if parsed_manifest.system_prompt and parsed_manifest.system_prompt.startswith("prompt://"):
            ref_uris.append(("prompt", parsed_manifest.system_prompt))
        for sk in parsed_manifest.skills:
            if sk.startswith("skill://"):
                ref_uris.append(("skill", sk))
        for ref_kind, raw_ref in ref_uris:
            try:
                _, to_check = _dep_broker_resources(
                    raw_ref, manifest_file="model.yaml" if ref_kind == "model" else None
                )
            except UriError as exc:
                raise HTTPException(
                    status_code=400, detail=f"invalid {ref_kind} reference {raw_ref!r}: {exc}"
                ) from None
            for res_u in to_check:
                rg = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_u))
                if not rg.granted:
                    raise AccessForbiddenError(rg)

        with _domain_errors(source=source):
            cat, _ = _open_safe_catalog(request, principal)
        warnings: list[str] = []
        with _domain_errors(cat=cat, source=source):
            _, folder_store = _assert_safe_store(cat, folder_uri)
            if _is_read_only_store(folder_store):
                raise HTTPException(
                    status_code=400, detail=f"store {folder_store.name} ({folder_store.driver}) is read-only"
                )
            _, file_store = _assert_safe_store(cat, file_base)
            if _is_read_only_store(file_store):
                raise HTTPException(
                    status_code=400, detail=f"store {file_store.name} ({file_store.driver}) is read-only"
                )
            fs = cat.fs(register=False)
            for ref_kind, raw_ref in ref_uris:
                _assert_safe_store(cat, raw_ref)
                p_ref = parse(raw_ref)
                if p_ref.selector is None:
                    warnings.append(f"{ref_kind} reference {raw_ref} is unpinned; pin with ?at=commit:...")
                try:
                    if not fs.exists(raw_ref):
                        warnings.append(f"{ref_kind} reference {raw_ref} does not currently exist in the catalog")
                except Exception:
                    warnings.append(f"could not verify {ref_kind} reference {raw_ref}")
            pinned, digest = write_agent(cat, folder_uri, doc, message=payload.message)
            with fs.open(file_base, "rb") as fh:
                saved = parse_agent_manifest(fh.read(), uri=folder_uri, pinned_uri=pinned)
        return {
            "uri": folder_uri,
            "pinned": pinned,
            "sha256": digest,
            "agent": _agent_manifest_to_dict(saved),
            "warnings": warnings,
            "grant_id": grant.id,
        }

    @router.get("/profiles")
    @require("catalog.read", resource=_profiles_list_resource)
    async def list_profiles_route(
        request: Request,
        status: str | None = Query(default=None),
        level: str | None = Query(default=None),
        q: str | None = Query(default=None),
        tenant: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List discovered cataloged profile:// manifests with metadata and broker-filtered bound app counts."""
        broker: PermissionBroker = request.app.state.broker
        store: SqliteStore | None = request.app.state.evidence_store
        source: ConfigSource = request.app.state.catalog_source
        warnings: list[str] = []
        with _domain_errors(source=source):
            cat, loaded_view = _open_safe_catalog(request, principal, tenant=tenant)
            folders, roots, truncated = _discover_manifest_folders(
                cat, loaded_view, "profile", "profile.yaml", default_org=principal.org, warnings=warnings
            )

        fs = cat.fs(register=False)
        status_filter = status.strip().lower() if isinstance(status, str) and status.strip() else None
        level_filter = level.strip().upper() if isinstance(level, str) and level.strip() else None
        q_filter = q.strip().lower() if isinstance(q, str) and q.strip() else None
        out_profiles: list[dict[str, Any]] = []

        for item in folders:
            folder_uri = item["uri"]
            file_uri = item["file_uri"]
            checks = [folder_uri, file_uri]
            if item.get("parent_uri"):
                checks.append(str(item["parent_uri"]))
            if not all(
                broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=r)).granted
                for r in checks
            ):
                continue
            entry: dict[str, Any] = {
                "uri": folder_uri,
                "name": item["name"],
                "display_name": item["name"],
                "parent_uri": item.get("parent_uri"),
                "store": item["store"],
                "driver": item["driver"],
                "read_only": item["read_only"],
                "lifecycle_status": None,
                "parent": None,
                "override_policy": None,
                "default_level": None,
                "bound_apps_count": 0,
                "valid": False,
                "error": None,
            }
            try:
                _assert_safe_store(cat, file_uri)
                with fs.open(file_uri, "rb") as fh:
                    raw = fh.read()
                doc = yaml.safe_load(raw.decode("utf-8"))
                if not isinstance(doc, Mapping):
                    raise ProveviError("profile document must be a mapping")
                meta = doc.get("metadata") if isinstance(doc.get("metadata"), Mapping) else {}
                inh = doc.get("inheritance") if isinstance(doc.get("inheritance"), Mapping) else {}
                auth = doc.get("authority") if isinstance(doc.get("authority"), Mapping) else {}
                entry.update(
                    {
                        "valid": True,
                        "display_name": str(meta.get("display_name") or meta.get("name") or item["name"]),
                        "lifecycle_status": meta.get("lifecycle_status"),
                        "parent": inh.get("parent"),
                        "override_policy": inh.get("override_policy"),
                        "default_level": auth.get("default_level"),
                    }
                )
            except Exception as exc:
                entry["error"] = _scrub_local_roots(str(exc), _local_store_roots(cat=cat, source=source))

            if store is not None:
                bound_rows = store.apps(profile_uri=folder_uri)
                entry["bound_apps_count"] = sum(
                    1
                    for arow in bound_rows
                    if broker.decide_action(
                        ActionRequest(
                            principal=principal, action="catalog.read", resource=_canonical_uri_str(arow["app_uri"])
                        )
                    ).granted
                    and broker.decide_action(
                        ActionRequest(
                            principal=principal, action="catalog.read", resource=_canonical_uri_str(arow["project_uri"])
                        )
                    ).granted
                )

            if status_filter and str(entry.get("lifecycle_status") or "").lower() != status_filter:
                continue
            if level_filter and str(entry.get("default_level") or "").upper() != level_filter:
                continue
            if q_filter:
                hay = " ".join(
                    str(v or "")
                    for v in (
                        entry["uri"],
                        entry["display_name"],
                        entry["lifecycle_status"],
                        entry["default_level"],
                        entry["parent"],
                    )
                ).lower()
                if q_filter not in hay:
                    continue
            out_profiles.append(entry)

        allowed_roots = [
            root
            for root in roots
            if broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=root["uri"])
            ).granted
        ]
        return {
            "profiles": out_profiles,
            "roots": allowed_roots,
            "truncated": truncated,
            "warnings": warnings,
            "grant_id": grant.id,
        }

    @router.get("/profiles/show")
    @require("catalog.read", resource=_manifest_query_resource("profile", "profile.yaml"))
    async def show_profile_route(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one profile:// contract, full ancestor chain, field origins, warnings, commits and bindings."""
        from provevi.profiles import _canonical_profile_uri, _split_profile_folder_and_file

        broker: PermissionBroker = request.app.state.broker
        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            canon = _canonical_profile_uri(uri)
            folder_uri, _ = _split_profile_folder_and_file(canon)
        file_base = f"{folder_uri}/profile.yaml"
        for res_uri in (folder_uri, file_base):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_uri))
            if not chk.granted:
                raise AccessForbiddenError(chk)

        with _domain_errors(source=source):
            cat, _ = _open_safe_catalog(request, principal)

        def _authorize_profile_node(node_uri: str) -> None:
            """Check broker catalog.read BEFORE resolving store confinement on every ancestor."""
            nf, nfile = _split_profile_folder_and_file(node_uri)
            nfile_base = f"{nf}/profile.yaml"
            for res_u in (nf, nfile_base):
                ng = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_u))
                if not ng.granted:
                    raise AccessForbiddenError(ng)
            _assert_safe_store(cat, nf)
            _assert_safe_store(cat, nfile)

        with _domain_errors(cat=cat, source=source):
            try:
                chain_res = read_profile_chain(cat, canon, on_visit=_authorize_profile_node)
            except ProveviError as exc:
                if isinstance(exc.__cause__, (FileNotFoundError, NotFound)):
                    raise HTTPException(
                        status_code=404,
                        detail=_scrub_local_roots(str(exc), _local_store_roots(cat=cat, source=source)),
                    ) from None
                raise
            _, folder_store = _assert_safe_store(cat, folder_uri)
            _, file_store = _assert_safe_store(cat, file_base)

        commits = _list_commits_if_supported(cat, folder_store, folder_uri)
        caps = _store_capabilities(file_store)
        writable = not caps["read_only"]
        latest_pin: str | None = (
            f"{folder_uri}?at=commit:{commits[0]['id']}" if commits and commits[0].get("id") else None
        )

        bound_apps: list[dict[str, Any]] = []
        runs_out: list[dict[str, Any]] = []
        store: SqliteStore | None = request.app.state.evidence_store
        if store is not None:
            with _domain_errors(cat=cat, source=source):
                for arow in store.apps(profile_uri=folder_uri):
                    if (
                        broker.decide_action(
                            ActionRequest(
                                principal=principal, action="catalog.read", resource=_canonical_uri_str(arow["app_uri"])
                            )
                        ).granted
                        and broker.decide_action(
                            ActionRequest(
                                principal=principal,
                                action="catalog.read",
                                resource=_canonical_uri_str(arow["project_uri"]),
                            )
                        ).granted
                    ):
                        pinned_val = arow.get("profile_pin")
                        bound_apps.append(
                            {
                                **arow,
                                "latest_pin": latest_pin,
                                "pin_drift": bool(pinned_val and latest_pin and pinned_val != latest_pin),
                            }
                        )
                for rid in reversed(store.runs_of_profile(folder_uri)):
                    if _can_read_run_id(broker, principal, store, rid):
                        row_s = _sanitized_run_summary(store, rid)
                        if row_s is not None:
                            runs_out.append(row_s)

        return {
            "uri": folder_uri,
            "raw_doc": chain_res.raw_doc,
            "raw_yaml": chain_res.raw_yaml,
            "chain": [n.as_dict() for n in chain_res.chain],
            "resolution": chain_res.resolution.as_dict(),
            "commits": commits,
            "latest_pin": latest_pin,
            "bound_apps": bound_apps,
            "runs": runs_out,
            "writable": writable,
            "capabilities": caps,
            "permissions": _permissions_matrix(broker, folder_uri, read_only=not writable),
            "grant_id": grant.id,
        }

    @router.post("/profiles/preview")
    @require("catalog.read", resource=_manifest_body_resource("profile", "profile.yaml"))
    async def preview_profile_route(
        payload: ProfilePreviewPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Dry-run resolve a draft profile:// spec or YAML against its parent chain without writing."""
        from provevi.profiles import _canonical_profile_uri, _split_profile_folder_and_file, _validate_profile_doc

        broker: PermissionBroker = request.app.state.broker
        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            canon = _canonical_profile_uri(payload.uri)
            folder_uri, _ = _split_profile_folder_and_file(canon)
        file_base = f"{folder_uri}/profile.yaml"
        for res_uri in (folder_uri, file_base):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_uri))
            if not chk.granted:
                raise AccessForbiddenError(chk)

        doc = _extract_manifest_doc(payload.spec, payload.yaml_text, "profile")
        try:
            validated = _validate_profile_doc(doc, folder_uri)
        except ProveviError as exc:
            return {
                "valid": False,
                "error": str(exc),
                "resolved": None,
                "field_origins": {},
                "warnings": [],
                "chain": [],
                "grant_id": grant.id,
            }

        inh = validated.get("inheritance")
        parent_uri = inh.get("parent") if isinstance(inh, Mapping) else None
        if parent_uri:
            p_folder, _ = _split_profile_folder_and_file(_canonical_profile_uri(parent_uri))
            for res_uri in (p_folder, f"{p_folder}/profile.yaml"):
                pg = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_uri))
                if not pg.granted:
                    raise AccessForbiddenError(pg)
            with _domain_errors(source=source):
                cat, _ = _open_safe_catalog(request, principal)

            def _auth_preview_node(node_uri: str) -> None:
                """Check broker catalog.read before resolving store confinement on every ancestor."""
                nf, nfile = _split_profile_folder_and_file(node_uri)
                for res_u in (nf, f"{nf}/profile.yaml"):
                    ng = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_u))
                    if not ng.granted:
                        raise AccessForbiddenError(ng)
                _assert_safe_store(cat, nf)
                _assert_safe_store(cat, nfile)

            try:
                parent_chain = read_profile_chain(cat, parent_uri, on_visit=_auth_preview_node, _seen={folder_uri})
                merged = resolve_profile(validated, parent_chain.resolution.resolved, parent_uri=parent_uri)
                all_warnings = list(dict.fromkeys([*parent_chain.resolution.warnings, *merged.warnings]))
            except AccessForbiddenError:
                raise
            except (HTTPException, ProveviError, UriError, ResolveError, StoreError, NotFound, ConfigError) as exc:
                msg = exc.detail if isinstance(exc, HTTPException) else str(exc)
                return {
                    "valid": False,
                    "error": _scrub_local_roots(str(msg), _local_store_roots(cat=cat, source=source)),
                    "resolved": None,
                    "field_origins": {},
                    "warnings": [],
                    "chain": [],
                    "grant_id": grant.id,
                }
            return {
                "valid": True,
                "error": None,
                "resolved": merged.resolved,
                "field_origins": merged.field_origins,
                "warnings": all_warnings,
                "chain": [n.as_dict() for n in parent_chain.chain],
                "grant_id": grant.id,
            }

        res = resolve_profile(validated, None, parent_uri=None)
        return {
            "valid": True,
            "error": None,
            "resolved": res.resolved,
            "field_origins": res.field_origins,
            "warnings": list(res.warnings),
            "chain": [],
            "grant_id": grant.id,
        }

    @router.get("/profiles/resolve")
    @require("catalog.read", resource=_manifest_query_resource("profile", "profile.yaml"))
    async def resolve_profile_route(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Load and resolve a cataloged profile:// YAML with broker-first confinement checks per ancestor."""
        from provevi.profiles import _canonical_profile_uri, _split_profile_folder_and_file

        broker: PermissionBroker = request.app.state.broker
        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            canon = _canonical_profile_uri(uri)
            folder_uri, _ = _split_profile_folder_and_file(canon)
        for res_uri in (folder_uri, f"{folder_uri}/profile.yaml"):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_uri))
            if not chk.granted:
                raise AccessForbiddenError(chk)

        with _domain_errors(source=source):
            cat, _ = _open_safe_catalog(request, principal)

            def _authorize_profile_node(node_uri: str) -> None:
                """Verify selectorless PermissionBroker catalog.read BEFORE store confinement on every ancestor."""
                nf, nfile = _split_profile_folder_and_file(node_uri)
                for res_u in (nf, f"{nf}/profile.yaml"):
                    node_grant = broker.decide_action(
                        ActionRequest(principal=principal, action="catalog.read", resource=res_u)
                    )
                    if not node_grant.granted:
                        raise AccessForbiddenError(node_grant)
                _assert_safe_store(cat, nf)
                _assert_safe_store(cat, nfile)

            with _domain_errors(cat=cat, source=source):
                res = read_profile(cat, canon, on_visit=_authorize_profile_node)
        return {"profile": res.as_dict(), "grant_id": grant.id}

    @router.post("/profiles")
    @require("catalog.write", resource=_manifest_body_resource("profile", "profile.yaml"))
    async def write_profile_route(
        payload: ProfileWritePayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Validate (including strict parent override_policy), write and commit a profile:// YAML."""
        from provevi.profiles import _canonical_profile_uri, _split_profile_folder_and_file, _validate_profile_doc

        broker: PermissionBroker = request.app.state.broker
        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            canon = _canonical_profile_uri(payload.uri)
            if "?" in canon:
                raise HTTPException(status_code=400, detail="profile URI must not carry a ?at= selector")
            folder_uri, file_uri = _split_profile_folder_and_file(canon)
        for res_uri in (folder_uri, file_uri):
            write_grant = broker.decide_action(
                ActionRequest(principal=principal, action="catalog.write", resource=res_uri)
            )
            if not write_grant.granted:
                raise AccessForbiddenError(write_grant)

        doc = _extract_manifest_doc(payload.spec, payload.yaml_text, "profile")
        with _domain_errors(source=source):
            validated = _validate_profile_doc(doc, folder_uri)

        inh = validated.get("inheritance")
        parent_uri = inh.get("parent") if isinstance(inh, Mapping) else None
        if parent_uri:
            p_folder, _ = _split_profile_folder_and_file(_canonical_profile_uri(parent_uri))
            for res_uri in (p_folder, f"{p_folder}/profile.yaml"):
                pg = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_uri))
                if not pg.granted:
                    raise AccessForbiddenError(pg)

        with _domain_errors(source=source):
            cat, _ = _open_safe_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, store = _assert_safe_store(cat, folder_uri)
            if _is_read_only_store(store):
                raise HTTPException(status_code=400, detail=f"store {store.name} ({store.driver}) is read-only")
            _, file_store = _assert_safe_store(cat, file_uri)
            if _is_read_only_store(file_store):
                raise HTTPException(
                    status_code=400, detail=f"store {file_store.name} ({file_store.driver}) is read-only"
                )
            if parent_uri:

                def _auth_parent_node(node_uri: str) -> None:
                    """Check broker catalog.read before resolving store confinement on every ancestor."""
                    nf, nfile = _split_profile_folder_and_file(node_uri)
                    for res_u in (nf, f"{nf}/profile.yaml"):
                        ng = broker.decide_action(
                            ActionRequest(principal=principal, action="catalog.read", resource=res_u)
                        )
                        if not ng.granted:
                            raise AccessForbiddenError(ng)
                    _assert_safe_store(cat, nf)
                    _assert_safe_store(cat, nfile)

                parent_chain = read_profile_chain(cat, parent_uri, on_visit=_auth_parent_node, _seen={folder_uri})
                # Enforce parent's override_policy (e.g. strict) before writing.
                resolve_profile(validated, parent_chain.resolution.resolved, parent_uri=parent_uri)
            pinned, sha256 = write_profile(cat, folder_uri, validated, message=payload.message)
        return {"uri": folder_uri, "pinned": pinned, "sha256": sha256, "grant_id": grant.id}

    @router.get("/evidence/lineage")
    @require("evidence.read", resource=_query_uri_resource)
    async def evidence_lineage(
        request: Request,
        uri: str = Query(..., min_length=1),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List runs from the SQLite evidence store that read uri or a pinned version of it."""
        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            return {
                "uri": uri,
                "configured": False,
                "runs": [],
                "note": "No evidence database configured (set PROVUI_EVIDENCE_DB).",
                "grant_id": grant.id,
            }
        with _domain_errors():
            run_ids = store.runs_reading(uri)
            runs_out: list[dict[str, Any]] = []
            for run_id in run_ids:
                row = store.run(run_id)
                if row is None:
                    continue
                matched_inputs = [
                    {
                        "seq": inp["seq"],
                        "uri": inp["uri"],
                        "pinned": inp["pinned"],
                        "sha256": inp["sha256"],
                        "agent_path": inp["agent_path"],
                    }
                    for inp in store.inputs(run_id)
                    if inp["uri"] == uri
                    or inp["pinned"] == uri
                    or (isinstance(inp["uri"], str) and inp["uri"].startswith(uri + "?"))
                    or (isinstance(inp["pinned"], str) and inp["pinned"].startswith(uri + "?"))
                ]
                runs_out.append(
                    {
                        "run_id": row["run_id"],
                        "status": row["status"],
                        "actor": row["actor"],
                        "org": row["org"],
                        "domain": row["domain"],
                        "env": row["env"],
                        "agent_id": row["agent_id"],
                        "experiment_id": row["experiment_id"],
                        "experiment_pin": row["experiment_pin"],
                        "started_at": row["started_at"],
                        "ended_at": row["ended_at"],
                        "inputs": matched_inputs,
                    }
                )
        return {"uri": uri, "configured": True, "runs": runs_out, "grant_id": grant.id}

    return router
