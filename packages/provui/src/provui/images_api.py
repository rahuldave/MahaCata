"""Guarded API endpoints for cataloged ``image://`` container manifests.

Provides:
- ``GET /api/v1/images``: list cataloged ``image://`` manifests with origin, env, kind, and source filters.
- ``GET /api/v1/images/detail``: inspect one ``image://`` manifest, commits, stages, lineage, admission, and runs.
- ``POST /api/v1/images/register``: resolve digest or local ID, check policy, run ``admit`` hooks, and commit.
- ``POST /api/v1/images/refresh``: re-query upstream tag or local daemon and commit a new revision on change.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from provcat import (
    IMAGE_ATTESTATION_KINDS,
    IMAGE_KINDS,
    ConfigError,
    ConfigSource,
    EmptyConfig,
    ImageAttestation,
    ImageLineage,
    ImageManifest,
    ImageSource,
    NotFound,
    ProvcatError,
    canonicalize_external_image_uri,
    list_images,
    read_image,
    validate_image_uri,
    write_image,
)
from provevi import ProveviError, QueryableEvidenceStore, compile_profile_policy, read_profile_chain
from provrun.access import Grant
from provrun.cli_images import (
    _check_optional_profile,
    _extract_pinned_digest,
    _inspect_local_daemon_image,
    _preflight_profile_for_image,
    _resolve_registry_digest,
    _validate_non_root_user,
)
from provrun.code_pkg import _validate_oci_image_ref
from provrun.context import evidence_mode
from provrun.errors import ProvrunError, RunSettingError
from provrun.image_resolver import _effective_registry_host, map_ref_to_mirror, resolve_registry_host
from provrun.secrets import SecretError, SecretLease, SecretsManager, default_secrets_manager, parse_credential_ref
from pydantic import BaseModel, Field

from .broker import ActionRequest, PermissionBroker
from .catalog_api import (
    _assert_safe_store,
    _can_read_run_id,
    _domain_errors,
    _is_read_only_store,
    _list_commits_if_supported,
    _local_store_roots,
    _open_safe_catalog,
    _permissions_matrix,
    _sanitized_run_summary,
    _scrub_local_roots,
    _store_capabilities,
)
from .errors import AccessForbiddenError, ProvuiError
from .guard import api_router, current_grant, current_principal, require
from .identity import Principal
from .worker import _assert_uri_confined, _manifest_folder_and_file_uris

__all__ = ["images_api_router"]


class ImageRegisterPayload(BaseModel):
    """Request body for ``POST /api/v1/images/register``."""

    uri: str | None = None
    from_registry: str | None = None
    from_local: str | None = None
    import_external: bool = False
    org: str | None = None
    domain: str | None = None
    env: str | None = None
    mirrors: list[str] = Field(default_factory=list)
    kind: str | None = None
    user: str = "1000:1000"
    description: str = ""
    wire_protocol: str | None = None
    attestation: str | None = None
    issuer: str | None = None
    subject: str | None = None
    sbom_uri: str | None = None
    source_code: str | None = None
    dockerfile: str | None = None
    lockfile_sha256: str | None = None
    base_image: str | None = None
    credential_ref: str | None = None
    mode: str | None = None
    profile_pin: str | None = None
    message: str = "register image from provui"


class ImageRefreshPayload(BaseModel):
    """Request body for ``POST /api/v1/images/refresh``."""

    uri: str = Field(..., min_length=1)
    mode: str | None = None
    profile_pin: str | None = None
    message: str | None = None


def _strip_image_resource_slashes(raw: str) -> str:
    """Strip query selector and trailing slashes while preserving the bare ``image://`` scheme root."""
    base = raw.strip().split("?", 1)[0]
    if base.lower().rstrip("/") == "image:":
        return "image://"
    return base.rstrip("/") or "image://"


def _images_list_resource(request: Request) -> str:
    """Resolve the broker resource URI for ``GET /api/v1/images``."""
    prefix = request.query_params.get("prefix")
    if isinstance(prefix, str) and prefix.strip():
        return _strip_image_resource_slashes(prefix)
    return "image://"


def _image_query_resource(request: Request) -> str:
    """Extract and canonicalize the selectorless ``image://`` URI from the ``uri`` query param."""
    raw = request.query_params.get("uri")
    if not isinstance(raw, str) or not raw.strip():
        return "image://"
    try:
        return validate_image_uri(raw).folder_uri
    except ConfigError:
        return _strip_image_resource_slashes(raw)


async def _image_body_resource(request: Request) -> str:
    """Extract the target selectorless ``image://`` URI from a JSON POST body for ``@require``."""
    raw = await request.body()
    if not raw:
        return "image://"
    try:
        import json

        data = json.loads(raw.decode("utf-8"))
    except Exception:
        return "image://"
    if not isinstance(data, Mapping):
        return "image://"
    if data.get("import_external") and isinstance(data.get("from_registry"), str):
        org = str(data.get("org") or "").strip()
        domain = str(data.get("domain") or "").strip()
        env = str(data.get("env") or "").strip()
        if org and domain and env:
            try:
                eff_mode = evidence_mode(env, str(data.get("mode")) if data.get("mode") else None)
                canon = canonicalize_external_image_uri(
                    str(data["from_registry"]),
                    org=org,
                    domain=domain,
                    env=env,
                    mode=eff_mode,
                )
                return validate_image_uri(canon).folder_uri
            except (ConfigError, ProvrunError):
                return f"image://{org}/{domain}/{env}/ext"
    uri_val = data.get("uri")
    if isinstance(uri_val, str) and uri_val.strip():
        try:
            return validate_image_uri(uri_val).folder_uri
        except ConfigError:
            return _strip_image_resource_slashes(uri_val)
    return "image://"


def _stages_for_image(loaded_view: Any, folder_uri: str) -> dict[str, str]:
    """Return configured stage pointers (such as ``active`` or ``canary``) targeting ``folder_uri``."""
    stages_cfg = loaded_view.get("stages") if isinstance(loaded_view, Mapping) else None
    if not isinstance(stages_cfg, Mapping):
        return {}
    out: dict[str, str] = {}
    target_norm = folder_uri.rstrip("/")
    for key, mapping in stages_cfg.items():
        if not isinstance(key, str) or not isinstance(mapping, Mapping) or key.rstrip("/") != target_norm:
            continue
        for stage_name, sel in mapping.items():
            if isinstance(stage_name, str) and isinstance(sel, str):
                out[stage_name] = sel
    return out


def _assert_writable_image_stores(cat: Any, folder_uri: str, file_base: str) -> None:
    """Ensure both the image folder and ``image.yaml`` resolve to safe writable stores."""
    for target_u in (folder_uri, file_base):
        _, target_store = _assert_safe_store(cat, target_u)
        if _is_read_only_store(target_store):
            raise HTTPException(
                status_code=400,
                detail=f"store {target_store.name} ({target_store.driver}) is read-only",
            )


def _authorize_and_compile_profile(
    request: Request,
    principal: Principal,
    cat: Any,
    profile_pin: str | None,
) -> Any:
    """Authorize ``catalog.read`` and confinement on every profile hop before compiling ``ProfilePolicy``."""
    if not profile_pin:
        return None
    broker: PermissionBroker = request.app.state.broker

    def _on_hop(hop_uri: str) -> None:
        """Check broker read access and store confinement on one profile inheritance hop."""
        h_folder, h_file_sel, h_file_base = _manifest_folder_and_file_uris(hop_uri, "profile.yaml")
        for res_u in dict.fromkeys((h_folder.split("?", 1)[0].rstrip("/"), h_file_base.split("?", 1)[0].rstrip("/"))):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_u))
            if not chk.granted:
                raise AccessForbiddenError(chk)
        try:
            for c_u in dict.fromkeys((hop_uri, h_folder, h_file_sel, h_file_base)):
                _assert_uri_confined(cat, c_u)
        except ProvuiError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from None

    _on_hop(profile_pin)
    chain = read_profile_chain(cat, profile_pin, on_visit=_on_hop)
    return compile_profile_policy(chain, profile_pin=profile_pin)


_BLOCKED_WEB_SECRET_ENV_PREFIXES: tuple[str, ...] = (
    "PROVUI_",
    "PROVCAT_",
    "PROVRUN_",
    "PROVEVI_",
    "AWS_",
    "LAKEFS_",
    "AZURE_",
    "GOOGLE_",
    "ETCDCTL_",
    "OPENAI_",
    "ANTHROPIC_",
    "GEMINI_",
    "LITELLM_",
)
_BLOCKED_WEB_SECRET_ENV_NAMES: frozenset[str] = frozenset(
    {
        "GH_TOKEN",
        "GITHUB_TOKEN",
        "HF_TOKEN",
    }
)


def _normalize_web_cred_ref(ref: str) -> tuple[str, str]:
    """Normalize a credential_ref into lowercase ``(scheme, target)`` via ``parse_credential_ref``."""
    return parse_credential_ref(ref)


def _is_server_reserved_cred(scheme: str, target: str) -> bool:
    """Return True when ``(scheme, target)`` references a server-reserved environment secret."""
    if scheme != "env":
        return False
    env_name = target.strip()
    return env_name in _BLOCKED_WEB_SECRET_ENV_NAMES or any(
        env_name.startswith(pref) for pref in _BLOCKED_WEB_SECRET_ENV_PREFIXES
    )


class _AllowlistedWebSecretsManager(SecretsManager):
    """Host SecretsManager wrapper restricting web image calls to server-allowlisted registry credentials."""

    def __init__(self, inner: SecretsManager, *, allowed_refs: frozenset[tuple[str, str]]) -> None:
        self._inner = inner
        self._allowed_refs = allowed_refs

    def _is_permitted(self, ref: str) -> bool:
        """Return True only when ``ref`` is explicitly allowlisted and not server-reserved."""
        try:
            norm = _normalize_web_cred_ref(ref)
        except SecretError:
            return False
        if _is_server_reserved_cred(norm[0], norm[1]):
            return False
        return norm in self._allowed_refs

    def supports(self, ref: str) -> bool:
        """Return True when ``ref`` is allowlisted for this web call and supported by ``inner``."""
        return self._is_permitted(ref) and self._inner.supports(ref)

    def resolve(
        self,
        ref: str,
        *,
        target_env: str | None = None,
        ttl_seconds: int = 900,
    ) -> SecretLease:
        """Delegate resolution only for server-allowlisted registry credential references."""
        if not self._is_permitted(ref):
            raise SecretError(f"web API forbids resolving unauthorized secret reference {ref.strip()!r}")
        return self._inner.resolve(ref, target_env=target_env, ttl_seconds=ttl_seconds)


def _assert_web_image_manifest_credential_allowed(
    cat: Any,
    manifest: ImageManifest,
    *,
    org: str,
) -> str:
    """Verify ``manifest.source.credential_ref`` matches ``tenants.<org>.registries`` and return registry host."""
    eff_reg_host = _effective_registry_host(manifest.source)
    reg_cfg = cat.registry_config(eff_reg_host, tenant=org)
    if manifest.source.credential_ref:
        cfg_ref = reg_cfg.get("credential_ref") if isinstance(reg_cfg, Mapping) else None
        if not isinstance(cfg_ref, str) or _normalize_web_cred_ref(cfg_ref) != _normalize_web_cred_ref(
            manifest.source.credential_ref
        ):
            raise HTTPException(
                status_code=400,
                detail=(
                    f"manifest credential_ref for {manifest.uri!r} is not authorized by "
                    f"server registry config for {eff_reg_host!r}"
                ),
            )
    return eff_reg_host


def _web_image_secrets_manager(
    request: Request,
    cat: Any,
    *,
    org: str,
    registry_hosts: tuple[str, ...],
) -> SecretsManager:
    """Build an allowlisted ``SecretsManager`` scoped strictly to ``registry_hosts`` in server config."""
    sm = getattr(request.app.state, "secrets_manager", None)
    inner = sm if isinstance(sm, SecretsManager) else default_secrets_manager()
    allowed: set[tuple[str, str]] = set()
    for host in dict.fromkeys(registry_hosts):
        reg_cfg = cat.registry_config(host, tenant=org)
        if not isinstance(reg_cfg, Mapping):
            continue
        for key in ("credential_ref", "username_ref"):
            raw_ref = reg_cfg.get(key)
            if isinstance(raw_ref, str) and raw_ref.strip():
                norm = _normalize_web_cred_ref(raw_ref)
                if not _is_server_reserved_cred(norm[0], norm[1]):
                    allowed.add(norm)
    return _AllowlistedWebSecretsManager(inner, allowed_refs=frozenset(allowed))


def _prepare_web_image_secrets(
    request: Request,
    cat: Any,
    image_refs_or_uris: tuple[str, ...],
    *,
    org: str,
    mode: str,
) -> SecretsManager:
    """Validate manifest ``credential_ref`` overrides and build a host-scoped allowlisted ``SecretsManager``."""
    hosts: list[str] = []
    for item in dict.fromkeys(image_refs_or_uris):
        clean = item.strip()
        if not clean:
            continue
        if clean.startswith("image://"):
            manifest = read_image(cat, clean, mode=mode)
            if manifest.source.kind == "registry":
                eff_host = _assert_web_image_manifest_credential_allowed(cat, manifest, org=org)
                hosts.append(eff_host)
                raw_mirrors = list(manifest.source.mirrors)
                reg_cfg = cat.registry_config(eff_host, tenant=org)
                if isinstance(reg_cfg, Mapping):
                    for cfg_m in reg_cfg.get("mirrors") or ():
                        if isinstance(cfg_m, str) and cfg_m.strip() and cfg_m.strip() not in raw_mirrors:
                            raw_mirrors.append(cfg_m.strip())
                for mir in raw_mirrors:
                    mapped = map_ref_to_mirror(manifest.source.ref, mir, digest=manifest.digest)
                    hosts.append(resolve_registry_host(mapped))
        else:
            hosts.append(resolve_registry_host(clean))
    return _web_image_secrets_manager(request, cat, org=org, registry_hosts=tuple(hosts))


def _open_image_catalog(request: Request, principal: Principal, org: str | None) -> tuple[Any, Any]:
    """Open a safe catalog scoped to ``org`` when configured as a tenant, failing closed for unknown tenants."""
    source = request.app.state.catalog_source
    eff_tenant: str | None = None
    if source is not None and not isinstance(source, EmptyConfig):
        raw_cfg = source.raw()
        tenants = raw_cfg.get("tenants") if isinstance(raw_cfg, Mapping) else None
        if isinstance(tenants, Mapping) and tenants:
            if org and org in tenants:
                eff_tenant = org
            elif "systems" not in principal.roles:
                raise HTTPException(status_code=403, detail="tenant is not configured for this principal")
    return _open_safe_catalog(request, principal, tenant=eff_tenant)


def _image_to_public_dict(manifest: ImageManifest) -> dict[str, Any]:
    """Serialize one ``ImageManifest`` into a clean public JSON dictionary."""
    parsed = validate_image_uri(manifest.uri)
    return {
        "uri": manifest.uri,
        "pinned_uri": manifest.pinned_uri,
        "sha256": manifest.sha256,
        "origin": manifest.origin or parsed.origin,
        "org": parsed.org,
        "domain": parsed.domain,
        "env": parsed.env,
        "name": manifest.name,
        "kind": manifest.kind,
        "description": manifest.description,
        "digest": manifest.digest,
        "image_id": manifest.image_id,
        "platforms": list(manifest.platforms),
        "user": manifest.user,
        "wire_protocol": manifest.wire_protocol,
        "source": manifest.source.to_dict(),
        "lineage": manifest.lineage.to_dict(),
        "attestation": manifest.attestation.to_dict(),
        "admission": manifest.admission.to_dict(),
    }


def images_api_router() -> APIRouter:  # FastAPI APIRouter mounting /api/v1/images endpoints
    """Create the guarded ``/api/v1/images`` router for cataloged container images."""
    router = api_router()

    @router.get("/images")
    @require("catalog.read", resource=_images_list_resource)
    async def list_images_route(
        request: Request,
        prefix: str | None = Query(default=None),
        origin: str | None = Query(default=None),
        env: str | None = Query(default=None),
        kind: str | None = Query(default=None),
        source_kind: str | None = Query(default=None),
        q: str | None = Query(default=None),
        tenant: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List cataloged ``image://`` manifests filtered by origin, env, kind, source_kind, and RBAC."""
        broker: PermissionBroker = request.app.state.broker
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        source: ConfigSource = request.app.state.catalog_source
        orig_f = origin.strip().lower() if isinstance(origin, str) and origin.strip() else None
        env_f = env.strip().lower() if isinstance(env, str) and env.strip() else None
        kind_f = kind.strip().lower() if isinstance(kind, str) and kind.strip() else None
        src_f = source_kind.strip().lower() if isinstance(source_kind, str) and source_kind.strip() else None
        q_f = q.strip().lower() if isinstance(q, str) and q.strip() else None
        if orig_f is not None and orig_f not in ("own", "ext"):
            raise HTTPException(status_code=400, detail=f"origin must be 'own' or 'ext', got {origin!r}")
        if kind_f is not None and kind_f not in IMAGE_KINDS:
            raise HTTPException(status_code=400, detail=f"kind must be one of {IMAGE_KINDS}, got {kind!r}")
        if src_f is not None and src_f not in ("registry", "local_daemon"):
            raise HTTPException(status_code=400, detail="source_kind must be 'registry' or 'local_daemon'")

        with _domain_errors(source=source):
            cat, loaded_view = _open_safe_catalog(request, principal, tenant=tenant)
            uris = list_images(
                cat,
                prefix=prefix.strip() if isinstance(prefix, str) and prefix.strip() else None,
                tenant=tenant,
                origin=orig_f,
                env=env_f,
                kind=kind_f,
                max_depth=16,
            )

        out_items: list[dict[str, Any]] = []
        roots = _local_store_roots(cat=cat, source=source)
        for folder_uri in uris:
            parsed = validate_image_uri(folder_uri)
            if not all(
                broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=r)).granted
                for r in (parsed.folder_uri, parsed.file_uri)
            ):
                continue
            try:
                _, store_obj = _assert_safe_store(cat, parsed.file_uri)
                manifest = read_image(cat, parsed.folder_uri, mode="lenient")
            except HTTPException:
                raise
            except Exception as exc:
                entry_err: dict[str, Any] = {
                    "uri": parsed.folder_uri,
                    "origin": parsed.origin,
                    "org": parsed.org,
                    "domain": parsed.domain,
                    "env": parsed.env,
                    "name": parsed.name,
                    "valid": False,
                    "error": _scrub_local_roots(str(exc), roots),
                    "stages": _stages_for_image(loaded_view, parsed.folder_uri),
                    "run_count": 0,
                }
                if src_f is None and (not q_f or q_f in parsed.folder_uri.lower()):
                    out_items.append(entry_err)
                continue

            if src_f is not None and manifest.source.kind != src_f:
                continue
            if q_f:
                hay = " ".join(
                    str(v or "")
                    for v in (
                        manifest.uri,
                        manifest.name,
                        manifest.kind,
                        manifest.digest,
                        manifest.image_id,
                        manifest.source.ref,
                        manifest.source.registry,
                        manifest.description,
                    )
                ).lower()
                if q_f not in hay:
                    continue

            run_count = 0
            exact_count = 0
            digest_count = 0
            if store is not None:
                run_groups = store.runs_of_image(
                    parsed.folder_uri,
                    image_digest=manifest.digest,
                    org=parsed.org,
                    env=parsed.env,
                )
                exact_ok = [rid for rid in run_groups["exact_uri"] if _can_read_run_id(broker, principal, store, rid)]
                digest_ok = [
                    rid for rid in run_groups["image_digest"] if _can_read_run_id(broker, principal, store, rid)
                ]
                exact_count = len(exact_ok)
                digest_count = len(digest_ok)
                run_count = exact_count + digest_count

            item = _image_to_public_dict(manifest)
            item.update(
                {
                    "valid": True,
                    "error": None,
                    "store": store_obj.name,
                    "driver": store_obj.driver,
                    "read_only": _is_read_only_store(store_obj),
                    "stages": _stages_for_image(loaded_view, parsed.folder_uri),
                    "run_count": run_count,
                    "exact_run_count": exact_count,
                    "digest_run_count": digest_count,
                }
            )
            out_items.append(item)

        return {
            "images": out_items,
            "count": len(out_items),
            "grant_id": grant.id,
        }

    @router.get("/images/detail")
    @require("catalog.read", resource=_image_query_resource)
    async def image_detail_route(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one ``image://`` manifest with commits, stages, lineage, admission checks, and linked runs."""
        try:
            parsed = validate_image_uri(uri)
        except ConfigError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None

        broker: PermissionBroker = request.app.state.broker
        for res_u in (parsed.folder_uri, f"{parsed.folder_uri}/image.yaml"):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res_u))
            if not chk.granted:
                raise AccessForbiddenError(chk)

        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, loaded_view = _open_image_catalog(request, principal, parsed.org)
        roots = _local_store_roots(cat=cat, source=source)

        with _domain_errors(cat=cat, source=source):
            _, folder_store = _assert_safe_store(cat, parsed.folder_uri)
            _, file_store = _assert_safe_store(cat, f"{parsed.folder_uri}/image.yaml")
            try:
                manifest = read_image(cat, uri, mode="lenient")
            except (ConfigError, NotFound, FileNotFoundError) as exc:
                msg = _scrub_local_roots(str(exc), roots)
                status = (
                    404
                    if (
                        "does not exist" in str(exc).lower()
                        or "not found" in str(exc).lower()
                        or "no committed" in str(exc).lower()
                    )
                    else 400
                )
                raise HTTPException(status_code=status, detail=msg) from None

            fs = cat.fs(register=False)
            raw_base, _, sel_part = manifest.pinned_uri.partition("?at=")
            raw_base = raw_base.rstrip("/")
            file_base_u = raw_base if raw_base.endswith("/image.yaml") else f"{raw_base}/image.yaml"
            file_target = f"{file_base_u}?at={sel_part}" if sel_part else file_base_u
            raw_bytes = fs.cat_file(file_target)

        raw_yaml = raw_bytes.decode("utf-8", errors="replace")
        sha256 = manifest.sha256 or hashlib.sha256(raw_bytes).hexdigest()
        commits = _list_commits_if_supported(cat, folder_store, parsed.folder_uri)
        caps = _store_capabilities(file_store)
        writable = not caps["read_only"]
        stages = _stages_for_image(loaded_view, parsed.folder_uri)

        exact_runs: list[dict[str, Any]] = []
        digest_runs: list[dict[str, Any]] = []
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is not None:
            with _domain_errors(cat=cat, source=source):
                run_groups = store.runs_of_image(
                    parsed.folder_uri,
                    image_digest=manifest.digest,
                    org=parsed.org,
                    env=parsed.env,
                )
                for rid in reversed(run_groups["exact_uri"]):
                    if _can_read_run_id(broker, principal, store, rid):
                        row_s = _sanitized_run_summary(store, rid)
                        if row_s is not None:
                            exact_runs.append(row_s)
                for rid in reversed(run_groups["image_digest"]):
                    if _can_read_run_id(broker, principal, store, rid):
                        row_s = _sanitized_run_summary(store, rid)
                        if row_s is not None:
                            digest_runs.append(row_s)

        return {
            "uri": parsed.folder_uri,
            "pinned": manifest.pinned_uri,
            "sha256": sha256,
            "origin": parsed.origin,
            "env": parsed.env,
            "valid": True,
            "error": None,
            "image": _image_to_public_dict(manifest),
            "raw_yaml": raw_yaml,
            "commits": commits,
            "stages": stages,
            "lineage": manifest.lineage.to_dict(),
            "admission": manifest.admission.to_dict(),
            "writable": writable,
            "capabilities": caps,
            "permissions": _permissions_matrix(broker, parsed.folder_uri, read_only=not writable),
            "runs": {"exact_uri": exact_runs, "image_digest": digest_runs},
            "grant_id": grant.id,
        }

    @router.post("/images/register")
    @require("catalog.write", resource=_image_body_resource)
    async def register_image_route(
        payload: ImageRegisterPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Resolve, policy-check, admit, and commit an ``image://`` manifest."""
        if bool(payload.from_registry) == bool(payload.from_local):
            raise HTTPException(
                status_code=400,
                detail="provide exactly one of 'from_registry' or 'from_local'",
            )
        if payload.import_external:
            if not payload.from_registry:
                raise HTTPException(status_code=400, detail="'import_external' requires 'from_registry'")
            if not (payload.org and payload.domain and payload.env):
                raise HTTPException(status_code=400, detail="'import_external' requires org, domain, and env")
            try:
                eff_mode = evidence_mode(payload.env, payload.mode)
                raw_ref_in = _validate_oci_image_ref(payload.from_registry, field_name="from_registry")
                canon = canonicalize_external_image_uri(
                    raw_ref_in,
                    org=payload.org,
                    domain=payload.domain,
                    env=payload.env,
                    mode=eff_mode,
                )
                parsed_uri = validate_image_uri(canon)
            except (ConfigError, ProvrunError) as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None
        else:
            if not payload.uri or not payload.uri.strip():
                raise HTTPException(status_code=400, detail="'uri' is required when import_external is false")
            try:
                parsed_uri = validate_image_uri(payload.uri)
                if parsed_uri.selector is not None:
                    raise ConfigError(f"register requires a selectorless image:// URI, got {payload.uri!r}")
                eff_mode = evidence_mode(parsed_uri.env, payload.mode)
            except (ConfigError, ProvrunError) as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None

        broker: PermissionBroker = request.app.state.broker
        file_base = f"{parsed_uri.folder_uri}/image.yaml"
        for res_u in (parsed_uri.folder_uri, file_base):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.write", resource=res_u))
            if not chk.granted:
                raise AccessForbiddenError(chk)

        try:
            eff_user = _validate_non_root_user(payload.user)
            eff_kind = payload.kind or ("base" if parsed_uri.origin == "ext" else "worker")
            if eff_kind not in IMAGE_KINDS:
                raise ConfigError(f"kind must be one of {IMAGE_KINDS}, got {eff_kind!r}")
            eff_att_kind = payload.attestation or ("none" if parsed_uri.origin == "ext" else "mounted_source")
            if eff_att_kind not in IMAGE_ATTESTATION_KINDS:
                raise ConfigError(f"attestation must be one of {IMAGE_ATTESTATION_KINDS}, got {eff_att_kind!r}")
            lineage = ImageLineage(
                source_code=payload.source_code,
                dockerfile=payload.dockerfile,
                lockfile_sha256=payload.lockfile_sha256,
                base_image=payload.base_image,
            )
            attestation = ImageAttestation(
                kind=eff_att_kind,
                issuer=payload.issuer,
                subject=payload.subject,
                sbom_uri=payload.sbom_uri,
            )
        except (ConfigError, ProvrunError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None

        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_image_catalog(request, principal, parsed_uri.org)
        roots = _local_store_roots(cat=cat, source=source)

        with _domain_errors(cat=cat, source=source):
            _assert_writable_image_stores(cat, parsed_uri.folder_uri, file_base)
            try:
                if payload.credential_ref:
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            "credential_ref cannot be supplied via the web API; "
                            "configure tenants.<org>.registries instead"
                        ),
                    )
                policy_obj = _authorize_and_compile_profile(request, principal, cat, payload.profile_pin)
                if payload.from_local:
                    if eff_mode == "strict" or parsed_uri.env != "dev":
                        raise HTTPException(
                            status_code=400,
                            detail=(
                                f"non-dev/strict mode forbids registering local_daemon image {parsed_uri.folder_uri!r}"
                            ),
                        )
                    if payload.mirrors:
                        raise HTTPException(status_code=400, detail="mirrors cannot be combined with from_local")
                    local_ref = _validate_oci_image_ref(payload.from_local, field_name="from_local")
                    _preflight_profile_for_image(
                        cat,
                        policy_obj,
                        uri=parsed_uri.folder_uri,
                        origin=parsed_uri.origin,
                        source_kind="local_daemon",
                        ref=None,
                        mirrors=(),
                        digest=None,
                        org=parsed_uri.org,
                        env=parsed_uri.env,
                        mode=eff_mode,
                    )
                    image_id, local_digest = _inspect_local_daemon_image(local_ref, ambient_credentials_allowed=False)
                    manifest = ImageManifest(
                        kind=eff_kind,
                        name=parsed_uri.name,
                        description=payload.description,
                        digest=local_digest,
                        image_id=image_id,
                        user=eff_user,
                        wire_protocol=payload.wire_protocol,
                        source=ImageSource(kind="local_daemon", ref=local_ref, transport="local_only"),
                        lineage=lineage,
                        attestation=attestation,
                        uri=parsed_uri.folder_uri,
                        origin=parsed_uri.origin,
                    )
                else:
                    assert payload.from_registry is not None
                    raw_ref = _validate_oci_image_ref(payload.from_registry, field_name="from_registry")
                    clean_ref, pinned_digest = _extract_pinned_digest(raw_ref)
                    reg_host = resolve_registry_host(clean_ref)
                    if parsed_uri.origin == "ext" and not payload.import_external:
                        expected_ext = validate_image_uri(
                            canonicalize_external_image_uri(
                                raw_ref,
                                org=parsed_uri.org,
                                domain=parsed_uri.domain,
                                env=parsed_uri.env,
                                mode=eff_mode,
                            )
                        )
                        if expected_ext.folder_uri != parsed_uri.folder_uri:
                            raise HTTPException(
                                status_code=400,
                                detail=(
                                    f"external URI {parsed_uri.folder_uri!r} does not match "
                                    f"canonical ref URI {expected_ext.folder_uri!r}"
                                ),
                            )
                    _preflight_profile_for_image(
                        cat,
                        policy_obj,
                        uri=parsed_uri.folder_uri,
                        origin=parsed_uri.origin,
                        source_kind="registry",
                        ref=clean_ref,
                        mirrors=tuple(payload.mirrors),
                        digest=pinned_digest,
                        org=parsed_uri.org,
                        env=parsed_uri.env,
                        mode=eff_mode,
                    )
                    sm = _web_image_secrets_manager(request, cat, org=parsed_uri.org, registry_hosts=(reg_host,))
                    digest = pinned_digest or _resolve_registry_digest(
                        cat,
                        raw_ref,
                        org=parsed_uri.org,
                        env=parsed_uri.env,
                        mode=eff_mode,
                        credential_ref=None,
                        policy=policy_obj,
                        secrets_manager=sm,
                        ambient_credentials_allowed=False,
                    )
                    manifest = ImageManifest(
                        kind=eff_kind,
                        name=parsed_uri.name,
                        description=payload.description,
                        digest=digest,
                        user=eff_user,
                        wire_protocol=payload.wire_protocol,
                        source=ImageSource(
                            kind="registry",
                            ref=clean_ref,
                            registry=reg_host,
                            mirrors=tuple(payload.mirrors),
                            credential_ref=None,
                        ),
                        lineage=lineage,
                        attestation=attestation,
                        uri=parsed_uri.folder_uri,
                        origin=parsed_uri.origin,
                    )
                    _effective_registry_host(manifest.source)
                _check_optional_profile(
                    cat, policy_obj, manifest, org=parsed_uri.org, env=parsed_uri.env, mode=eff_mode
                )
                pinned, sha = write_image(
                    cat,
                    parsed_uri.folder_uri,
                    manifest,
                    message=payload.message,
                    mode=eff_mode,
                    policy=policy_obj,
                )
                saved = read_image(cat, pinned, mode="lenient")
            except HTTPException:
                raise
            except (ProvrunError, ProveviError, ProvcatError) as exc:
                raise HTTPException(status_code=400, detail=_scrub_local_roots(str(exc), roots)) from None

        return {
            "uri": parsed_uri.folder_uri,
            "pinned": pinned,
            "sha256": sha,
            "digest": saved.digest,
            "image_id": saved.image_id,
            "image": _image_to_public_dict(saved),
            "grant_id": grant.id,
        }

    @router.post("/images/refresh")
    @require("catalog.write", resource=_image_body_resource)
    async def refresh_image_route(
        payload: ImageRefreshPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Re-query upstream tag or local daemon for an ``image://`` manifest and commit on digest change."""
        try:
            parsed_uri = validate_image_uri(payload.uri)
            if parsed_uri.selector is not None:
                raise ConfigError(f"refresh requires a selectorless image:// URI, got {payload.uri!r}")
            eff_mode = evidence_mode(parsed_uri.env, payload.mode)
        except (ConfigError, ProvrunError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None

        broker: PermissionBroker = request.app.state.broker
        file_base = f"{parsed_uri.folder_uri}/image.yaml"
        for res_u in (parsed_uri.folder_uri, file_base):
            chk = broker.decide_action(ActionRequest(principal=principal, action="catalog.write", resource=res_u))
            if not chk.granted:
                raise AccessForbiddenError(chk)

        source: ConfigSource = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_image_catalog(request, principal, parsed_uri.org)
        roots = _local_store_roots(cat=cat, source=source)

        with _domain_errors(cat=cat, source=source):
            _assert_writable_image_stores(cat, parsed_uri.folder_uri, file_base)
            try:
                policy_obj = _authorize_and_compile_profile(request, principal, cat, payload.profile_pin)
                existing = read_image(cat, parsed_uri.folder_uri, mode=eff_mode)
                _validate_non_root_user(existing.user)
                _check_optional_profile(
                    cat, policy_obj, existing, org=parsed_uri.org, env=parsed_uri.env, mode=eff_mode
                )
                if existing.source.kind == "local_daemon":
                    if eff_mode == "strict" or parsed_uri.env != "dev":
                        raise HTTPException(
                            status_code=400,
                            detail=(
                                f"non-dev/strict mode forbids refreshing local_daemon image {parsed_uri.folder_uri!r}"
                            ),
                        )
                    new_id, new_digest = _inspect_local_daemon_image(
                        existing.source.ref, ambient_credentials_allowed=False
                    )
                    changed = (new_id != existing.image_id) or (
                        new_digest is not None and new_digest != existing.digest
                    )
                    updated = replace(existing, image_id=new_id, digest=new_digest or existing.digest)
                else:
                    last_seg = existing.source.ref.split("@", 1)[0].rsplit("/", 1)[-1]
                    if existing.name == "_digest" or ":" not in last_seg:
                        raise RunSettingError(
                            f"cannot refresh digest-only untagged image {parsed_uri.folder_uri!r} "
                            f"(source.ref={existing.source.ref!r}); register or import a tagged ref instead"
                        )
                    eff_reg_host = _assert_web_image_manifest_credential_allowed(cat, existing, org=parsed_uri.org)
                    sm = _web_image_secrets_manager(request, cat, org=parsed_uri.org, registry_hosts=(eff_reg_host,))
                    _preflight_profile_for_image(
                        cat,
                        policy_obj,
                        uri=existing.uri,
                        origin=existing.origin,
                        source_kind="registry",
                        ref=existing.source.ref,
                        mirrors=existing.source.mirrors,
                        digest=None,
                        org=parsed_uri.org,
                        env=parsed_uri.env,
                        mode=eff_mode,
                    )
                    new_digest = _resolve_registry_digest(
                        cat,
                        existing.source.ref,
                        org=parsed_uri.org,
                        env=parsed_uri.env,
                        mode=eff_mode,
                        credential_ref=existing.source.credential_ref,
                        policy=policy_obj,
                        secrets_manager=sm,
                        ambient_credentials_allowed=False,
                    )
                    changed = new_digest != existing.digest
                    updated = replace(existing, digest=new_digest)

                if not changed:
                    return {
                        "uri": existing.uri,
                        "pinned": existing.pinned_uri,
                        "sha256": existing.sha256,
                        "digest": existing.digest,
                        "image_id": existing.image_id,
                        "changed": False,
                        "image": _image_to_public_dict(existing),
                        "grant_id": grant.id,
                    }

                _check_optional_profile(cat, policy_obj, updated, org=parsed_uri.org, env=parsed_uri.env, mode=eff_mode)
                pinned, sha = write_image(
                    cat,
                    parsed_uri.folder_uri,
                    updated,
                    message=payload.message or f"refresh image {parsed_uri.folder_uri}",
                    mode=eff_mode,
                    policy=policy_obj,
                )
                saved = read_image(cat, pinned, mode="lenient")
            except HTTPException:
                raise
            except (ProvrunError, ProveviError, ProvcatError) as exc:
                raise HTTPException(status_code=400, detail=_scrub_local_roots(str(exc), roots)) from None

        return {
            "uri": parsed_uri.folder_uri,
            "pinned": pinned,
            "sha256": sha,
            "digest": saved.digest,
            "image_id": saved.image_id,
            "changed": True,
            "image": _image_to_public_dict(saved),
            "grant_id": grant.id,
        }

    return router
