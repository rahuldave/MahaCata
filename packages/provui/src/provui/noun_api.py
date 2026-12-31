"""Guarded API endpoints for Projects, Experiments and Runs in provui."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from provcat import ConfigError, EmptyConfig, NotFound, OfflineMiss, ResolveError, StoreError, UriError, parse
from provcat.hooks import AccessDenied
from provevi import (
    EvidenceEvent,
    Experiment,
    ProveviError,
    QueryableEvidenceStore,
    read_experiment,
    shown_at,
)
from provevi.projects import _canonical_project_uri
from provrun.access import Grant

from .broker import ActionRequest, PermissionBroker
from .catalog_api import (
    _canonical_uri_str,
    _discover_manifest_folders,
    _domain_errors,
    _open_safe_catalog,
)
from .errors import AccessForbiddenError
from .guard import api_router, current_grant, current_principal, from_path, require
from .identity import Principal
from .web_guard import authorize_run_resources, can_access_run

__all__ = ["noun_api_router"]

_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_SAFE_EXP_PREFIX = "experiment://"


def _validate_run_id(run_id: str) -> str:
    """Ensure run_id contains only safe identifier characters with no path separators."""
    if not _RUN_ID_RE.match(run_id) or ".." in run_id:
        raise HTTPException(status_code=400, detail=f"invalid run ID: {run_id!r}")
    return run_id


def _validate_session_id(session_id: str) -> str:
    """Ensure session_id contains only safe identifier characters with no path separators."""
    if not isinstance(session_id, str) or not _SESSION_ID_RE.fullmatch(session_id) or ".." in session_id:
        raise HTTPException(status_code=400, detail=f"invalid session ID: {session_id!r}")
    return session_id


def _validate_surface(surface: str) -> str:
    """Return a trimmed non-empty surface label without control characters."""
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in surface):
        raise HTTPException(status_code=400, detail=f"invalid surface: {surface!r}")
    clean = surface.strip()
    if not clean:
        raise HTTPException(status_code=400, detail="surface must be a non-empty string")
    if len(clean) > 128:
        raise HTTPException(status_code=400, detail=f"invalid surface: {surface!r}")
    return clean


def _sanitize_run_row(row: dict[str, Any]) -> dict[str, Any]:
    """Return a JSON-safe run summary without leaking host filesystem folder paths."""
    params = row.get("params") or {}
    return {
        "run_id": row["run_id"],
        "run_kind": row.get("run_kind") or "agent",
        "status": row.get("status"),
        "actor": row.get("actor"),
        "org": row.get("org"),
        "domain": row.get("domain"),
        "env": row.get("env"),
        "mode": row.get("mode"),
        "project_uri": row.get("project_uri"),
        "project_sha256": row.get("project_sha256"),
        "app_uri": row.get("app_uri"),
        "app_sha256": row.get("app_sha256"),
        "profile_pin": row.get("profile_pin"),
        "agent_id": row.get("agent_id"),
        "spec_sha256": row.get("spec_sha256"),
        "experiment_id": row.get("experiment_id"),
        "experiment_pin": row.get("experiment_pin"),
        "experiment_sha256": row.get("experiment_sha256"),
        "parent_run": row.get("parent_run"),
        "session_id": row.get("session_id"),
        "surface": row.get("surface"),
        "execution_id": row.get("execution_id"),
        "started_at": row.get("started_at"),
        "ended_at": row.get("ended_at"),
        "pinned_bundle": row.get("pinned_bundle"),
        "model": params.get("model"),
        "backend": params.get("backend"),
        "agent": params.get("agent"),
    }


def _compatibility_basis(experiments: list[dict[str, Any]]) -> str:
    """Describe why a set of experiments is compatible for comparison."""
    if len(experiments) <= 1:
        return "same_experiment"
    projects = {e.get("project") for e in experiments}
    apps = {e.get("app") for e in experiments}
    types = {e.get("type") for e in experiments}
    same_project = len(projects) == 1 and next(iter(projects)) is not None
    same_app = len(apps) == 1 and next(iter(apps)) is not None
    if same_project and same_app and next(iter(apps)) == next(iter(projects)):
        same_app = False
    same_type = len(types) == 1 and next(iter(types)) is not None
    if (same_app or same_project) and same_type:
        return "same_app_and_type" if same_app else "same_project_and_type"
    if same_app or same_project:
        return "same_app" if same_app else "same_project"
    if same_type:
        return "same_type"
    return "pairwise_compatible"


def _normalize_exp_uri(uri: str) -> str:
    """Normalize an experiment URI or bare experiment ID into canonical experiment:// form."""
    clean = uri.split("?", 1)[0].strip().rstrip("/")
    if not clean:
        raise HTTPException(status_code=400, detail="experiment URI must not be empty")
    if not clean.startswith(_SAFE_EXP_PREFIX):
        clean = f"{_SAFE_EXP_PREFIX}{clean}"
    try:
        parsed = parse(clean)
    except UriError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    return str(parsed)


def _canonical_app_instance_uri(uri: str) -> str:
    """Validate and canonicalize a 5-segment user-facing ``app://`` URI with no selector."""
    if not isinstance(uri, str) or not uri.startswith("app://"):
        raise ProveviError(f"{uri!r} is not an app URI, which starts with app://")
    try:
        parsed = parse(uri)
    except UriError as exc:
        raise ProveviError(f"{uri!r} is not a valid app URI: {exc}") from exc
    if parsed.selector is not None:
        raise ProveviError(f"{uri}: app URIs must not carry a ?at= selector")
    if not parsed.authority or len(parsed.segments) != 4:
        raise ProveviError(f"{uri}: an app URI must be app://org/domain/env/project/app_name")
    return str(parsed)


def _project_uri_resource(request: Request) -> str:
    """Extract and canonicalize a project:// URI query parameter for @require."""
    raw = request.query_params.get("uri")
    if not raw or not raw.strip():
        return "*"
    try:
        return _canonical_project_uri(raw)
    except ProveviError:
        return _canonical_uri_str(raw.strip())


def _exp_uri_resource(request: Request) -> str:
    """Extract and canonicalize an experiment:// URI query parameter for @require broker checks."""
    raw = request.query_params.get("uri")
    if not raw:
        return "*"
    clean = raw.split("?", 1)[0].strip().rstrip("/")
    if not clean:
        return "*"
    if not clean.startswith(_SAFE_EXP_PREFIX):
        clean = f"{_SAFE_EXP_PREFIX}{clean}"
    return _canonical_uri_str(clean)


def _load_sanitized_runs(store: QueryableEvidenceStore, run_ids: Iterable[str]) -> list[dict[str, Any]]:
    """Load and sanitize run rows, skipping any run ID absent from the runs table."""
    out: list[dict[str, Any]] = []
    for rid in run_ids:
        row = store.run(rid)
        if row is not None:
            out.append(_sanitize_run_row(row))
    return out


def _visible_first_run(
    raw_first_run: Any,
    *,
    broker: PermissionBroker,
    principal: Principal,
    store: QueryableEvidenceStore,
) -> str | None:
    """Return raw_first_run only when the principal has run.read on its canonical resources, else None."""
    if not isinstance(raw_first_run, str) or not raw_first_run:
        return None
    return raw_first_run if can_access_run(broker, principal, raw_first_run, store, action="run.read") else None


def _redact_experiment_summary(
    row: Mapping[str, Any],
    *,
    broker: PermissionBroker,
    principal: Principal,
    store: QueryableEvidenceStore,
) -> dict[str, Any]:
    """Redact denied first_run and recompute authorized run counts on one SQLite experiment summary row."""
    out = dict(row)
    canon_u = _normalize_exp_uri(str(out["uri"]))
    out["first_run"] = _visible_first_run(out.get("first_run"), broker=broker, principal=principal, store=store)
    out["runs"] = sum(
        1
        for rid in store.runs_of_experiment(canon_u)
        if can_access_run(broker, principal, rid, store, action="run.read")
    )
    return out


def _resolve_principal_tenant(source: Any, principal: Principal) -> str | None:
    """Return principal.org when configured as a tenant, failing closed for non-systems unknown tenants."""
    if source is None or isinstance(source, EmptyConfig):
        return None
    raw = source.raw()
    tenants = raw.get("tenants") if isinstance(raw, Mapping) else None
    if isinstance(tenants, Mapping) and tenants:
        if principal.org in tenants:
            return principal.org
        if "systems" not in principal.roles:
            raise HTTPException(status_code=403, detail="tenant is not configured for this principal")
    return None


def _read_catalog_experiment(cat: Any, folder_uri: str) -> tuple[Experiment, str, str] | None:
    """Read an experiment manifest from the catalog, falling back to direct bytes on non-versioned stores."""
    try:
        pinned = read_experiment(cat, folder_uri)
        return pinned.experiment, pinned.pin, pinned.sha256
    except ProveviError:
        file_uri = f"{folder_uri.rstrip('/')}/experiment.yaml"
        try:
            raw = cat.read(file_uri)
            exp_obj = Experiment.from_bytes(raw, file_uri)
            return exp_obj, folder_uri.rstrip("/"), hashlib.sha256(raw).hexdigest()
        except (ProveviError, UriError, ResolveError, ConfigError, StoreError, NotFound, OfflineMiss, AccessDenied):
            return None
    except (UriError, ResolveError, ConfigError, StoreError, NotFound, OfflineMiss, AccessDenied):
        return None


def _sanitize_problems(
    problems: list[str],
    *,
    run_folder: Path,
    store_path: Path | None,
    catalog_source: Any,
    catalog_cache: Path | None = None,
) -> list[str]:
    """Strip server filesystem paths from verification problem strings."""
    replacements: list[tuple[str, str]] = [
        (str(run_folder.resolve()), "<run>"),
        (str(run_folder), "<run>"),
        (str(run_folder.parent.resolve()), "<runs-root>"),
        (str(run_folder.parent), "<runs-root>"),
    ]
    if store_path is not None:
        replacements.extend(
            [
                (str(store_path.resolve()), "<evidence-db>"),
                (str(store_path), "<evidence-db>"),
                (str(store_path.parent.resolve()), "<evidence-dir>"),
                (str(store_path.parent), "<evidence-dir>"),
            ]
        )
    if catalog_cache is not None:
        replacements.append((str(catalog_cache.resolve()), "<cache>"))
        replacements.append((str(catalog_cache), "<cache>"))
    cfg_path = getattr(catalog_source, "path", None)
    if isinstance(cfg_path, Path):
        replacements.append((str(cfg_path.resolve()), "<catalog>"))
        replacements.append((str(cfg_path), "<catalog>"))
    ordered = sorted(
        {(src, dst) for src, dst in replacements if src},
        key=lambda item: len(item[0]),
        reverse=True,
    )
    cleaned: list[str] = []
    for msg in problems:
        text = msg
        for src, dst in ordered:
            text = text.replace(src, dst)
        cleaned.append(text)
    return cleaned


def noun_api_router() -> APIRouter:  # Guarded APIRouter for apps/runs, experiments and runs endpoints
    """Build the guarded /api/v1 router for Apps runs, Experiments, Comparisons and Runs."""
    router = api_router(tags=["nouns"])

    @router.get("/projects/runs")
    @require("run.read", resource=_project_uri_resource)
    async def project_runs(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List experiments and runs belonging to one cataloged project."""
        with _domain_errors():
            canon = _canonical_project_uri(uri)
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            return {
                "uri": canon,
                "configured": False,
                "experiments": [],
                "runs": [],
                "grant_id": grant.id,
            }
        broker: PermissionBroker = request.app.state.broker
        with _domain_errors():
            exps = [
                _redact_experiment_summary(e, broker=broker, principal=principal, store=store)
                for e in store.experiments(project=canon)
                if broker.decide_action(
                    ActionRequest(principal=principal, action="run.read", resource=_normalize_exp_uri(str(e["uri"])))
                ).granted
            ]
            run_ids = [
                rid
                for rid in store.runs_of_project(canon)
                if can_access_run(broker, principal, rid, store, action="run.read")
            ]
            runs = _load_sanitized_runs(store, reversed(run_ids))
        return {
            "uri": canon,
            "configured": True,
            "experiments": exps,
            "runs": runs,
            "grant_id": grant.id,
        }

    @router.get("/experiments")
    @require("run.read", resource="*")
    async def list_experiments(
        request: Request,
        project: str | None = Query(default=None),
        app: str | None = Query(default=None),
        exp_type: str | None = Query(default=None, alias="type"),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List experiments from SQLite and catalog experiment.yaml folders, with optional filters."""
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        catalog_source = getattr(request.app.state, "catalog_source", None)
        has_catalog = catalog_source is not None and not isinstance(catalog_source, EmptyConfig)
        if store is None and not has_catalog:
            return {
                "configured": False,
                "experiments": [],
                "types": [],
                "projects": [],
                "apps": [],
                "grant_id": grant.id,
            }
        broker: PermissionBroker = request.app.state.broker
        if app is not None and app.strip():
            raise HTTPException(
                status_code=400,
                detail="use ?project=project://... instead of legacy ?app=",
            )
        with _domain_errors():
            canon_owner = _canonical_project_uri(project) if project else None
            by_uri: dict[str, dict[str, Any]] = {}
            if store is not None:
                for row in store.experiments():
                    canon_u = _normalize_exp_uri(str(row["uri"]))
                    if not broker.decide_action(
                        ActionRequest(principal=principal, action="run.read", resource=canon_u)
                    ).granted:
                        continue
                    by_uri[canon_u] = _redact_experiment_summary(row, broker=broker, principal=principal, store=store)

        if has_catalog:
            can_browse = broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource="experiment://*")
            ).granted or (
                bool(principal.org)
                and broker.decide_action(
                    ActionRequest(
                        principal=principal,
                        action="catalog.read",
                        resource=f"experiment://{principal.org}/*",
                    )
                ).granted
            )
            if can_browse:
                try:
                    cat_tenant = _resolve_principal_tenant(catalog_source, principal)
                    cat, loaded_view = _open_safe_catalog(request, principal, tenant=cat_tenant)
                    folders, _, _ = _discover_manifest_folders(
                        cat,
                        loaded_view,
                        "experiment",
                        "experiment.yaml",
                        default_org=principal.org,
                    )
                except (ConfigError, StoreError, UriError, ResolveError, NotFound, OfflineMiss, AccessDenied):
                    cat = None
                    folders = []
                if cat is not None:
                    for item in folders:
                        folder_uri = str(item["uri"])
                        file_uri = str(item["file_uri"])
                        if not all(
                            broker.decide_action(
                                ActionRequest(principal=principal, action="catalog.read", resource=r)
                            ).granted
                            for r in (folder_uri, file_uri)
                        ):
                            continue
                        if not broker.decide_action(
                            ActionRequest(principal=principal, action="run.read", resource=folder_uri)
                        ).granted:
                            continue
                        loaded = _read_catalog_experiment(cat, folder_uri)
                        if loaded is None:
                            continue
                        exp_obj, _, _ = loaded
                        canon_u = _normalize_exp_uri(folder_uri)
                        if canon_u in by_uri:
                            by_uri[canon_u].setdefault("description", exp_obj.description)
                            by_uri[canon_u].setdefault("kind", exp_obj.kind)
                            continue
                        raw_proj = exp_obj.project
                        clean_proj = (
                            raw_proj.split("?", 1)[0].rstrip("/")
                            if isinstance(raw_proj, str) and raw_proj.strip()
                            else None
                        )
                        by_uri[canon_u] = {
                            "id": canon_u.removeprefix(_SAFE_EXP_PREFIX),
                            "uri": canon_u,
                            "project": clean_proj,
                            "app": clean_proj,
                            "type": exp_obj.type,
                            "description": exp_obj.description,
                            "kind": exp_obj.kind,
                            "first_run": None,
                            "created_at": None,
                            "versions": 1,
                            "runs": 0,
                        }

        all_exps = sorted(by_uri.values(), key=lambda e: str(e.get("id") or e.get("uri") or ""))
        types = sorted({str(e["type"]) for e in all_exps if e.get("type")})
        owners = sorted({str(e.get("project") or e.get("app")) for e in all_exps if e.get("project") or e.get("app")})
        filtered = all_exps
        if canon_owner is not None:
            filtered = [e for e in filtered if (e.get("project") or e.get("app")) == canon_owner]
        if exp_type:
            filtered = [e for e in filtered if e.get("type") == exp_type]
        return {
            "configured": True,
            "experiments": filtered,
            "types": types,
            "projects": owners,
            "apps": owners,
            "grant_id": grant.id,
        }

    @router.get("/experiments/show")
    @require("run.read", resource=_exp_uri_resource)
    async def show_experiment(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one experiment, its versions, runs, live manifest and comparable experiments."""
        canon_uri = _normalize_exp_uri(uri)
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        catalog_source = getattr(request.app.state, "catalog_source", None)
        has_catalog = catalog_source is not None and not isinstance(catalog_source, EmptyConfig)
        if store is None and not has_catalog:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        broker: PermissionBroker = request.app.state.broker

        detail: dict[str, Any] | None = None
        if store is not None:
            with _domain_errors():
                detail = store.experiment(canon_uri)

        can_read_catalog = has_catalog and all(
            broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=cat_res)).granted
            for cat_res in (canon_uri, f"{canon_uri}/experiment.yaml")
        )

        if detail is None:
            if not can_read_catalog:
                raise HTTPException(status_code=404, detail=f"no experiment {canon_uri} in evidence store")
            loaded_cat: tuple[Experiment, str, str] | None = None
            try:
                cat_tenant = _resolve_principal_tenant(catalog_source, principal)
                cat, _ = _open_safe_catalog(request, principal, tenant=cat_tenant)
                loaded_cat = _read_catalog_experiment(cat, canon_uri)
            except (ProveviError, UriError, ResolveError, ConfigError, StoreError, NotFound, OfflineMiss, AccessDenied):
                loaded_cat = None
            if loaded_cat is None:
                raise HTTPException(status_code=404, detail=f"no experiment {canon_uri} in evidence store")
            exp_obj, pinned_pin, pinned_sha256 = loaded_cat
            raw_proj = exp_obj.project
            clean_proj = (
                raw_proj.split("?", 1)[0].rstrip("/") if isinstance(raw_proj, str) and raw_proj.strip() else None
            )
            clean_app = clean_proj
            comparable_cat: list[dict[str, Any]] = []
            if store is not None:
                with _domain_errors():
                    for other in store.experiments():
                        other_uri = _normalize_exp_uri(str(other["uri"]))
                        if other_uri == canon_uri:
                            continue
                        if not broker.decide_action(
                            ActionRequest(principal=principal, action="run.read", resource=other_uri)
                        ).granted:
                            continue
                        other_owner = other.get("project") or other.get("app")
                        if (clean_proj and other_owner == clean_proj) or (
                            exp_obj.type and other.get("type") == exp_obj.type
                        ):
                            comparable_cat.append(
                                _redact_experiment_summary(other, broker=broker, principal=principal, store=store)
                            )
            return {
                "experiment": {
                    "id": canon_uri.removeprefix(_SAFE_EXP_PREFIX),
                    "uri": canon_uri,
                    "project": clean_proj,
                    "app": clean_app,
                    "type": exp_obj.type,
                    "first_run": None,
                    "created_at": None,
                    "latest_pin": pinned_pin,
                    "manifest": exp_obj.to_dict(),
                },
                "versions": [
                    {
                        "pin": pinned_pin,
                        "sha256": pinned_sha256,
                        "project": clean_proj,
                        "app": clean_app,
                        "type": exp_obj.type,
                        "first_run": None,
                        "created_at": None,
                        "run_count": 0,
                        "runs": [],
                    }
                ],
                "runs": [],
                "comparable": comparable_cat,
                "grant_id": grant.id,
            }

        assert store is not None
        with _domain_errors():
            comparable = [
                _redact_experiment_summary(other, broker=broker, principal=principal, store=store)
                for other in store.comparable_experiments(canon_uri)
                if broker.decide_action(
                    ActionRequest(
                        principal=principal,
                        action="run.read",
                        resource=_normalize_exp_uri(str(other["uri"])),
                    )
                ).granted
            ]
            versions_out: list[dict[str, Any]] = []
            all_run_ids: list[str] = []
            for ver in detail.get("versions") or []:
                v_runs = [
                    rid
                    for rid in (ver.get("runs") or [])
                    if can_access_run(broker, principal, rid, store, action="run.read")
                ]
                all_run_ids.extend(v_runs)
                versions_out.append(
                    {
                        "pin": ver["pin"],
                        "sha256": ver["sha256"],
                        "project": ver.get("project") or ver.get("app"),
                        "app": ver.get("app"),
                        "type": ver.get("type"),
                        "first_run": _visible_first_run(
                            ver.get("first_run"), broker=broker, principal=principal, store=store
                        ),
                        "created_at": ver.get("created_at"),
                        "run_count": len(v_runs),
                        "runs": _load_sanitized_runs(store, reversed(v_runs)),
                    }
                )
            runs_out = _load_sanitized_runs(store, reversed(all_run_ids))
            detail_first_run = _visible_first_run(
                detail.get("first_run"), broker=broker, principal=principal, store=store
            )

        manifest: dict[str, Any] | None = None
        latest_pin: str | None = None
        if can_read_catalog:
            try:
                cat_tenant = _resolve_principal_tenant(catalog_source, principal)
                cat, _ = _open_safe_catalog(request, principal, tenant=cat_tenant)
                loaded_live = _read_catalog_experiment(cat, canon_uri)
                if loaded_live is not None:
                    manifest = loaded_live[0].to_dict()
                    latest_pin = loaded_live[1]
            except (ProveviError, UriError, ResolveError, ConfigError, StoreError, NotFound, OfflineMiss, AccessDenied):
                manifest = None

        return {
            "experiment": {
                "id": detail["id"],
                "uri": detail["uri"],
                "project": detail.get("project") or detail.get("app"),
                "app": detail.get("app"),
                "type": detail.get("type"),
                "first_run": detail_first_run,
                "created_at": detail.get("created_at"),
                "latest_pin": latest_pin,
                "manifest": manifest,
            },
            "versions": versions_out,
            "runs": runs_out,
            "comparable": comparable,
            "grant_id": grant.id,
        }

    @router.get("/experiments/compare")
    @require("run.read", resource="*")
    async def compare_experiments(
        request: Request,
        uris: list[str] = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Compare runs across compatible experiments (enforcing experiments_compatible)."""
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        normalized = list(dict.fromkeys(_normalize_exp_uri(u) for u in uris))
        broker: PermissionBroker = request.app.state.broker
        for exp_uri in normalized:
            item_grant = broker.decide_action(ActionRequest(principal=principal, action="run.read", resource=exp_uri))
            if not item_grant.granted:
                raise AccessForbiddenError(item_grant)
        with _domain_errors():
            run_ids = [
                rid
                for rid in store.runs_of_experiments(normalized)
                if can_access_run(broker, principal, rid, store, action="run.read")
            ]
            exp_details: list[dict[str, Any]] = []
            for exp_uri in normalized:
                rec = store.experiment(exp_uri)
                if rec is None:
                    raise HTTPException(status_code=404, detail=f"no experiment {exp_uri} in evidence store")
                allowed_count = sum(
                    1
                    for v in (rec.get("versions") or [])
                    for rid in (v.get("runs") or [])
                    if can_access_run(broker, principal, rid, store, action="run.read")
                )
                exp_details.append(
                    {
                        "id": rec["id"],
                        "uri": rec["uri"],
                        "project": rec.get("project"),
                        "app": rec.get("app"),
                        "type": rec.get("type"),
                        "version_count": len(rec.get("versions") or []),
                        "run_count": allowed_count,
                    }
                )
            runs_out = _load_sanitized_runs(store, run_ids)
        return {
            "experiments": exp_details,
            "compatibility": _compatibility_basis(exp_details),
            "runs": runs_out,
            "grant_id": grant.id,
        }

    @router.get("/runs")
    @require("run.read", resource="*")
    async def list_runs(
        request: Request,
        project: str | None = Query(default=None),
        app: str | None = Query(default=None),
        experiment: str | None = Query(default=None),
        agent: str | None = Query(default=None),
        session_id: str | None = Query(default=None),
        surface: str | None = Query(default=None),
        status: str | None = Query(default=None),
        include_internal: bool = Query(default=True),
        limit: int = Query(default=100, ge=1, le=500),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List runs from SQLite with optional project, app, experiment, agent and status filters."""
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            return {"configured": False, "runs": [], "total": 0, "grant_id": grant.id}
        broker: PermissionBroker = request.app.state.broker
        with _domain_errors():
            candidate_sets: list[set[str]] = []
            if project:
                candidate_sets.append(set(store.runs_of_project(_canonical_project_uri(project))))
            if app:
                candidate_sets.append(set(store.runs_of_app(_canonical_app_instance_uri(app))))
            if experiment:
                candidate_sets.append(set(store.runs_of_experiment(_normalize_exp_uri(experiment))))
            if agent:
                candidate_sets.append(set(store.runs_of_agent(agent)))
            if session_id is not None:
                candidate_sets.append(set(store.runs_of_session(_validate_session_id(session_id))))
            if surface is not None:
                candidate_sets.append(set(store.runs_of_surface(_validate_surface(surface))))
            all_ids = store.list_runs()
            if candidate_sets:
                allowed = set.intersection(*candidate_sets)
                filtered_ids = [rid for rid in all_ids if rid in allowed]
            else:
                filtered_ids = all_ids
            filtered_ids = [
                rid for rid in filtered_ids if can_access_run(broker, principal, rid, store, action="run.read")
            ]
            rows = _load_sanitized_runs(store, reversed(filtered_ids))
            if not include_internal:
                rows = [r for r in rows if r.get("run_kind") not in {"dag", "judge"}]
            if status:
                rows = [r for r in rows if r.get("status") == status]
            total = len(rows)
            rows = rows[:limit]
        return {"configured": True, "runs": rows, "total": total, "grant_id": grant.id}

    @router.get("/runs/{run_id}")
    @require("evidence.read", resource=from_path("run_id"))
    async def show_run(
        run_id: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one run's metadata, inputs, access decisions and usage-level event timeline."""
        safe_id = _validate_run_id(run_id)
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        denied = authorize_run_resources(request.app.state.broker, principal, safe_id, store, action="evidence.read")
        if denied is not None:
            raise AccessForbiddenError(denied)
        with _domain_errors():
            row = store.run(safe_id)
            if row is None:
                raise HTTPException(status_code=404, detail=f"no run {safe_id} in evidence store")
            inputs = store.inputs(safe_id)
            access = store.access(safe_id)
            record = store.read_run(safe_id)
            events_out: list[dict[str, Any]] = []
            for idx, line in enumerate(record.lines(), start=1):
                try:
                    ev = EvidenceEvent.from_line(line)
                except (ValueError, TypeError):
                    events_out.append(
                        {
                            "seq": idx,
                            "time": "",
                            "type": "corrupt_event",
                            "component": None,
                            "actor": None,
                            "confidence": "unknown",
                            "refs": [],
                            "data": {"error": "malformed evidence event line"},
                        }
                    )
                    continue
                filtered = shown_at(ev, "usage")
                events_out.append(
                    {
                        "seq": ev.seq,
                        "time": ev.time,
                        "type": ev.type,
                        "component": filtered.get("component") if filtered else None,
                        "actor": filtered.get("actor") if filtered else None,
                        "confidence": ev.confidence,
                        "refs": list(ev.refs),
                        "data": filtered.get("data", {}) if filtered else {},
                    }
                )
        return {
            "run": _sanitize_run_row(row),
            "inputs": inputs,
            "access": access,
            "events": events_out,
            "grant_id": grant.id,
        }

    @router.get("/sessions/{session_id}/runs")
    @require("run.read", resource="*")
    async def list_session_runs(
        session_id: str,
        request: Request,
        limit: int = Query(default=100, ge=1, le=500),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List authorized runs belonging to session_id in chronological order."""
        safe_sid = _validate_session_id(session_id)
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            return {"configured": False, "session_id": safe_sid, "runs": [], "total": 0, "grant_id": grant.id}
        broker: PermissionBroker = request.app.state.broker
        with _domain_errors():
            ordered_ids = store.runs_of_session(safe_sid)
            visible_ids = [
                rid for rid in ordered_ids if can_access_run(broker, principal, rid, store, action="run.read")
            ]
            rows = _load_sanitized_runs(store, visible_ids)
            total = len(rows)
            rows = rows[:limit]
        return {
            "configured": True,
            "session_id": safe_sid,
            "runs": rows,
            "total": total,
            "grant_id": grant.id,
        }

    return router
