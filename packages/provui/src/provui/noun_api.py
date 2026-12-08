"""Guarded API endpoints for Apps, Experiments, Runs and Verification in provui."""

from __future__ import annotations

import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from provcat import ConfigError, NotFound, ResolveError, StoreError, UriError, parse
from provevi import (
    EvidenceEvent,
    ProveviError,
    SqliteStore,
    read_experiment,
    shown_at,
    verify_run,
)
from provevi.apps import _canonical_app_uri
from provevi.projects import _canonical_project_uri
from provrun.access import Grant

from .broker import ActionRequest, PermissionBroker
from .catalog_api import _canonical_uri_str, _domain_errors, _open_catalog
from .errors import AccessForbiddenError
from .guard import api_router, current_grant, current_principal, from_path, require
from .identity import Principal
from .worker import _BlockedFileStore, _is_unrooted_file

__all__ = ["noun_api_router"]

_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SAFE_EXP_PREFIX = "experiment://"


def _validate_run_id(run_id: str) -> str:
    """Ensure run_id contains only safe identifier characters with no path separators."""
    if not _RUN_ID_RE.match(run_id) or ".." in run_id:
        raise HTTPException(status_code=400, detail=f"invalid run ID: {run_id!r}")
    return run_id


def _sanitize_run_row(row: dict[str, Any]) -> dict[str, Any]:
    """Return a JSON-safe run summary without leaking host filesystem folder paths."""
    params = row.get("params") or {}
    return {
        "run_id": row["run_id"],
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
    apps = {e.get("app") for e in experiments}
    types = {e.get("type") for e in experiments}
    same_app = len(apps) == 1 and next(iter(apps)) is not None
    same_type = len(types) == 1 and next(iter(types)) is not None
    if same_app and same_type:
        return "same_app_and_type"
    if same_app:
        return "same_app"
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


def _app_uri_resource(request: Request) -> str:
    """Extract and canonicalize an app:// URI query parameter for @require broker checks."""
    raw = request.query_params.get("uri")
    if not raw or not raw.strip():
        return "*"
    try:
        return _canonical_app_uri(raw)
    except ProveviError:
        return _canonical_uri_str(raw.strip())


def _project_uri_resource(request: Request) -> str:
    """Extract and canonicalize a project:// (or legacy app://) URI query parameter for @require."""
    raw = request.query_params.get("uri")
    if not raw or not raw.strip():
        return "*"
    try:
        return _canonical_project_uri(raw, allow_legacy_app=True)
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


def _load_sanitized_runs(store: SqliteStore, run_ids: Iterable[str]) -> list[dict[str, Any]]:
    """Load and sanitize run rows, skipping any run ID absent from the runs table."""
    out: list[dict[str, Any]] = []
    for rid in run_ids:
        row = store.run(rid)
        if row is not None:
            out.append(_sanitize_run_row(row))
    return out


def _sanitize_problems(
    problems: list[str],
    *,
    run_folder: Path,
    store_path: Path,
    catalog_source: Any,
    catalog_cache: Path | None = None,
) -> list[str]:
    """Strip server filesystem paths from verification problem strings."""
    replacements: list[tuple[str, str]] = [
        (str(run_folder.resolve()), "<run>"),
        (str(run_folder), "<run>"),
        (str(run_folder.parent.resolve()), "<runs-root>"),
        (str(run_folder.parent), "<runs-root>"),
        (str(store_path.resolve()), "<evidence-db>"),
        (str(store_path), "<evidence-db>"),
        (str(store_path.parent.resolve()), "<evidence-dir>"),
        (str(store_path.parent), "<evidence-dir>"),
    ]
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
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List experiments and runs belonging to one cataloged project (or legacy app)."""
        with _domain_errors():
            canon = _canonical_project_uri(uri, allow_legacy_app=True)
        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            return {
                "uri": canon,
                "configured": False,
                "experiments": [],
                "runs": [],
                "grant_id": grant.id,
            }
        with _domain_errors():
            exps = store.experiments(project=canon)
            run_ids = store.runs_of_project(canon)
            runs = _load_sanitized_runs(store, reversed(run_ids))
        return {
            "uri": canon,
            "configured": True,
            "experiments": exps,
            "runs": runs,
            "grant_id": grant.id,
        }

    @router.get("/apps/runs")
    @require("run.read", resource=_app_uri_resource)
    async def app_runs(
        request: Request,
        uri: str = Query(..., min_length=1),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List experiments and runs belonging to one cataloged application."""
        with _domain_errors():
            canon = _canonical_app_uri(uri)
        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            return {
                "uri": canon,
                "configured": False,
                "experiments": [],
                "runs": [],
                "grant_id": grant.id,
            }
        with _domain_errors():
            exps = store.experiments(app=canon)
            run_ids = store.runs_of_app(canon)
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
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List experiments from SQLite, optionally filtered by project, app or compatibility type."""
        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            return {
                "configured": False,
                "experiments": [],
                "types": [],
                "projects": [],
                "apps": [],
                "grant_id": grant.id,
            }
        with _domain_errors():
            raw_owner = project or app
            canon_owner = _canonical_project_uri(raw_owner, allow_legacy_app=True) if raw_owner else None
            all_exps = store.experiments()
            types = sorted({str(e["type"]) for e in all_exps if e.get("type")})
            owners = sorted(
                {str(e.get("project") or e.get("app")) for e in all_exps if e.get("project") or e.get("app")}
            )
            filtered = store.experiments(project=canon_owner, exp_type=exp_type or None)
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
        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        with _domain_errors():
            detail = store.experiment(canon_uri)
            if detail is None:
                raise HTTPException(status_code=404, detail=f"no experiment {canon_uri} in evidence store")
            comparable = store.comparable_experiments(canon_uri)
            versions_out: list[dict[str, Any]] = []
            all_run_ids: list[str] = []
            for ver in detail.get("versions") or []:
                v_runs = list(ver.get("runs") or [])
                all_run_ids.extend(v_runs)
                versions_out.append(
                    {
                        "pin": ver["pin"],
                        "sha256": ver["sha256"],
                        "project": ver.get("project") or ver.get("app"),
                        "app": ver.get("app"),
                        "type": ver.get("type"),
                        "first_run": ver.get("first_run"),
                        "created_at": ver.get("created_at"),
                        "run_count": len(v_runs),
                        "runs": _load_sanitized_runs(store, reversed(v_runs)),
                    }
                )
            runs_out = _load_sanitized_runs(store, reversed(all_run_ids))

        manifest: dict[str, Any] | None = None
        latest_pin: str | None = None
        try:
            cat, _ = _open_catalog(request, principal)
            pinned = read_experiment(cat, canon_uri)
            manifest = pinned.experiment.to_dict()
            latest_pin = pinned.pin
        except (ProveviError, UriError, ResolveError, ConfigError, StoreError, NotFound):
            manifest = None

        return {
            "experiment": {
                "id": detail["id"],
                "uri": detail["uri"],
                "project": detail.get("project") or detail.get("app"),
                "app": detail.get("app"),
                "type": detail.get("type"),
                "first_run": detail.get("first_run"),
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
        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        normalized = list(dict.fromkeys(_normalize_exp_uri(u) for u in uris))
        broker: PermissionBroker = request.app.state.broker
        for exp_uri in normalized:
            item_grant = broker.decide_action(ActionRequest(principal=principal, action="run.read", resource=exp_uri))
            if not item_grant.granted:
                raise AccessForbiddenError(item_grant)
        with _domain_errors():
            run_ids = store.runs_of_experiments(normalized)
            exp_details: list[dict[str, Any]] = []
            for exp_uri in normalized:
                rec = store.experiment(exp_uri)
                if rec is None:
                    raise HTTPException(status_code=404, detail=f"no experiment {exp_uri} in evidence store")
                exp_details.append(
                    {
                        "id": rec["id"],
                        "uri": rec["uri"],
                        "app": rec.get("app"),
                        "type": rec.get("type"),
                        "version_count": len(rec.get("versions") or []),
                        "run_count": sum(len(v.get("runs") or []) for v in rec.get("versions") or []),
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
        status: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List runs from SQLite with optional project, app, experiment, agent and status filters."""
        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            return {"configured": False, "runs": [], "total": 0, "grant_id": grant.id}
        with _domain_errors():
            candidate_sets: list[set[str]] = []
            if project:
                candidate_sets.append(
                    set(store.runs_of_project(_canonical_project_uri(project, allow_legacy_app=True)))
                )
            if app:
                candidate_sets.append(set(store.runs_of_app(_canonical_app_uri(app))))
            if experiment:
                candidate_sets.append(set(store.runs_of_experiment(_normalize_exp_uri(experiment))))
            if agent:
                candidate_sets.append(set(store.runs_of_agent(agent)))
            all_ids = store.list_runs()
            if candidate_sets:
                allowed = set.intersection(*candidate_sets)
                filtered_ids = [rid for rid in all_ids if rid in allowed]
            else:
                filtered_ids = all_ids
            rows = _load_sanitized_runs(store, reversed(filtered_ids))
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
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one run's metadata, inputs, access decisions and usage-level event timeline."""
        safe_id = _validate_run_id(run_id)
        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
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

    @router.post("/runs/{run_id}/verify")
    @require("evidence.verify", resource=from_path("run_id"))
    async def verify_one_run(
        run_id: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Verify a run's evidence chain, outputs, bundle and pinned experiment."""
        safe_id = _validate_run_id(run_id)
        store: SqliteStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        with _domain_errors():
            row = store.run(safe_id)
            if row is None:
                raise HTTPException(status_code=404, detail=f"no run {safe_id} in evidence store")
            run_folder = store.run_folder(safe_id)
            if (
                run_folder is None
                or run_folder.name != safe_id
                or run_folder.is_symlink()
                or (run_folder / "evidence").is_symlink()
                or not (run_folder / "evidence").is_dir()
            ):
                return {
                    "run_id": safe_id,
                    "ok": False,
                    "problems": ["run folder is unavailable on this server"],
                    "pinned": None,
                    "experiment": None,
                    "grant_id": grant.id,
                }

            def _cat_opener():
                """Open the configured catalog for the current principal with unrooted file stores blocked."""
                cat, _ = _open_catalog(request, principal)
                for name, store_obj in list(cat.stores.items()):
                    if _is_unrooted_file(store_obj):
                        cat.stores[name] = _BlockedFileStore(name, {})
                return cat

            result = verify_run(run_folder, catalog=_cat_opener, store=store)
        out = result.to_dict()
        out["problems"] = _sanitize_problems(
            out["problems"],
            run_folder=run_folder,
            store_path=store.path,
            catalog_source=getattr(request.app.state, "catalog_source", None),
            catalog_cache=getattr(request.app.state, "catalog_cache", None),
        )
        out["grant_id"] = grant.id
        return out

    return router
