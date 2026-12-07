"""Guarded Phase 5 API routes for the Evaluation Workbench."""

from __future__ import annotations

import json
import math
import re
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from provcat import ConfigError as ProvcatConfigError
from provcat import NotFound, StoreError, UriError
from provevi import LEVELS, ProveviError, SqliteStore
from provevi.apps import read_app
from provevi.evals import cohens_kappa, compute_elo, numeric_score, parse_assessment_value, percentile
from provevi.sqlite import connect as sqlite_connect
from provrun import ProvrunError, SweepSpec
from provrun.access import Grant
from provrun.spec import load_yaml

from .broker import ActionRequest, PermissionBroker
from .catalog_api import _canonical_uri_str, _domain_errors, _open_catalog
from .errors import AccessForbiddenError, ProvuiError
from .evidence_api import _LEVEL_ORDER, _redact_mlflow_tracking_uri
from .guard import api_router, current_grant, current_principal, from_path, require
from .identity import Principal
from .jobs import JobSupervisor
from .noun_api import _sanitize_run_row, _validate_run_id
from .worker import (
    _ALLOWED_JUDGE_BACKENDS,
    _METRIC_NAME_RE,
    _BlockedFileStore,
    _assert_sweep_confined,
    _is_unrooted_file,
    _scrub_paths,
    _validate_safe_regex,
)

__all__ = ["eval_api_router"]

_MAX_SNIPPET_BYTES = 32 * 1024
_MAX_SWEEP_CELLS = 200
_ASMT_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}\Z")
_BAD_URI_CHARS_RE = re.compile(r"[\s\x00-\x1f\x7f]")


class CreateAssessmentPayload(BaseModel):
    """Request body for POST /api/v1/evals/assessments."""

    target_kind: str = "run"
    target_id: str
    name: str
    value: Any
    rationale: str | None = None
    source: str = "human"
    created_by: str | None = None
    metadata: dict[str, Any] | None = None


class CreatePairwisePayload(BaseModel):
    """Request body for POST /api/v1/evals/pairwise."""

    run_a: str
    run_b: str
    winner: str
    experiment: str | None = None
    question_key: str | None = None
    rationale: str | None = None


class EnqueueSweepPayload(BaseModel):
    """Request body for POST /api/v1/evals/sweeps."""

    sweep: dict[str, Any] | None = None
    sweep_yaml: str | None = None
    mode: str | None = None
    bundle_scheme: str | None = None
    skip_existing: bool | None = None


class EnqueueJudgePayload(BaseModel):
    """Request body for POST /api/v1/evals/judges."""

    run_ids: list[str] = Field(default_factory=list)
    experiment: str | None = None
    metric_name: str
    rubric: str = ""
    mode: str = "contains"
    contains: str | None = None
    regex: str | None = None
    model: str | None = None
    backend: str = "litellm"
    instructions: str | None = None
    mock_response: str | None = None
    scale_min: float = 0.0
    scale_max: float = 1.0


class EnqueueMlflowBatchPayload(BaseModel):
    """Request body for POST /api/v1/evals/mlflow-batch."""

    run_ids: list[str] = Field(default_factory=list)
    experiment: str | None = None
    level: str | None = None


def _clean_opt(raw: str | None) -> str | None:
    """Strip optional query strings, converting blank values to None."""
    if raw is None:
        return None
    val = raw.strip()
    return val or None


def _normalize_exp_uri(raw: str) -> str:
    """Normalize an experiment URI or bare ID to a canonical experiment:// URI without selectors."""
    stripped = raw.strip()
    if _BAD_URI_CHARS_RE.search(stripped):
        raise HTTPException(status_code=400, detail="invalid experiment URI")
    base = stripped.split("?", 1)[0].split("#", 1)[0]
    core = base.removeprefix("experiment://").strip("/")
    if not core or "://" in core or ":" in core:
        raise HTTPException(status_code=400, detail="invalid experiment URI")
    return _canonical_uri_str(f"experiment://{core}")


def _normalize_app_uri(raw: str) -> str:
    """Normalize an app URI to canonical app://org/team/env/name without selectors or trailing slashes."""
    stripped = raw.strip()
    if _BAD_URI_CHARS_RE.search(stripped):
        raise HTTPException(status_code=400, detail="invalid app URI")
    base = stripped.split("?", 1)[0].split("#", 1)[0]
    core = base.removeprefix("app://").strip("/")
    if not core or "://" in core or ":" in core:
        raise HTTPException(status_code=400, detail="invalid app URI")
    return _canonical_uri_str(f"app://{core}")


def _clean_app_uri(raw: str | None) -> str | None:
    """Return a canonical app:// URI for non-blank input, or None when blank."""
    clean = _clean_opt(raw)
    if clean is None:
        return None
    return _normalize_app_uri(clean)


def _clean_exp_query(raw: str | None) -> tuple[str | None, str | None]:
    """Return (canonical_exp_uri, lookup_uri_preserving_selector) or (None, None) when blank."""
    clean = _clean_opt(raw)
    if clean is None:
        return None, None
    if _BAD_URI_CHARS_RE.search(clean):
        raise HTTPException(status_code=400, detail="invalid experiment URI")
    base, sep, qs = clean.partition("?")
    canonical = _normalize_exp_uri(base)
    lookup = f"{canonical}?{qs}" if sep and qs else canonical
    return canonical, lookup


def _require_evidence(request: Request) -> SqliteStore:
    """Return the configured read-only SQLite evidence store or raise HTTP 503."""
    store: SqliteStore | None = request.app.state.evidence_store
    if store is None:
        raise HTTPException(status_code=503, detail="evidence store is not configured")
    return store


def _require_writable_evidence(request: Request) -> SqliteStore:
    """Open the configured SQLite evidence store in writable mode or raise HTTP 503."""
    ro = _require_evidence(request)
    try:
        return SqliteStore(ro.path, create=True)
    except ProveviError as exc:  # pragma: no cover - defensive open failure
        raise HTTPException(status_code=503, detail=_scrub_paths(str(exc), ro.path, ro.path.parent)) from exc


def _require_supervisor(request: Request) -> JobSupervisor:
    """Return the configured JobSupervisor or raise HTTP 503."""
    sup: JobSupervisor | None = request.app.state.job_supervisor
    if sup is None:
        raise HTTPException(status_code=503, detail="job queue is not configured")
    return sup


def _owning_run_ids_for_target(store: SqliteStore, target_kind: str, target_id: str) -> list[str]:
    """Return the run IDs that own a run or span assessment target."""
    if target_kind == "run":
        return [target_id]
    conn = sqlite_connect(store.path, readonly=not store.create)
    try:
        rows = conn.execute("SELECT DISTINCT run_id FROM provevi_events WHERE span_id = ?", (target_id,)).fetchall()
    finally:
        conn.close()
    return [str(r[0]) for r in rows if r[0]]


def _lookup_assessment_target(store: SqliteStore, assessment_id: str) -> tuple[str, str] | None:
    """Return (target_kind, target_id) for assessment_id, or None if absent."""
    conn = sqlite_connect(store.path, readonly=not store.create)
    try:
        row = conn.execute(
            "SELECT target_kind, target_id FROM provevi_assessments WHERE id = ?", (assessment_id,)
        ).fetchone()
    finally:
        conn.close()
    return (str(row[0]), str(row[1])) if row is not None else None


def _run_experiment_uris(store: SqliteStore, run_ids: list[str]) -> list[str]:
    """Collect distinct normalized experiment:// URIs referenced by the given run IDs."""
    seen: list[str] = []
    for rid in run_ids:
        row = store.run(rid)
        exp_id = row.get("experiment_id") if row is not None else None
        if isinstance(exp_id, str) and exp_id.strip():
            uri = _normalize_exp_uri(exp_id)
            if uri not in seen:
                seen.append(uri)
    return seen


def _collect_target_resources(
    store: SqliteStore,
    *,
    run_ids: list[str] | tuple[str, ...] = (),
    experiment: str | None = None,
    app: str | None = None,
    span_id: str | None = None,
) -> list[str]:
    """Build the deduplicated list of broker resource strings covering runs, spans, experiments and apps."""
    resources: list[str] = []

    def _add(res: str) -> None:
        """Append one non-empty resource string if not already listed."""
        if res and res not in resources:
            resources.append(res)

    if app:
        _add(_normalize_app_uri(app))
    if experiment:
        _add(_normalize_exp_uri(experiment))
    all_rids = list(run_ids)
    if span_id:
        _add(f"span://{span_id}")
        for owner in _owning_run_ids_for_target(store, "span", span_id):
            if owner not in all_rids:
                all_rids.append(owner)
    for rid in all_rids:
        # Check both bare run_id (Phase 3/4 convention) and run:// URI form.
        _add(rid)
        _add(f"run://{rid}")
        row = store.run(rid)
        if row is not None and isinstance(row.get("app_uri"), str) and row["app_uri"].strip():
            _add(_normalize_app_uri(row["app_uri"]))
    for exp_uri in _run_experiment_uris(store, all_rids):
        _add(exp_uri)
    return resources


def _broker_check(request: Request, principal: Principal, *, action: str, resource: str) -> None:
    """Enforce one PermissionBroker decision on resource, raising AccessForbiddenError on deny."""
    broker: PermissionBroker = request.app.state.broker
    grant = broker.decide_action(ActionRequest(principal=principal, action=action, resource=resource))
    if grant.decision != "grant":
        raise AccessForbiddenError(grant)


def _authorize_eval_target(
    request: Request,
    principal: Principal,
    *,
    action: str,
    store: SqliteStore,
    run_ids: list[str] | tuple[str, ...] = (),
    experiment: str | None = None,
    app: str | None = None,
    span_id: str | None = None,
) -> None:
    """Enforce PermissionBroker checks across every resource implied by the eval target."""
    for res in _collect_target_resources(store, run_ids=run_ids, experiment=experiment, app=app, span_id=span_id):
        _broker_check(request, principal, action=action, resource=res)


def _can_eval_target(
    request: Request,
    principal: Principal,
    *,
    action: str,
    store: SqliteStore,
    run_ids: list[str] | tuple[str, ...] = (),
    experiment: str | None = None,
    app: str | None = None,
    span_id: str | None = None,
) -> bool:
    """Return True iff the PermissionBroker grants action across every implied target resource."""
    broker: PermissionBroker = request.app.state.broker
    for res in _collect_target_resources(store, run_ids=run_ids, experiment=experiment, app=app, span_id=span_id):
        grant = broker.decide_action(ActionRequest(principal=principal, action=action, resource=res))
        if grant.decision != "grant":
            return False
    return True


def _run_model_name(store: SqliteStore, run_id: str) -> str:
    """Return the model name from run_created or model_called events for run_id."""
    try:
        for line in store.read_run(run_id).lines():
            try:
                ev = json.loads(line)
            except ValueError:  # pragma: no cover - corrupt event line guard
                continue
            data = ev.get("data") or {}
            if ev.get("type") == "run_created":
                spec_model = (data.get("spec") or {}).get("model")
                if isinstance(spec_model, str) and spec_model:
                    return spec_model
            elif ev.get("type") == "model_called":
                m = data.get("model")
                if isinstance(m, str) and m:
                    return m
    except ProveviError:  # pragma: no cover - defensive read fallback
        pass
    return "unknown"


def _filtered_elo(
    request: Request,
    principal: Principal,
    store: SqliteStore,
    *,
    experiment: str | None = None,
    group_by: str = "agent",
    action: str = "evidence.read",
) -> list[dict[str, Any]]:
    """Compute Elo ratings strictly over pairwise votes permitted by PermissionBroker."""
    votes = store.pairwise_votes(experiment=experiment)
    permitted = [
        v
        for v in votes
        if _can_eval_target(
            request,
            principal,
            action=action,
            store=store,
            run_ids=[v["run_a"], v["run_b"]],
            experiment=v.get("experiment_id"),
        )
    ]
    if len(permitted) == len(votes):
        return store.elo_ratings(experiment=experiment, group_by=group_by)
    matches: list[dict[str, str]] = []
    model_cache: dict[str, str] = {}

    def _player(rid: str) -> str:
        """Resolve the Elo player identifier for one run ID."""
        if group_by == "run":
            return rid
        if group_by == "model":
            if rid not in model_cache:
                model_cache[rid] = _run_model_name(store, rid)
            return model_cache[rid]
        row = store.run(rid)
        return str((row or {}).get("agent_id") or rid)

    for v in permitted:
        matches.append({"player_a": _player(v["run_a"]), "player_b": _player(v["run_b"]), "winner": v["winner"]})
    return compute_elo(matches)


def _filtered_summary(
    request: Request,
    principal: Principal,
    store: SqliteStore,
    *,
    org: str | None = None,
    domain: str | None = None,
    env: str | None = None,
    app: str | None = None,
    experiment: str | None = None,
    actor: str | None = None,
    action: str = "run.read",
) -> dict[str, Any]:
    """Compute run summary strictly over runs permitted by PermissionBroker."""
    from datetime import datetime, timezone

    app_set = set(store.runs_of_app(app)) if app else None
    cand_ids = store.runs_of_experiment(experiment) if experiment else store.list_runs()
    scoped_rows: list[dict[str, Any]] = []
    for rid in cand_ids:
        if app_set is not None and rid not in app_set:
            continue
        row = store.run(rid)
        if row is None:  # pragma: no cover - concurrent deletion guard
            continue
        if org and row.get("org") != org:
            continue
        if domain and row.get("domain") != domain:
            continue
        if env and row.get("env") != env:
            continue
        if actor and row.get("actor") != actor:
            continue
        scoped_rows.append(row)

    allowed_rows = [
        r
        for r in scoped_rows
        if _can_eval_target(request, principal, action=action, store=store, run_ids=[r["run_id"]])
    ]
    if len(allowed_rows) == len(scoped_rows) and "?" not in (experiment or ""):
        return store.summary(org=org, domain=domain, env=env, app=app, experiment=experiment, actor=actor)

    allowed_ids = {r["run_id"] for r in allowed_rows}
    if not allowed_ids:
        return {
            "total_runs": 0,
            "status_counts": {},
            "tokens": {"input_tokens": 0, "output_tokens": 0, "cached_tokens": 0, "reasoning_tokens": 0},
            "cost": {"total_cost_usd": 0.0, "saved_cache_cost_usd": 0.0},
            "latency_ms": {"p50": None, "p95": None, "mean": None, "count": 0},
            "by_group": [],
            "agreement": {},
        }

    def _finite_bound(raw: Any, default: float) -> float:
        """Return a finite numeric scale bound excluding booleans."""
        if isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isfinite(raw):
            return float(raw)
        return default

    def _agreement_label(val: Any) -> str:
        """Normalize an assessment value to a categorical label for Cohen's kappa."""
        if isinstance(val, bool):
            return "true" if val else "false"
        if isinstance(val, (int, float)):
            return f"{float(val):g}"
        text = str(val).strip()
        low = text.lower()
        return low if low in ("true", "false") else text

    # Aggregate strictly over allowed_rows so denied runs/experiments contribute zero metrics or labels.
    scores_by_run: dict[str, dict[str, list[float]]] = {}
    human_labels: dict[tuple[str, str], str] = {}
    judge_labels: dict[tuple[str, str], str] = {}
    for a in store.assessments(target_kind="run", experiment=experiment):
        tid = str(a["target_id"])
        if tid not in allowed_ids:
            continue
        val = a["value"]
        meta = a.get("metadata") or {}
        s_min = _finite_bound(meta.get("scale_min"), 0.0)
        s_max = _finite_bound(meta.get("scale_max"), 1.0)
        num = numeric_score(val, scale_min=s_min, scale_max=s_max)
        if num is not None:
            scores_by_run.setdefault(tid, {}).setdefault(a["name"], []).append(num)
        if val is not None:
            lbl = _agreement_label(val)
            if a["source"] == "human":
                human_labels[(tid, a["name"])] = lbl
            elif a["source"] == "judge":
                judge_labels[(tid, a["name"])] = lbl

    status_counts: dict[str, int] = {}
    all_lat: list[float] = []
    tot_tok = {"input_tokens": 0, "output_tokens": 0, "cached_tokens": 0, "reasoning_tokens": 0}
    tot_cost = 0.0
    tot_saved = 0.0
    groups: dict[tuple[str | None, str | None, str], dict[str, Any]] = {}
    for r in allowed_rows:
        rid = r["run_id"]
        st = str(r.get("status") or "unknown")
        status_counts[st] = status_counts.get(st, 0) + 1
        model_name = _run_model_name(store, rid)
        in_t = out_t = cache_t = reas_t = 0
        c_usd = s_usd = 0.0
        for line in store.read_run(rid).lines():
            try:
                ev = json.loads(line)
            except ValueError:  # pragma: no cover - corrupt event line guard
                continue
            if ev.get("type") == "model_called":
                d = ev.get("data") or {}
                for k, tgt in (
                    ("input_tokens", "in"),
                    ("output_tokens", "out"),
                    ("cached_tokens", "cache"),
                    ("reasoning_tokens", "reas"),
                ):
                    v = d.get(k)
                    if isinstance(v, int) and not isinstance(v, bool):
                        if tgt == "in":
                            in_t += v
                        elif tgt == "out":
                            out_t += v
                        elif tgt == "cache":
                            cache_t += v
                        else:
                            reas_t += v
                cv = d.get("cost_usd")
                if isinstance(cv, (int, float)) and not isinstance(cv, bool) and math.isfinite(cv):
                    c_usd += float(cv)
                sv = d.get("saved_cache_cost_usd")
                if isinstance(sv, (int, float)) and not isinstance(sv, bool) and math.isfinite(sv):
                    s_usd += float(sv)
        tot_tok["input_tokens"] += in_t
        tot_tok["output_tokens"] += out_t
        tot_tok["cached_tokens"] += cache_t
        tot_tok["reasoning_tokens"] += reas_t
        tot_cost += c_usd
        tot_saved += s_usd
        dur: float | None = None
        if r.get("started_at") and r.get("ended_at"):
            try:
                t0 = datetime.fromisoformat(str(r["started_at"]).replace("Z", "+00:00"))
                t1 = datetime.fromisoformat(str(r["ended_at"]).replace("Z", "+00:00"))
                t0 = t0 if t0.tzinfo else t0.replace(tzinfo=timezone.utc)
                t1 = t1 if t1.tzinfo else t1.replace(tzinfo=timezone.utc)
                dur = max(0.0, (t1 - t0).total_seconds() * 1000.0)
                all_lat.append(dur)
            except ValueError:  # pragma: no cover - malformed timestamp guard
                pass
        gkey = (r.get("experiment_id"), r.get("agent_id"), model_name)
        grp = groups.setdefault(
            gkey,
            {
                "experiment_id": r.get("experiment_id"),
                "agent_id": r.get("agent_id"),
                "model": model_name,
                "runs": 0,
                "completed": 0,
                "failed": 0,
                "input_tokens": 0,
                "output_tokens": 0,
                "cached_tokens": 0,
                "reasoning_tokens": 0,
                "cost_usd": 0.0,
                "saved_cache_cost_usd": 0.0,
                "_lat": [],
                "_scores": {},
            },
        )
        grp["runs"] += 1
        if st == "completed":
            grp["completed"] += 1
        elif st in ("failed", "cancelled", "incomplete"):
            grp["failed"] += 1
        grp["input_tokens"] += in_t
        grp["output_tokens"] += out_t
        grp["cached_tokens"] += cache_t
        grp["reasoning_tokens"] += reas_t
        grp["cost_usd"] += c_usd
        grp["saved_cache_cost_usd"] += s_usd
        if dur is not None:
            grp["_lat"].append(dur)
        for m_name, vals in scores_by_run.get(rid, {}).items():
            grp["_scores"].setdefault(m_name, []).extend(vals)

    by_group: list[dict[str, Any]] = []
    for grp in groups.values():
        means = {k: round(sum(v) / len(v), 4) for k, v in sorted(grp["_scores"].items()) if v}
        comp = round(sum(means.values()) / len(means), 4) if means else None
        by_group.append(
            {
                "experiment_id": grp["experiment_id"],
                "agent_id": grp["agent_id"],
                "model": grp["model"],
                "runs": grp["runs"],
                "completed": grp["completed"],
                "failed": grp["failed"],
                "input_tokens": grp["input_tokens"],
                "output_tokens": grp["output_tokens"],
                "cached_tokens": grp["cached_tokens"],
                "reasoning_tokens": grp["reasoning_tokens"],
                "cost_usd": round(grp["cost_usd"], 8),
                "saved_cache_cost_usd": round(grp["saved_cache_cost_usd"], 8),
                "latency_p50_ms": percentile(grp["_lat"], 50.0),
                "latency_p95_ms": percentile(grp["_lat"], 95.0),
                "scores": means,
                "composite_score": comp,
            }
        )
    by_group.sort(
        key=lambda x: (
            -(x["composite_score"] if x["composite_score"] is not None else -1.0),
            x["cost_usd"],
            x["experiment_id"] or "",
            x["agent_id"] or "",
        )
    )
    pairs_by_metric: dict[str, list[tuple[str, str]]] = {}
    for key, h_lbl in human_labels.items():
        if key in judge_labels:
            pairs_by_metric.setdefault(key[1], []).append((h_lbl, judge_labels[key]))
    agreement = {m: cohens_kappa(ps) for m, ps in sorted(pairs_by_metric.items()) if ps}
    return {
        "total_runs": len(allowed_rows),
        "status_counts": status_counts,
        "tokens": tot_tok,
        "cost": {"total_cost_usd": round(tot_cost, 8), "saved_cache_cost_usd": round(tot_saved, 8)},
        "latency_ms": {
            "p50": percentile(all_lat, 50.0),
            "p95": percentile(all_lat, 95.0),
            "mean": round(sum(all_lat) / len(all_lat), 3) if all_lat else None,
            "count": len(all_lat),
        },
        "by_group": by_group,
        "agreement": agreement,
    }


def _read_run_output_and_prompt(
    store: SqliteStore,
    runs_root: Path | None,
    run_id: str,
) -> tuple[str | None, str | None]:
    """Safely read a bounded output/response.txt snippet and prompt text for one run."""
    prompt_text: str | None = None
    try:
        rec = store.read_run(run_id)
        for line in rec.lines():
            try:
                ev = json.loads(line)
            except ValueError:  # pragma: no cover - corrupt event line guard
                continue
            if ev.get("type") == "run_created":
                spec_doc = (ev.get("data") or {}).get("spec") or {}
                raw_p = spec_doc.get("prompt")
                if isinstance(raw_p, str):
                    prompt_text = raw_p[:1000]
                break
    except ProveviError:  # pragma: no cover - defensive read fallback
        pass

    folder: Path | None = None
    if runs_root is not None:
        cand = runs_root / run_id
        if cand.is_dir() and not cand.is_symlink():
            resolved = cand.resolve()
            if resolved.is_relative_to(runs_root.resolve()):
                folder = resolved
    if folder is None:
        rf = store.run_folder(run_id)
        if rf is not None and rf.is_dir() and not rf.is_symlink() and rf.name == run_id:
            folder = rf.resolve()

    if folder is None:
        return None, prompt_text
    resp_path = folder / "output" / "response.txt"
    if not resp_path.is_file() or resp_path.is_symlink():
        return None, prompt_text
    resolved_resp = resp_path.resolve()
    if not resolved_resp.is_relative_to(folder):  # pragma: no cover - symlink confinement guard
        return None, prompt_text
    try:
        with resolved_resp.open("rb") as fh:
            raw = fh.read(_MAX_SNIPPET_BYTES)
        return raw.decode("utf-8", errors="replace"), prompt_text
    except OSError:  # pragma: no cover - transient filesystem failure
        return None, prompt_text


def _resolve_target_run_ids(
    store: SqliteStore,
    run_ids: list[str],
    experiment_lookup: str | None,
) -> list[str]:
    """Validate explicit run_ids or collect completed runs for an experiment URI."""
    resolved: list[str] = []
    for raw_rid in run_ids:
        rid = _validate_run_id(raw_rid)
        if store.run(rid) is None:
            raise HTTPException(status_code=404, detail=f"unknown run {rid!r}")
        if rid not in resolved:
            resolved.append(rid)
    if experiment_lookup:
        for rid in store.runs_of_experiment(experiment_lookup):
            row = store.run(rid)
            if row is not None and row.get("status") == "completed" and rid not in resolved:
                resolved.append(rid)
    if not resolved:
        raise HTTPException(status_code=400, detail="provide at least one valid run_id or experiment")
    return resolved


def _select_next_pair(
    request: Request,
    principal: Principal,
    store: SqliteStore,
    runs_root: Path | None,
    *,
    experiment_lookup: str | None,
    experiment_canonical: str | None,
    question_key: str | None,
    existing_votes: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Select the next unvoted blind A/B pair of distinct completed runs permitted for bodies."""
    voted_pairs = {tuple(sorted((v["run_a"], v["run_b"]))) for v in existing_votes}
    candidate_ids = store.runs_of_experiment(experiment_lookup) if experiment_lookup else store.list_runs()

    eligible: list[dict[str, Any]] = []
    for rid in candidate_ids:
        row = store.run(rid)
        if row is None or row.get("status") != "completed":
            continue
        agent = str(row.get("agent_id") or "")
        if "/judge-" in agent or agent.startswith("judge-"):
            continue
        if not _can_eval_target(request, principal, action="evidence.read", store=store, run_ids=[rid]):
            continue
        if not _can_eval_target(request, principal, action="evidence.bodies", store=store, run_ids=[rid]):
            continue
        output_text, prompt_text = _read_run_output_and_prompt(store, runs_root, rid)
        if output_text is None:
            continue
        qkey = prompt_text or (row.get("experiment_id") or "default")
        if question_key and qkey != question_key and row.get("experiment_id") != question_key:
            continue
        eligible.append(
            {
                "run_id": rid,
                "agent_id": agent,
                "experiment_id": row.get("experiment_id"),
                "question_key": qkey,
                "prompt": prompt_text,
                "output": output_text,
            }
        )

    for i in range(len(eligible)):
        for j in range(i + 1, len(eligible)):
            a, b = eligible[i], eligible[j]
            if a["agent_id"] == b["agent_id"]:
                continue
            if a["prompt"] and b["prompt"] and a["prompt"] != b["prompt"]:
                continue
            key = tuple(sorted((a["run_id"], b["run_id"])))
            if key in voted_pairs:
                continue
            exp_uri = f"experiment://{a['experiment_id']}" if a["experiment_id"] else experiment_canonical
            return {
                "experiment": exp_uri,
                "question_key": a["question_key"],
                "prompt": a["prompt"],
                "candidate_a": {"label": "Candidate A", "run_id": a["run_id"], "output": a["output"]},
                "candidate_b": {"label": "Candidate B", "run_id": b["run_id"], "output": b["output"]},
            }
    return None


def eval_api_router() -> APIRouter:  # FastAPI router exposing the guarded Evaluation Workbench endpoints
    """Build the guarded Phase 5 /api/v1/evals router."""
    router = api_router(prefix="/api/v1/evals", tags=["evals"])

    @router.get("/summary")
    @require("run.read", resource="*")
    async def eval_summary(
        request: Request,
        org: str | None = Query(default=None),
        domain: str | None = Query(default=None),
        env: str | None = Query(default=None),
        app: str | None = Query(default=None),
        experiment: str | None = Query(default=None),
        actor: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return filtered run counts, tokens, USD cost, latency percentiles and agreement."""
        store = _require_evidence(request)
        exp_canon, exp_lookup = _clean_exp_query(experiment)
        clean_app = _clean_app_uri(app)
        _authorize_eval_target(request, principal, action="run.read", store=store, experiment=exp_canon, app=clean_app)
        summ = _filtered_summary(
            request,
            principal,
            store,
            org=_clean_opt(org),
            domain=_clean_opt(domain),
            env=_clean_opt(env),
            app=clean_app,
            experiment=exp_lookup,
            actor=_clean_opt(actor),
            action="run.read",
        )
        return {**summ, "grant_id": grant.id}

    @router.get("/leaderboard")
    @require("run.read", resource="*")
    async def eval_leaderboard(
        request: Request,
        org: str | None = Query(default=None),
        domain: str | None = Query(default=None),
        env: str | None = Query(default=None),
        app: str | None = Query(default=None),
        experiment: str | None = Query(default=None),
        group_by: str = Query(default="agent"),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return ranked agent or model rows combining composite scores, Elo, cost and latency."""
        if group_by not in {"agent", "model"}:
            raise HTTPException(status_code=400, detail="group_by must be 'agent' or 'model'")
        store = _require_evidence(request)
        exp_canon, exp_lookup = _clean_exp_query(experiment)
        clean_org = _clean_opt(org)
        clean_domain = _clean_opt(domain)
        clean_env = _clean_opt(env)
        clean_app = _clean_app_uri(app)
        _authorize_eval_target(request, principal, action="run.read", store=store, experiment=exp_canon, app=clean_app)

        summ = _filtered_summary(
            request,
            principal,
            store,
            org=clean_org,
            domain=clean_domain,
            env=clean_env,
            app=clean_app,
            experiment=exp_lookup,
            action="run.read",
        )
        elo_rows = _filtered_elo(
            request,
            principal,
            store,
            experiment=exp_canon,
            group_by=group_by,
            action="run.read",
        )
        elo_map = {r["player"]: r for r in elo_rows}

        # Map each (experiment_id, agent_id) group to representative recent run IDs for Evidence click-through.
        sample_runs: dict[tuple[str | None, str | None], list[str]] = {}
        app_run_set = set(store.runs_of_app(clean_app)) if clean_app else None
        candidate_ids = store.runs_of_experiment(exp_lookup) if exp_lookup else store.list_runs()
        for rid in reversed(candidate_ids):
            if app_run_set is not None and rid not in app_run_set:
                continue
            row = store.run(rid)
            if row is None:  # pragma: no cover - concurrent deletion guard
                continue
            if clean_org and row.get("org") != clean_org:
                continue
            if clean_domain and row.get("domain") != clean_domain:
                continue
            if clean_env and row.get("env") != clean_env:
                continue
            if not _can_eval_target(request, principal, action="run.read", store=store, run_ids=[rid]):
                continue
            key = (row.get("experiment_id"), row.get("agent_id"))
            bucket = sample_runs.setdefault(key, [])
            if len(bucket) < 5:
                bucket.append(rid)

        all_metrics: set[str] = set()
        rows: list[dict[str, Any]] = []
        for g in summ["by_group"]:
            g_exp = g["experiment_id"]
            if g_exp and not _can_eval_target(
                request, principal, action="run.read", store=store, experiment=g_exp
            ):  # pragma: no cover - already filtered by _filtered_summary
                continue
            mean_scores: dict[str, float] = dict(g.get("scores") or {})
            all_metrics.update(mean_scores.keys())
            composite = g.get("composite_score")
            player_key = g["agent_id"] if group_by == "agent" else g["model"]
            elo_entry = elo_map.get(player_key or "")
            rows.append(
                {
                    "agent_id": g["agent_id"],
                    "model": g["model"],
                    "experiment_id": g_exp,
                    "runs": g["runs"],
                    "completed": g["completed"],
                    "failed": g["failed"],
                    "composite_score": composite,
                    "mean_scores": mean_scores,
                    "elo_rating": elo_entry["rating"] if elo_entry else None,
                    "elo_matches": elo_entry["matches"] if elo_entry else 0,
                    "cost_usd": g["cost_usd"],
                    "saved_cache_cost_usd": g["saved_cache_cost_usd"],
                    "input_tokens": g["input_tokens"],
                    "output_tokens": g["output_tokens"],
                    "cached_tokens": g["cached_tokens"],
                    "reasoning_tokens": g["reasoning_tokens"],
                    "latency_p50_ms": g["latency_p50_ms"],
                    "latency_p95_ms": g["latency_p95_ms"],
                    "sample_run_ids": sample_runs.get((g_exp, g["agent_id"]), []),
                }
            )

        rows.sort(
            key=lambda r: (
                -(r["composite_score"] if r["composite_score"] is not None else -1.0),
                -(r["elo_rating"] if r["elo_rating"] is not None else -1.0),
                r["cost_usd"],
                str(r["agent_id"] or ""),
            )
        )
        return {
            "rows": rows,
            "metrics": sorted(all_metrics),
            "agreement": summ["agreement"],
            "totals": {
                "total_runs": summ["total_runs"],
                "status_counts": summ["status_counts"],
                "tokens": summ["tokens"],
                "cost": summ["cost"],
                "latency_ms": summ["latency_ms"],
            },
            "group_by": group_by,
            "grant_id": grant.id,
        }

    @router.get("/assessments")
    @require("evidence.read", resource="*")
    async def list_assessments(
        request: Request,
        run_id: str | None = Query(default=None),
        target_kind: str | None = Query(default=None),
        target_id: str | None = Query(default=None),
        name: str | None = Query(default=None),
        source: str | None = Query(default=None),
        experiment: str | None = Query(default=None),
        include_runs: bool = Query(default=False),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List recorded assessments, optionally including target run outputs and agreement stats."""
        store = _require_evidence(request)
        clean_rid = _validate_run_id(run_id) if _clean_opt(run_id) else None
        clean_tk = _clean_opt(target_kind)
        clean_tid = _clean_opt(target_id)
        clean_name = _clean_opt(name)
        clean_src = _clean_opt(source)
        exp_canon, exp_lookup = _clean_exp_query(experiment)

        if clean_tk is not None and clean_tk not in {"run", "span"}:
            raise HTTPException(status_code=400, detail="target_kind must be 'run' or 'span'")
        if clean_src is not None and clean_src not in {"human", "judge", "code", "imported"}:
            raise HTTPException(status_code=400, detail="source must be one of human, judge, code, imported")

        auth_rids: list[str] = []
        if clean_rid:
            auth_rids.append(clean_rid)
        if clean_tk == "run" and clean_tid:
            _validate_run_id(clean_tid)
            if clean_tid not in auth_rids:
                auth_rids.append(clean_tid)
        _authorize_eval_target(
            request,
            principal,
            action="evidence.read",
            store=store,
            run_ids=auth_rids,
            experiment=exp_canon,
            span_id=clean_tid if clean_tk == "span" else None,
        )
        raw_items = store.assessments(
            run_id=clean_rid,
            target_kind=clean_tk,
            target_id=clean_tid,
            name=clean_name,
            source=clean_src,
            experiment=exp_canon,
        )
        items: list[dict[str, Any]] = []
        for a in raw_items:
            tk = str(a["target_kind"])
            tid = str(a["target_id"])
            allowed = _can_eval_target(
                request,
                principal,
                action="evidence.read",
                store=store,
                run_ids=[tid] if tk == "run" else (),
                span_id=tid if tk == "span" else None,
            )
            if allowed:
                items.append(a)

        summ = _filtered_summary(request, principal, store, experiment=exp_lookup, action="evidence.read")
        runs_payload: list[dict[str, Any]] = []
        if include_runs:
            sup: JobSupervisor | None = request.app.state.job_supervisor
            runs_root = sup.runs_root if sup is not None else None
            if clean_rid is not None:
                rids = [clean_rid]
            elif exp_lookup is not None:
                rids = store.runs_of_experiment(exp_lookup)
            else:
                rids = store.list_runs()
            for rid in reversed(rids):
                row = store.run(rid)
                if row is None:  # pragma: no cover - concurrent deletion guard
                    continue
                if not _can_eval_target(request, principal, action="evidence.read", store=store, run_ids=[rid]):
                    continue
                san = _sanitize_run_row(row)
                if _can_eval_target(request, principal, action="evidence.bodies", store=store, run_ids=[rid]):
                    output_text, prompt_text = _read_run_output_and_prompt(store, runs_root, rid)
                    san["prompt"] = prompt_text
                    san["output"] = output_text
                else:
                    san["prompt"] = None
                    san["output"] = None
                runs_payload.append(san)
        return {
            "assessments": items,
            "runs": runs_payload,
            "agreement": summ["agreement"],
            "grant_id": grant.id,
        }

    @router.post("/assessments", status_code=201)
    @require("eval.write", resource="*")
    async def create_assessment(
        payload: CreateAssessmentPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Record a new human, judge, code or imported assessment on a run or span."""
        store = _require_writable_evidence(request)
        if payload.target_kind not in {"run", "span"}:
            raise HTTPException(status_code=400, detail="target_kind must be 'run' or 'span'")
        if payload.target_kind == "run":
            _validate_run_id(payload.target_id)
        elif not _ASMT_ID_RE.fullmatch(payload.target_id):
            raise HTTPException(status_code=400, detail="invalid span target_id")
        _authorize_eval_target(
            request,
            principal,
            action="eval.write",
            store=store,
            run_ids=[payload.target_id] if payload.target_kind == "run" else (),
            span_id=payload.target_id if payload.target_kind == "span" else None,
        )
        # Always bind recorded author to the authenticated principal to prevent actor spoofing.
        val = parse_assessment_value(payload.value) if isinstance(payload.value, str) else payload.value
        try:
            row = store.record_assessment(
                target_kind=payload.target_kind,
                target_id=payload.target_id,
                name=payload.name,
                value=val,
                rationale=payload.rationale,
                source=payload.source,
                created_by=principal.actor,
                metadata=payload.metadata,
            )
        except ProveviError as exc:
            raise HTTPException(status_code=400, detail=_scrub_paths(str(exc), store.path, store.path.parent)) from exc
        return {"assessment": row, "grant_id": grant.id}

    @router.delete("/assessments/{assessment_id}")
    @require("eval.write", resource=from_path("assessment_id"))
    async def remove_assessment(
        assessment_id: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Delete one assessment by ID from the SQLite evidence store."""
        if not _ASMT_ID_RE.fullmatch(assessment_id):
            raise HTTPException(status_code=400, detail="invalid assessment_id")
        store = _require_writable_evidence(request)
        target = _lookup_assessment_target(store, assessment_id)
        if target is None:
            raise HTTPException(status_code=404, detail=f"unknown assessment {assessment_id!r}")
        tk, tid = target
        _authorize_eval_target(
            request,
            principal,
            action="eval.write",
            store=store,
            run_ids=[tid] if tk == "run" else (),
            span_id=tid if tk == "span" else None,
        )
        deleted = store.delete_assessment(assessment_id)
        if not deleted:  # pragma: no cover - concurrent delete race
            raise HTTPException(status_code=404, detail=f"unknown assessment {assessment_id!r}")
        return {"deleted": True, "id": assessment_id, "grant_id": grant.id}

    @router.get("/pairwise")
    @require("evidence.read", resource="*")
    async def list_pairwise(
        request: Request,
        experiment: str | None = Query(default=None),
        question_key: str | None = Query(default=None),
        run_id: str | None = Query(default=None),
        include_next: bool = Query(default=True),
        group_by: str = Query(default="agent"),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return pairwise votes, Elo ratings and optionally the next unvoted blind A/B pair."""
        if group_by not in {"agent", "model", "run"}:
            raise HTTPException(status_code=400, detail="group_by must be 'agent', 'model' or 'run'")
        store = _require_evidence(request)
        exp_canon, exp_lookup = _clean_exp_query(experiment)
        clean_q = _clean_opt(question_key)
        clean_rid = _validate_run_id(run_id) if _clean_opt(run_id) else None
        _authorize_eval_target(
            request,
            principal,
            action="evidence.read",
            store=store,
            run_ids=[clean_rid] if clean_rid else (),
            experiment=exp_canon,
        )
        raw_votes = store.pairwise_votes(experiment=exp_canon, question_key=clean_q, run_id=clean_rid)
        votes = [
            v
            for v in raw_votes
            if _can_eval_target(
                request,
                principal,
                action="evidence.read",
                store=store,
                run_ids=[v["run_a"], v["run_b"]],
                experiment=v.get("experiment_id"),
            )
        ]
        elo = _filtered_elo(request, principal, store, experiment=exp_canon, group_by=group_by, action="evidence.read")
        next_pair = None
        if include_next:
            sup: JobSupervisor | None = request.app.state.job_supervisor
            runs_root = sup.runs_root if sup is not None else None
            # Always check against all existing votes in the experiment scope (not run_id-filtered votes).
            all_scope_votes = (
                store.pairwise_votes(experiment=exp_canon, question_key=clean_q) if clean_rid else raw_votes
            )
            next_pair = _select_next_pair(
                request,
                principal,
                store,
                runs_root,
                experiment_lookup=exp_lookup,
                experiment_canonical=exp_canon,
                question_key=clean_q,
                existing_votes=all_scope_votes,
            )
        return {"votes": votes, "elo": elo, "next_pair": next_pair, "grant_id": grant.id}

    @router.post("/pairwise", status_code=201)
    @require("eval.write", resource="*")
    async def create_pairwise(
        payload: CreatePairwisePayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Record one blind pairwise A/B vote and return updated Elo ratings."""
        run_a = _validate_run_id(payload.run_a)
        run_b = _validate_run_id(payload.run_b)
        store = _require_writable_evidence(request)
        explicit_exp, _ = _clean_exp_query(payload.experiment)
        _authorize_eval_target(
            request,
            principal,
            action="eval.write",
            store=store,
            run_ids=[run_a, run_b],
            experiment=explicit_exp,
        )
        try:
            vote = store.record_pairwise(
                run_a=run_a,
                run_b=run_b,
                winner=payload.winner,
                experiment=explicit_exp,
                question_key=payload.question_key,
                rationale=payload.rationale,
                created_by=principal.actor,
            )
        except ProveviError as exc:
            raise HTTPException(status_code=400, detail=_scrub_paths(str(exc), store.path, store.path.parent)) from exc
        elo_exp = explicit_exp or (f"experiment://{vote['experiment_id']}" if vote.get("experiment_id") else None)
        elo = _filtered_elo(request, principal, store, experiment=elo_exp, action="evidence.read")
        return {"vote": vote, "elo": elo, "grant_id": grant.id}

    @router.get("/elo")
    @require("evidence.read", resource="*")
    async def get_elo(
        request: Request,
        experiment: str | None = Query(default=None),
        group_by: str = Query(default="agent"),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return chronological Elo ratings grouped by agent, model or run."""
        if group_by not in {"agent", "model", "run"}:
            raise HTTPException(status_code=400, detail="group_by must be 'agent', 'model' or 'run'")
        store = _require_evidence(request)
        exp_canon, _ = _clean_exp_query(experiment)
        _authorize_eval_target(request, principal, action="evidence.read", store=store, experiment=exp_canon)
        ratings = _filtered_elo(
            request, principal, store, experiment=exp_canon, group_by=group_by, action="evidence.read"
        )
        return {"ratings": ratings, "group_by": group_by, "grant_id": grant.id}

    @router.post("/sweeps", status_code=202)
    @require("run.create", resource="*")
    async def enqueue_sweep(
        payload: EnqueueSweepPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Validate a SweepSpec (JSON or YAML) and enqueue an out-of-process sweep job."""
        sup = _require_supervisor(request)
        store = _require_evidence(request)
        if payload.mode is not None and payload.mode not in {"strict", "lenient"}:
            raise HTTPException(status_code=400, detail="mode must be 'strict' or 'lenient'")
        if (payload.sweep is None) == (payload.sweep_yaml is None):
            raise HTTPException(status_code=400, detail="provide exactly one of sweep or sweep_yaml")
        if payload.sweep_yaml is not None:
            try:
                raw_doc = load_yaml(payload.sweep_yaml)
            except Exception as exc:
                raise HTTPException(status_code=400, detail=f"invalid sweep_yaml: {exc}") from exc
            if not isinstance(raw_doc, dict):
                raise HTTPException(status_code=400, detail="sweep_yaml must parse to a YAML mapping")
            sweep_doc = dict(raw_doc)
        else:
            sweep_doc = dict(payload.sweep or {})

        run_block = sweep_doc.get("run")
        if not isinstance(run_block, dict):
            raise HTTPException(status_code=400, detail="sweep.run must be a mapping")
        if run_block.get("store") is not None:
            raise HTTPException(status_code=400, detail="sweep.run.store cannot be overridden via the web API")
        run_copy = dict(run_block)
        run_copy["actor"] = principal.actor
        sweep_doc["run"] = run_copy

        try:
            spec = SweepSpec.from_dict(sweep_doc, where="api:sweep")
        except (ProvrunError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if len(spec.setups) * len(spec.questions) > _MAX_SWEEP_CELLS:
            raise HTTPException(status_code=400, detail=f"sweep exceeds maximum of {_MAX_SWEEP_CELLS} cells")

        # Enforce unrooted file:// confinement and PermissionBroker checks synchronously.
        with _domain_errors():
            cat, _ = _open_catalog(request, principal)
        for name, st in list(cat.stores.items()):
            if _is_unrooted_file(st):
                cat.stores[name] = _BlockedFileStore(name, {})
        inherited_exp: str | None = None
        if spec.app and spec.experiment is None:
            try:
                inherited_exp = read_app(cat, spec.app).app.default_experiment
            except (ProveviError, UriError, ProvcatConfigError, StoreError, NotFound):
                inherited_exp = None
        try:
            _assert_sweep_confined(
                cat,
                spec,
                bundle_scheme_override=payload.bundle_scheme,
                inherited_exp=inherited_exp,
            )
        except ProvuiError as exc:  # pragma: no cover - enqueue guard after validation
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        eff_exp_canon, _ = _clean_exp_query(spec.experiment or inherited_exp)
        _authorize_eval_target(
            request,
            principal,
            action="run.create",
            store=store,
            experiment=eff_exp_canon,
            app=spec.app,
        )
        for allow_uri in spec.settings.allow:
            _broker_check(request, principal, action="run.create", resource=_canonical_uri_str(allow_uri))
        for q in spec.questions:
            for inp in q.inputs:
                _broker_check(request, principal, action="run.create", resource=_canonical_uri_str(inp.uri))

        try:
            rec = sup.enqueue_sweep(
                actor=principal.actor,
                sweep_dict=sweep_doc,
                app_uri=spec.app,
                experiment_uri=eff_exp_canon,
                mode=payload.mode,
                bundle_scheme=payload.bundle_scheme,
                skip_existing=payload.skip_existing,
            )
        except ProvuiError as exc:  # pragma: no cover - enqueue guard after validation
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"job": rec.to_public_dict(), "grant_id": grant.id}

    @router.post("/judges", status_code=202)
    @require("eval.write", resource="*")
    async def enqueue_judge(
        payload: EnqueueJudgePayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Validate judge parameters and enqueue an out-of-process judge worker job."""
        sup = _require_supervisor(request)
        store = _require_evidence(request)
        clean_metric = payload.metric_name.strip()
        if not _METRIC_NAME_RE.fullmatch(clean_metric):
            raise HTTPException(
                status_code=400,
                detail="metric_name must be 1-64 characters matching [A-Za-z0-9._-]",
            )
        if not math.isfinite(payload.scale_min) or not math.isfinite(payload.scale_max):
            raise HTTPException(status_code=400, detail="scale_min and scale_max must be finite numbers")
        if payload.mode not in {"contains", "regex", "llm"}:
            raise HTTPException(status_code=400, detail="mode must be 'contains', 'regex' or 'llm'")
        if payload.mode == "contains" and not (payload.contains or "").strip():
            raise HTTPException(status_code=400, detail="contains mode requires a non-empty contains string")
        if payload.mode == "regex":
            try:
                _validate_safe_regex(payload.regex or "")
            except ProvuiError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
        if payload.mode == "llm":
            if not (payload.model or "").strip():
                raise HTTPException(status_code=400, detail="llm mode requires a model identifier")
            if payload.backend not in _ALLOWED_JUDGE_BACKENDS:
                raise HTTPException(
                    status_code=400,
                    detail=f"backend must be one of {', '.join(sorted(_ALLOWED_JUDGE_BACKENDS))}",
                )
            if payload.mock_response is not None and payload.backend != "litellm":
                raise HTTPException(status_code=400, detail="mock_response is only supported for the litellm backend")

        explicit_exp, query_exp = _clean_exp_query(payload.experiment)
        # Check explicit experiment before resolving runs so unauthorized callers receive 403 before 404.
        if explicit_exp:
            _authorize_eval_target(request, principal, action="eval.write", store=store, experiment=explicit_exp)
            _authorize_eval_target(request, principal, action="evidence.bodies", store=store, experiment=explicit_exp)
            if payload.mode == "llm":
                _authorize_eval_target(request, principal, action="run.create", store=store, experiment=explicit_exp)
        target_ids = _resolve_target_run_ids(store, payload.run_ids, query_exp)
        _authorize_eval_target(
            request, principal, action="eval.write", store=store, run_ids=target_ids, experiment=explicit_exp
        )
        _authorize_eval_target(
            request, principal, action="evidence.bodies", store=store, run_ids=target_ids, experiment=explicit_exp
        )
        if payload.mode == "llm":
            _authorize_eval_target(
                request, principal, action="run.create", store=store, run_ids=target_ids, experiment=explicit_exp
            )
        try:
            rec = sup.enqueue_judge(
                actor=principal.actor,
                run_ids=target_ids,
                metric_name=clean_metric,
                rubric=payload.rubric,
                mode=payload.mode,
                contains=payload.contains,
                regex=payload.regex,
                model=payload.model,
                backend=payload.backend,
                instructions=payload.instructions,
                mock_response=payload.mock_response,
                scale_min=payload.scale_min,
                scale_max=payload.scale_max,
                experiment_uri=explicit_exp,
            )
        except ProvuiError as exc:  # pragma: no cover - enqueue guard after validation
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"job": rec.to_public_dict(), "grant_id": grant.id}

    @router.post("/mlflow-batch", status_code=202)
    @require("evidence.export", resource="*")
    async def enqueue_mlflow_batch(
        payload: EnqueueMlflowBatchPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Enqueue an out-of-process batch MLflow copy job under the server's telemetry ceiling."""
        sup = _require_supervisor(request)
        store = _require_evidence(request)
        tracking_uri: str | None = request.app.state.mlflow_tracking_uri
        max_level: str = request.app.state.mlflow_level
        if not tracking_uri:
            raise HTTPException(status_code=503, detail="MLflow export is not configured on this server")
        eff_level = payload.level or max_level
        if eff_level not in LEVELS:
            raise HTTPException(status_code=400, detail=f"level must be one of {', '.join(LEVELS)}")
        if _LEVEL_ORDER[eff_level] > _LEVEL_ORDER[max_level]:
            raise HTTPException(
                status_code=403,
                detail=f"requested level {eff_level!r} exceeds server maximum {max_level!r}",
            )
        explicit_exp, query_exp = _clean_exp_query(payload.experiment)
        if explicit_exp:
            _authorize_eval_target(request, principal, action="evidence.export", store=store, experiment=explicit_exp)
            if eff_level == "bodies":
                _authorize_eval_target(
                    request, principal, action="evidence.bodies", store=store, experiment=explicit_exp
                )
        target_ids = _resolve_target_run_ids(store, payload.run_ids, query_exp)
        _authorize_eval_target(
            request, principal, action="evidence.export", store=store, run_ids=target_ids, experiment=explicit_exp
        )
        if eff_level == "bodies":
            _authorize_eval_target(
                request, principal, action="evidence.bodies", store=store, run_ids=target_ids, experiment=explicit_exp
            )
        try:
            rec = sup.enqueue_mlflow_copy(
                actor=principal.actor,
                run_ids=target_ids,
                tracking_uri=tracking_uri,
                level=eff_level,
                redacted_uri=_redact_mlflow_tracking_uri(tracking_uri),
                experiment_uri=explicit_exp,
            )
        except ProvuiError as exc:  # pragma: no cover - enqueue guard after validation
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"job": rec.to_public_dict(), "grant_id": grant.id}

    return router
