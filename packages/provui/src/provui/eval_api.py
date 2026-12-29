"""Guarded Phase 5 API routes for the Evaluation Workbench."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import math
import re
from pathlib import Path
from typing import Any

import yaml
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from urllib.parse import unquote

from provcat import NotFound, ProvcatError, StoreError, UriError, parse
from provevi import (
    FILTER_NAME_RE,
    LEVELS,
    Experiment,
    ProveviError,
    QueryableEvidenceStore,
    delete_saved_filter,
    list_saved_filters as provevi_list_saved_filters,
    project_of_experiment,
    read_bundle_file,
    save_filter_preset as provevi_save_filter_preset,
)
from provevi.evals import (
    cohens_kappa,
    elo_ratings_from_votes,
    numeric_score,
    parse_assessment_value,
    run_model_name as _run_model_name,
    summarize_eval_runs,
)
from provrun import ProvrunError, SweepSpec, build_sweep_dag, format_sweep_dag_mermaid, lint_sweep_spec
from provrun.access import Grant
from provrun.backends import backend_supports, judge_backends
from provrun.executors import _child_slug
from provrun.spec import load_yaml

from .broker import ActionRequest, PermissionBroker
from .catalog_api import (
    _assert_safe_store,
    _canonical_uri_str,
    _domain_errors,
    _is_read_only_store,
    _local_store_roots,
    _open_catalog,
    _read_json_body,
    _scrub_local_roots,
    _store_capabilities,
)
from .errors import AccessForbiddenError, ProvuiError
from .evidence_api import _LEVEL_ORDER, _redact_mlflow_tracking_uri
from .guard import api_router, current_grant, current_principal, from_path, require
from .identity import Principal
from .jobs import JobSupervisor, execution_to_public_dict
from .noun_api import _sanitize_run_row, _validate_run_id, _validate_surface
from .worker import (
    _METRIC_NAME_RE,
    _BlockedFileStore,
    _assert_sweep_confined,
    _assert_uri_confined,
    _expand_agent_manifest_uris,
    _expand_code_pkg_uris,
    _is_unrooted_file,
    _manifest_folder_and_file_uris,
    _resolve_inherited_experiment,
    _resolve_owner_project_uri,
    _scrub_paths,
    _validate_safe_regex,
)

__all__ = ["eval_api_router"]

_MAX_SNIPPET_BYTES = 32 * 1024
_MAX_ASSET_WRITE_BYTES = 512 * 1024
_MAX_SWEEP_CELLS = 200
_ASMT_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}\Z")
_FILTER_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_BAD_URI_CHARS_RE = re.compile(r"[\s\x00-\x1f\x7f]")
_SCOPED_ASSET_SCHEMES = frozenset({"prompt", "skill", "answer"})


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
    profile_pin: str | None = None
    surface: str | None = None
    external_facing: bool = False
    runtime: str | None = None
    session_id: str | None = None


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
    reference_uri: str | None = None
    reference_text: str | None = None
    tools: list[str] = Field(default_factory=list)
    stage_candidate_bundle: bool = True
    scale_min: float = 0.0
    scale_max: float = 1.0
    profile_pin: str | None = None
    app: str | None = None
    project: str | None = None
    bundle_scheme: str | None = None
    evidence_mode: str | None = None
    surface: str | None = None
    external_facing: bool = False
    runtime: str | None = None
    session_id: str | None = None
    telemetry: dict[str, Any] | None = None


class SaveEvalConfigPayload(BaseModel):
    """Request body for PUT /api/v1/evals/config."""

    experiment: str
    experiment_yaml: str | None = None
    sweep_yaml: str | None = None
    message: str = "update experiment config"


class SaveScopedAssetPayload(BaseModel):
    """Request body for PUT /api/v1/evals/assets."""

    uri: str
    content: str
    message: str = "update asset"


class SaveAnswerFromRunPayload(BaseModel):
    """Request body for POST /api/v1/evals/answers/from-run."""

    run_id: str
    uri: str
    message: str = "save reference answer from run"


class SaveFilterPayload(BaseModel):
    """Request body for POST /api/v1/evals/saved-filters."""

    experiment: str
    name: str
    filters: dict[str, Any]
    description: str = ""
    message: str = "save filter preset"


class EnqueueMlflowBatchPayload(BaseModel):
    """Request body for POST /api/v1/evals/mlflow-batch."""

    run_ids: list[str] = Field(default_factory=list)
    experiment: str | None = None
    level: str | None = None


class LintSweepPayload(BaseModel):
    """Request body for POST /api/v1/evals/lint."""

    sweep: dict[str, Any] | None = None
    sweep_yaml: str | None = None
    check_catalog: bool = True


def _eval_exp_query_resource(request: Request) -> str:
    """Extract canonical experiment:// URI from query string for @require checks."""
    raw = request.query_params.get("experiment")
    if not raw or not raw.strip():
        return "*"
    base = raw.strip().split("?", 1)[0].split("#", 1)[0].removeprefix("experiment://").strip("/")
    return _canonical_uri_str(f"experiment://{base}") if base else "*"


async def _eval_exp_body_resource(request: Request) -> str:
    """Extract canonical experiment:// URI from a JSON body for @require checks."""
    body = await _read_json_body(request)
    raw = body.get("experiment")
    if isinstance(raw, str) and raw.strip():
        base = raw.strip().split("?", 1)[0].split("#", 1)[0].removeprefix("experiment://").strip("/")
        if base:
            return _canonical_uri_str(f"experiment://{base}")
    return "*"


def _eval_uri_query_resource(request: Request) -> str:
    """Extract canonical asset URI from query string for @require checks."""
    raw = request.query_params.get("uri")
    if raw and raw.strip():
        return _canon_no_sel(raw.strip())
    return "*"


async def _eval_uri_body_resource(request: Request) -> str:
    """Extract canonical asset URI from a JSON body for @require checks."""
    body = await _read_json_body(request)
    raw = body.get("uri")
    if isinstance(raw, str) and raw.strip():
        return _canon_no_sel(raw.strip())
    return "*"


def _extract_sweep_referenced_uris(source: dict[str, Any]) -> list[str]:
    """Collect every catalog URI referenced inside a sweep specification mapping."""
    referenced: list[str] = []
    for top_key in ("experiment", "project", "app"):
        val = source.get(top_key)
        if isinstance(val, str) and "://" in val:
            referenced.append(val)
    top_models = source.get("models")
    if isinstance(top_models, str) and "://" in top_models:
        referenced.append(top_models)
    elif isinstance(top_models, (list, tuple)):
        for m_item in top_models:
            if isinstance(m_item, str) and "://" in m_item:
                referenced.append(m_item)
    raw_setups = source.get("setups")
    if isinstance(raw_setups, (list, tuple)):
        for setup_item in raw_setups:
            if not isinstance(setup_item, dict):
                continue
            for k in (
                "agent",
                "model",
                "instructions",
                "workspace_uri",
                "code_runtime_image",
                "code_pkg_uri",
                "rlm_default_model",
            ):
                v = setup_item.get(k)
                if isinstance(v, str) and "://" in v.strip():
                    referenced.append(v.strip())
            setup_models = setup_item.get("models")
            if isinstance(setup_models, (list, tuple)):
                for m_item in setup_models:
                    if isinstance(m_item, str) and "://" in m_item.strip():
                        referenced.append(m_item.strip())
            for list_key in ("skills", "mcp_servers", "provcat_ro_prefixes", "llm_models"):
                setup_uris = setup_item.get(list_key)
                if isinstance(setup_uris, (list, tuple)):
                    for item_u in setup_uris:
                        if isinstance(item_u, str) and "://" in item_u.strip():
                            referenced.append(item_u.strip())
            setup_settings = setup_item.get("settings")
            if isinstance(setup_settings, dict):
                cp_val = setup_settings.get("code_pkg")
                if isinstance(cp_val, str) and "://" in cp_val:
                    referenced.append(cp_val.strip())
    raw_questions = source.get("questions")
    if isinstance(raw_questions, (list, tuple)):
        for q_item in raw_questions:
            if not isinstance(q_item, dict):
                continue
            for k in ("prompt", "instructions"):
                v = q_item.get(k)
                if isinstance(v, str) and "://" in v:
                    referenced.append(v)
            q_inputs = q_item.get("inputs")
            if isinstance(q_inputs, (list, tuple)):
                for inp in q_inputs:
                    if isinstance(inp, str) and "://" in inp:
                        referenced.append(inp)
                    elif isinstance(inp, dict) and isinstance(inp.get("uri"), str) and "://" in inp["uri"]:
                        referenced.append(inp["uri"])
    return referenced


def _broker_resources_for_ref(raw_uri: str) -> list[str]:
    """Expand a logical URI into its selectorless folder and manifest file resources when model://, agent:// or profile://."""
    canon = _canon_no_sel(raw_uri)
    if canon.startswith("model://"):
        folder, _, file_base = _manifest_folder_and_file_uris(raw_uri, "model.yaml")
        return list(dict.fromkeys([folder, file_base]))
    if canon.startswith("agent://"):
        folder, _, file_base = _manifest_folder_and_file_uris(raw_uri, "agent.yaml")
        return list(dict.fromkeys([folder, file_base]))
    if canon.startswith("profile://"):
        folder, _, file_base = _manifest_folder_and_file_uris(raw_uri, "profile.yaml")
        return list(dict.fromkeys([folder, file_base]))
    if canon.startswith("code+pkg://"):
        folder, _, file_base = _manifest_folder_and_file_uris(raw_uri, "code.yaml")
        return list(dict.fromkeys([folder, file_base]))
    if canon.startswith("mcp://"):
        folder, _, file_base = _manifest_folder_and_file_uris(raw_uri, "mcp.yaml")
        return list(dict.fromkeys([folder, file_base]))
    if canon.startswith("image://"):
        folder, _, file_base = _manifest_folder_and_file_uris(raw_uri, "image.yaml")
        return list(dict.fromkeys([folder, file_base]))
    return [canon]


def _confine_or_403(cat: Any, *uris: str) -> None:
    """Assert every URI resolves to a safe confined store, raising HTTP 403 otherwise."""
    try:
        for u in dict.fromkeys(uris):
            _assert_uri_confined(cat, u)
    except ProvuiError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from None


def _build_sweep_dag_payload(
    source: str | dict[str, Any] | None,
    *,
    default_actor: str | None = None,
) -> dict[str, Any] | None:
    """Return structured DAG nodes, edges, order and Mermaid source when source parses as a SweepSpec."""
    if not source:
        return None
    if isinstance(source, str):
        try:
            doc = load_yaml(source)
        except Exception:
            return None
    else:
        doc = source
    if not isinstance(doc, dict):
        return None
    doc_copy = dict(doc)
    if default_actor and isinstance(doc_copy.get("run"), dict):
        run_copy = dict(doc_copy["run"])
        run_copy.setdefault("actor", default_actor)
        doc_copy["run"] = run_copy
    try:
        spec = SweepSpec.from_dict(doc_copy, where="<sweep>")
    except (ProvrunError, ValueError, TypeError):
        return None
    dag = build_sweep_dag(spec)
    dag["mermaid"] = format_sweep_dag_mermaid(spec)
    return dag


def _matches_question_filter(
    filter_q: str,
    run_id: str,
    q_key: str,
    allowed_prompt_match: str | None,
) -> bool:
    """Match a question filter against q_key, prompt text or a dotted child run ID's slugified node ID."""
    if filter_q == q_key:
        return True
    if allowed_prompt_match is not None and filter_q == allowed_prompt_match:
        return True
    parts = run_id.split(".")
    if len(parts) == 3 and parts[0] and parts[1] and parts[2]:
        q_slug = _child_slug(filter_q)
        budget = 128 - len(parts[0]) - 2
        max_n = min(55, max(1, budget - len(parts[1]) - 9))
        expected = q_slug[:max_n].rstrip("-_") or "n"
        if q_key == expected:
            return True
    return False


def _authorize_and_lint_sweep(
    request: Request,
    principal: Principal,
    cat: Any,
    source: str | dict[str, Any],
) -> Any:
    """Block unrooted file stores, check broker + confinement on all direct and transitive sweep URIs, then lint."""
    if cat is not None:
        for name, st in list(cat.stores.items()):
            if _is_unrooted_file(st):
                cat.stores[name] = _BlockedFileStore(name, {})
        parsed_doc: Any = source
        if isinstance(source, str):
            try:
                parsed_doc = load_yaml(source)
            except Exception:
                parsed_doc = None
        if isinstance(parsed_doc, dict):
            broker: PermissionBroker = request.app.state.broker

            def _check_broker_read(raw_u: str) -> None:
                """Check broker catalog.read on raw_u."""
                for res_u in _broker_resources_for_ref(raw_u):
                    d_grant = broker.decide_action(
                        ActionRequest(principal=principal, action="catalog.read", resource=res_u)
                    )
                    if d_grant.decision != "grant":
                        raise HTTPException(
                            status_code=403,
                            detail={
                                "message": d_grant.reason or "access denied",
                                "grant_id": d_grant.id,
                                "policy": d_grant.policy,
                            },
                        )

            def _check_confined(raw_u: str) -> None:
                """Check store confinement on raw_u and its expanded manifest file URIs after broker auth."""
                _confine_or_403(cat, raw_u, *_broker_resources_for_ref(raw_u))

            direct_uris = _extract_sweep_referenced_uris(parsed_doc)
            for raw_uri in direct_uris:
                _check_broker_read(raw_uri)
            for raw_uri in direct_uris:
                _check_confined(raw_uri)
            raw_run_env = (
                str((parsed_doc.get("run") or {}).get("env") or "dev")
                if isinstance(parsed_doc.get("run"), dict)
                else "dev"
            )
            code_pkg_transitive: list[str] = []
            raw_setups = parsed_doc.get("setups")
            setup_code_pkg_seen: set[str] = set()
            if isinstance(raw_setups, (list, tuple)):
                for setup_item in raw_setups:
                    if not isinstance(setup_item, dict):
                        continue
                    s_settings = setup_item.get("settings") if isinstance(setup_item.get("settings"), dict) else {}
                    s_runtime = setup_item.get("runtime") if isinstance(setup_item.get("runtime"), str) else None
                    s_models: list[str] = []
                    if isinstance(setup_item.get("model"), str):
                        s_models.append(setup_item["model"])
                    if isinstance(setup_item.get("models"), (list, tuple)):
                        s_models.extend(m for m in setup_item["models"] if isinstance(m, str))
                    if isinstance(s_settings.get("code_pkg"), str):
                        s_models.append(s_settings["code_pkg"])
                    for raw_m_uri in s_models:
                        clean_m_uri = raw_m_uri.strip()
                        if clean_m_uri.startswith("code+pkg://"):
                            setup_code_pkg_seen.add(clean_m_uri)
                            try:
                                code_pkg_transitive.extend(
                                    _expand_code_pkg_uris(
                                        cat,
                                        clean_m_uri,
                                        settings=s_settings,
                                        env=raw_run_env,
                                        runtime=s_runtime,
                                    )
                                )
                            except ProvuiError as exc:
                                raise HTTPException(status_code=403, detail=str(exc)) from None
            for raw_uri in direct_uris:
                clean_raw = raw_uri.strip()
                if clean_raw.startswith("code+pkg://") and clean_raw not in setup_code_pkg_seen:
                    try:
                        code_pkg_transitive.extend(
                            _expand_code_pkg_uris(
                                cat,
                                clean_raw,
                                settings={},
                                env=raw_run_env,
                            )
                        )
                    except ProvuiError as exc:
                        raise HTTPException(status_code=403, detail=str(exc)) from None
            transitive_all: list[str] = list(code_pkg_transitive)
            if isinstance(raw_setups, (list, tuple)):
                for setup_item in raw_setups:
                    if not isinstance(setup_item, dict):
                        continue
                    ag_ref = setup_item.get("agent")
                    if isinstance(ag_ref, str) and ag_ref.strip().startswith("agent://"):
                        ag_clean = ag_ref.strip()
                        raw_m = setup_item.get("model")
                        raw_ms = setup_item.get("models")
                        has_model_override = (isinstance(raw_m, str) and bool(raw_m.strip())) or (
                            isinstance(raw_ms, (list, tuple))
                            and bool(raw_ms)
                            and all(isinstance(m, str) and bool(m.strip()) for m in raw_ms)
                        )
                        raw_instr = setup_item.get("instructions")
                        has_instr_override = isinstance(raw_instr, str) and bool(raw_instr.strip())
                        raw_sk = setup_item.get("skills")
                        has_skills_override = isinstance(raw_sk, (list, tuple)) and any(
                            isinstance(s, str) and bool(s.strip()) for s in raw_sk
                        )
                        raw_mcps = setup_item.get("mcp_servers")
                        has_mcp_override = isinstance(raw_mcps, (list, tuple)) and any(
                            isinstance(m, str) and bool(m.strip()) for m in raw_mcps
                        )
                        raw_ro = setup_item.get("provcat_ro_prefixes")
                        has_ro_override = isinstance(raw_ro, (list, tuple)) and any(
                            isinstance(r, str) and bool(r.strip()) for r in raw_ro
                        )
                        raw_llms = setup_item.get("llm_models")
                        has_llm_models_override = isinstance(raw_llms, (list, tuple)) and any(
                            isinstance(m, str) and bool(m.strip()) for m in raw_llms
                        )
                        raw_cri = setup_item.get("code_runtime_image")
                        has_cri_override = isinstance(raw_cri, str) and bool(raw_cri.strip())
                        raw_cpu = setup_item.get("code_pkg_uri")
                        has_cpu_override = isinstance(raw_cpu, str) and bool(raw_cpu.strip())
                        raw_rdm = setup_item.get("rlm_default_model")
                        has_rdm_override = isinstance(raw_rdm, str) and bool(raw_rdm.strip())
                        try:
                            ag_exp = _expand_agent_manifest_uris(
                                cat,
                                ag_clean,
                                has_model_override=has_model_override,
                                has_instr_override=has_instr_override,
                                has_skills_override=has_skills_override,
                                has_mcp_override=has_mcp_override,
                                has_ro_override=has_ro_override,
                                has_llm_models_override=has_llm_models_override,
                                has_code_runtime_image_override=has_cri_override,
                                has_code_pkg_uri_override=has_cpu_override,
                                has_rlm_default_model_override=has_rdm_override,
                            )
                            transitive_all.extend(ag_exp)
                            for exp_u in ag_exp:
                                if exp_u.strip().startswith("code+pkg://"):
                                    _check_broker_read(exp_u)
                                    _check_confined(exp_u)
                                    transitive_all.extend(
                                        _expand_code_pkg_uris(
                                            cat,
                                            exp_u.strip(),
                                            settings=setup_item.get("settings")
                                            if isinstance(setup_item.get("settings"), dict)
                                            else {},
                                            env=raw_run_env,
                                            runtime=setup_item.get("runtime")
                                            if isinstance(setup_item.get("runtime"), str)
                                            else None,
                                        )
                                    )
                        except ProvuiError as exc:
                            raise HTTPException(status_code=403, detail=str(exc)) from None
            dedup_transitive = list(dict.fromkeys(transitive_all))
            for t_uri in dedup_transitive:
                _check_broker_read(t_uri)
            for t_uri in dedup_transitive:
                _check_confined(t_uri)
    res = lint_sweep_spec(source, catalog=cat)
    roots = _local_store_roots(cat=cat, source=request.app.state.catalog_source)
    if not roots or not res.issues:
        return res
    return dataclasses.replace(
        res,
        issues=tuple(dataclasses.replace(i, message=_scrub_local_roots(i.message, roots)) for i in res.issues),
    )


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
    """Normalize a project:// or app:// URI without selectors or trailing slashes."""
    stripped = raw.strip()
    if _BAD_URI_CHARS_RE.search(stripped):
        raise HTTPException(status_code=400, detail="invalid app or project URI")
    base = stripped.split("?", 1)[0].split("#", 1)[0]
    if base.startswith("project://"):
        scheme = "project"
        core = base.removeprefix("project://").strip("/")
    else:
        scheme = "app"
        core = base.removeprefix("app://").strip("/")
    if not core or "://" in core or ":" in core:
        raise HTTPException(status_code=400, detail="invalid app or project URI")
    return _canonical_uri_str(f"{scheme}://{core}")


def _agreement_label(val: Any) -> str:
    """Normalize booleans, numbers and strings so equivalent ratings match (e.g. 1 and 1.0)."""
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, (int, float)):
        return f"{float(val):g}"
    text = str(val).strip()
    low = text.lower()
    if low in ("true", "false"):
        return low
    try:
        num = float(text)
    except ValueError:
        return low
    return f"{num:g}" if math.isfinite(num) else low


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


def _require_evidence(request: Request) -> QueryableEvidenceStore:
    """Return the configured read-only evidence store or raise HTTP 503."""
    store: QueryableEvidenceStore | None = request.app.state.evidence_store
    if store is None:
        raise HTTPException(status_code=503, detail="evidence store is not configured")
    return store


def _scrub_store_error(exc: Exception, store: QueryableEvidenceStore) -> str:
    """Scrub local store paths from an error message when the store is file-backed."""
    path = store.storage_path()
    return _scrub_paths(str(exc), path, path.parent) if path is not None else str(exc)


def _require_writable_evidence(request: Request) -> QueryableEvidenceStore:
    """Open the configured evidence store in writable mode or raise HTTP 503."""
    ro = _require_evidence(request)
    try:
        return ro.open_writable()
    except ProveviError as exc:  # pragma: no cover - defensive open failure
        raise HTTPException(status_code=503, detail=_scrub_store_error(exc, ro)) from exc


def _require_supervisor(request: Request) -> JobSupervisor:
    """Return the configured JobSupervisor or raise HTTP 503."""
    sup: JobSupervisor | None = request.app.state.job_supervisor
    if sup is None:
        raise HTTPException(status_code=503, detail="job queue is not configured")
    return sup


def _owning_run_ids_for_target(store: QueryableEvidenceStore, target_kind: str, target_id: str) -> list[str]:
    """Return the run IDs that own a run or span assessment target."""
    if target_kind == "run":
        return [target_id]
    return store.runs_of_span(target_id)


def _lookup_assessment_target(store: QueryableEvidenceStore, assessment_id: str) -> tuple[str, str] | None:
    """Return (target_kind, target_id) for assessment_id, or None if absent."""
    return store.assessment_target(assessment_id)


def _run_experiment_uris(store: QueryableEvidenceStore, run_ids: list[str]) -> list[str]:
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
    store: QueryableEvidenceStore,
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
    from .web_guard import _run_resources

    for rid in all_rids:
        # Check canonical 6-segment run:// URI, custom bundle URI, bare aliases, and owning resources.
        for res in _run_resources(rid, store):
            _add(res)
        row = store.run(rid)
        if row is not None:
            if isinstance(row.get("project_uri"), str) and row["project_uri"].strip():
                _add(_canon_no_sel(row["project_uri"]))
            if isinstance(row.get("app_uri"), str) and row["app_uri"].strip():
                _add(_normalize_app_uri(row["app_uri"]))
    for exp_uri in _run_experiment_uris(store, all_rids):
        _add(exp_uri)
    return resources


def _canon_no_sel(uri: str) -> str:
    """Canonicalize, strip whitespace, and percent-decode a catalog URI with any ?at= selector removed."""
    cleaned = uri.strip()
    try:
        return str(parse(cleaned).with_selector(None))
    except UriError:
        return unquote(cleaned).split("?", 1)[0].rstrip("/") or cleaned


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
    store: QueryableEvidenceStore,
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
    store: QueryableEvidenceStore,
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


def _filtered_elo(
    request: Request,
    principal: Principal,
    store: QueryableEvidenceStore,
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
    return elo_ratings_from_votes(store, permitted, group_by=group_by)


def _filtered_summary(
    request: Request,
    principal: Principal,
    store: QueryableEvidenceStore,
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
    if app and app.startswith("project://"):
        app_set: set[str] | None = set(store.runs_of_project(app))
    elif app:
        app_set = set(store.runs_of_app(app))
    else:
        app_set = None
    cand_ids = store.runs_of_experiment(experiment) if experiment else store.list_runs()
    scoped_rows: list[dict[str, Any]] = []
    for rid in cand_ids:
        if app_set is not None and rid not in app_set:
            continue
        row = store.run(rid)
        if row is None or row.get("run_kind") in ("dag", "judge"):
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
        proj_arg = app if isinstance(app, str) and app.startswith("project://") else None
        app_arg = app if isinstance(app, str) and not app.startswith("project://") else None
        return store.summary(
            org=org, domain=domain, env=env, project=proj_arg, app=app_arg, experiment=experiment, actor=actor
        )
    return summarize_eval_runs(store, allowed_rows, experiment=experiment)


def _try_open_catalog(request: Request, principal: Principal) -> Any:
    """Best-effort open the request's provcat Catalog with unrooted file:// stores confined."""
    try:
        cat, _ = _open_catalog(request, principal)
        for name, st in list(cat.stores.items()):
            if _is_unrooted_file(st):
                cat.stores[name] = _BlockedFileStore(name, {})
        return cat
    except Exception:
        return None


def _read_run_output_and_prompt(
    store: QueryableEvidenceStore,
    runs_root: Path | None,
    run_id: str,
    *,
    catalog: Any = None,
) -> tuple[str | None, str | None]:
    """Safely read a bounded output/response.txt snippet (catalog-first) and prompt text for one run."""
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
                    prompt_text = raw_p[:4000]
                break
    except ProveviError:  # pragma: no cover - defensive read fallback
        pass

    # Catalog-first read from pinned run:// bundle so --runs-root may be empty or absent.
    row = store.run(run_id)
    pinned_bundle = row.get("pinned_bundle") if isinstance(row, dict) else None
    if isinstance(pinned_bundle, str) and pinned_bundle and catalog is not None:
        try:
            raw = read_bundle_file(catalog, pinned_bundle, "output/response.txt")
            if raw is not None:
                return raw[:_MAX_SNIPPET_BYTES].decode("utf-8", errors="replace"), prompt_text
        except Exception:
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


def _read_payload_json(
    store: QueryableEvidenceStore,
    runs_root: Path | None,
    run_id: str,
    digest: str,
    *,
    catalog: Any = None,
) -> Any:
    """Read a run payload by SHA-256 catalog-first, falling back to local disk."""
    raw: bytes | None = None
    row = store.run(run_id)
    pinned = row.get("pinned_bundle") if isinstance(row, dict) else None
    if isinstance(pinned, str) and pinned and catalog is not None:
        try:
            raw = read_bundle_file(catalog, pinned, f"evidence/payloads/{digest}")
        except Exception:  # pragma: no cover - fallback to local payload
            raw = None
    if raw is None:
        ev_folder: Path | None = None
        allow_store_read = runs_root is None
        if runs_root is not None:
            if not run_id or "/" in run_id or "\\" in run_id or run_id in {".", ".."}:
                return None
            run_dir = runs_root / run_id
            ev_dir = run_dir / "evidence"
            if run_dir.is_symlink() or ev_dir.is_symlink():
                return None
            if ev_dir.is_dir():
                if not ev_dir.resolve().is_relative_to(runs_root.resolve()):
                    return None
                ev_folder = ev_dir
                allow_store_read = True
            elif not ev_dir.exists() and store.uses_external_payloads():
                allow_store_read = True
        if allow_store_read:
            try:
                rec = store.read_run(run_id, folder=ev_folder)
                raw = rec.payload_bytes(digest)
            except Exception:  # pragma: no cover - fallback to local payload
                raw = None
    if raw is None:
        return None
    text = raw[: _MAX_SNIPPET_BYTES * 2].decode("utf-8", errors="replace")
    try:
        return json.loads(text)
    except ValueError:
        return text


def _build_run_trace(
    request: Request,
    principal: Principal,
    store: QueryableEvidenceStore,
    runs_root: Path | None,
    run_id: str,
    *,
    include_messages: bool,
    catalog: Any,
) -> dict[str, Any]:
    """Build a structured provevi trace tree for one run, gating message bodies independently."""
    from datetime import datetime, timezone

    row = store.run(run_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"unknown run {run_id!r}")
    can_bodies = _can_eval_target(request, principal, action="evidence.bodies", store=store, run_ids=[run_id])
    want_bodies = include_messages and can_bodies
    messages_redacted = include_messages and not can_bodies

    def _iso_ms(raw: Any) -> float | None:
        """Convert ISO-8601 string to epoch milliseconds."""
        if not isinstance(raw, str) or not raw:  # pragma: no cover - defensive timestamp guard
            return None
        try:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            dt = dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
            return dt.timestamp() * 1000.0
        except ValueError:  # pragma: no cover - malformed timestamp guard
            return None

    spans: list[dict[str, Any]] = []
    trace_id: str | None = None
    totals = {
        "input_tokens": 0,
        "output_tokens": 0,
        "cached_tokens": 0,
        "reasoning_tokens": 0,
        "cost_usd": 0.0,
        "saved_cache_cost_usd": 0.0,
    }
    first_ts: float | None = None
    for line in store.read_run(run_id).lines():
        try:
            ev = json.loads(line)
        except ValueError:  # pragma: no cover - corrupt event line guard
            continue
        ev_type = str(ev.get("type") or "")
        data = ev.get("data") or {}
        if trace_id is None and isinstance(data.get("trace_id"), str):
            trace_id = data["trace_id"]
        ts_ms = _iso_ms(ev.get("time"))
        if first_ts is None and ts_ms is not None:
            first_ts = ts_ms
        if ev_type not in {
            "run_created",
            "prompt_rendered",
            "model_called",
            "tool_called",
            "trace_imported",
            "run_completed",
            "run_failed",
            "run_paused",
        }:
            continue
        span_item: dict[str, Any] = {
            "seq": ev.get("seq"),
            "type": ev_type,
            "component": ev.get("component"),
            "time": ev.get("time"),
            "offset_ms": round(ts_ms - first_ts, 2) if ts_ms is not None and first_ts is not None else 0.0,
            "duration_ms": data.get("duration_ms") or data.get("elapsed_ms"),
            "span_id": data.get("span_id"),
            "parent_span_id": data.get("parent_span_id"),
            "model": data.get("model"),
            "tool": data.get("tool"),
            "finish_reason": data.get("finish_reason"),
            "payload_sha": ev.get("payload"),
        }
        if ev_type == "model_called":
            for k in ("input_tokens", "output_tokens", "cached_tokens", "reasoning_tokens"):
                v = data.get(k)
                if isinstance(v, int) and not isinstance(v, bool):
                    span_item[k] = v
                    totals[k] += v
            for k in ("cost_usd", "saved_cache_cost_usd"):
                v = data.get(k)
                if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v):
                    span_item[k] = round(float(v), 8)
                    totals[k] += float(v)
        if want_bodies and isinstance(ev.get("payload"), str):
            span_item["messages"] = _read_payload_json(store, runs_root, run_id, ev["payload"], catalog=catalog)
        spans.append(span_item)

    totals["cost_usd"] = round(totals["cost_usd"], 8)
    totals["saved_cache_cost_usd"] = round(totals["saved_cache_cost_usd"], 8)
    mlflow_uri: str | None = request.app.state.mlflow_tracking_uri
    return {
        "run_id": run_id,
        "status": row.get("status"),
        "agent_id": row.get("agent_id"),
        "model": _run_model_name(store, run_id),
        "trace_id": trace_id,
        "spans": spans,
        "totals": totals,
        "messages_included": want_bodies,
        "messages_redacted": messages_redacted,
        "mlflow": {
            "configured": bool(mlflow_uri),
            "tracking_uri": _redact_mlflow_tracking_uri(mlflow_uri) if mlflow_uri else None,
        },
    }


def _resolve_target_run_ids(
    store: QueryableEvidenceStore,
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
        exp_rids = store.runs_of_experiment(experiment_lookup)
        judge_run_ids: set[str] = set()
        for rid in exp_rids:
            for asmt in store.assessments(target_kind="run", target_id=rid):
                meta = asmt.get("metadata")
                if isinstance(meta, dict) and isinstance(meta.get("judge_run_id"), str):
                    judge_run_ids.add(meta["judge_run_id"])
        for rid in exp_rids:
            row = store.run(rid)
            if (
                row is not None
                and row.get("status") == "completed"
                and row.get("run_kind") not in ("dag", "judge")
                and rid not in judge_run_ids
                and rid not in resolved
            ):
                resolved.append(rid)
    if not resolved:
        raise HTTPException(status_code=400, detail="provide at least one valid run_id or experiment")
    return resolved


def _select_next_pair(
    request: Request,
    principal: Principal,
    store: QueryableEvidenceStore,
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
    cat = _try_open_catalog(request, principal)
    for rid in candidate_ids:
        row = store.run(rid)
        if row is None or row.get("status") != "completed" or row.get("run_kind") in ("dag", "judge"):
            continue
        agent = str(row.get("agent_id") or "")
        if "/judge-" in agent or agent.startswith("judge-"):
            continue
        if not _can_eval_target(request, principal, action="evidence.read", store=store, run_ids=[rid]):
            continue
        if not _can_eval_target(request, principal, action="evidence.bodies", store=store, run_ids=[rid]):
            continue
        output_text, prompt_text = _read_run_output_and_prompt(store, runs_root, rid, catalog=cat)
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
        project: str | None = Query(default=None),
        app: str | None = Query(default=None),
        experiment: str | None = Query(default=None),
        actor: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return filtered run counts, tokens, USD cost, latency percentiles and agreement."""
        store = _require_evidence(request)
        exp_canon, exp_lookup = _clean_exp_query(experiment)
        clean_owner = _clean_app_uri(project or app)
        _authorize_eval_target(
            request, principal, action="run.read", store=store, experiment=exp_canon, app=clean_owner
        )
        summ = _filtered_summary(
            request,
            principal,
            store,
            org=_clean_opt(org),
            domain=_clean_opt(domain),
            env=_clean_opt(env),
            app=clean_owner,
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
        project: str | None = Query(default=None),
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
        clean_owner = _clean_app_uri(project or app)
        _authorize_eval_target(
            request, principal, action="run.read", store=store, experiment=exp_canon, app=clean_owner
        )

        summ = _filtered_summary(
            request,
            principal,
            store,
            org=clean_org,
            domain=clean_domain,
            env=clean_env,
            app=clean_owner,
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
        app_run_set = (
            set(store.runs_of_project(clean_owner))
            if clean_owner and clean_owner.startswith("project://")
            else (set(store.runs_of_app(clean_owner)) if clean_owner else None)
        )
        candidate_ids = store.runs_of_experiment(exp_lookup) if exp_lookup else store.list_runs()
        for rid in reversed(candidate_ids):
            if app_run_set is not None and rid not in app_run_set:
                continue
            row = store.run(rid)
            if row is None or row.get("run_kind") in ("dag", "judge"):  # pragma: no cover - defensive check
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
        span_owners_cache: dict[str, list[str]] = {}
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
            if not allowed:
                continue
            row_out = dict(a)
            if tk == "run":
                row_out["run_id"] = tid
            elif tk == "span":
                if tid not in span_owners_cache:
                    owners = _owning_run_ids_for_target(store, "span", tid)
                    span_owners_cache[tid] = [
                        oid
                        for oid in owners
                        if _can_eval_target(
                            request,
                            principal,
                            action="evidence.read",
                            store=store,
                            run_ids=[oid],
                        )
                    ]
                readable_owners = span_owners_cache[tid]
                if clean_rid and clean_rid in readable_owners:
                    row_out["run_id"] = clean_rid
                else:
                    row_out["run_id"] = readable_owners[0] if readable_owners else None
            items.append(row_out)

        summ = _filtered_summary(request, principal, store, experiment=exp_lookup, action="evidence.read")
        runs_payload: list[dict[str, Any]] = []
        if include_runs:
            sup: JobSupervisor | None = request.app.state.job_supervisor
            runs_root = sup.runs_root if sup is not None else None
            cat = _try_open_catalog(request, principal)
            if clean_rid is not None:
                rids = [clean_rid]
            elif exp_lookup is not None:
                rids = store.runs_of_experiment(exp_lookup)
            else:
                rids = store.list_runs()
            for rid in reversed(rids):
                row = store.run(rid)
                if row is None or row.get("run_kind") in ("dag", "judge"):
                    continue
                if not _can_eval_target(request, principal, action="evidence.read", store=store, run_ids=[rid]):
                    continue
                san = _sanitize_run_row(row)
                if _can_eval_target(request, principal, action="evidence.bodies", store=store, run_ids=[rid]):
                    output_text, prompt_text = _read_run_output_and_prompt(store, runs_root, rid, catalog=cat)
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
            raise HTTPException(status_code=400, detail=_scrub_store_error(exc, store)) from exc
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
            raise HTTPException(status_code=400, detail=_scrub_store_error(exc, store)) from exc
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
        eff_profile_pin: str | None = None
        for raw_cand in (payload.profile_pin, run_copy.get("profile_pin"), sweep_doc.get("profile_pin")):
            if raw_cand is None:
                continue
            if not isinstance(raw_cand, str) or not raw_cand.strip():
                raise HTTPException(status_code=400, detail="profile_pin must be a non-empty profile:// URI")
            try:
                parsed_pin = parse(raw_cand.strip())
            except UriError as exc:
                raise HTTPException(status_code=400, detail=f"profile_pin is not a valid URI: {exc}") from None
            if parsed_pin.scheme != "profile":
                raise HTTPException(status_code=400, detail="profile_pin must start with profile://")
            canon_pin = str(parsed_pin)
            if eff_profile_pin is not None and canon_pin != eff_profile_pin:
                raise HTTPException(status_code=400, detail="conflicting profile_pin values")
            eff_profile_pin = canon_pin
        if eff_profile_pin is not None:
            run_copy["profile_pin"] = eff_profile_pin
        else:
            run_copy.pop("profile_pin", None)
        sweep_doc.pop("profile_pin", None)
        sweep_doc["run"] = run_copy

        try:
            spec = SweepSpec.from_dict(sweep_doc, where="api:sweep")
        except (ProvrunError, ValueError, TypeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if len(spec.setups) * len(spec.questions) > _MAX_SWEEP_CELLS:
            raise HTTPException(status_code=400, detail=f"sweep exceeds maximum of {_MAX_SWEEP_CELLS} cells")
        has_q_mock = any(q.mock_response is not None for q in spec.questions)
        for setup in spec.setups:
            has_s_mock = isinstance(setup.settings, dict) and setup.settings.get("mock_response") is not None
            if (has_q_mock or has_s_mock) and (
                getattr(setup, "tool_mode", "direct") != "direct"
                or getattr(setup, "rlm_default_model", None) is not None
            ):
                raise HTTPException(
                    status_code=400,
                    detail="mock_response is forbidden when tool_mode != 'direct' or rlm_default_model is set",
                )

        # Enforce unrooted file:// confinement and PermissionBroker checks synchronously.
        with _domain_errors(source=request.app.state.catalog_source):
            cat, _ = _open_catalog(request, principal)
        for name, st in list(cat.stores.items()):
            if _is_unrooted_file(st):
                cat.stores[name] = _BlockedFileStore(name, {})
        inherited_exp: str | None = None
        default_proj_uri: str | None = None
        for owner_uri in dict.fromkeys(u for u in (spec.project, spec.app) if u):
            canon_owner = _canon_no_sel(owner_uri)
            _broker_check(request, principal, action="catalog.read", resource=canon_owner)
            _broker_check(request, principal, action="run.create", resource=canon_owner)
        derived_project = _resolve_owner_project_uri(spec.project, spec.app, store)
        if derived_project and derived_project != spec.project:
            canon_derived = _canon_no_sel(derived_project)
            _broker_check(request, principal, action="catalog.read", resource=canon_derived)
            _broker_check(request, principal, action="run.create", resource=canon_derived)
        sweep_surface = _validate_surface(payload.surface) if payload.surface is not None else None
        if spec.app is not None and spec.project is not None:
            from provevi.apps import project_of_app as _project_of_app

            try:
                app_proj = _project_of_app(spec.app)
            except ProveviError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None
            if app_proj != spec.project.split("?", 1)[0].rstrip("/"):
                raise HTTPException(
                    status_code=400,
                    detail=f"app {spec.app} belongs to project {app_proj}, not {spec.project}",
                )
        if spec.app is not None:
            from provevi.apps import AppNotFound, read_app as _read_app
            from provrun.runner import validate_app_runtime as _validate_app_runtime

            try:
                app_record = _read_app(cat, spec.app)
            except AppNotFound:
                app_record = None
            except ProveviError as exc:
                raise HTTPException(status_code=400, detail=f"invalid app manifest for {spec.app}: {exc}") from None
            if app_record is not None:
                proj_def_exp: str | None = None
                if spec.experiment is None and app_record.app.default_experiment is None:
                    proj_def_exp = _resolve_inherited_experiment(cat, derived_project, None)
                try:
                    eff_profile_pin = _validate_app_runtime(
                        app_record,
                        env=spec.settings.env,
                        mode=payload.mode,
                        experiment=spec.experiment,
                        project_default_experiment=proj_def_exp,
                        profile_pin=eff_profile_pin,
                        surface=sweep_surface,
                    )
                except ProvrunError as exc:
                    raise HTTPException(status_code=400, detail=str(exc)) from None
        if spec.experiment is None:
            if derived_project is not None or spec.app is not None:
                inherited_exp = _resolve_inherited_experiment(cat, derived_project, spec.app)
            elif cat.resolver.handles("experiment"):
                default_proj_uri = f"project://{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/default"
                _broker_check(request, principal, action="catalog.read", resource=default_proj_uri)
                _broker_check(request, principal, action="run.create", resource=default_proj_uri)
                inherited_exp = (
                    _resolve_inherited_experiment(cat, default_proj_uri, None)
                    or f"experiment://{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/default/default"
                )

        eff_exp_canon, _ = _clean_exp_query(spec.experiment or inherited_exp)
        if eff_exp_canon:
            _broker_check(request, principal, action="catalog.read", resource=eff_exp_canon)
        _authorize_eval_target(
            request,
            principal,
            action="run.create",
            store=store,
            experiment=eff_exp_canon,
            app=spec.app,
        )
        for allow_uri in spec.settings.allow:
            _broker_check(request, principal, action="run.create", resource=_canon_no_sel(allow_uri))
        for q in spec.questions:
            for inp in q.inputs:
                _broker_check(request, principal, action="run.create", resource=_canon_no_sel(inp.uri))
        direct_assets: list[str] = []
        for setup in spec.setups:
            if setup.agent and "://" in setup.agent.strip():
                direct_assets.append(setup.agent.strip())
            if "://" in setup.model.strip():
                direct_assets.append(setup.model.strip())
            if setup.instructions and "://" in setup.instructions.strip():
                direct_assets.append(setup.instructions.strip())
            if getattr(setup, "workspace_uri", None) and "://" in str(setup.workspace_uri).strip():
                direct_assets.append(str(setup.workspace_uri).strip())
            if getattr(setup, "code_runtime_image", None) and "://" in str(setup.code_runtime_image).strip():
                direct_assets.append(str(setup.code_runtime_image).strip())
            if getattr(setup, "code_pkg_uri", None) and "://" in str(setup.code_pkg_uri).strip():
                direct_assets.append(str(setup.code_pkg_uri).strip())
            if getattr(setup, "rlm_default_model", None) and "://" in str(setup.rlm_default_model).strip():
                direct_assets.append(str(setup.rlm_default_model).strip())
            raw_cp = setup.settings.get("code_pkg") if isinstance(setup.settings, dict) else None
            if isinstance(raw_cp, str) and "://" in raw_cp.strip():
                direct_assets.append(raw_cp.strip())
            raw_skills = getattr(setup, "skills", ())
            direct_assets.extend(sk.strip() for sk in raw_skills)
            direct_assets.extend(getattr(setup, "mcp_servers", ()))
            direct_assets.extend(getattr(setup, "provcat_ro_prefixes", ()))
            direct_assets.extend(getattr(setup, "llm_models", ()))
            if getattr(setup, "provcat_ro_prefixes", ()):
                ro_u = f"mcp://{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/provcat-ro"
                _broker_check(request, principal, action="run.create", resource=ro_u)
        for q in spec.questions:
            if "://" in q.prompt:
                direct_assets.append(q.prompt)
            if q.instructions and "://" in q.instructions:
                direct_assets.append(q.instructions)
        for asset_uri in dict.fromkeys(direct_assets):
            for res_u in _broker_resources_for_ref(asset_uri):
                _broker_check(request, principal, action="catalog.read", resource=res_u)
                _broker_check(request, principal, action="run.create", resource=res_u)
        if eff_profile_pin:
            for res_u in _broker_resources_for_ref(eff_profile_pin):
                _broker_check(request, principal, action="catalog.read", resource=res_u)
                _broker_check(request, principal, action="run.create", resource=res_u)

        for owner_uri in dict.fromkeys(
            u for u in (spec.project, spec.app, derived_project, default_proj_uri, eff_exp_canon) if u
        ):
            try:
                _assert_uri_confined(cat, owner_uri)
            except ProvuiError as exc:
                raise HTTPException(status_code=403, detail=str(exc)) from exc

        transitive_assets: list[str] = []
        inherited_ro_flags: list[bool] = []
        for setup in spec.setups:
            if setup.agent and "://" in setup.agent:
                try:
                    transitive_assets.extend(
                        _expand_agent_manifest_uris(
                            cat,
                            setup.agent,
                            has_model_override=bool(setup.model.strip()),
                            has_instr_override=bool(setup.instructions and setup.instructions.strip()),
                            has_skills_override=any(isinstance(s, str) and bool(s.strip()) for s in setup.skills),
                            has_mcp_override=bool(getattr(setup, "mcp_servers", ())),
                            has_ro_override=bool(getattr(setup, "provcat_ro_prefixes", ())),
                            has_llm_models_override=bool(getattr(setup, "llm_models", ())),
                            has_code_runtime_image_override=bool(getattr(setup, "code_runtime_image", None)),
                            has_code_pkg_uri_override=bool(getattr(setup, "code_pkg_uri", None)),
                            has_rlm_default_model_override=bool(getattr(setup, "rlm_default_model", None)),
                            out_has_ro=inherited_ro_flags,
                        )
                    )
                except ProvuiError as exc:
                    raise HTTPException(status_code=403, detail=str(exc)) from None
        if inherited_ro_flags:
            ro_u = f"mcp://{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/provcat-ro"
            _broker_check(request, principal, action="run.create", resource=ro_u)
        for t_uri in dict.fromkeys(transitive_assets):
            for res_u in _broker_resources_for_ref(t_uri):
                _broker_check(request, principal, action="catalog.read", resource=res_u)
                _broker_check(request, principal, action="run.create", resource=res_u)

        try:
            _assert_sweep_confined(
                cat,
                spec,
                bundle_scheme_override=payload.bundle_scheme,
                inherited_exp=inherited_exp,
                runtime=payload.runtime,
                mode=payload.mode,
            )
        except ProvuiError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc

        from provrun.runner import _normalize_runtime_name, _valid_session_id, preflight_isolated_sweep

        from .jobs_api import _build_server_base_telemetry_policy

        sweep_runtime: str | None = None
        if payload.runtime is not None:
            try:
                sweep_runtime = _normalize_runtime_name(payload.runtime)
            except ProvrunError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None
        sweep_session_id: str | None = None
        if payload.session_id is not None:
            if not _valid_session_id(payload.session_id):
                raise HTTPException(status_code=400, detail="invalid session_id")
            sweep_session_id = payload.session_id

        try:
            sweep_base_policy, sweep_base_policy_doc = _build_server_base_telemetry_policy(request, live_level=None)
            if spec.telemetry:
                sweep_base_policy.narrow(spec.telemetry)
        except ProveviError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None

        def _check_sweep_profile_hop_pf(hop_uri: str) -> None:
            """Authorize and confine every ancestor profile URI during sweep preflight."""
            for res_u in _broker_resources_for_ref(hop_uri):
                _broker_check(request, principal, action="catalog.read", resource=res_u)
            h_folder, h_file_sel, h_file_base = _manifest_folder_and_file_uris(hop_uri, "profile.yaml")
            try:
                for h_u in dict.fromkeys((hop_uri, h_folder, h_file_sel, h_file_base)):
                    _assert_uri_confined(cat, h_u)
            except ProvuiError as exc:
                raise HTTPException(status_code=403, detail=str(exc)) from exc

        def _check_sweep_code_source_uri(src_u: str) -> None:
            """Authorize and confine each code source URI required by a code+pkg sweep setup."""
            canon_src = _canonical_uri_str(src_u).split("?", 1)[0].rstrip("/") or _canonical_uri_str(src_u)
            _broker_check(request, principal, action="catalog.read", resource=canon_src)
            _broker_check(request, principal, action="run.create", resource=canon_src)
            _confine_or_403(cat, src_u)

        def _check_sweep_image_uri(img_u: str) -> None:
            """Authorize and confine each container image:// URI required by a sweep setup."""
            img_folder, img_file_sel, img_file_base = _manifest_folder_and_file_uris(img_u, "image.yaml")
            for res_u in dict.fromkeys(
                (
                    img_folder.split("?", 1)[0].rstrip("/"),
                    img_file_base.split("?", 1)[0].rstrip("/"),
                )
            ):
                _broker_check(request, principal, action="catalog.read", resource=res_u)
                _broker_check(request, principal, action="run.create", resource=res_u)
            _confine_or_403(cat, img_u, img_folder, img_file_sel, img_file_base)

        def _check_sweep_llm_model_uri(lm_u: str) -> None:
            """Authorize and confine each code.yaml llm_models model:// URI before reading model.yaml."""
            lm_folder, lm_file_sel, lm_file_base = _manifest_folder_and_file_uris(lm_u, "model.yaml")
            for res_u in dict.fromkeys(
                (
                    lm_folder.split("?", 1)[0].rstrip("/"),
                    lm_file_base.split("?", 1)[0].rstrip("/"),
                )
            ):
                _broker_check(request, principal, action="catalog.read", resource=res_u)
                _broker_check(request, principal, action="run.create", resource=res_u)
            _confine_or_403(cat, lm_u, lm_folder, lm_file_sel, lm_file_base)

        try:
            pf_sweep = preflight_isolated_sweep(
                cat,
                spec,
                mode=payload.mode,
                bundle_scheme=payload.bundle_scheme,
                project=spec.project or derived_project,
                app=spec.app,
                profile_pin=eff_profile_pin,
                runtime=sweep_runtime,
                surface=sweep_surface,
                external_facing=payload.external_facing,
                resolve_app_metadata=False,
                inherited_experiment=inherited_exp,
                on_profile_visit=_check_sweep_profile_hop_pf,
                on_code_source_uri=_check_sweep_code_source_uri,
                on_image_uri=_check_sweep_image_uri,
                on_llm_model_uri=_check_sweep_llm_model_uri,
            )
            sweep_cred_refs = list(pf_sweep.credential_refs)
        except (ProvrunError, ProveviError, ProvcatError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None

        sweep_resolved_images: dict[str, dict[str, Any]] = {}
        if pf_sweep.setup_images:
            from provrun.cli_images import materialize_isolated_sweep_images
            from provrun.context import evidence_mode as _ev_mode

            from .images_api import _prepare_web_image_secrets

            eff_sw_mode = _ev_mode(spec.settings.env, payload.mode)
            try:
                web_sm = _prepare_web_image_secrets(
                    request,
                    cat,
                    tuple(img_ref for _, img_ref in pf_sweep.setup_images),
                    org=spec.settings.org,
                    mode=eff_sw_mode,
                )
                sweep_resolved_images = materialize_isolated_sweep_images(
                    cat,
                    spec,
                    setup_images=pf_sweep.setup_images,
                    mode=eff_sw_mode,
                    profile=pf_sweep.profile,
                    secrets_manager=web_sm,
                    ambient_credentials_allowed=False,
                )
            except (ProvrunError, ProveviError, ProvcatError) as exc:
                roots = _local_store_roots(cat=cat, source=request.app.state.catalog_source)
                raise HTTPException(status_code=400, detail=_scrub_local_roots(str(exc), roots)) from None

        try:
            rec = sup.enqueue_sweep(
                actor=principal.actor,
                sweep_dict=sweep_doc,
                app_uri=spec.app,
                project_uri=spec.project or derived_project,
                experiment_uri=eff_exp_canon,
                mode=payload.mode,
                bundle_scheme=payload.bundle_scheme,
                skip_existing=payload.skip_existing,
                profile_pin=eff_profile_pin,
                surface=sweep_surface,
                external_facing=payload.external_facing,
                runtime=sweep_runtime,
                session_id=sweep_session_id,
                base_policy=sweep_base_policy_doc,
                credential_refs=sweep_cred_refs,
                resolved_images=sweep_resolved_images or None,
            )
        except ProvuiError as exc:  # pragma: no cover - enqueue guard after validation
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"execution": execution_to_public_dict(rec, redact_roots=sup.redact_roots()), "grant_id": grant.id}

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
        if payload.mode not in {"contains", "regex", "llm", "reference", "agentic", "elo"}:
            raise HTTPException(
                status_code=400, detail="mode must be 'contains', 'regex', 'llm', 'reference', 'agentic' or 'elo'"
            )
        if payload.mode == "contains" and not (payload.contains or "").strip():
            raise HTTPException(status_code=400, detail="contains mode requires a non-empty contains string")
        if payload.mode == "regex":
            try:
                _validate_safe_regex(payload.regex or "")
            except ProvuiError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
        clean_model = payload.model.strip() if isinstance(payload.model, str) and payload.model.strip() else None
        clean_instructions = (
            payload.instructions.strip()
            if isinstance(payload.instructions, str) and payload.instructions.strip()
            else None
        )
        clean_ref_uri = (
            payload.reference_uri.strip()
            if isinstance(payload.reference_uri, str) and payload.reference_uri.strip()
            else None
        )
        clean_ref_text = payload.reference_text if isinstance(payload.reference_text, str) else None
        if payload.mode == "reference" and (clean_ref_uri is None) == (clean_ref_text is None):
            raise HTTPException(
                status_code=400, detail="reference mode requires exactly one of reference_uri or reference_text"
            )
        uses_llm = payload.mode in {"llm", "agentic"} or (
            payload.mode in {"reference", "elo"} and clean_model is not None
        )
        if payload.mode in {"llm", "agentic"} and not clean_model:
            raise HTTPException(status_code=400, detail=f"{payload.mode} mode requires a model identifier")
        if payload.tools and payload.mode != "agentic":
            raise HTTPException(status_code=400, detail="tools are only supported for agentic judge mode")
        if uses_llm:
            allowed_judges = judge_backends()
            if not allowed_judges:
                raise HTTPException(status_code=400, detail="no judge backends are registered")
            if payload.backend not in allowed_judges:
                raise HTTPException(
                    status_code=400,
                    detail=f"backend must be one of {', '.join(sorted(allowed_judges))}",
                )
            if payload.tools and not backend_supports(payload.backend, "supports_tools"):
                raise HTTPException(
                    status_code=400, detail=f"tools are not supported with the {payload.backend} backend"
                )
            if payload.mock_response is not None and (
                not backend_supports(payload.backend, "supports_offline_mock") or payload.tools
            ):
                raise HTTPException(
                    status_code=400,
                    detail="mock_response is only supported for offline-mock backends without tools",
                )
        from provrun.runner import _normalize_runtime_name, _valid_session_id

        from .jobs_api import _build_server_base_telemetry_policy

        judge_ev_mode: str | None = None
        if payload.evidence_mode is not None:
            clean_ev_mode = payload.evidence_mode.strip().lower()
            if clean_ev_mode not in {"strict", "lenient"}:
                raise HTTPException(status_code=400, detail="evidence_mode must be 'strict' or 'lenient'")
            judge_ev_mode = clean_ev_mode
        judge_runtime: str | None = None
        if payload.runtime is not None:
            try:
                judge_runtime = _normalize_runtime_name(payload.runtime)
            except ProvrunError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None
        judge_surface = _validate_surface(payload.surface) if payload.surface is not None else None
        judge_session_id: str | None = None
        if payload.session_id is not None:
            if not _valid_session_id(payload.session_id):
                raise HTTPException(status_code=400, detail="invalid session_id")
            judge_session_id = payload.session_id
        clean_j_profile = (
            payload.profile_pin.strip()
            if isinstance(payload.profile_pin, str) and payload.profile_pin.strip()
            else None
        )
        clean_j_app = payload.app.strip() if isinstance(payload.app, str) and payload.app.strip() else None
        clean_j_project = (
            payload.project.strip() if isinstance(payload.project, str) and payload.project.strip() else None
        )
        clean_j_bundle = (
            payload.bundle_scheme.strip()
            if isinstance(payload.bundle_scheme, str) and payload.bundle_scheme.strip()
            else None
        )
        try:
            judge_base_policy, judge_base_policy_doc = _build_server_base_telemetry_policy(request, live_level=None)
            if payload.telemetry:
                judge_base_policy.narrow(payload.telemetry)
        except ProveviError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None

        derived_j_project = _resolve_owner_project_uri(clean_j_project, clean_j_app, store)
        judge_assets = list(
            dict.fromkeys(
                u
                for u in (
                    clean_model,
                    clean_instructions,
                    clean_ref_uri,
                    clean_j_profile,
                    clean_j_app,
                    clean_j_project,
                    derived_j_project,
                )
                if isinstance(u, str) and "://" in u
            )
        )
        # Authorize judge assets, explicit experiment, and caller run_ids BEFORE confinement/resolution
        # so denied callers always get 403 rather than leaking store layout (400) or run existence (404).
        for j_uri in judge_assets:
            for res_u in _broker_resources_for_ref(j_uri):
                _broker_check(request, principal, action="catalog.read", resource=res_u)
                if uses_llm and j_uri != clean_ref_uri:
                    _broker_check(request, principal, action="run.create", resource=res_u)

        explicit_exp, query_exp = _clean_exp_query(payload.experiment)
        if explicit_exp:
            _authorize_eval_target(request, principal, action="eval.write", store=store, experiment=explicit_exp)
            _authorize_eval_target(request, principal, action="evidence.bodies", store=store, experiment=explicit_exp)
            if uses_llm:
                _authorize_eval_target(request, principal, action="run.create", store=store, experiment=explicit_exp)
        if payload.run_ids:
            pre_ids = [_validate_run_id(r) for r in payload.run_ids]
            _authorize_eval_target(
                request, principal, action="eval.write", store=store, run_ids=pre_ids, experiment=explicit_exp
            )
            _authorize_eval_target(
                request, principal, action="evidence.bodies", store=store, run_ids=pre_ids, experiment=explicit_exp
            )
            if uses_llm:
                _authorize_eval_target(
                    request, principal, action="run.create", store=store, run_ids=pre_ids, experiment=explicit_exp
                )
        target_ids = _resolve_target_run_ids(store, payload.run_ids, query_exp)
        if payload.mode == "elo" and len(target_ids) < 2:
            raise HTTPException(status_code=400, detail="elo mode requires at least two completed runs")
        _authorize_eval_target(
            request, principal, action="eval.write", store=store, run_ids=target_ids, experiment=explicit_exp
        )
        _authorize_eval_target(
            request, principal, action="evidence.bodies", store=store, run_ids=target_ids, experiment=explicit_exp
        )
        if uses_llm:
            _authorize_eval_target(
                request, principal, action="run.create", store=store, run_ids=target_ids, experiment=explicit_exp
            )
        target_rows = [r for rid in target_ids for r in (store.run(rid),) if isinstance(r, dict)]
        target_orgs = {
            str(r.get("org")).strip()
            for r in target_rows
            if isinstance(r.get("org"), str) and str(r.get("org")).strip()
        }
        judge_org = next(iter(target_orgs)) if len(target_orgs) == 1 else principal.org
        judge_cred_refs: list[str] = []
        if judge_assets or (uses_llm and clean_model) or clean_j_bundle:
            with _domain_errors(source=request.app.state.catalog_source):
                j_cat, _ = _open_catalog(request, principal)
            for name, st in list(j_cat.stores.items()):
                if _is_unrooted_file(st):
                    j_cat.stores[name] = _BlockedFileStore(name, {})
            for j_uri in judge_assets:
                try:
                    _assert_uri_confined(j_cat, j_uri)
                except ProvuiError as exc:
                    raise HTTPException(status_code=403, detail=str(exc)) from exc
            eff_j_project = clean_j_project or derived_j_project
            distinct_scopes: list[tuple[str, str, str, str | None]] = list(
                dict.fromkeys(
                    (
                        str(r.get("org") or judge_org or "default"),
                        str(r.get("domain") or "eval"),
                        str(r.get("env") or "dev"),
                        explicit_exp
                        or (
                            f"experiment://{str(r.get('experiment_id')).strip().lstrip('/')}"
                            if not clean_j_app
                            and isinstance(r.get("experiment_id"), str)
                            and str(r.get("experiment_id")).strip()
                            else None
                        ),
                    )
                    for r in target_rows
                )
            ) or [(judge_org or "default", "eval", "dev", explicit_exp)]
            if clean_j_bundle:
                from provrun.spec import AgentSpec as _JAgentSpec, RunFile as _JRunFile, RunSettings as _JRunSettings

                from .worker import _assert_bundle_scheme_confined

                for s_org, s_domain, s_env, s_exp in distinct_scopes:
                    try:
                        _assert_bundle_scheme_confined(
                            j_cat,
                            _JRunFile(
                                settings=_JRunSettings(
                                    org=s_org,
                                    domain=s_domain,
                                    env=s_env,
                                    actor=principal.actor,
                                    bundle_scheme=clean_j_bundle,
                                ),
                                agent=_JAgentSpec(
                                    name=f"judge-{clean_metric}",
                                    backend=payload.backend,
                                    model=clean_model or "openai/gpt-4o-mini",
                                    prompt="grade",
                                ),
                                experiment=s_exp,
                                app=clean_j_app,
                                project=eff_j_project,
                            ),
                        )
                    except ProvuiError as exc:
                        raise HTTPException(status_code=403, detail=str(exc)) from exc
            if uses_llm and clean_model:
                from provrun.runner import preflight_isolated_run
                from provrun.spec import AgentSpec, RunFile, RunSettings

                def _check_judge_profile_hop(hop_uri: str) -> None:
                    """Authorize and confine every ancestor profile URI during judge preflight."""
                    for res_u in _broker_resources_for_ref(hop_uri):
                        _broker_check(request, principal, action="catalog.read", resource=res_u)
                    h_folder, h_file_sel, h_file_base = _manifest_folder_and_file_uris(hop_uri, "profile.yaml")
                    try:
                        for h_u in dict.fromkeys((hop_uri, h_folder, h_file_sel, h_file_base)):
                            _assert_uri_confined(j_cat, h_u)
                    except ProvuiError as exc:
                        raise HTTPException(status_code=403, detail=str(exc)) from exc

                agg_cred_refs: list[str] = []
                eff_j_tools = list(payload.tools) if payload.mode == "agentic" else []
                for s_org, s_domain, s_env, s_exp in distinct_scopes:
                    syn_j_rf = RunFile(
                        settings=RunSettings(
                            org=s_org,
                            domain=s_domain,
                            env=s_env,
                            actor=principal.actor,
                            bundle_scheme=clean_j_bundle,
                            profile_pin=clean_j_profile,
                        ),
                        agent=AgentSpec(
                            name=f"judge-{clean_metric}",
                            backend=payload.backend,
                            model=clean_model,
                            prompt="grade",
                            instructions=clean_instructions or "",
                            tools=eff_j_tools,
                        ),
                        experiment=s_exp,
                        app=clean_j_app,
                        project=eff_j_project,
                        telemetry=payload.telemetry,
                    )
                    try:
                        pf_j = preflight_isolated_run(
                            j_cat,
                            syn_j_rf,
                            mode=judge_ev_mode,
                            bundle_scheme=clean_j_bundle,
                            project=eff_j_project,
                            app=clean_j_app,
                            profile_pin=clean_j_profile,
                            runtime=judge_runtime,
                            surface=judge_surface,
                            external_facing=payload.external_facing,
                            lease_model_credentials=(
                                payload.mock_response is None or clean_j_profile is not None or clean_j_app is not None
                            ),
                            on_profile_visit=_check_judge_profile_hop,
                        )
                        agg_cred_refs.extend(pf_j.credential_refs)
                        if pf_j.profile_pin is not None:
                            for res_u in _broker_resources_for_ref(pf_j.profile_pin):
                                _broker_check(request, principal, action="run.create", resource=res_u)
                            clean_j_profile = pf_j.profile_pin
                    except (ProvrunError, ProveviError, ProvcatError) as exc:
                        raise HTTPException(status_code=400, detail=str(exc)) from None
                judge_cred_refs = list(dict.fromkeys(agg_cred_refs))
        try:
            rec = sup.enqueue_judge(
                actor=principal.actor,
                run_ids=target_ids,
                metric_name=clean_metric,
                rubric=payload.rubric,
                mode=payload.mode,
                contains=payload.contains,
                regex=payload.regex,
                model=clean_model,
                backend=payload.backend,
                instructions=clean_instructions,
                mock_response=payload.mock_response,
                reference_uri=clean_ref_uri,
                reference_text=clean_ref_text,
                tools=payload.tools if payload.mode == "agentic" else [],
                stage_candidate_bundle=payload.stage_candidate_bundle,
                scale_min=payload.scale_min,
                scale_max=payload.scale_max,
                experiment_uri=explicit_exp,
                project_uri=clean_j_project or derived_j_project,
                app_uri=clean_j_app,
                profile_pin=clean_j_profile,
                bundle_scheme=clean_j_bundle,
                evidence_mode=judge_ev_mode,
                surface=judge_surface,
                external_facing=payload.external_facing,
                runtime=judge_runtime,
                session_id=judge_session_id,
                telemetry=payload.telemetry,
                base_policy=judge_base_policy_doc,
                scope={"org": judge_org} if judge_org else None,
                credential_refs=judge_cred_refs,
            )
        except ProvuiError as exc:  # pragma: no cover - enqueue guard after validation
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"execution": execution_to_public_dict(rec, redact_roots=sup.redact_roots()), "grant_id": grant.id}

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
        if payload.run_ids:
            pre_ids = [_validate_run_id(r) for r in payload.run_ids]
            _authorize_eval_target(
                request, principal, action="evidence.export", store=store, run_ids=pre_ids, experiment=explicit_exp
            )
            if eff_level == "bodies":
                _authorize_eval_target(
                    request, principal, action="evidence.bodies", store=store, run_ids=pre_ids, experiment=explicit_exp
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
        return {"execution": execution_to_public_dict(rec, redact_roots=sup.redact_roots()), "grant_id": grant.id}

    @router.get("/runs")
    @require("run.read", resource="*")
    async def list_eval_runs(
        request: Request,
        project: str | None = Query(default=None),
        app: str | None = Query(default=None),
        experiment: str | None = Query(default=None),
        question: str | None = Query(default=None),
        model: str | None = Query(default=None),
        setup: str | None = Query(default=None),
        input_uri: str | None = Query(default=None, alias="input"),
        status: str | None = Query(default=None),
        judge: str | None = Query(default=None),
        verdict: str | None = Query(default=None),
        disagree: bool | None = Query(default=None),
        elo_status: str | None = Query(default=None),
        include_dag: bool = Query(default=False),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return multi-axis filtered runs, facets, DAG edges and win matrix for the workbench."""
        from datetime import datetime, timezone

        store = _require_evidence(request)
        exp_canon, exp_lookup = _clean_exp_query(experiment)
        clean_owner = _clean_app_uri(project or app)
        _authorize_eval_target(
            request, principal, action="run.read", store=store, experiment=exp_canon, app=clean_owner
        )

        clean_q = _clean_opt(question)
        clean_model = _clean_opt(model)
        clean_setup = _clean_opt(setup)
        clean_input = _clean_opt(input_uri)
        clean_status = _clean_opt(status)
        clean_judge = _clean_opt(judge)
        clean_verdict = _clean_opt(verdict)
        clean_elo = _clean_opt(elo_status)
        if clean_elo is not None and clean_elo not in {"voted", "unvoted"}:
            raise HTTPException(status_code=400, detail="elo_status must be 'voted' or 'unvoted'")

        sup: JobSupervisor | None = request.app.state.job_supervisor
        runs_root = sup.runs_root if sup is not None else None
        cat = _try_open_catalog(request, principal)
        broker: PermissionBroker = request.app.state.broker

        candidate_ids = store.runs_of_experiment(exp_lookup) if exp_lookup else store.list_runs()
        if clean_owner is not None:
            owner_ids = (
                set(store.runs_of_project(clean_owner))
                if clean_owner.startswith("project://")
                else set(store.runs_of_app(clean_owner))
            )
            candidate_ids = [rid for rid in candidate_ids if rid in owner_ids]
        raw_votes = store.pairwise_votes(experiment=exp_canon)
        allowed_votes: list[dict[str, Any]] = []
        votes_by_run: dict[str, list[dict[str, Any]]] = {}
        for v in raw_votes:
            if not _can_eval_target(
                request,
                principal,
                action="evidence.read",
                store=store,
                run_ids=[v["run_a"], v["run_b"]],
                experiment=v.get("experiment_id"),
            ):
                continue
            allowed_votes.append(v)
            votes_by_run.setdefault(v["run_a"], []).append(v)
            votes_by_run.setdefault(v["run_b"], []).append(v)

        all_runs: list[dict[str, Any]] = []
        facets: dict[str, set[str]] = {
            "questions": set(),
            "models": set(),
            "setups": set(),
            "inputs": set(),
            "statuses": set(),
            "judges": set(),
        }
        dag_edges: list[dict[str, str]] = []
        run_setup_map: dict[str, str] = {}

        for rid in reversed(candidate_ids):
            row = store.run(rid)
            if row is None:  # pragma: no cover - concurrent deletion guard
                continue
            rkind = str(row.get("run_kind") or "agent")
            if rkind == "judge" or (not include_dag and rkind == "dag"):
                continue
            if not _can_eval_target(request, principal, action="run.read", store=store, run_ids=[rid]):
                continue

            agent_id = str(row.get("agent_id") or "")
            setup_name = agent_id.rsplit("/", 1)[-1] if "/" in agent_id else (agent_id or rid)
            run_setup_map[rid] = setup_name
            model_name = _run_model_name(store, rid)

            # Inspect run_created & model_called events for prompt, instructions, model_pinned, tokens & cost.
            prompt_text: str | None = None
            instructions_text: str | None = None
            model_pinned: str | None = None
            prompt_pinned: str | None = None
            in_t = out_t = cache_t = reas_t = 0
            c_usd = s_usd = 0.0
            try:
                for line in store.read_run(rid).lines():
                    try:
                        ev = json.loads(line)
                    except ValueError:  # pragma: no cover - corrupt line guard
                        continue
                    etype = ev.get("type")
                    d = ev.get("data") or {}
                    if etype == "run_created":
                        sp = d.get("spec") or {}
                        if isinstance(sp.get("prompt"), str):
                            prompt_text = sp["prompt"]
                        if isinstance(sp.get("instructions"), str):
                            instructions_text = sp["instructions"]
                        if isinstance(d.get("model_pinned"), str):
                            model_pinned = d["model_pinned"]
                        if isinstance(d.get("prompt_pinned"), str):
                            prompt_pinned = d["prompt_pinned"]
                    elif etype == "model_called":
                        for key_n, acc in (
                            ("input_tokens", 0),
                            ("output_tokens", 1),
                            ("cached_tokens", 2),
                            ("reasoning_tokens", 3),
                        ):
                            v = d.get(key_n)
                            if isinstance(v, int) and not isinstance(v, bool):
                                if acc == 0:
                                    in_t += v
                                elif acc == 1:
                                    out_t += v
                                elif acc == 2:
                                    cache_t += v
                                else:
                                    reas_t += v
                        cv = d.get("cost_usd")
                        if isinstance(cv, (int, float)) and not isinstance(cv, bool) and math.isfinite(cv):
                            c_usd += float(cv)
                        sv = d.get("saved_cache_cost_usd")
                        if isinstance(sv, (int, float)) and not isinstance(sv, bool) and math.isfinite(sv):
                            s_usd += float(sv)
            except ProveviError:  # pragma: no cover - defensive read fallback
                pass

            can_bodies = _can_eval_target(request, principal, action="evidence.bodies", store=store, run_ids=[rid])
            prompt_lines = (prompt_text or "").strip().splitlines()
            q_key = prompt_lines[0][:120] if (can_bodies and prompt_lines) else (row.get("experiment_id") or rid)
            # Extract node slug from dotted child run IDs when present (run-... .setup.question[-hash]).
            parts = rid.split(".")
            if len(parts) == 3 and parts[2]:
                q_key = re.sub(r"-[0-9a-f]{8}$", "", parts[2]) or parts[2]

            # Independently check each referenced input URI through the same PermissionBroker.
            raw_inputs = store.inputs(rid)
            gated_inputs: list[dict[str, Any]] = []
            input_uris_for_filter: list[str] = []
            for inp in raw_inputs:
                iuri = str(inp.get("uri") or "")
                canon_in = _canon_no_sel(iuri)
                ig = broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=canon_in))
                if ig.decision == "grant":
                    gated_inputs.append({**inp, "redacted": False})
                    input_uris_for_filter.append(iuri)
                    if canon_in and canon_in != iuri:
                        input_uris_for_filter.append(canon_in)
                    facets["inputs"].add(canon_in)
                else:
                    gated_inputs.append(
                        {
                            "seq": inp.get("seq"),
                            "uri": "<redacted>",
                            "pinned": None,
                            "sha256": None,
                            "agent_path": inp.get("agent_path"),
                            "redacted": True,
                            "grant_id": ig.id,
                            "policy": ig.policy,
                        }
                    )

            # Assessments & disagreement check (gated by evidence.read, including span targets).
            can_ev = _can_eval_target(request, principal, action="evidence.read", store=store, run_ids=[rid])
            asmts = (
                [
                    {**a, "run_id": rid}
                    for a in store.assessments(run_id=rid)
                    if a.get("target_kind") != "span"
                    or _can_eval_target(
                        request,
                        principal,
                        action="evidence.read",
                        store=store,
                        span_id=str(a.get("target_id") or ""),
                    )
                ]
                if can_ev
                else []
            )
            scores_by_metric: dict[str, list[float]] = {}
            human_lbl: dict[str, str] = {}
            judge_lbl: dict[str, str] = {}
            judge_names: set[str] = set()
            verdicts: set[str] = set()
            for a in asmts:
                m_name = str(a["name"])
                val = a["value"]
                meta = a.get("metadata") or {}
                s_min = float(meta.get("scale_min", 0.0)) if isinstance(meta.get("scale_min"), (int, float)) else 0.0
                s_max = float(meta.get("scale_max", 1.0)) if isinstance(meta.get("scale_max"), (int, float)) else 1.0
                ns = numeric_score(val, scale_min=s_min, scale_max=s_max)
                if ns is not None:
                    scores_by_metric.setdefault(m_name, []).append(ns)
                if val is not None:
                    lbl = _agreement_label(val)
                    verdicts.add(lbl)
                    if a["source"] == "human":
                        human_lbl[m_name] = lbl
                    elif a["source"] == "judge":
                        judge_lbl[m_name] = lbl
                        if a.get("created_by"):
                            judge_names.add(str(a["created_by"]))
                            facets["judges"].add(str(a["created_by"]))

            mean_scores = {k: round(sum(v) / len(v), 4) for k, v in sorted(scores_by_metric.items()) if v}
            composite = round(sum(mean_scores.values()) / len(mean_scores), 4) if mean_scores else None
            has_disagree = any(human_lbl[m] != judge_lbl[m] for m in human_lbl if m in judge_lbl)

            output_text: str | None = None
            if can_bodies:
                output_text, _ = _read_run_output_and_prompt(store, runs_root, rid, catalog=cat)

            lat_ms: float | None = None
            if row.get("started_at") and row.get("ended_at"):
                try:
                    t0 = datetime.fromisoformat(str(row["started_at"]).replace("Z", "+00:00"))
                    t1 = datetime.fromisoformat(str(row["ended_at"]).replace("Z", "+00:00"))
                    t0 = t0 if t0.tzinfo else t0.replace(tzinfo=timezone.utc)
                    t1 = t1 if t1.tzinfo else t1.replace(tzinfo=timezone.utc)
                    lat_ms = round(max(0.0, (t1 - t0).total_seconds() * 1000.0), 2)
                except ValueError:  # pragma: no cover - malformed timestamp guard
                    pass

            deps = list(row.get("depends_on_runs") or [])
            for d_rid in deps:
                if _can_eval_target(request, principal, action="run.read", store=store, run_ids=[d_rid]):
                    dag_edges.append({"from": d_rid, "to": rid})

            facets["questions"].add(q_key)
            facets["models"].add(model_name)
            facets["setups"].add(setup_name)
            facets["statuses"].add(str(row.get("status") or "unknown"))

            # Apply multi-axis filters (never match redacted prompt bodies when evidence.bodies is denied).
            allowed_prompt_match = (prompt_text or "").strip() if can_bodies else None
            if clean_q and not _matches_question_filter(clean_q, rid, q_key, allowed_prompt_match):
                continue
            if clean_model and model_name != clean_model:
                continue
            if clean_setup and clean_setup not in (setup_name, agent_id):
                continue
            if clean_input and not any(clean_input in u for u in input_uris_for_filter):
                continue
            if clean_status and str(row.get("status") or "") != clean_status:
                continue
            if clean_judge and clean_judge not in judge_names:
                continue
            if clean_verdict and clean_verdict.lower() not in verdicts:
                continue
            if disagree is True and not has_disagree:
                continue
            if disagree is False and has_disagree:
                continue
            run_votes = votes_by_run.get(rid, [])
            if clean_elo == "voted" and not run_votes:
                continue
            if clean_elo == "unvoted" and run_votes:
                continue

            visible_model_pinned = model_pinned
            if isinstance(visible_model_pinned, str) and "://" in visible_model_pinned:
                if not all(
                    broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=r)).granted
                    for r in _broker_resources_for_ref(visible_model_pinned)
                ):
                    visible_model_pinned = None
            visible_prompt_pinned = prompt_pinned if can_bodies else None
            if isinstance(visible_prompt_pinned, str) and "://" in visible_prompt_pinned:
                if not all(
                    broker.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=r)).granted
                    for r in _broker_resources_for_ref(visible_prompt_pinned)
                ):
                    visible_prompt_pinned = None

            item = _sanitize_run_row(row)
            item.update(
                {
                    "setup": setup_name,
                    "model": model_name,
                    "question_key": q_key,
                    "model_pinned": visible_model_pinned,
                    "prompt_pinned": visible_prompt_pinned,
                    "latency_ms": lat_ms,
                    "tokens": {
                        "input_tokens": in_t,
                        "output_tokens": out_t,
                        "cached_tokens": cache_t,
                        "reasoning_tokens": reas_t,
                    },
                    "cost_usd": round(c_usd, 8),
                    "saved_cache_cost_usd": round(s_usd, 8),
                    "inputs": gated_inputs,
                    "scores": mean_scores,
                    "composite_score": composite,
                    "assessments": asmts,
                    "disagree": has_disagree,
                    "elo_votes": len(run_votes),
                    "bodies_redacted": not can_bodies,
                    "prompt": prompt_text if can_bodies else None,
                    "instructions": instructions_text if can_bodies else None,
                    "output": output_text if can_bodies else None,
                }
            )
            all_runs.append(item)

        # Build setup x setup pairwise win matrix for Info tab from authorized votes only.
        win_matrix: dict[str, dict[str, dict[str, int]]] = {}
        for v in allowed_votes:
            sa = run_setup_map.get(v["run_a"])
            sb = run_setup_map.get(v["run_b"])
            if not sa or not sb or sa == sb:
                continue
            cell_ab = win_matrix.setdefault(sa, {}).setdefault(sb, {"wins": 0, "losses": 0, "ties": 0})
            cell_ba = win_matrix.setdefault(sb, {}).setdefault(sa, {"wins": 0, "losses": 0, "ties": 0})
            if v["winner"] == "a":
                cell_ab["wins"] += 1
                cell_ba["losses"] += 1
            elif v["winner"] == "b":
                cell_ab["losses"] += 1
                cell_ba["wins"] += 1
            else:
                cell_ab["ties"] += 1
                cell_ba["ties"] += 1

        return {
            "runs": all_runs,
            "total": len(all_runs),
            "facets": {k: sorted(v) for k, v in facets.items()},
            "dag_edges": dag_edges,
            "win_matrix": win_matrix,
            "grant_id": grant.id,
        }

    @router.get("/runs/{run_id}/trace")
    @require("evidence.read", resource=from_path("run_id"))
    async def get_run_trace(
        run_id: str,
        request: Request,
        messages: bool = Query(default=False),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return provevi span tree, token/cost telemetry, optional bodies and MLflow tab metadata."""
        rid = _validate_run_id(run_id)
        store = _require_evidence(request)
        _authorize_eval_target(request, principal, action="evidence.read", store=store, run_ids=[rid])
        sup: JobSupervisor | None = request.app.state.job_supervisor
        runs_root = sup.runs_root if sup is not None else None
        cat = _try_open_catalog(request, principal)
        trace = _build_run_trace(request, principal, store, runs_root, rid, include_messages=messages, catalog=cat)
        return {**trace, "grant_id": grant.id}

    @router.get("/runs/{run_id}/judge-trace")
    @require("evidence.read", resource=from_path("run_id"))
    async def get_run_judge_trace(
        run_id: str,
        request: Request,
        messages: bool = Query(default=False),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return linked judge LLM traces for run_id, redacting any denied judge runs inline."""
        rid = _validate_run_id(run_id)
        store = _require_evidence(request)
        _authorize_eval_target(request, principal, action="evidence.read", store=store, run_ids=[rid])
        if store.run(rid) is None:
            raise HTTPException(status_code=404, detail=f"unknown run {rid!r}")

        judge_ids: list[str] = []
        for a in store.assessments(run_id=rid):
            jrid = (a.get("metadata") or {}).get("judge_run_id")
            if isinstance(jrid, str) and jrid and jrid not in judge_ids:
                judge_ids.append(jrid)
        for child_id in store.child_runs(rid):
            crow = store.run(child_id)
            if crow is not None and crow.get("run_kind") != "dag" and child_id not in judge_ids:
                judge_ids.append(child_id)

        sup: JobSupervisor | None = request.app.state.job_supervisor
        runs_root = sup.runs_root if sup is not None else None
        cat = _try_open_catalog(request, principal)

        traces: list[dict[str, Any]] = []
        for jrid in judge_ids:
            if store.run(jrid) is None:
                continue
            if not _can_eval_target(request, principal, action="evidence.read", store=store, run_ids=[jrid]):
                traces.append({"run_id": jrid, "redacted": True, "reason": "access denied"})
                continue
            tr = _build_run_trace(request, principal, store, runs_root, jrid, include_messages=messages, catalog=cat)
            traces.append({**tr, "redacted": False})
        return {"run_id": rid, "judge_traces": traces, "grant_id": grant.id}

    @router.get("/traces")
    @require("evidence.read", resource="*")
    async def list_eval_traces(
        request: Request,
        experiment: str | None = Query(default=None),
        model: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List trace summaries across permitted runs with span counts, costs and judge links."""
        store = _require_evidence(request)
        exp_canon, exp_lookup = _clean_exp_query(experiment)
        _authorize_eval_target(request, principal, action="evidence.read", store=store, experiment=exp_canon)
        clean_model = _clean_opt(model)
        sup: JobSupervisor | None = request.app.state.job_supervisor
        runs_root = sup.runs_root if sup is not None else None
        cat = _try_open_catalog(request, principal)

        candidate_ids = store.runs_of_experiment(exp_lookup) if exp_lookup else store.list_runs()
        items: list[dict[str, Any]] = []
        for rid in reversed(candidate_ids):
            if len(items) >= limit:
                break
            row = store.run(rid)
            if row is None or row.get("run_kind") in ("dag", "judge"):  # pragma: no cover - defensive check
                continue
            if not _can_eval_target(request, principal, action="evidence.read", store=store, run_ids=[rid]):
                continue
            m_name = _run_model_name(store, rid)
            if clean_model and m_name != clean_model:
                continue
            tr = _build_run_trace(request, principal, store, runs_root, rid, include_messages=False, catalog=cat)
            j_ids = [
                jrid
                for a in store.assessments(run_id=rid)
                for jrid in [(a.get("metadata") or {}).get("judge_run_id")]
                if isinstance(jrid, str)
                and jrid.strip()
                and _can_eval_target(request, principal, action="evidence.read", store=store, run_ids=[jrid])
            ]
            items.append(
                {
                    "run_id": rid,
                    "agent_id": tr["agent_id"],
                    "model": m_name,
                    "status": tr["status"],
                    "trace_id": tr["trace_id"],
                    "span_count": len(tr["spans"]),
                    "tool_calls": sum(1 for s in tr["spans"] if s["type"] == "tool_called"),
                    "totals": tr["totals"],
                    "judge_run_ids": sorted(set(j_ids)),
                    "mlflow": tr["mlflow"],
                }
            )
        return {"traces": items, "total": len(items), "grant_id": grant.id}

    @router.post("/lint")
    @require("catalog.read", resource="*")
    async def lint_sweep(
        payload: LintSweepPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Validate a sweep specification YAML or dict via shared provrun.lint_sweep_spec()."""
        if (payload.sweep is None) == (payload.sweep_yaml is None):
            raise HTTPException(status_code=400, detail="provide exactly one of sweep or sweep_yaml")
        cat = _try_open_catalog(request, principal) if payload.check_catalog else None
        if cat is not None:
            for name, st in list(cat.stores.items()):
                if _is_unrooted_file(st):
                    cat.stores[name] = _BlockedFileStore(name, {})
        source: str | dict[str, Any]
        if payload.sweep_yaml is not None:
            try:
                parsed = load_yaml(payload.sweep_yaml)
            except Exception:
                source = payload.sweep_yaml
            else:
                if isinstance(parsed, dict) and isinstance(parsed.get("run"), dict):
                    doc_copy = dict(parsed)
                    run_copy = dict(parsed["run"])
                    run_copy.setdefault("actor", principal.actor)
                    doc_copy["run"] = run_copy
                    source = doc_copy
                else:
                    source = payload.sweep_yaml
        else:
            doc_copy = dict(payload.sweep or {})
            if isinstance(doc_copy.get("run"), dict):
                run_copy = dict(doc_copy["run"])
                run_copy.setdefault("actor", principal.actor)
                doc_copy["run"] = run_copy
            source = doc_copy
        result = _authorize_and_lint_sweep(request, principal, cat, source)
        dag = _build_sweep_dag_payload(source, default_actor=principal.actor)
        return {**result.to_dict(), "dag": dag, "grant_id": grant.id}

    def _validate_scoped_asset_uri(raw_uri: str, *, allowed_schemes: frozenset[str] = _SCOPED_ASSET_SCHEMES) -> str:
        """Validate and canonicalize a prompt://, skill://, or answer:// file URI (no selector, no '..')."""
        clean = raw_uri.strip()
        if not clean or _BAD_URI_CHARS_RE.search(clean):
            raise HTTPException(status_code=400, detail="invalid asset URI")
        try:
            parsed = parse(clean)
        except UriError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        if parsed.scheme not in allowed_schemes:
            raise HTTPException(
                status_code=400,
                detail=f"asset URI scheme must be one of {', '.join(sorted(allowed_schemes))}",
            )
        if parsed.selector is not None:
            raise HTTPException(status_code=400, detail="writable asset URI must not carry a ?at= selector")
        if not parsed.authority or not parsed.segments or any(s in ("", ".", "..") for s in parsed.segments):
            raise HTTPException(status_code=400, detail="asset URI must specify a valid org and file path")
        return str(parsed)

    def _commit_if_supported(cat: Any, folder_uri: str, message: str, *, fallback_uri: str) -> str:
        """Commit folder_uri if its backing store supports commits; else return pinned fallback_uri."""
        _, store = _assert_safe_store(cat, folder_uri)
        caps = _store_capabilities(store)
        if caps["supports_commits"]:
            return str(cat.commit(folder_uri, message))
        try:
            return str(cat.pin(fallback_uri))
        except Exception:
            return fallback_uri

    def _open_confined_catalog(
        request: Request,
        principal: Principal,
        *,
        tenant: str | None = None,
    ) -> tuple[Any, dict[str, Any]]:
        """Open catalog and replace any unrooted file:// store with _BlockedFileStore."""
        cat, loaded_view = _open_catalog(request, principal, tenant=tenant)
        for st_name, st_obj in list(cat.stores.items()):
            if _is_unrooted_file(st_obj):
                cat.stores[st_name] = _BlockedFileStore(st_name, {})
        return cat, loaded_view

    @router.get("/config")
    @require("catalog.read", resource=_eval_exp_query_resource)
    async def get_eval_config(
        request: Request,
        experiment: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Read experiment.yaml and optional sweep.yaml for one experiment URI."""
        exp_canon, exp_lookup = _clean_exp_query(experiment)
        assert exp_canon is not None and exp_lookup is not None
        _broker_check(request, principal, action="catalog.read", resource=exp_canon)
        _, sep, qs = exp_lookup.partition("?")
        sel_suffix = f"?{qs}" if sep and qs else ""
        source = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_confined_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, store = _assert_safe_store(cat, exp_canon)
            exp_file_uri = f"{exp_canon}/experiment.yaml{sel_suffix}"
            sweep_file_uri = f"{exp_canon}/sweep.yaml{sel_suffix}"
            _assert_safe_store(cat, exp_file_uri)
            _assert_safe_store(cat, sweep_file_uri)
            exp_yaml = ""
            exp_parsed: dict[str, Any] | None = None
            pinned: str | None = None
            try:
                raw_exp = cat.read(exp_file_uri)
                exp_yaml = raw_exp.decode("utf-8", errors="replace")
                try:
                    loaded = load_yaml(exp_yaml)
                    exp_parsed = loaded if isinstance(loaded, dict) else None
                except (yaml.YAMLError, TypeError):
                    exp_parsed = None
                pinned = str(cat.pin(exp_file_uri))
            except (NotFound, StoreError):
                exp_yaml = ""
            sweep_yaml = ""
            sweep_parsed: dict[str, Any] | None = None
            try:
                raw_sw = cat.read(sweep_file_uri)
                sweep_yaml = raw_sw.decode("utf-8", errors="replace")
                try:
                    loaded_sw = load_yaml(sweep_yaml)
                    sweep_parsed = loaded_sw if isinstance(loaded_sw, dict) else None
                except (yaml.YAMLError, TypeError):
                    sweep_parsed = None
            except (NotFound, StoreError):
                sweep_yaml = ""
        return {
            "experiment": exp_canon,
            "pinned": pinned,
            "writable": not _is_read_only_store(store),
            "supports_commit": _store_capabilities(store)["supports_commits"],
            "experiment_yaml": exp_yaml,
            "experiment_doc": exp_parsed,
            "sweep_yaml": sweep_yaml,
            "sweep_doc": sweep_parsed,
            "dag": _build_sweep_dag_payload(sweep_parsed, default_actor=principal.actor),
            "grant_id": grant.id,
        }

    @router.put("/config")
    @require("catalog.write", resource=_eval_exp_body_resource)
    async def save_eval_config(
        payload: SaveEvalConfigPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Validate all config files before writing, then commit experiment.yaml and/or sweep.yaml."""
        exp_canon = _normalize_exp_uri(payload.experiment)
        _broker_check(request, principal, action="catalog.write", resource=exp_canon)
        try:
            expected_proj = project_of_experiment(exp_canon)
        except ProveviError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        if payload.experiment_yaml is None and payload.sweep_yaml is None:
            raise HTTPException(status_code=400, detail="provide experiment_yaml and/or sweep_yaml")
        source = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_confined_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, store = _assert_safe_store(cat, exp_canon)
            if _is_read_only_store(store):
                raise HTTPException(status_code=400, detail=f"store {store.name} ({store.driver}) is read-only")
            if payload.experiment_yaml is not None:
                _, exp_store = _assert_safe_store(cat, f"{exp_canon}/experiment.yaml")
                if _is_read_only_store(exp_store):
                    raise HTTPException(
                        status_code=400, detail=f"store {exp_store.name} ({exp_store.driver}) is read-only"
                    )
            if payload.sweep_yaml is not None:
                _, sw_store = _assert_safe_store(cat, f"{exp_canon}/sweep.yaml")
                if _is_read_only_store(sw_store):
                    raise HTTPException(
                        status_code=400, detail=f"store {sw_store.name} ({sw_store.driver}) is read-only"
                    )
            # Validate BOTH experiment_yaml and sweep_yaml completely before writing either file.
            exp_bytes: bytes | None = None
            sw_bytes: bytes | None = None
            lint_out: dict[str, Any] | None = None
            if payload.experiment_yaml is not None:
                exp_bytes = payload.experiment_yaml.encode("utf-8")
                if len(exp_bytes) > _MAX_ASSET_WRITE_BYTES:
                    raise HTTPException(status_code=413, detail="experiment_yaml exceeds 512 KiB limit")
                try:
                    load_yaml(payload.experiment_yaml)
                    exp_obj = Experiment.from_bytes(exp_bytes, where=f"{exp_canon}/experiment.yaml")
                except Exception as exc:
                    raise HTTPException(status_code=400, detail=f"invalid experiment.yaml: {exc}") from None
                if exp_obj.project is None:
                    exp_obj = dataclasses.replace(exp_obj, project=expected_proj)
                    exp_bytes = exp_obj.to_bytes()
                elif exp_obj.project != expected_proj:
                    raise HTTPException(
                        status_code=400,
                        detail=(
                            f"invalid experiment.yaml: experiment project {exp_obj.project!r} "
                            f"does not match parent project {expected_proj!r}"
                        ),
                    )
            if payload.sweep_yaml is not None:
                sw_bytes = payload.sweep_yaml.encode("utf-8")
                if len(sw_bytes) > _MAX_ASSET_WRITE_BYTES:
                    raise HTTPException(status_code=413, detail="sweep_yaml exceeds 512 KiB limit")
                lint_res = _authorize_and_lint_sweep(request, principal, cat, payload.sweep_yaml)
                lint_out = lint_res.to_dict()
                if not lint_res.ok:
                    raise HTTPException(
                        status_code=400,
                        detail={"message": "sweep.yaml failed lint checks", "issues": lint_out["issues"]},
                    )
            if exp_bytes is not None:
                cat.put(f"{exp_canon}/experiment.yaml", exp_bytes)
            if sw_bytes is not None:
                cat.put(f"{exp_canon}/sweep.yaml", sw_bytes)
            fallback = f"{exp_canon}/experiment.yaml" if exp_bytes is not None else f"{exp_canon}/sweep.yaml"
            pinned = _commit_if_supported(
                cat, exp_canon, payload.message or "update experiment config", fallback_uri=fallback
            )
        return {
            "experiment": exp_canon,
            "pinned": pinned,
            "lint": lint_out,
            "grant_id": grant.id,
        }

    @router.get("/assets")
    @require("catalog.read", resource=_eval_uri_query_resource)
    async def read_scoped_asset(
        request: Request,
        uri: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Read one scoped prompt://, skill://, or answer:// text file for editing."""
        clean = uri.strip()
        if not clean or _BAD_URI_CHARS_RE.search(clean):
            raise HTTPException(status_code=400, detail="invalid asset URI")
        try:
            parsed = parse(clean)
        except UriError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        if parsed.scheme not in _SCOPED_ASSET_SCHEMES:
            raise HTTPException(status_code=400, detail="asset URI must use prompt://, skill:// or answer://")
        canon = str(parsed.with_selector(None))
        _broker_check(request, principal, action="catalog.read", resource=canon)
        source = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_confined_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, store = _assert_safe_store(cat, clean)
            raw = cat.read(clean)
            if len(raw) > _MAX_ASSET_WRITE_BYTES:
                raise HTTPException(status_code=413, detail="asset exceeds 512 KiB web editor limit")
            pinned = str(cat.pin(clean))
        return {
            "uri": canon,
            "pinned": pinned,
            "content": raw.decode("utf-8", errors="replace"),
            "size": len(raw),
            "sha256": hashlib.sha256(raw).hexdigest(),
            "writable": not _is_read_only_store(store),
            "supports_commit": _store_capabilities(store)["supports_commits"],
            "grant_id": grant.id,
        }

    @router.put("/assets")
    @require("catalog.write", resource=_eval_uri_body_resource)
    async def write_scoped_asset(
        payload: SaveScopedAssetPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Commit-on-save a scoped prompt://, skill://, or answer:// file to the catalog."""
        canon = _validate_scoped_asset_uri(payload.uri)
        _broker_check(request, principal, action="catalog.write", resource=canon)
        raw = payload.content.encode("utf-8")
        if len(raw) > _MAX_ASSET_WRITE_BYTES:
            raise HTTPException(status_code=413, detail="asset content exceeds 512 KiB limit")
        parsed = parse(canon)
        parent_uri = (
            f"{parsed.scheme}://{parsed.authority}/{'/'.join(parsed.segments[:-1])}"
            if len(parsed.segments) > 1
            else canon
        )
        source = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_confined_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, store = _assert_safe_store(cat, canon)
            if _is_read_only_store(store):
                raise HTTPException(status_code=400, detail=f"store {store.name} ({store.driver}) is read-only")
            cat.put(canon, raw)
            pinned = _commit_if_supported(cat, parent_uri, payload.message or "update asset", fallback_uri=canon)
        return {
            "uri": canon,
            "pinned": pinned,
            "size": len(raw),
            "sha256": hashlib.sha256(raw).hexdigest(),
            "grant_id": grant.id,
        }

    @router.post("/answers/from-run")
    @require("catalog.write", resource=_eval_uri_body_resource)
    async def save_answer_from_run(
        payload: SaveAnswerFromRunPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Promote one run's output/response.txt into a cataloged answer:// reference file."""
        rid = _validate_run_id(payload.run_id)
        canon = _validate_scoped_asset_uri(payload.uri, allowed_schemes=frozenset({"answer"}))
        store = _require_evidence(request)
        _authorize_eval_target(request, principal, action="evidence.bodies", store=store, run_ids=[rid])
        _broker_check(request, principal, action="catalog.write", resource=canon)
        sup: JobSupervisor | None = request.app.state.job_supervisor
        runs_root = sup.runs_root if sup is not None else None
        source = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_confined_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, cstore = _assert_safe_store(cat, canon)
            if _is_read_only_store(cstore):
                raise HTTPException(status_code=400, detail=f"store {cstore.name} ({cstore.driver}) is read-only")
            row = store.run(rid)
            if row and isinstance(row.get("pinned_bundle"), str) and row["pinned_bundle"]:
                _assert_safe_store(cat, row["pinned_bundle"])
            output_text, _ = _read_run_output_and_prompt(store, runs_root, rid, catalog=cat)
            if output_text is None:
                raise HTTPException(status_code=404, detail=f"run {rid!r} has no readable output/response.txt")
            raw = output_text.encode("utf-8")
            cat.put(canon, raw)
            parsed = parse(canon)
            parent_uri = (
                f"{parsed.scheme}://{parsed.authority}/{'/'.join(parsed.segments[:-1])}"
                if len(parsed.segments) > 1
                else canon
            )
            pinned = _commit_if_supported(
                cat, parent_uri, payload.message or f"save reference answer from {rid}", fallback_uri=canon
            )
        return {
            "run_id": rid,
            "uri": canon,
            "pinned": pinned,
            "size": len(raw),
            "sha256": hashlib.sha256(raw).hexdigest(),
            "grant_id": grant.id,
        }

    @router.get("/saved-filters")
    @require("catalog.read", resource=_eval_exp_query_resource)
    async def list_saved_filters(
        request: Request,
        experiment: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List catalog-backed saved filter YAML presets under experiment://.../saved_filters/."""
        exp_canon = _normalize_exp_uri(experiment)
        _broker_check(request, principal, action="catalog.read", resource=exp_canon)
        folder = f"{exp_canon}/saved_filters"
        source = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_confined_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, store = _assert_safe_store(cat, folder)
            items, warnings = provevi_list_saved_filters(
                cat,
                exp_canon,
                safe_check=lambda uri: _assert_safe_store(cat, uri),
            )
        return {
            "experiment": exp_canon,
            "writable": not _is_read_only_store(store),
            "saved_filters": items,
            "warnings": warnings,
            "grant_id": grant.id,
        }

    @router.post("/saved-filters")
    @require("catalog.write", resource=_eval_exp_body_resource)
    async def save_filter_preset(
        payload: SaveFilterPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Write and commit one saved filter YAML preset under experiment://.../saved_filters/<name>.yaml."""
        exp_canon = _normalize_exp_uri(payload.experiment)
        name = payload.name.strip()
        if not FILTER_NAME_RE.fullmatch(name):
            raise HTTPException(status_code=400, detail="saved filter name must match [A-Za-z0-9][A-Za-z0-9._-]{0,63}")
        _broker_check(request, principal, action="catalog.write", resource=exp_canon)
        f_uri = f"{exp_canon}/saved_filters/{name}.yaml"
        source = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_confined_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, store = _assert_safe_store(cat, f_uri)
            if _is_read_only_store(store):
                raise HTTPException(status_code=400, detail=f"store {store.name} ({store.driver}) is read-only")
            saved_filter, pinned = provevi_save_filter_preset(
                cat,
                exp_canon,
                name,
                filters=payload.filters,
                description=payload.description,
                created_by=principal.actor,
                message=payload.message,
                safe_check=lambda uri: _assert_safe_store(cat, uri),
            )
        return {
            "saved_filter": saved_filter,
            "pinned": pinned,
            "grant_id": grant.id,
        }

    @router.delete("/saved-filters/{name}")
    @require("catalog.delete", resource=_eval_exp_query_resource)
    async def delete_filter_preset(
        name: str,
        request: Request,
        experiment: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Delete one saved filter preset from experiment://.../saved_filters/<name>.yaml."""
        exp_canon = _normalize_exp_uri(experiment)
        clean_name = name.strip()
        if not FILTER_NAME_RE.fullmatch(clean_name):
            raise HTTPException(status_code=400, detail="invalid saved filter name")
        _broker_check(request, principal, action="catalog.delete", resource=exp_canon)
        f_uri = f"{exp_canon}/saved_filters/{clean_name}.yaml"
        source = request.app.state.catalog_source
        with _domain_errors(source=source):
            cat, _ = _open_confined_catalog(request, principal)
        with _domain_errors(cat=cat, source=source):
            _, store = _assert_safe_store(cat, f_uri)
            if _is_read_only_store(store):
                raise HTTPException(status_code=400, detail=f"store {store.name} ({store.driver}) is read-only")
            deleted_uri, pinned = delete_saved_filter(
                cat,
                exp_canon,
                clean_name,
                safe_check=lambda uri: _assert_safe_store(cat, uri),
            )
        return {"deleted": clean_name, "uri": deleted_uri, "pinned": pinned, "grant_id": grant.id}

    @router.get("/judges/progression")
    @require("evidence.read", resource=_eval_exp_query_resource)
    async def judge_version_progression(
        request: Request,
        experiment: str | None = Query(default=None),
        metric_name: str | None = Query(default=None),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Aggregate judge scores and human-vs-judge agreement across experiment commit pins."""
        store = _require_evidence(request)
        exp_canon, exp_lookup = _clean_exp_query(experiment)
        _authorize_eval_target(request, principal, action="evidence.read", store=store, experiment=exp_canon)
        clean_metric = _clean_opt(metric_name)

        cand_ids = store.runs_of_experiment(exp_lookup) if exp_lookup else store.list_runs()
        run_pin_map: dict[str, str] = {}
        allowed_ids: set[str] = set()
        for rid in cand_ids:
            row = store.run(rid)
            if row is None or row.get("run_kind") in ("dag", "judge"):
                continue
            if not _can_eval_target(request, principal, action="evidence.read", store=store, run_ids=[rid]):
                continue
            allowed_ids.add(rid)
            run_pin_map[rid] = str(row.get("experiment_pin") or row.get("experiment_id") or "unpinned")

        human_labels: dict[tuple[str, str], str] = {}
        buckets: dict[tuple[str, str, str], dict[str, Any]] = {}
        all_asmts = store.assessments(target_kind="run", experiment=exp_canon, name=clean_metric)
        for a in all_asmts:
            rid = str(a["target_id"])
            if rid not in allowed_ids:
                continue
            m_name = str(a["name"])
            val = a["value"]
            if a["source"] == "human" and val is not None:
                human_labels[(rid, m_name)] = _agreement_label(val)

        for a in all_asmts:
            rid = str(a["target_id"])
            if rid not in allowed_ids or a["source"] not in ("judge", "code"):
                continue
            m_name = str(a["name"])
            pin = run_pin_map.get(rid, "unpinned")
            judge_id = str(a.get("created_by") or a["source"])
            meta = a.get("metadata") or {}
            s_min = float(meta.get("scale_min", 0.0)) if isinstance(meta.get("scale_min"), (int, float)) else 0.0
            s_max = float(meta.get("scale_max", 1.0)) if isinstance(meta.get("scale_max"), (int, float)) else 1.0
            ns = numeric_score(a["value"], scale_min=s_min, scale_max=s_max)
            b = buckets.setdefault(
                (pin, m_name, judge_id),
                {
                    "experiment_pin": pin,
                    "metric_name": m_name,
                    "judge": judge_id,
                    "judge_mode": str(meta.get("judge_mode") or a["source"]),
                    "count": 0,
                    "_scores": [],
                    "_pairs": [],
                    "latest_at": a.get("created_at"),
                },
            )
            b["count"] += 1
            if a.get("created_at") and (b["latest_at"] is None or str(a["created_at"]) > str(b["latest_at"])):
                b["latest_at"] = a["created_at"]
            if ns is not None:
                b["_scores"].append(ns)
            if (rid, m_name) in human_labels and a["value"] is not None:
                b["_pairs"].append((human_labels[(rid, m_name)], _agreement_label(a["value"])))

        rows_out: list[dict[str, Any]] = []
        for b in buckets.values():
            scores = b["_scores"]
            pairs = b["_pairs"]
            kappa_info = cohens_kappa(pairs) if pairs else None
            rows_out.append(
                {
                    "experiment_pin": b["experiment_pin"],
                    "metric_name": b["metric_name"],
                    "judge": b["judge"],
                    "judge_mode": b["judge_mode"],
                    "count": b["count"],
                    "mean_score": round(sum(scores) / len(scores), 4) if scores else None,
                    "pass_rate": round(sum(1 for s in scores if s >= 0.5) / len(scores), 4) if scores else None,
                    "kappa": kappa_info.get("kappa") if isinstance(kappa_info, dict) else None,
                    "agreement_pairs": len(pairs),
                    "latest_at": b["latest_at"],
                }
            )
        rows_out.sort(key=lambda x: (x["metric_name"], x["judge"], str(x["latest_at"] or "")))
        return {"progression": rows_out, "grant_id": grant.id}

    return router
