"""Guarded Phase 3 API routes for jobs, run execution, SSE streams, experiments and tours."""

from __future__ import annotations

import asyncio
import dataclasses
import difflib
import json
import re
import time
from collections.abc import AsyncIterator, Iterable, Mapping
from typing import Any

import yaml
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from provcat import ConfigError, NotFound, ProvcatError, StoreError, UriError, parse
from provevi import (
    LEVELS,
    EvidenceEvent,
    Experiment,
    ProveviError,
    QueryableEvidenceStore,
    list_projects,
    read_experiment,
    replay,
    shown_at,
    write_experiment,
)
from provevi.projects import _canonical_project_uri
from provevi.telemetry import TelemetryPolicy
from provrun import PARKED_EXECUTION_STATUSES, ExecutionHandle, ProvrunError, RunFile, RunFileError
from provrun.access import Grant
from provrun.spec import load_yaml

from .broker import ActionRequest, PermissionBroker
from .catalog_api import (
    _assert_safe_store,
    _canonical_uri_str,
    _default_tour_org,
    _domain_errors,
    _open_catalog,
    _read_json_body,
)
from .errors import AccessForbiddenError, ProvuiError
from .guard import api_router, current_grant, current_principal, from_path, require
from .identity import Principal
from .jobs import (
    EXECUTION_KINDS,
    EXECUTION_STATUSES,
    TERMINAL_EXECUTION_STATUSES,
    JobSupervisor,
    _EXEC_ID_RE,
    _primary_done_run_id,
    _redact_value,
    _safe_execution_log_path,
    execution_to_public_dict,
)
from .noun_api import _normalize_exp_uri, _validate_run_id, _validate_session_id, _validate_surface
from .tours import get_tour
from .worker import (
    _BlockedFileStore,
    _assert_run_file_confined,
    _assert_uri_confined,
    _is_unrooted_file,
    _manifest_folder_and_file_uris,
    _resolve_inherited_experiment,
    _resolve_owner_project_uri,
)

__all__ = ["jobs_api_router"]


class CreateRunPayload(BaseModel):
    """Request body for POST /api/v1/runs (guided fields or raw RunFile YAML)."""

    yaml_text: str | None = Field(default=None, alias="yaml")
    run: dict[str, Any] | None = None
    agent: dict[str, Any] | None = None
    project: str | None = None
    app: str | None = None
    experiment: str | None = None
    telemetry: dict[str, Any] | None = None
    parent_run: str | None = None
    session_id: str | None = None
    profile_pin: str | None = None
    surface: str | None = None
    external_facing: bool = False
    runtime: str | None = None
    mode: str | None = None
    dry_run: bool = False
    mock_response: str | None = None
    live_level: str = "bodies"

    model_config = {"populate_by_name": True}


def _build_server_base_telemetry_policy(
    request: Request,
    *,
    live_level: str | None = None,
) -> tuple[TelemetryPolicy, dict[str, Any]]:
    """Build the server's base TelemetryPolicy ceiling from PROVRUN_TELEMETRY_POLICY, MLflow config, and live_level."""
    from urllib.parse import urlsplit

    from provrun.telemetry import load_policy

    base = load_policy(None)
    libs = {name: {"versions": lib.versions, "telemetry": list(lib.telemetry)} for name, lib in base.libraries.items()}
    dests: dict[str, dict[str, Any]] = {}
    for name, dst in base.destinations.items():
        entry: dict[str, Any] = {"kind": dst.kind, "receives": dst.receives}
        if dst.endpoint is not None:
            entry["endpoint"] = dst.endpoint
        dests[name] = entry
    hosts = list(base.hosts)

    has_operator_policy = base.source != "<deny all>"
    if not has_operator_policy:
        mlflow_uri = getattr(request.app.state, "mlflow_tracking_uri", None)
        mlflow_level = getattr(request.app.state, "mlflow_level", "usage")
        if isinstance(mlflow_uri, str) and mlflow_uri.strip() and "mlflow" not in dests:
            from provevi.telemetry import normal_endpoint

            norm_uri = normal_endpoint(mlflow_uri.strip())
            dests["mlflow"] = {"kind": "mlflow", "receives": mlflow_level, "endpoint": norm_uri}
            parsed = urlsplit(norm_uri)
            if parsed.scheme.lower() != "sqlite" and parsed.hostname:
                host_norm = parsed.hostname.lower()
                if host_norm not in {h.lower() for h in hosts}:
                    hosts.append(host_norm)

    if live_level is not None:
        existing_live = [k for k, v in dests.items() if v.get("kind") == "live"]
        if existing_live:
            live_key = existing_live[0]
            cur_lvl = str(dests[live_key].get("receives") or "names")
            if cur_lvl in LEVELS and live_level in LEVELS:
                dests[live_key]["receives"] = LEVELS[min(LEVELS.index(cur_lvl), LEVELS.index(live_level))]
        elif not has_operator_policy:
            dests["provui"] = {"kind": "live", "receives": live_level}

    doc: dict[str, Any] = {"version": 1, "libraries": libs, "destinations": dests, "hosts": hosts}
    src = base.source if has_operator_policy else "provui"
    return TelemetryPolicy.from_dict(doc, source=src), doc


class CreateExperimentPayload(BaseModel):
    """Request body for POST /api/v1/experiments to commit an experiment.yaml version."""

    uri: str = Field(..., min_length=1)
    kind: str = "agent-eval"
    description: str = Field(..., min_length=1)
    inputs: list[str] = Field(default_factory=list)
    metrics: list[str] = Field(default_factory=list)
    project: str | None = None
    app: str | None = None
    type: str | None = None
    message: str = "commit experiment from provui"


class RunTourPayload(BaseModel):
    """Optional request body for POST /api/v1/tours/{tour_id}/run."""

    online: bool = False
    project_uri: str | None = None
    app_uri: str | None = None


def _validate_execution_id(execution_id: str) -> str:
    """Validate that `execution_id` matches the safe execution ID pattern without traversal."""
    if not _EXEC_ID_RE.fullmatch(execution_id) or ".." in execution_id:
        raise HTTPException(status_code=400, detail=f"invalid execution ID: {execution_id!r}")
    return execution_id


_HEX_PREFIX_RE = re.compile(r"^[0-9a-fA-F]{8,64}$")
_SECRET_KEY_TOKENS = (
    "secret",
    "token",
    "password",
    "passwd",
    "key",
    "auth",
    "credential",
    "sas",
    "cookie",
    "header",
    "extra_body",
)
_URL_USERINFO_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/@\s?#]+)@")
_AGENT_SPEC_BASE_FIELDS = ("backend", "model", "mode", "tools", "limits")
_AGENT_SPEC_BODY_FIELDS = ("instructions", "settings", "output_schema", "stream")


def _sanitize_body_value(value: Any) -> Any:
    """Recursively redact secret-like keys and URL userinfo from run_created spec settings."""
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in value.items():
            if any(tok in str(k).lower() for tok in _SECRET_KEY_TOKENS):
                out[k] = "***"
            else:
                out[k] = _sanitize_body_value(v)
        return out
    if isinstance(value, list):
        return [_sanitize_body_value(item) for item in value]
    if isinstance(value, str):
        return _URL_USERINFO_RE.sub(r"\1***@", value)
    return value


def _validate_agent_name(name: str) -> str:
    """Validate an agent class identifier against path traversal or control characters."""
    raw = name.strip()
    if raw.startswith("agent://"):
        raw = raw[len("agent://") :]
    clean = raw.strip("/")
    if not clean or ".." in clean or any(ord(ch) < 32 for ch in clean):
        raise HTTPException(status_code=400, detail=f"invalid agent name: {name!r}")
    return clean


def _clean_observed_agent_name(raw: str) -> str | None:
    """Strip whitespace, optional agent:// prefix and slashes; return None when invalid."""
    text = raw.strip()
    if text.startswith("agent://"):
        text = text[len("agent://") :]
    clean = text.strip("/")
    if not clean or ".." in clean or any(ord(ch) < 32 for ch in clean):
        return None
    return clean


def _agent_name_resource(request: Request) -> str:
    """Canonicalize the path parameter for GET /api/v1/agents/{name:path} broker checks."""
    clean = _clean_observed_agent_name(str(request.path_params.get("name", "")))
    return clean if clean is not None else "*"


def _agent_diff_resource(request: Request) -> str:
    """Canonicalize the name query parameter for GET /api/v1/agents/diff broker checks."""
    clean = _clean_observed_agent_name(str(request.query_params.get("name", "")))
    return f"agent://{clean}" if clean is not None else "agent://*"


def _observed_agent_broker_resources(clean_name: str) -> tuple[str, str]:
    """Return both canonical agent://{name} and legacy bare {name} resources for broker checks."""
    return (f"agent://{clean_name}", clean_name)


def _normalize_resource_uri(raw: str | None, *, default_scheme: str | None = None) -> str | None:
    """Strip selectors and trailing slashes from a catalog or run URI for broker checks."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    cleaned = raw.strip().split("?", 1)[0].rstrip("/")
    if not cleaned:
        return None
    if default_scheme and "://" not in cleaned:
        cleaned = f"{default_scheme}://{cleaned.lstrip('/')}"
    return cleaned


def _execution_resources_and_scope(
    store: QueryableEvidenceStore | None,
    *,
    execution_id: str,
    run_ids: Iterable[str] = (),
    metadata: Mapping[str, Any] | None = None,
    app_uri: str | None = None,
    experiment_uri: str | None = None,
    project_uri: str | None = None,
    parent_run: str | None = None,
) -> tuple[list[str], dict[str, str]]:
    """Collect canonical broker resources and org/domain/env/app/surface scope for one job or execution."""
    resources: list[str] = []
    scope: dict[str, str] = {}

    def _add(res: str | None) -> None:
        """Append a unique non-empty broker resource string."""
        if res and res not in resources:
            resources.append(res)

    _add(execution_id)
    meta = metadata if isinstance(metadata, Mapping) else {}
    params = meta.get("params") if isinstance(meta.get("params"), Mapping) else {}
    for src in (meta, params):
        for key in ("org", "domain", "env"):
            val = src.get(key)
            if key not in scope and isinstance(val, str) and val.strip():
                scope[key] = val.strip()
        raw_surf = src.get("surface")
        if "surface" not in scope and isinstance(raw_surf, str) and raw_surf.strip():
            scope["surface"] = raw_surf.strip()

    for uri in (app_uri, meta.get("app_uri")):
        norm_app = _normalize_resource_uri(uri if isinstance(uri, str) else None)
        _add(norm_app)
        if norm_app and "app" not in scope:
            scope["app"] = norm_app
    for uri in (experiment_uri, meta.get("experiment_uri")):
        _add(_normalize_resource_uri(uri if isinstance(uri, str) else None, default_scheme="experiment"))
    for uri in (project_uri, meta.get("project_uri")):
        _add(_normalize_resource_uri(uri if isinstance(uri, str) else None))

    all_rids: list[str] = []
    for rid in (*run_ids, parent_run, meta.get("parent_run")):
        if isinstance(rid, str) and rid.strip() and rid.strip() not in all_rids:
            all_rids.append(rid.strip())

    from .web_guard import _run_resources

    fallback_exp: str | None = None
    for cand in (experiment_uri, meta.get("experiment_uri")):
        if isinstance(cand, str) and cand.strip():
            fallback_exp = _normalize_resource_uri(cand, default_scheme="experiment")
            if fallback_exp:
                break
    fallback_ode: tuple[str, str, str] | None = (
        (scope["org"], scope["domain"], scope["env"]) if all(k in scope for k in ("org", "domain", "env")) else None
    )

    for rid in all_rids:
        for res in _run_resources(
            rid,
            store,
            fallback_org_domain_env=fallback_ode,
            fallback_exp_uri=fallback_exp,
        ):
            _add(res)
        row = store.run(rid) if store is not None else None
        if row is not None:
            org, domain, env = row.get("org"), row.get("domain"), row.get("env")
            if org and domain and env:
                scope.setdefault("org", str(org))
                scope.setdefault("domain", str(domain))
                scope.setdefault("env", str(env))
            exp_id = row.get("experiment_id")
            if isinstance(exp_id, str) and exp_id.strip():
                _add(_normalize_resource_uri(exp_id, default_scheme="experiment"))
            for key in ("project_uri", "app_uri"):
                val = row.get(key)
                if isinstance(val, str) and val.strip():
                    norm_u = _normalize_resource_uri(val)
                    _add(norm_u)
                    if key == "app_uri" and norm_u and "app" not in scope:
                        scope["app"] = norm_u
            row_surf = row.get("surface")
            if "surface" not in scope and isinstance(row_surf, str) and row_surf.strip():
                scope["surface"] = row_surf.strip()
    return resources, scope


def _check_execution_access(
    broker: PermissionBroker,
    principal: Principal,
    store: QueryableEvidenceStore | None,
    *,
    action: str,
    execution_id: str,
    run_ids: Iterable[str] = (),
    metadata: Mapping[str, Any] | None = None,
    app_uri: str | None = None,
    experiment_uri: str | None = None,
    project_uri: str | None = None,
    parent_run: str | None = None,
) -> Grant | None:
    """Return the first denying Grant for an execution or job, or None when every resource grants."""
    resources, scope = _execution_resources_and_scope(
        store,
        execution_id=execution_id,
        run_ids=run_ids,
        metadata=metadata,
        app_uri=app_uri,
        experiment_uri=experiment_uri,
        project_uri=project_uri,
        parent_run=parent_run,
    )
    for res in resources:
        grant = broker.decide_action(ActionRequest(principal=principal, action=action, resource=res, scope=scope))
        if not grant.granted:
            return grant
    return None


def _check_handle_access(
    broker: PermissionBroker,
    principal: Principal,
    store: QueryableEvidenceStore | None,
    handle: ExecutionHandle,
    *,
    action: str,
) -> Grant | None:
    """Evaluate PermissionBroker access across an ExecutionHandle's ID, run_ids, URIs and scope."""
    return _check_execution_access(
        broker,
        principal,
        store,
        action=action,
        execution_id=handle.execution_id,
        run_ids=handle.run_ids,
        metadata=handle.metadata,
    )


def _can_read_run(
    broker: PermissionBroker, principal: Principal, store: QueryableEvidenceStore, run_id: str, action: str
) -> bool:
    """Check PermissionBroker action on a run's canonical URI, custom bundle and owning resources."""
    from .web_guard import can_access_run

    return can_access_run(broker, principal, run_id, store, action=action)


def _match_agent_version(versions: list[dict[str, Any]], raw_sha: str, label: str) -> dict[str, Any]:
    """Match an exact spec_sha256 or unique >= 8 hex character prefix against agent versions."""
    cleaned = raw_sha.strip().lower()
    if not _HEX_PREFIX_RE.fullmatch(cleaned):
        raise HTTPException(status_code=400, detail=f"{label} must be 8 to 64 hex characters")
    exact = [v for v in versions if str(v.get("spec_sha256") or "").lower() == cleaned]
    if exact:
        return exact[0]
    matches = [v for v in versions if str(v.get("spec_sha256") or "").lower().startswith(cleaned)]
    if not matches:
        raise HTTPException(status_code=404, detail=f"{label} {raw_sha!r} not found for agent")
    if len(matches) > 1:
        raise HTTPException(status_code=400, detail=f"{label} prefix {raw_sha!r} matches multiple versions")
    return matches[0]


def _load_run_created_spec(store: QueryableEvidenceStore, run_id: str | None) -> dict[str, Any]:
    """Extract the spec mapping from a run's run_created event in SQLite."""
    if not run_id:
        return {}
    try:
        rec = store.read_run(run_id)
    except ProveviError:
        return {}
    for line in rec.lines():
        try:
            ev = json.loads(line)
        except ValueError:
            continue
        if ev.get("type") == "run_created":
            spec = (ev.get("data") or {}).get("spec")
            return spec if isinstance(spec, dict) else {}
    return {}


def _parse_last_event_id(header_val: str | None, query_after: int) -> int:
    """Parse SSE Last-Event-ID header with fallback to the after query parameter."""
    if header_val is None or not header_val.strip():
        return query_after
    try:
        parsed = int(header_val.strip())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Last-Event-ID must be a non-negative integer") from exc
    if parsed < 0:
        raise HTTPException(status_code=400, detail="Last-Event-ID must be a non-negative integer")
    return parsed


def _require_supervisor(request: Request) -> JobSupervisor:
    """Fetch the configured JobSupervisor or raise HTTP 503 when job execution is disabled."""
    sup: JobSupervisor | None = getattr(request.app.state, "job_supervisor", None)
    if sup is None:
        raise HTTPException(status_code=503, detail="job queue is not configured on this server")
    return sup


async def _create_run_resource(request: Request) -> str:
    """Extract canonical project, app or experiment resource from YAML or guided JSON POST /api/v1/runs."""
    body = await _read_json_body(request)
    yaml_text = body.get("yaml")
    if yaml_text is not None:
        if isinstance(yaml_text, str) and yaml_text.strip():
            try:
                rf = RunFile.from_yaml(yaml_text, where="run request")
                if rf.project:
                    return _canonical_uri_str(rf.project)
                if rf.app:
                    return _canonical_uri_str(rf.app)
                if rf.experiment:
                    return _canonical_uri_str(rf.experiment)
            except RunFileError:
                pass
        return "*"
    for key in ("project", "app", "experiment"):
        val = body.get(key)
        if isinstance(val, str) and val.strip():
            return _canonical_uri_str(val.strip())
    return "*"


async def _experiment_body_resource(request: Request) -> str:
    """Extract canonical experiment:// resource from POST /api/v1/experiments for @require."""
    body = await _read_json_body(request)
    raw = body.get("uri")
    if not isinstance(raw, str) or not raw.strip():
        return "*"
    clean = raw.split("?", 1)[0].strip().rstrip("/")
    if not clean.startswith("experiment://"):
        clean = f"experiment://{clean}"
    return _canonical_uri_str(clean)


def _diff_exp_resource(request: Request) -> str:
    """Extract canonical experiment URI from left_pin query parameter for @require."""
    raw = request.query_params.get("left_pin") or ""
    clean = raw.split("?", 1)[0].strip().rstrip("/")
    if not clean:
        return "*"
    if not clean.startswith("experiment://"):
        clean = f"experiment://{clean}"
    return _canonical_uri_str(clean)


_SAFE_ENVELOPE_KEYS: frozenset[str] = frozenset(
    {"n", "type", "time", "execution_id", "kind", "topology", "status", "run_id", "run_ids", "exit_code"}
)
_USAGE_STRIP_KEYS: frozenset[str] = frozenset(
    {"payload", "full_data", "args", "prompt", "response", "messages", "content", "input", "output", "body", "data"}
)
_USAGE_SUMMARY_TYPES: frozenset[str] = frozenset({"log", "cell", "assessment", "mlflow_copy"})
_MAX_SSE_READ_CHUNK = 65536


def _strip_usage_keys(value: Any) -> Any:
    """Recursively omit body-level keys from live progress items at visibility level usage."""
    if isinstance(value, Mapping):
        return {k: _strip_usage_keys(v) for k, v in value.items() if str(k).lower() not in _USAGE_STRIP_KEYS}
    if isinstance(value, list):
        return [_strip_usage_keys(v) for v in value]
    return value


def _safe_int(value: Any, *, default: int = 0) -> int:
    """Parse an integer excluding booleans, returning default on malformed input."""
    if isinstance(value, bool) or value is None:
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return default
    return default


def _valid_event_n(value: Any) -> int | None:
    """Return value only when it is a non-boolean integer suitable for SSE event IDs."""
    if type(value) is int:
        return value
    return None


def _filter_live_item(item: dict[str, Any], level: str | None) -> dict[str, Any] | None:
    """Apply provevi visibility filtering (names/usage/bodies) to one live JSONL feed item."""
    if level is None or level == "bodies":
        return item
    kind = item.get("type")
    if kind == "text":
        return None
    if kind == "event":
        ev = EvidenceEvent(
            run_id=str(item.get("run_id") or ""),
            seq=_safe_int(item.get("seq"), default=0),
            time=str(item.get("time") or ""),
            type=str(item.get("event") or ""),
            component=str(item.get("component") or ""),
            actor=str(item.get("actor") or ""),
            confidence="observed",
            data=dict(item.get("data") or {}) if isinstance(item.get("data"), dict) else {},
        )
        cut = shown_at(ev, level)
        if cut is None:  # pragma: no cover - validated LEVELS only
            return None
        ev_n = _valid_event_n(item.get("n"))
        if ev_n is not None:
            return {"n": ev_n, **cut}
        return cut
    if level == "usage" and kind in _USAGE_SUMMARY_TYPES:
        stripped = _strip_usage_keys(item)
        return stripped if isinstance(stripped, dict) else None
    return {k: v for k, v in item.items() if k in _SAFE_ENVELOPE_KEYS}


def _sse_frame(item: dict[str, Any]) -> str:
    """Format one numbered feed item as an SSE frame."""
    ev_n = _valid_event_n(item.get("n"))
    head = f"id: {ev_n}\n" if ev_n is not None else ""
    return f"{head}data: {json.dumps(item)}\n\n"


def _run_output_artifacts(store: QueryableEvidenceStore | None, run_id: str) -> list[str]:
    """Collect relative output artifact paths recorded for run_id from evidence events."""
    if store is None:
        return []
    from .evidence_api import _event_output_rel_path

    try:
        record = store.read_run(run_id)
    except Exception:  # pragma: no cover - defensive store read
        return []
    out: list[str] = []
    seen: set[str] = set()
    for line in record.lines():
        try:
            ev = EvidenceEvent.from_line(line)
        except (ValueError, TypeError):
            continue
        if ev.type != "output_artifact_created":
            continue
        rel = _event_output_rel_path(ev, run_id)
        if rel and rel not in seen:
            seen.add(rel)
            out.append(rel)
    return out


_SSE_KEEPALIVE_INTERVAL_S = 15.0


async def _tail_execution_sse(
    request: Request,
    supervisor: JobSupervisor,
    execution_id: str,
    *,
    after: int,
    level: str | None = None,
    once: bool = False,
) -> AsyncIterator[str]:
    """Stream NDJSON execution events as SSE frames, emitting a waiting_human or paused frame before closing."""
    last_n = after
    seq_n = 0
    log_roots = supervisor.allowed_log_roots()
    redact_roots = supervisor.redact_roots()
    byte_offset = 0
    pending = ""
    done_seen = False
    last_emit = time.monotonic()
    keepalive_interval = _SSE_KEEPALIVE_INTERVAL_S

    while True:
        if await request.is_disconnected():
            return
        handle = supervisor.get_execution(execution_id)
        if handle is None:
            return
        more_data = False
        spath = _safe_execution_log_path(handle.event_log_path, log_roots)
        if spath is not None:
            with spath.open("r", encoding="utf-8", errors="replace") as handle_fp:
                handle_fp.seek(byte_offset)
                chunk = handle_fp.read(_MAX_SSE_READ_CHUNK)
                byte_offset = handle_fp.tell()
            more_data = len(chunk) == _MAX_SSE_READ_CHUNK
            if chunk:
                pending += chunk
                while "\n" in pending:
                    raw, pending = pending.split("\n", 1)
                    raw = raw.strip()
                    if not raw:
                        continue
                    try:
                        item = json.loads(raw)
                    except ValueError:
                        continue
                    if not isinstance(item, dict):
                        continue
                    seq_n += 1
                    ev_n = _valid_event_n(item.get("n"))
                    if ev_n is None:
                        item = {**item, "n": seq_n}
                    if item.get("type") not in {"event", "text"}:
                        item = _redact_value(item, redact_roots)
                    filtered = _filter_live_item(item, level)
                    if filtered is None:
                        continue
                    n = _valid_event_n(filtered.get("n"))
                    if n is not None and n <= last_n:
                        if filtered.get("type") == "done":
                            done_seen = True
                        continue
                    if n is not None:
                        last_n = n
                    last_emit = time.monotonic()
                    yield _sse_frame(filtered)
                    if filtered.get("type") == "done":
                        return
        if done_seen:
            return
        if more_data:
            await asyncio.sleep(0)
            continue
        if handle.status in PARKED_EXECUTION_STATUSES:
            parked_frame: dict[str, Any] = {
                "n": last_n + 1,
                "type": handle.status,
                "status": handle.status,
                "execution_id": handle.execution_id,
            }
            if handle.run_ids and handle.kind != "judge_pass":
                parked_frame["run_id"] = handle.run_ids[-1]
            meta = handle.metadata if isinstance(handle.metadata, Mapping) else {}
            active_wait_id = meta.get("active_wait_id") if isinstance(meta.get("active_wait_id"), str) else None
            get_active_wait = getattr(supervisor.execution_store, "get_active_wait", None)
            active_wait = get_active_wait(handle.execution_id) if callable(get_active_wait) else None
            if active_wait is not None:
                parked_frame["wait_id"] = active_wait.wait_id
                parked_frame["wait_key"] = active_wait.wait_key
                parked_frame["kind"] = active_wait.kind
            elif active_wait_id:
                parked_frame["wait_id"] = active_wait_id
            yield _sse_frame(parked_frame)
            return
        if handle.status in TERMINAL_EXECUTION_STATUSES:
            synth: dict[str, Any] = {"n": last_n + 1, "type": "done", "status": handle.status}
            done_rid = _primary_done_run_id(handle)
            if done_rid is not None:
                synth["run_id"] = done_rid
                if level == "bodies":
                    ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
                    arts = _run_output_artifacts(ev_store, done_rid)
                    if arts:
                        synth["artifacts"] = arts
            yield _sse_frame(synth)
            return
        if once:
            return
        now = time.monotonic()
        if now - last_emit >= keepalive_interval:
            last_emit = now
            yield ": keepalive\n\n"
        await asyncio.sleep(0.05)


def _run_file_to_dict(rf: RunFile) -> dict[str, Any]:
    """Serialize a validated RunFile into a plain mapping suitable for spec.json and YAML."""
    run_section: dict[str, Any] = {
        "org": rf.settings.org,
        "domain": rf.settings.domain,
        "env": rf.settings.env,
        "actor": rf.settings.actor,
    }
    if rf.settings.allow:
        run_section["allow"] = list(rf.settings.allow)
    if rf.settings.bundle_scheme:
        run_section["bundle_scheme"] = rf.settings.bundle_scheme
    if rf.settings.store:
        run_section["store"] = rf.settings.store
    if rf.settings.profile_pin:
        run_section["profile_pin"] = rf.settings.profile_pin
    out: dict[str, Any] = {
        "run": run_section,
        "agent": rf.agent.to_dict(),
    }
    if rf.telemetry is not None:
        out["telemetry"] = dict(rf.telemetry)
    if rf.experiment is not None:
        out["experiment"] = rf.experiment
    if rf.project is not None:
        out["project"] = rf.project
    if rf.app is not None:
        out["app"] = rf.app
    return out


def _canonicalize_profile_pin(raw: Any) -> str:
    """Validate and canonicalize one profile:// URI string, raising HTTP 400 on invalid input."""
    if not isinstance(raw, str) or not raw.strip():
        raise HTTPException(status_code=400, detail="profile_pin must be a non-empty profile:// URI")
    cleaned = raw.strip()
    try:
        parsed_pin = parse(cleaned)
    except UriError as exc:
        raise HTTPException(status_code=400, detail=f"profile_pin is not a valid URI: {exc}") from None
    if parsed_pin.scheme != "profile":
        raise HTTPException(status_code=400, detail="profile_pin must start with profile://")
    return str(parsed_pin)


def _reconcile_profile_pins(*raw_values: Any) -> str | None:
    """Canonicalize every supplied profile_pin and reject differing values with HTTP 400."""
    canonical: str | None = None
    for val in raw_values:
        if val is None:
            continue
        cur = _canonicalize_profile_pin(val)
        if canonical is not None and cur != canonical:
            raise HTTPException(status_code=400, detail="conflicting profile_pin values")
        canonical = cur
    return canonical


def _build_and_validate_run_file(payload: CreateRunPayload, principal: Principal) -> tuple[RunFile, str | None]:
    """Parse guided fields or raw YAML into a validated RunFile bound to principal.actor plus optional profile_pin."""
    eff_pin: str | None = None
    try:
        if payload.yaml_text is not None:
            parsed_yaml = load_yaml(payload.yaml_text)
            if isinstance(parsed_yaml, dict):
                doc = dict(parsed_yaml)
                raw_run = dict(doc.get("run") or {}) if isinstance(doc.get("run"), dict) else {}
                eff_pin = _reconcile_profile_pins(
                    payload.profile_pin,
                    raw_run.get("profile_pin"),
                    doc.get("profile_pin"),
                )
                doc.pop("profile_pin", None)
                if eff_pin is not None:
                    raw_run["profile_pin"] = eff_pin
                else:
                    raw_run.pop("profile_pin", None)
                doc["run"] = raw_run
                raw_rf = RunFile.from_dict(doc, where="run request")
            else:
                eff_pin = _reconcile_profile_pins(payload.profile_pin)
                raw_rf = RunFile.from_yaml(payload.yaml_text, where="run request")
            doc = _run_file_to_dict(raw_rf)
        else:
            if not payload.run or not payload.agent:
                raise HTTPException(status_code=400, detail="provide either 'yaml' or both 'run' and 'agent' sections")
            raw_run = dict(payload.run)
            eff_pin = _reconcile_profile_pins(payload.profile_pin, raw_run.get("profile_pin"))
            if eff_pin is not None:
                raw_run["profile_pin"] = eff_pin
            else:
                raw_run.pop("profile_pin", None)
            doc = {"run": raw_run, "agent": dict(payload.agent)}
            if payload.project is not None:
                doc["project"] = payload.project
            if payload.app is not None:
                doc["app"] = payload.app
            if payload.experiment is not None:
                doc["experiment"] = payload.experiment
            if payload.telemetry is not None:
                doc["telemetry"] = dict(payload.telemetry)
        # Always bind actor to the authenticated principal and enforce the reconciled profile_pin.
        final_run = {**dict(doc["run"]), "actor": principal.actor}
        if eff_pin is not None:
            final_run["profile_pin"] = eff_pin
        else:
            final_run.pop("profile_pin", None)
        doc["run"] = final_run
        rf = RunFile.from_dict(doc, where="run request")
    except RunFileError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    except Exception as exc:
        if isinstance(exc, HTTPException):
            raise
        raise HTTPException(status_code=400, detail=str(exc)) from None

    return rf, eff_pin


def _diff_experiments(left: dict[str, Any], right: dict[str, Any]) -> list[dict[str, Any]]:
    """Compute structured field-by-field differences between two experiment dicts."""
    keys = ("kind", "description", "project", "app", "type", "inputs", "metrics")
    changes: list[dict[str, Any]] = []
    for key in keys:
        lv = left.get(key)
        rv = right.get(key)
        if lv != rv:
            changes.append({"field": key, "left": lv, "right": rv})
    return changes


def jobs_api_router() -> APIRouter:  # Guarded /api/v1 router for Phase 3 endpoints
    """Build the guarded /api/v1 router for jobs, runs launch/SSE, experiment authoring, agents and tours."""
    router = api_router(tags=["jobs"])

    @router.get("/executions")
    @require("run.read", resource="*")
    async def list_executions(
        request: Request,
        status: str | None = Query(default=None),
        kind: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List unified web and CLI executions from the shared provrun ExecutionStore."""
        sup: JobSupervisor | None = getattr(request.app.state, "job_supervisor", None)
        if sup is None:
            return {
                "configured": False,
                "orchestrator": None,
                "max_concurrent_jobs": 0,
                "running_count": 0,
                "executions": [],
                "grant_id": grant.id,
            }
        clean_status = status.strip() if isinstance(status, str) else None
        clean_kind = kind.strip() if isinstance(kind, str) else None
        if clean_status == "":
            clean_status = None
        if clean_kind == "":
            clean_kind = None
        if clean_status is not None and clean_status not in EXECUTION_STATUSES:
            raise HTTPException(status_code=400, detail=f"unknown execution status {status!r}")
        if clean_kind is not None and clean_kind not in EXECUTION_KINDS:
            raise HTTPException(status_code=400, detail=f"unknown execution kind {kind!r}")
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        roots = sup.redact_roots()
        handles = sup.list_executions(status=clean_status, kind=clean_kind, limit=min(limit * 4, 1000))
        visible = [
            execution_to_public_dict(h, redact_roots=roots)
            for h in handles
            if _check_handle_access(broker, principal, ev_store, h, action="run.read") is None
        ][:limit]
        return {
            "configured": True,
            "orchestrator": sup.orchestrator.name,
            "max_concurrent_jobs": sup.max_concurrent_jobs,
            "running_count": sup.execution_store.count_running(),
            "executions": visible,
            "grant_id": grant.id,
        }

    @router.post("/executions/reconcile")
    @require("run.cancel", resource="*")
    async def reconcile_executions(
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Reconcile orphaned web and CLI executions whose processes have exited."""
        sup = _require_supervisor(request)
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        roots = sup.redact_roots()

        def _allow_exec(handle: ExecutionHandle) -> bool:
            """Check per-execution run.cancel authorization before reconciling a handle."""
            return _check_handle_access(broker, principal, ev_store, handle, action="run.cancel") is None

        reconciled_execs = await asyncio.to_thread(sup.reconcile, allow_execution=_allow_exec)
        return {
            "reconciled_executions": [execution_to_public_dict(h, redact_roots=roots) for h in reconciled_execs],
            "grant_id": grant.id,
        }

    @router.get("/executions/{execution_id}")
    @require("run.read", resource=from_path("execution_id"))
    async def show_execution(
        execution_id: str,
        request: Request,
        tail_lines: int = Query(default=200, ge=1, le=1000),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one execution handle (web or CLI) and its redacted log tail."""
        safe_id = _validate_execution_id(execution_id)
        sup = _require_supervisor(request)
        handle = sup.get_execution(safe_id)
        if handle is None:
            raise HTTPException(status_code=404, detail=f"no execution {safe_id}")
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        denied = _check_handle_access(broker, principal, ev_store, handle, action="run.read")
        if denied is not None:
            raise AccessForbiddenError(denied)
        log_tail = sup.tail_log(safe_id, max_lines=tail_lines)
        return {
            "execution": execution_to_public_dict(handle, redact_roots=sup.redact_roots()),
            "log_tail": log_tail,
            "grant_id": grant.id,
        }

    @router.get("/executions/{execution_id}/events")
    @require("evidence.read", resource=from_path("execution_id"))
    async def execution_events(
        execution_id: str,
        request: Request,
        after: int = Query(default=0, ge=0),
        level: str = Query(default="usage"),
        once: bool = Query(default=False),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
        principal: Principal = Depends(current_principal),
    ) -> StreamingResponse:
        """Stream live or completed events for a web or CLI execution as SSE."""
        safe_id = _validate_execution_id(execution_id)
        if level not in LEVELS:
            raise HTTPException(status_code=400, detail=f"level must be one of {', '.join(LEVELS)}")
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        if level == "bodies":
            b_grant = broker.decide_action(
                ActionRequest(principal=principal, action="evidence.bodies", resource=safe_id)
            )
            if not b_grant.granted:
                raise AccessForbiddenError(b_grant)
        sup = _require_supervisor(request)
        handle = sup.get_execution(safe_id)
        if handle is None:
            raise HTTPException(status_code=404, detail=f"no execution {safe_id}")
        denied = _check_handle_access(broker, principal, ev_store, handle, action="evidence.read")
        if denied is not None:
            raise AccessForbiddenError(denied)
        if level == "bodies":
            b_denied = _check_handle_access(broker, principal, ev_store, handle, action="evidence.bodies")
            if b_denied is not None:
                raise AccessForbiddenError(b_denied)
        start_after = _parse_last_event_id(last_event_id, after)
        return StreamingResponse(
            _tail_execution_sse(request, sup, safe_id, after=start_after, level=level, once=once),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @router.delete("/executions/{execution_id}")
    @require("run.cancel", resource=from_path("execution_id"))
    async def cancel_execution(
        execution_id: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Cancel a web or CLI execution via the shared Orchestrator."""
        safe_id = _validate_execution_id(execution_id)
        sup = _require_supervisor(request)
        existing = sup.get_execution(safe_id)
        if existing is None:
            raise HTTPException(status_code=404, detail=f"no execution {safe_id}")
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        denied = _check_handle_access(broker, principal, ev_store, existing, action="run.cancel")
        if denied is not None:
            raise AccessForbiddenError(denied)
        try:
            handle = await sup.cancel_execution(safe_id)
        except ProvrunError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from None
        if handle is None:  # pragma: no cover - handle existed immediately above
            raise HTTPException(status_code=404, detail=f"no execution {safe_id}")
        return {
            "cancelled": True,
            "execution": execution_to_public_dict(handle, redact_roots=sup.redact_roots()),
            "grant_id": grant.id,
        }

    @router.post("/runs")
    @require("run.create", resource=_create_run_resource)
    async def create_run(
        payload: CreateRunPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> JSONResponse:
        """Validate a guided or YAML run request, preview pre-flight grants or enqueue a worker job."""
        if payload.live_level not in LEVELS:
            raise HTTPException(status_code=400, detail=f"live_level must be one of {', '.join(LEVELS)}")
        eff_mode_arg: str | None = None
        if payload.mode is not None:
            clean_mode = payload.mode.strip().lower()
            if clean_mode not in {"strict", "lenient"}:
                raise HTTPException(status_code=400, detail="mode must be 'strict' or 'lenient'")
            eff_mode_arg = clean_mode
        norm_runtime: str | None = None
        if payload.runtime is not None:
            from provrun.runner import _normalize_runtime_name

            try:
                norm_runtime = _normalize_runtime_name(payload.runtime)
            except ProvrunError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None
        parent_run = _validate_run_id(payload.parent_run) if payload.parent_run else None
        session_id = _validate_session_id(payload.session_id) if payload.session_id is not None else None
        surface = _validate_surface(payload.surface) if payload.surface is not None else None
        rf, eff_profile_pin = _build_and_validate_run_file(payload, principal)

        # Forbid overriding server evidence store path from client run requests.
        if rf.settings.store is not None:
            raise HTTPException(status_code=400, detail="run.store cannot be overridden via the web API")

        # Validate mock_response compatibility (both top-level and embedded in agent.settings) before preflight.
        has_embedded_mock = rf.agent.settings.get("mock_response") is not None
        if payload.mock_response is not None or has_embedded_mock:
            if (
                rf.agent.backend != "litellm"
                or rf.agent.tool_mode != "direct"
                or rf.agent.rlm_default_model is not None
                or rf.agent.code_runtime_image is not None
                or rf.agent.code_pkg_uri is not None
                or rf.agent.direct_mcp_tools
                or rf.agent.tools
                or rf.agent.mcp_servers
                or rf.agent.provcat_ro_prefixes
                or rf.agent.llm_models
            ):
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "mock_response is only supported with the litellm backend in tool_mode='direct' and no "
                        "tools, mcp_servers, provcat_ro_prefixes, llm_models, or rlm_default_model"
                    ),
                )
        if payload.mock_response is not None:
            rf = dataclasses.replace(
                rf,
                agent=dataclasses.replace(
                    rf.agent,
                    settings={**rf.agent.settings, "mock_response": payload.mock_response},
                ),
            )

        # Enforce policy narrowing (never lets a run file widen the server's TelemetryPolicy ceiling).
        try:
            base_policy, base_policy_doc = _build_server_base_telemetry_policy(request, live_level=payload.live_level)
            effective_policy = base_policy.narrow(rf.telemetry) if rf.telemetry else base_policy
        except ProveviError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None

        # Open catalog, block unrooted host file:// stores, authorize app:// before read_app(), then confine.
        broker: PermissionBroker = request.app.state.broker
        with _domain_errors():
            cat, _ = _open_catalog(request, principal)
            for name, st in list(cat.stores.items()):
                if _is_unrooted_file(st):
                    cat.stores[name] = _BlockedFileStore(name, {})

            inherited_exp: str | None = None
            default_proj_uri: str | None = None
            ev_store: QueryableEvidenceStore | None = request.app.state.evidence_store
            for owner_uri in dict.fromkeys(u for u in (rf.project, rf.app) if u):
                canon_owner = _canonical_uri_str(owner_uri).split("?", 1)[0].rstrip("/") or _canonical_uri_str(
                    owner_uri
                )
                for owner_action in ("catalog.read", "run.create"):
                    owner_grant = broker.decide_action(
                        ActionRequest(principal=principal, action=owner_action, resource=canon_owner)
                    )
                    if not owner_grant.granted:
                        raise AccessForbiddenError(owner_grant)
            derived_project = _resolve_owner_project_uri(rf.project, rf.app, ev_store)
            if derived_project and derived_project != rf.project:
                canon_derived = _canonical_uri_str(derived_project).split("?", 1)[0].rstrip("/") or _canonical_uri_str(
                    derived_project
                )
                for owner_action in ("catalog.read", "run.create"):
                    owner_grant = broker.decide_action(
                        ActionRequest(principal=principal, action=owner_action, resource=canon_derived)
                    )
                    if not owner_grant.granted:
                        raise AccessForbiddenError(owner_grant)
            if rf.app is not None and rf.project is not None:
                from provevi.apps import project_of_app as _project_of_app

                try:
                    app_proj = _project_of_app(rf.app)
                except ProveviError as exc:
                    raise HTTPException(status_code=400, detail=str(exc)) from None
                if app_proj != rf.project.split("?", 1)[0].rstrip("/"):
                    raise HTTPException(
                        status_code=400,
                        detail=f"app {rf.app} belongs to project {app_proj}, not {rf.project}",
                    )
            if rf.app is not None:
                from provevi.apps import AppNotFound, read_app as _read_app
                from provrun.runner import validate_app_runtime as _validate_app_runtime

                try:
                    app_record = _read_app(cat, rf.app)
                except AppNotFound:
                    app_record = None
                except ProveviError as exc:
                    raise HTTPException(status_code=400, detail=f"invalid app manifest for {rf.app}: {exc}") from None
                if app_record is not None:
                    proj_def_exp: str | None = None
                    if rf.experiment is None and app_record.app.default_experiment is None:
                        proj_def_exp = _resolve_inherited_experiment(cat, derived_project, None)
                    try:
                        eff_profile_pin = _validate_app_runtime(
                            app_record,
                            env=rf.settings.env,
                            mode=eff_mode_arg,
                            experiment=rf.experiment,
                            project_default_experiment=proj_def_exp,
                            profile_pin=eff_profile_pin,
                            surface=surface,
                        )
                    except ProvrunError as exc:
                        raise HTTPException(status_code=400, detail=str(exc)) from None

            if rf.experiment is None:
                if derived_project is not None or rf.app is not None:
                    inherited_exp = _resolve_inherited_experiment(cat, derived_project, rf.app)
                elif cat.resolver.handles("experiment"):
                    default_proj_uri = f"project://{rf.settings.org}/{rf.settings.domain}/{rf.settings.env}/default"
                    for act in ("catalog.read", "run.create"):
                        dp_grant = broker.decide_action(
                            ActionRequest(principal=principal, action=act, resource=default_proj_uri)
                        )
                        if not dp_grant.granted:
                            raise AccessForbiddenError(dp_grant)
                    inherited_exp = (
                        _resolve_inherited_experiment(cat, default_proj_uri, None)
                        or f"experiment://{rf.settings.org}/{rf.settings.domain}/{rf.settings.env}/default/default"
                    )

            uri_checks: list[str] = [inp.uri for inp in rf.agent.inputs]
            uri_checks.extend(rf.settings.allow)
            if rf.experiment:
                uri_checks.append(rf.experiment)
            elif inherited_exp:
                uri_checks.append(inherited_exp)

        # Evaluate broker grants for every declared input, allow, asset, project, app and experiment URI
        # BEFORE running confinement checks so denied resources always return 403 rather than leaking layout.
        from .eval_api import _broker_resources_for_ref

        checked_resources = list(uri_checks)
        raw_asset_uris: list[str] = []
        for field_val in (
            rf.agent.model,
            rf.agent.prompt,
            rf.agent.instructions,
            rf.agent.workspace_uri,
            rf.agent.code_runtime_image,
            rf.agent.code_pkg_uri,
            rf.agent.rlm_default_model,
            rf.agent.settings.get("code_pkg"),
        ):
            if isinstance(field_val, str) and "://" in field_val:
                raw_asset_uris.append(field_val)
        raw_asset_uris.extend(rf.agent.skills)
        raw_asset_uris.extend(rf.agent.mcp_servers)
        raw_asset_uris.extend(rf.agent.provcat_ro_prefixes)
        raw_asset_uris.extend(rf.agent.llm_models)
        if eff_profile_pin:
            raw_asset_uris.append(eff_profile_pin)
        asset_uris: list[str] = list(
            dict.fromkeys(res_u for raw_u in raw_asset_uris for res_u in _broker_resources_for_ref(raw_u))
        )
        if rf.agent.provcat_ro_prefixes:
            checked_resources.append(f"mcp://{rf.settings.org}/{rf.settings.domain}/{rf.settings.env}/provcat-ro")
        checked_resources.extend(asset_uris)
        if rf.project:
            checked_resources.append(rf.project)
        if rf.app:
            checked_resources.append(rf.app)
        eff_exp = rf.experiment or inherited_exp
        if eff_exp:
            asset_uris.append(eff_exp)
        preflight_grants: list[dict[str, Any]] = []
        for res_uri in checked_resources:
            base_res = _canonical_uri_str(res_uri).split("?", 1)[0]
            canon_res = base_res if base_res.endswith("://") else (base_res.rstrip("/") or base_res)
            item_grant = broker.decide_action(
                ActionRequest(principal=principal, action="run.create", resource=canon_res)
            )
            if not item_grant.granted:
                raise AccessForbiddenError(item_grant)
            preflight_grants.append({"resource": res_uri, "decision": item_grant.decision, "policy": item_grant.policy})
        for asset_uri in asset_uris:
            base_asset = _canonical_uri_str(asset_uri).split("?", 1)[0]
            canon_asset = base_asset if base_asset.endswith("://") else (base_asset.rstrip("/") or base_asset)
            read_grant = broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=canon_asset)
            )
            if not read_grant.granted:
                raise AccessForbiddenError(read_grant)

        with _domain_errors():
            for owner_uri in dict.fromkeys(u for u in (rf.project, rf.app, derived_project, default_proj_uri) if u):
                try:
                    _assert_uri_confined(cat, owner_uri)
                except ProvuiError as exc:
                    raise HTTPException(status_code=403, detail=str(exc)) from None
            try:
                _assert_run_file_confined(cat, rf, inherited_exp=inherited_exp, read_code_manifests=False)
                if eff_profile_pin:
                    prof_folder, prof_file_sel, prof_file_base = _manifest_folder_and_file_uris(
                        eff_profile_pin, "profile.yaml"
                    )
                    for p_uri in dict.fromkeys((eff_profile_pin, prof_folder, prof_file_sel, prof_file_base)):
                        _assert_uri_confined(cat, p_uri)
            except ProvuiError as exc:
                raise HTTPException(status_code=403, detail=str(exc)) from None
            from provrun.runner import preflight_isolated_run

            def _check_profile_hop(hop_uri: str) -> None:
                """Authorize and confine every ancestor profile URI (folder and profile.yaml) before reading."""
                h_folder, h_file_sel, h_file_base = _manifest_folder_and_file_uris(hop_uri, "profile.yaml")
                for res_u in dict.fromkeys(
                    (
                        h_folder.split("?", 1)[0].rstrip("/"),
                        h_file_base.split("?", 1)[0].rstrip("/"),
                    )
                ):
                    hop_grant = broker.decide_action(
                        ActionRequest(principal=principal, action="catalog.read", resource=res_u)
                    )
                    if not hop_grant.granted:
                        raise AccessForbiddenError(hop_grant)
                for h_u in dict.fromkeys((hop_uri, h_folder, h_file_sel, h_file_base)):
                    try:
                        _assert_uri_confined(cat, h_u)
                    except ProvuiError as exc:
                        raise HTTPException(status_code=403, detail=str(exc)) from None

            def _check_code_source_uri(src_u: str) -> None:
                """Authorize and confine each code source URI required by a code+pkg manifest."""
                canon_src = _canonical_uri_str(src_u).split("?", 1)[0].rstrip("/") or _canonical_uri_str(src_u)
                for action_name in ("catalog.read", "run.create"):
                    src_grant = broker.decide_action(
                        ActionRequest(principal=principal, action=action_name, resource=canon_src)
                    )
                    if not src_grant.granted:
                        raise AccessForbiddenError(src_grant)
                try:
                    _assert_uri_confined(cat, src_u)
                except ProvuiError as exc:
                    raise HTTPException(status_code=403, detail=str(exc)) from None

            def _check_image_uri(img_u: str) -> None:
                """Authorize and confine each container image:// URI before reading image.yaml."""
                img_folder, img_file_sel, img_file_base = _manifest_folder_and_file_uris(img_u, "image.yaml")
                for res_u in dict.fromkeys(
                    (
                        img_folder.split("?", 1)[0].rstrip("/"),
                        img_file_base.split("?", 1)[0].rstrip("/"),
                    )
                ):
                    for action_name in ("catalog.read", "run.create"):
                        img_grant = broker.decide_action(
                            ActionRequest(principal=principal, action=action_name, resource=res_u)
                        )
                        if not img_grant.granted:
                            raise AccessForbiddenError(img_grant)
                for c_u in dict.fromkeys((img_u, img_folder, img_file_sel, img_file_base)):
                    try:
                        _assert_uri_confined(cat, c_u)
                    except ProvuiError as exc:
                        raise HTTPException(status_code=403, detail=str(exc)) from None

            def _check_llm_model_uri(lm_u: str) -> None:
                """Authorize and confine each code.yaml llm_models model:// URI before reading model.yaml."""
                lm_folder, lm_file_sel, lm_file_base = _manifest_folder_and_file_uris(lm_u, "model.yaml")
                for res_u in dict.fromkeys(
                    (
                        lm_folder.split("?", 1)[0].rstrip("/"),
                        lm_file_base.split("?", 1)[0].rstrip("/"),
                    )
                ):
                    for action_name in ("catalog.read", "run.create"):
                        lm_grant = broker.decide_action(
                            ActionRequest(principal=principal, action=action_name, resource=res_u)
                        )
                        if not lm_grant.granted:
                            raise AccessForbiddenError(lm_grant)
                for c_u in dict.fromkeys((lm_u, lm_folder, lm_file_sel, lm_file_base)):
                    try:
                        _assert_uri_confined(cat, c_u)
                    except ProvuiError as exc:
                        raise HTTPException(status_code=403, detail=str(exc)) from None

            pf = preflight_isolated_run(
                cat,
                rf,
                mode=eff_mode_arg,
                project=rf.project or derived_project,
                app=rf.app,
                profile_pin=eff_profile_pin,
                runtime=norm_runtime,
                surface=surface,
                external_facing=payload.external_facing,
                resolve_app_metadata=False,
                inherited_experiment=inherited_exp,
                on_profile_visit=_check_profile_hop,
                on_code_source_uri=_check_code_source_uri,
                on_image_uri=_check_image_uri,
                on_llm_model_uri=_check_llm_model_uri,
            )
            cred_refs = list(pf.credential_refs)

        rf_dict = _run_file_to_dict(rf)
        effective_live = effective_policy.live_level()
        if payload.dry_run:
            return JSONResponse(
                status_code=200,
                content={
                    "dry_run": True,
                    "run_file": rf_dict,
                    "parent_run": parent_run,
                    "session_id": session_id,
                    "profile_pin": eff_profile_pin,
                    "surface": surface,
                    "mode": eff_mode_arg,
                    "runtime": pf.runtime,
                    "network_mode": pf.network_mode,
                    "image": pf.image,
                    "image_uri": pf.image_uri,
                    "live_level": effective_live,
                    "telemetry_policy_sha256": effective_policy.digest(),
                    "grants": preflight_grants,
                    "grant_id": grant.id,
                },
            )

        resolved_image_doc: dict[str, Any] | None = None
        if pf.runtime == "single_container" and (pf.image_uri or pf.image):
            from provrun.cli_images import _resolve_code_manifest_for_host, materialize_host_image
            from provrun.context import evidence_mode as _ev_mode

            from .catalog_api import _local_store_roots, _scrub_local_roots

            eff_mat_mode = _ev_mode(rf.settings.env, eff_mode_arg)
            cat_source = request.app.state.catalog_source
            with _domain_errors(cat=cat, source=cat_source):
                try:
                    host_cm = _resolve_code_manifest_for_host(
                        cat,
                        backend=rf.agent.backend,
                        model=rf.agent.model,
                        settings=dict(rf.agent.settings),
                        code_dir=None,
                        mode=eff_mat_mode,
                    )
                    from .images_api import _prepare_web_image_secrets

                    target_img = pf.image_uri or pf.image or ""
                    web_sm = _prepare_web_image_secrets(
                        request,
                        cat,
                        (target_img,),
                        org=rf.settings.org,
                        mode=eff_mat_mode,
                    )
                    resolved_image_doc = materialize_host_image(
                        cat,
                        target_img,
                        org=rf.settings.org,
                        domain=rf.settings.domain,
                        env=rf.settings.env,
                        actor=principal.actor,
                        mode=eff_mat_mode,
                        profile=pf.profile,
                        code_manifest=host_cm,
                        allow=rf.settings.allow,
                        secrets_manager=web_sm,
                        ambient_credentials_allowed=False,
                    ).to_dict()
                except (ProvrunError, ProveviError, ProvcatError) as exc:
                    raise HTTPException(
                        status_code=400,
                        detail=_scrub_local_roots(str(exc), _local_store_roots(cat=cat, source=cat_source)),
                    ) from None

        sup = _require_supervisor(request)
        try:
            rec = sup.enqueue_run(
                actor=principal.actor,
                run_file_dict=rf_dict,
                project_uri=rf.project or derived_project,
                app_uri=rf.app,
                experiment_uri=rf.experiment or inherited_exp,
                parent_run=parent_run,
                session_id=session_id,
                profile_pin=eff_profile_pin,
                surface=surface,
                external_facing=payload.external_facing,
                mode=eff_mode_arg,
                runtime=pf.runtime,
                image=pf.image,
                network_mode=pf.network_mode,
                base_policy=base_policy_doc,
                credential_refs=cred_refs,
                resolved_image=resolved_image_doc,
                mock_response=payload.mock_response,
                live_level=effective_live,
            )
        except ProvuiError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        return JSONResponse(
            status_code=202,
            content={
                "execution_id": rec.execution_id,
                "status": rec.status,
                "execution": execution_to_public_dict(rec, redact_roots=sup.redact_roots()),
                "grant_id": grant.id,
            },
        )

    @router.delete("/runs/{run_id}")
    @require("run.cancel", resource=from_path("run_id"))
    async def cancel_run(
        run_id: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Cancel the active web or CLI execution associated with run_id."""
        safe_id = _validate_run_id(run_id)
        sup = _require_supervisor(request)
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        existing = sup.find_by_run_id(safe_id, kinds=("single_run", "dag_sweep"))
        if existing is None:
            cand_judge = sup.find_by_run_id(safe_id, kinds=("judge_pass",))
            if cand_judge is not None:
                targets = set((cand_judge.metadata or {}).get("target_run_ids") or ())
                ev_row = ev_store.run(safe_id) if ev_store is not None else None
                is_judge_run = isinstance(ev_row, dict) and ev_row.get("run_kind") == "judge"
                if safe_id not in targets and (is_judge_run or bool(targets)):
                    existing = cand_judge
        if existing is None:
            raise HTTPException(status_code=404, detail=f"no execution recorded for run {safe_id}")
        broker: PermissionBroker = request.app.state.broker
        denied = _check_handle_access(broker, principal, ev_store, existing, action="run.cancel")
        if denied is not None:
            raise AccessForbiddenError(denied)
        try:
            updated = await sup.cancel_execution(existing.execution_id)
        except ProvrunError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from None
        assert updated is not None
        return {
            "cancelled": True,
            "run_id": safe_id,
            "execution": execution_to_public_dict(updated, redact_roots=sup.redact_roots()),
            "grant_id": grant.id,
        }

    @router.get("/runs/{run_id}/events")
    @require("evidence.read", resource=from_path("run_id"))
    async def run_events(
        run_id: str,
        request: Request,
        after: int = Query(default=0, ge=0),
        level: str = Query(default="usage"),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
        principal: Principal = Depends(current_principal),
    ) -> StreamingResponse:
        """Stream live SSE events for an active web or CLI run or replay a sealed run via provevi.live.replay."""
        safe_id = _validate_run_id(run_id)
        if level not in LEVELS:
            raise HTTPException(status_code=400, detail=f"level must be one of {', '.join(LEVELS)}")
        broker: PermissionBroker = request.app.state.broker
        ev_store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
        if level == "bodies":
            b_grant = broker.decide_action(
                ActionRequest(principal=principal, action="evidence.bodies", resource=safe_id)
            )
            if not b_grant.granted:
                raise AccessForbiddenError(b_grant)
        start_after = _parse_last_event_id(last_event_id, after)

        sup: JobSupervisor | None = getattr(request.app.state, "job_supervisor", None)
        if sup is not None:
            active_exec = sup.find_by_run_id(safe_id, kinds=("single_run", "dag_sweep"))
            if active_exec is not None and active_exec.status not in TERMINAL_EXECUTION_STATUSES:
                denied = _check_handle_access(broker, principal, ev_store, active_exec, action="evidence.read")
                if denied is not None:
                    raise AccessForbiddenError(denied)
                if level == "bodies":
                    b_denied = _check_handle_access(broker, principal, ev_store, active_exec, action="evidence.bodies")
                    if b_denied is not None:
                        raise AccessForbiddenError(b_denied)
                has_ev_row = ev_store is not None and ev_store.run(safe_id) is not None
                if not (active_exec.status in PARKED_EXECUTION_STATUSES and has_ev_row):
                    return StreamingResponse(
                        _tail_execution_sse(request, sup, active_exec.execution_id, after=start_after, level=level),
                        media_type="text/event-stream",
                        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
                    )

        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        row = store.run(safe_id)
        if row is None:
            raise HTTPException(status_code=404, detail=f"no run {safe_id} in evidence store")
        denied_r = _check_execution_access(
            broker, principal, store, action="evidence.read", execution_id=safe_id, run_ids=(safe_id,)
        )
        if denied_r is not None:
            raise AccessForbiddenError(denied_r)
        if level == "bodies":
            denied_b = _check_execution_access(
                broker, principal, store, action="evidence.bodies", execution_id=safe_id, run_ids=(safe_id,)
            )
            if denied_b is not None:
                raise AccessForbiddenError(denied_b)

        from .evidence_api import (
            _open_bundle_catalog,
            _runs_root_from_request,
            _safe_run_folder,
            _unsealed_replay_items,
        )

        with _domain_errors():
            runs_root = _runs_root_from_request(request)
            run_folder = _safe_run_folder(store, safe_id, runs_root=runs_root)
            ev_folder = (run_folder / "evidence") if run_folder is not None else None
            cat_opt = _open_bundle_catalog(
                request,
                principal,
                row.get("pinned_bundle"),
                rel_paths=("evidence/events.jsonl", "evidence/manifest.json"),
                raise_on_deny=(run_folder is None),
            )
            record = store.read_run(safe_id, ev_folder)
            if record.manifest_bytes() is None:
                feed_items = _unsealed_replay_items(store, safe_id, level, runs_root=runs_root, catalog=cat_opt)
                feed_iter: Any = iter(feed_items)
            else:
                feed_iter = replay(store, safe_id, level, folder=ev_folder, catalog=cat_opt, runs_root=runs_root)

        replay_artifacts = _run_output_artifacts(store, safe_id) if level == "bodies" else []

        async def _replay_stream() -> AsyncIterator[str]:
            """Yield verified replay items after start_after as SSE frames."""
            for item in feed_iter:
                if await request.is_disconnected():
                    return
                if item["n"] <= start_after:
                    continue
                if item.get("type") == "done" and replay_artifacts and "artifacts" not in item:
                    item = {**item, "artifacts": replay_artifacts}
                yield _sse_frame(item)

        return StreamingResponse(
            _replay_stream(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @router.get("/runs/{run_id}/rerun-spec")
    @require("run.read", resource=from_path("run_id"))
    async def rerun_spec(
        run_id: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Build a reproducible RunFile spec from a past run with full spec and pinned inputs."""
        safe_id = _validate_run_id(run_id)
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        from .web_guard import authorize_run_resources

        denied = authorize_run_resources(request.app.state.broker, principal, safe_id, store, action="run.read")
        if denied is not None:
            raise AccessForbiddenError(denied)
        with _domain_errors():
            from provrun.spec import build_rerun_spec

            row = store.run(safe_id)
            if row is None:
                raise HTTPException(status_code=404, detail=f"no run {safe_id} in evidence store")
            if row.get("run_kind") == "dag":
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "DAG coordinator runs cannot be re-run as a single RunFile; re-run the sweep from Experiments."
                    ),
                )
            run_file_doc = build_rerun_spec(
                store,
                safe_id,
                actor_override=principal.actor,
                org_fallback=principal.org or "default",
            )
        return {
            "run_id": safe_id,
            "parent_run": safe_id,
            "run_file": run_file_doc,
            "yaml": yaml.safe_dump(run_file_doc, sort_keys=False, allow_unicode=True),
            "grant_id": grant.id,
        }

    @router.post("/experiments")
    @require("catalog.write", resource=_experiment_body_resource)
    async def author_experiment(
        payload: CreateExperimentPayload,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Create or update an experiment.yaml version in provcat and return its commit pin."""
        if payload.app is not None and payload.app.strip():
            raise HTTPException(
                status_code=400,
                detail="experiments belong to project:// URIs; use 'project' instead of legacy 'app'",
            )
        canon_uri = _normalize_exp_uri(payload.uri)
        clean_proj = (payload.project or "").strip() or None
        with _domain_errors():
            exp = Experiment(
                kind=payload.kind,
                description=payload.description,
                inputs=tuple(payload.inputs),
                metrics=tuple(payload.metrics),
                project=clean_proj,
                type=payload.type or None,
            )
            cat, _ = _open_catalog(request, principal)
            _assert_safe_store(cat, canon_uri)
            _assert_safe_store(cat, f"{canon_uri}/experiment.yaml")
            pinned = write_experiment(cat, canon_uri, exp, message=payload.message.strip() or "commit experiment")
        return {
            "uri": pinned.uri,
            "pin": pinned.pin,
            "sha256": pinned.sha256,
            "experiment": pinned.experiment.to_dict(),
            "grant_id": grant.id,
        }

    @router.get("/experiments/diff")
    @require("run.read", resource=_diff_exp_resource)
    async def diff_experiment_versions(
        request: Request,
        left_pin: str = Query(..., min_length=1),
        right_pin: str = Query(..., min_length=1),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Compare two pinned experiment.yaml versions side by side and as a unified YAML diff."""
        broker: PermissionBroker = request.app.state.broker
        for pin_uri in (left_pin, right_pin):
            base_uri = _normalize_exp_uri(pin_uri)
            item_grant = broker.decide_action(ActionRequest(principal=principal, action="run.read", resource=base_uri))
            if not item_grant.granted:
                raise AccessForbiddenError(item_grant)
        with _domain_errors():
            cat, _ = _open_catalog(request, principal)
            left_base = _normalize_exp_uri(left_pin)
            right_base = _normalize_exp_uri(right_pin)
            _assert_safe_store(cat, left_base)
            _assert_safe_store(cat, f"{left_base}/experiment.yaml")
            _assert_safe_store(cat, right_base)
            _assert_safe_store(cat, f"{right_base}/experiment.yaml")
            left_rec = read_experiment(cat, left_pin)
            right_rec = read_experiment(cat, right_pin)
        left_dict = left_rec.experiment.to_dict()
        right_dict = right_rec.experiment.to_dict()
        left_yaml = left_rec.experiment.to_bytes().decode("utf-8")
        right_yaml = right_rec.experiment.to_bytes().decode("utf-8")
        unified = "".join(
            difflib.unified_diff(
                left_yaml.splitlines(keepends=True),
                right_yaml.splitlines(keepends=True),
                fromfile=left_rec.pin,
                tofile=right_rec.pin,
            )
        )
        return {
            "left": {
                "uri": left_rec.uri,
                "pin": left_rec.pin,
                "sha256": left_rec.sha256,
                "experiment": left_dict,
                "yaml": left_yaml,
            },
            "right": {
                "uri": right_rec.uri,
                "pin": right_rec.pin,
                "sha256": right_rec.sha256,
                "experiment": right_dict,
                "yaml": right_yaml,
            },
            "changes": _diff_experiments(left_dict, right_dict),
            "unified_diff": unified,
            "grant_id": grant.id,
        }

    @router.get("/agents")
    @require("run.read", resource="*")
    async def list_agents(
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """List recorded agent classes with version counts and broker-filtered run counts from SQLite."""
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            return {"configured": False, "agents": [], "grant_id": grant.id}
        broker: PermissionBroker = request.app.state.broker
        with _domain_errors():
            raw_agents = store.agents()
            filtered: list[dict[str, Any]] = []
            for row in raw_agents:
                clean_id = _clean_observed_agent_name(str(row.get("id") or ""))
                agent_resources = _observed_agent_broker_resources(clean_id) if clean_id else ("agent://*",)
                if not all(
                    broker.decide_action(ActionRequest(principal=principal, action="run.read", resource=r)).granted
                    for r in agent_resources
                ):
                    continue
                detail = store.agent(str(row["id"]))
                allowed_runs = 0
                if detail is not None:
                    for ver in detail.get("versions") or []:
                        allowed_runs += sum(
                            1
                            for rid in (ver.get("runs") or [])
                            if _can_read_run(broker, principal, store, str(rid), "run.read")
                        )
                first_run = row.get("first_run")
                safe_first = (
                    first_run
                    if isinstance(first_run, str) and _can_read_run(broker, principal, store, first_run, "run.read")
                    else None
                )
                filtered.append({**row, "first_run": safe_first, "runs": allowed_runs})
        return {"configured": True, "agents": filtered, "grant_id": grant.id}

    @router.get("/agents/diff")
    @require("run.read", resource=_agent_diff_resource)
    async def diff_agent_versions(
        request: Request,
        name: str = Query(..., min_length=1),
        left_sha: str = Query(..., min_length=8),
        right_sha: str = Query(..., min_length=8),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Compare two observed spec_sha256 versions of an agent class, gating body fields on evidence.bodies."""
        safe_name = _validate_agent_name(name)
        broker: PermissionBroker = request.app.state.broker
        for res_u in _observed_agent_broker_resources(safe_name):
            chk = broker.decide_action(ActionRequest(principal=principal, action="run.read", resource=res_u))
            if not chk.granted:
                raise AccessForbiddenError(chk)
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        with _domain_errors():
            agent = store.agent(safe_name)
        if agent is None:
            raise HTTPException(status_code=404, detail=f"no agent {safe_name} in evidence store")
        versions = list(agent.get("versions") or [])
        left_ver = _match_agent_version(versions, left_sha, "left_sha")
        right_ver = _match_agent_version(versions, right_sha, "right_sha")

        def _build_side(ver: dict[str, Any]) -> dict[str, Any]:
            """Assemble base spec fields, evidence.bodies-gated fields and broker-filtered runs for one version."""
            base_settings = ver.get("settings") if isinstance(ver.get("settings"), dict) else {}
            spec_view: dict[str, Any] = {k: base_settings.get(k) for k in _AGENT_SPEC_BASE_FIELDS}
            first_run = ver.get("first_run")
            bodies_allowed = (
                isinstance(first_run, str)
                and bool(first_run)
                and _can_read_run(broker, principal, store, first_run, "run.read")
                and _can_read_run(broker, principal, store, first_run, "evidence.bodies")
            )
            if bodies_allowed:
                full_spec = _load_run_created_spec(store, first_run)
                for k in _AGENT_SPEC_BODY_FIELDS:
                    val = full_spec.get(k)
                    spec_view[k] = _sanitize_body_value(val) if k == "settings" else val
            allowed_runs = [
                str(rid)
                for rid in (ver.get("runs") or [])
                if _can_read_run(broker, principal, store, str(rid), "run.read")
            ]
            return {
                "spec_sha256": ver["spec_sha256"],
                "first_run": first_run if (isinstance(first_run, str) and first_run in allowed_runs) else None,
                "created_at": ver.get("created_at"),
                "spec": spec_view,
                "bodies_redacted": not bodies_allowed,
                "run_count": len(allowed_runs),
                "recent_runs": list(reversed(allowed_runs[-10:])),
            }

        left_side = _build_side(left_ver)
        right_side = _build_side(right_ver)
        diff_fields: list[dict[str, Any]] = []
        for field_name in _AGENT_SPEC_BASE_FIELDS:
            lv = left_side["spec"].get(field_name)
            rv = right_side["spec"].get(field_name)
            diff_fields.append(
                {
                    "field": field_name,
                    "tier": "spec",
                    "left": lv,
                    "right": rv,
                    "changed": lv != rv,
                    "redacted": False,
                }
            )
        any_bodies_redacted = left_side["bodies_redacted"] or right_side["bodies_redacted"]
        for field_name in _AGENT_SPEC_BODY_FIELDS:
            if any_bodies_redacted:
                diff_fields.append(
                    {
                        "field": field_name,
                        "tier": "body",
                        "left": None,
                        "right": None,
                        "changed": None,
                        "redacted": True,
                    }
                )
            else:
                lv = left_side["spec"].get(field_name)
                rv = right_side["spec"].get(field_name)
                diff_fields.append(
                    {
                        "field": field_name,
                        "tier": "body",
                        "left": lv,
                        "right": rv,
                        "changed": lv != rv,
                        "redacted": False,
                    }
                )
        return {
            "agent": safe_name,
            "left": left_side,
            "right": right_side,
            "fields": diff_fields,
            "bodies_redacted": any_bodies_redacted,
            "grant_id": grant.id,
        }

    @router.get("/agents/{name:path}")
    @require("run.read", resource=_agent_name_resource)
    async def show_agent(
        name: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Inspect one agent class and its recorded spec versions with broker-filtered runs."""
        safe_name = _validate_agent_name(name)
        broker: PermissionBroker = request.app.state.broker
        for res_u in _observed_agent_broker_resources(safe_name):
            chk = broker.decide_action(ActionRequest(principal=principal, action="run.read", resource=res_u))
            if not chk.granted:
                raise AccessForbiddenError(chk)
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        with _domain_errors():
            agent = store.agent(safe_name)
        if agent is None:
            raise HTTPException(status_code=404, detail=f"no agent {safe_name} in evidence store")
        versions_out: list[dict[str, Any]] = []
        for ver in agent.get("versions") or []:
            allowed_runs = [
                str(rid)
                for rid in (ver.get("runs") or [])
                if _can_read_run(broker, principal, store, str(rid), "run.read")
            ]
            first_run = ver.get("first_run")
            versions_out.append(
                {
                    **ver,
                    "first_run": first_run if (isinstance(first_run, str) and first_run in allowed_runs) else None,
                    "runs": allowed_runs,
                }
            )
        first_overall = agent.get("first_run")
        agent_out = {
            **agent,
            "first_run": (
                first_overall
                if isinstance(first_overall, str) and _can_read_run(broker, principal, store, first_overall, "run.read")
                else None
            ),
            "versions": versions_out,
        }
        return {"agent": agent_out, "grant_id": grant.id}

    @router.post("/tours/{tour_id}/run")
    @require("tour.run", resource=from_path("tour_id"))
    async def run_tour(
        tour_id: str,
        request: Request,
        payload: RunTourPayload | None = None,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> JSONResponse:
        """Enqueue an isolated out-of-process job for one allowlisted MahaCata tutorial or tour."""
        sup = _require_supervisor(request)
        body = payload or RunTourPayload()
        if body.app_uri is not None and body.app_uri.strip():
            raise HTTPException(
                status_code=400,
                detail="use project_uri (project://...) instead of legacy app_uri",
            )
        resolved_project_uri: str | None = None
        raw_owner = (body.project_uri or "").strip() or None
        if raw_owner:
            with _domain_errors():
                resolved_project_uri = _canonical_project_uri(raw_owner)
        else:
            entry = get_tour(tour_id)
            if entry is not None:
                try:
                    cat, _ = _open_catalog(request, principal)
                    matches = [p.uri for p in list_projects(cat) if p.project.entrypoint == entry.script]
                    if matches:
                        org = _default_tour_org(principal)
                        prefix = f"project://{org}/"
                        resolved_project_uri = next((u for u in matches if u.startswith(prefix)), matches[0])
                except (ProveviError, UriError, ConfigError, StoreError, NotFound):
                    resolved_project_uri = None
            if resolved_project_uri is None:
                resolved_project_uri = f"project://{_default_tour_org(principal)}/tours/dev/{tour_id}"
        try:
            rec = sup.enqueue_tour(
                actor=principal.actor,
                tour_id=tour_id,
                online=body.online,
                app_uri=resolved_project_uri,
            )
        except ProvuiError as exc:
            status_code = 404 if "unknown tour" in str(exc) else 400
            raise HTTPException(status_code=status_code, detail=str(exc)) from None
        return JSONResponse(
            status_code=202,
            content={
                "execution_id": rec.execution_id,
                "tour_id": tour_id,
                "status": rec.status,
                "execution": execution_to_public_dict(rec, redact_roots=sup.redact_roots()),
                "grant_id": grant.id,
            },
        )

    return router
