"""Guarded Phase 4 API routes for the seven-tab Run Evidence and verification workspace."""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import os
import re
import stat
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import Response, StreamingResponse
from pydantic import BaseModel

from provcat import AccessDenied as ProvcatAccessDenied, EmptyConfig, ProvcatError
from provevi import (
    LEVELS,
    EvidenceEvent,
    FolderRecord,
    ProveviError,
    QueryableEvidenceStore,
    RunNotFound,
    TelemetryPolicy,
    build_span_waterfall,
    read_bundle_file,
    replay,
    shown_at,
    verify_run,
)
from provevi.events import canonical as _canonical, sha256_bytes
from provevi.mlflow_copy import copy_run
from provevi.telemetry import normal_endpoint
from provrun.access import Grant

from .broker import ActionRequest, PermissionBroker
from .catalog_api import (
    _assert_safe_store,
    _canonical_uri_str,
    _domain_errors,
    _open_safe_catalog,
)
from .errors import AccessForbiddenError, ProvuiError
from .guard import api_router, current_grant, current_principal, from_path, require
from .identity import Principal
from .noun_api import (
    _load_sanitized_runs,
    _resolve_principal_tenant,
    _sanitize_problems,
    _sanitize_run_row,
    _validate_run_id,
)
from .web_guard import _run_resources, authorize_run_resources, can_access_run
from .worker import _assert_uri_confined, _manifest_folder_and_file_uris

__all__ = ["evidence_api_router"]

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_ASCII_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]")
_LEVEL_ORDER = {lvl: idx for idx, lvl in enumerate(LEVELS)}
_MAX_RUNTIME_INVENTORY_BYTES = 2 * 1024 * 1024
_MAX_RUNTIME_INVENTORY_DEPTH = 32
_MAX_TURN_WARNINGS = 32
_MAX_TURN_WARNING_CHARS = 512


class VerifyEvidencePayload(BaseModel):
    """Optional request body for POST /api/v1/evidence/runs/{run_id}/verify."""

    bundle: str | None = None
    require_bundle: bool = False


class MlflowCopyPayload(BaseModel):
    """Optional request body for POST /api/v1/evidence/runs/{run_id}/mlflow."""

    level: str | None = None


def _build_mlflow_policy(tracking_uri: str, level: str) -> TelemetryPolicy:
    """Build and validate a single-destination TelemetryPolicy for tracking_uri at level."""
    normal = normal_endpoint(tracking_uri)
    parts = urlsplit(normal)
    hosts: list[str] = []
    if parts.scheme != "sqlite" and parts.hostname:
        hosts.append(parts.hostname)
    return TelemetryPolicy.from_dict(
        {
            "version": 1,
            "hosts": hosts,
            "destinations": {
                "provui_mlflow": {
                    "kind": "mlflow",
                    "endpoint": normal,
                    "receives": level,
                }
            },
        },
        source="provui",
    )


def _redact_mlflow_tracking_uri(uri: str) -> str:
    """Redact local SQLite paths and embedded database credentials from an MLflow tracking URI."""
    try:
        safe = normal_endpoint(uri)
    except ProveviError:
        parts = urlsplit(uri)
        if parts.scheme == "sqlite":
            name = Path(parts.path).name or "mlflow.db"
            return f"sqlite:///{name}"
        host = parts.hostname or ""
        port = f":{parts.port}" if parts.port else ""
        return f"{parts.scheme}://{host}{port}{parts.path}" if parts.scheme else "<redacted>"
    parts = urlsplit(safe)
    if parts.scheme == "sqlite":
        name = Path(parts.path).name or "mlflow.db"
        return f"sqlite:///{name}"
    return safe


def _sanitize_mlflow_error(
    message: str,
    *,
    tracking_uri: str,
    store_path: Path | None,
    run_folder: Path | None,
) -> str:
    """Scrub local filesystem paths and raw MLflow credentials from an error message."""
    redacted_uri = _redact_mlflow_tracking_uri(normal_endpoint(tracking_uri))
    replacements: list[tuple[str, str]] = [
        (tracking_uri, redacted_uri),
        (normal_endpoint(tracking_uri), redacted_uri),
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
    parts = urlsplit(normal_endpoint(tracking_uri))
    if parts.scheme == "sqlite":
        sqlite_path = Path(parts.path[1:]) if parts.path.startswith("//") else Path(parts.path)
        replacements.extend(
            [
                (str(sqlite_path.resolve()), "<mlflow-db>"),
                (str(sqlite_path), "<mlflow-db>"),
                (str(sqlite_path.parent.resolve()), "<mlflow-dir>"),
                (str(sqlite_path.parent), "<mlflow-dir>"),
            ]
        )
    if run_folder is not None:
        replacements.extend(
            [
                (str(run_folder.resolve()), "<run>"),
                (str(run_folder), "<run>"),
                (str(run_folder.parent.resolve()), "<runs-root>"),
                (str(run_folder.parent), "<runs-root>"),
            ]
        )
    ordered = sorted(
        {(src, dst) for src, dst in replacements if src},
        key=lambda item: len(item[0]),
        reverse=True,
    )
    out = message
    for src, dst in ordered:
        out = out.replace(src, dst)
    return out


def _redact_policy_source(raw: Any) -> str | None:
    """Strip host filesystem directories from a TelemetryPolicy source label."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    parts = raw.split(", narrowed by ")
    sanitized: list[str] = []
    for seg in parts:
        clean = seg.strip()
        if "/" in clean or "\\" in clean:
            sanitized.append(Path(clean).name or "<policy>")
        else:
            sanitized.append(clean)
    return ", narrowed by ".join(sanitized)


def _validate_rel_path(raw: str) -> str | None:
    """Validate a clean relative artifact path with no traversal, backslashes or control chars."""
    cleaned = raw.strip()
    if (
        not cleaned
        or cleaned.startswith("/")
        or "\\" in cleaned
        or ".." in Path(cleaned).parts
        or any(ord(ch) < 32 for ch in cleaned)
    ):
        return None
    return cleaned


def _request_output_rel_path(raw_path: Any) -> str | None:
    """Normalize a requested output artifact path without stripping a genuine output/ subfolder."""
    if not isinstance(raw_path, str):
        return None
    cleaned = raw_path.strip()
    if cleaned.startswith("/output/"):
        cleaned = cleaned[len("/output/") :]
    else:
        cleaned = cleaned.lstrip("/")
    return _validate_rel_path(cleaned)


def _event_output_rel_path(ev: EvidenceEvent, run_id: str) -> str | None:
    """Extract the relative output artifact path from ev.refs first, falling back to ev.data['path']."""
    marker = f"/{run_id}/output/"
    for ref in ev.refs:
        ref_no_q = ref.split("?", 1)[0]
        if marker in ref_no_q:
            rel = _validate_rel_path(ref_no_q.split(marker, 1)[1])
            if rel is not None:
                return rel
    return _request_output_rel_path(ev.data.get("path"))


def _safe_output_file(run_folder: Path | None, rel_path: str) -> Path | None:
    """Resolve a confined non-symlink file inside run_folder/output, or return None."""
    if run_folder is None or run_folder.is_symlink():
        return None
    output_dir = run_folder / "output"
    if output_dir.is_symlink() or not output_dir.is_dir():
        return None
    base = output_dir.resolve()
    cur = output_dir
    for part in Path(rel_path).parts:
        cur = cur / part
        if cur.is_symlink():
            return None
    resolved = cur.resolve()
    if not resolved.is_relative_to(base) or not resolved.is_file():
        return None
    return resolved


def _runs_root_from_request(request: Request) -> Path | None:
    """Return the configured runs_root from job_supervisor when available."""
    sup = getattr(request.app.state, "job_supervisor", None)
    root = getattr(sup, "runs_root", None) if sup is not None else None
    return Path(root) if root is not None else None


def _safe_run_folder(store: QueryableEvidenceStore, run_id: str, *, runs_root: Path | None = None) -> Path | None:
    """Return a validated, non-symlink run folder for run_id (checking runs_root fallback), or None."""
    candidates: list[Path | None] = [store.run_folder(run_id)]
    if runs_root is not None:
        candidates.append(runs_root / run_id)
    for folder in candidates:
        if (
            folder is not None
            and folder.name == run_id
            and not folder.is_symlink()
            and not (folder / "evidence").is_symlink()
            and (folder / "evidence").is_dir()
        ):
            return folder
    return None


def _has_symlinked_local_output(
    store: QueryableEvidenceStore,
    run_id: str,
    rel_path: str,
    *,
    runs_root: Path | None = None,
) -> bool:
    """Return True if a local run folder, its output/ directory, or any component of rel_path is a symlink."""
    candidates: list[Path] = []
    raw_folder = store.run_folder(run_id)
    if raw_folder is not None:
        candidates.append(raw_folder)
    if runs_root is not None:
        candidates.append(runs_root / run_id)
    for cand in candidates:
        if cand.is_symlink():
            return True
        out_dir = cand / "output"
        if out_dir.is_symlink():
            return True
        cur = out_dir
        for part in Path(rel_path).parts:
            cur = cur / part
            if cur.is_symlink():
                return True
    return False


def _has_symlinked_local_evidence(
    store: QueryableEvidenceStore,
    run_id: str,
    *,
    runs_root: Path | None = None,
) -> bool:
    """Return True if a local run folder, its evidence/ dir, or core evidence files are symlinks."""
    candidates: list[Path] = []
    raw_folder = store.run_folder(run_id)
    if raw_folder is not None:
        candidates.append(raw_folder)
    if runs_root is not None:
        candidates.append(runs_root / run_id)
    for cand in candidates:
        if cand.is_symlink():
            return True
        ev_dir = cand / "evidence"
        if ev_dir.is_symlink():
            return True
        if (
            (ev_dir / "events.jsonl").is_symlink()
            or (ev_dir / "manifest.json").is_symlink()
            or (ev_dir / "payloads").is_symlink()
        ):
            return True
    return False


def _has_symlinked_local_payload(
    store: QueryableEvidenceStore,
    run_id: str,
    sha256: str,
    *,
    runs_root: Path | None = None,
) -> bool:
    """Return True if run_id/sha256 is invalid or a local run folder/payload entry for sha256 is a symlink."""
    if not isinstance(run_id, str) or not run_id or "/" in run_id or "\\" in run_id or "\x00" in run_id:
        return True
    if run_id in {".", ".."}:
        return True
    clean_sha = sha256.strip().lower() if isinstance(sha256, str) else ""
    if not _SHA256_RE.fullmatch(clean_sha):
        return True
    candidates: list[Path] = []
    raw_folder = store.run_folder(run_id)
    if raw_folder is not None:
        candidates.append(raw_folder)
    if runs_root is not None:
        candidates.append(runs_root / run_id)
    for cand in candidates:
        if cand.is_symlink():
            return True
        ev_dir = cand / "evidence"
        if ev_dir.is_symlink():
            return True
        for payloads_dir in (ev_dir / "payloads", cand / "payloads"):
            if payloads_dir.is_symlink():
                return True
            if (payloads_dir / clean_sha).is_symlink():
                return True
    return False


def _safe_payload_bytes(
    store: QueryableEvidenceStore,
    run_id: str,
    sha256: str,
    *,
    catalog: Any = None,
    runs_root: Path | None = None,
    pinned_bundle: str | None = None,
) -> bytes | None:
    """Read and SHA-256 verify one payload through the evidence store, falling back to pinned_bundle."""
    if _has_symlinked_local_payload(store, run_id, sha256, runs_root=runs_root):
        raise HTTPException(status_code=400, detail=f"local payload {sha256} failed integrity check (symlink)")
    run_folder = _safe_run_folder(store, run_id, runs_root=runs_root)
    raw: bytes | None = None
    if run_folder is not None:
        ev_folder = run_folder / "evidence"
        try:
            raw = store.read_run(run_id, folder=ev_folder).payload_bytes(sha256)
        except RunNotFound:
            raw = None
        if raw is None:
            raw = FolderRecord(ev_folder).payload_bytes(sha256)
        if raw is None:
            try:
                raw = store.read_run(run_id).payload_bytes(sha256)
            except RunNotFound:
                raw = None
    else:
        try:
            raw = store.read_run(run_id).payload_bytes(sha256)
        except RunNotFound:
            raw = None
    if raw is not None:
        if sha256_bytes(raw) != sha256:
            raise HTTPException(status_code=400, detail=f"payload {sha256} failed SHA-256 integrity check")
        return raw
    if catalog is None:
        return None
    if pinned_bundle is not None:
        pinned: Any = pinned_bundle.strip()
    else:
        row = store.run(run_id)
        pinned = row.get("pinned_bundle") if isinstance(row, dict) else None
    if isinstance(pinned, str) and pinned:
        try:
            raw = read_bundle_file(catalog, pinned, f"evidence/payloads/{sha256}")
            if raw is not None:
                if sha256_bytes(raw) != sha256:
                    raise HTTPException(status_code=400, detail=f"payload {sha256} failed SHA-256 integrity check")
                return raw
        except (HTTPException, ProvcatAccessDenied):
            raise
        except Exception:  # pragma: no cover - bundle read fallback
            pass
    return None


def _unsealed_replay_items(
    store: QueryableEvidenceStore,
    run_id: str,
    level: str,
    *,
    runs_root: Path | None = None,
    catalog: Any = None,
) -> list[dict[str, Any]]:
    """Build policy-filtered replay items for an open/unsealed run without requiring a sealed manifest."""
    from provevi.live import _FallbackRecord, answer_of, payload_of

    run_folder = _safe_run_folder(store, run_id, runs_root=runs_root)
    ev_folder = (run_folder / "evidence") if run_folder is not None else None
    record = store.read_run(run_id, ev_folder)
    if catalog is not None or runs_root is not None:
        row = store.run(run_id)
        raw_pin = row.get("pinned_bundle") if isinstance(row, dict) else None
        record = _FallbackRecord(
            record,
            run_id,
            runs_root=runs_root,
            catalog=catalog,
            pinned_bundle=raw_pin.strip() if isinstance(raw_pin, str) and raw_pin.strip() else None,
        )
    items: list[dict[str, Any]] = []
    for line in record.lines():
        try:
            ev = EvidenceEvent.from_line(line)
        except (ValueError, TypeError):
            continue
        shown = shown_at(ev, level, record)
        if shown is not None:
            items.append(shown)
        if level == "bodies" and ev.type in ("model_called", "step_failed") and ev.payload:
            text = answer_of(payload_of(record, ev.payload))
            if text:
                items.append({"type": "text", "text": text})
    return [{"n": idx, **item} for idx, item in enumerate(items, start=1)]


def _decode_utf8_preview(chunk: bytes, *, max_bytes: int, truncated: bool) -> tuple[bool, str | None]:
    """Decode a bounded preview buffer as UTF-8, trimming a partial trailing codepoint when truncated."""
    if not truncated:
        try:
            return True, chunk.decode("utf-8")
        except UnicodeDecodeError:
            return False, None
    snippet = chunk[:max_bytes]
    try:
        return True, snippet.decode("utf-8")
    except UnicodeDecodeError as exc:
        if exc.end == len(snippet) and len(snippet) - exc.start < 4:
            return True, snippet[: exc.start].decode("utf-8")
        return False, None


def _content_disposition_attachment(filename: str) -> str:
    """Build an RFC 5987 ASCII-safe Content-Disposition attachment header."""
    ascii_name = _SAFE_ASCII_FILENAME_RE.sub("_", filename) or "artifact"
    encoded = quote(filename, safe="")
    return f"attachment; filename=\"{ascii_name}\"; filename*=UTF-8''{encoded}"


def _open_bundle_catalog(
    request: Request,
    principal: Principal,
    pinned_bundle: str | None,
    *,
    rel_paths: tuple[str, ...] = (),
    raise_on_deny: bool = False,
) -> Any:
    """Open a tenant-scoped, broker-authorized, URI-confined Catalog for reading pinned_bundle."""
    catalog_source = request.app.state.catalog_source
    if catalog_source is None or not isinstance(pinned_bundle, str) or not pinned_bundle.strip():
        return None
    uri = pinned_bundle.strip()
    broker_inst: PermissionBroker = request.app.state.broker
    full_res = _canonical_uri_str(uri)
    base_res = _canonical_uri_str(uri.split("?", 1)[0].rstrip("/"))
    for res in dict.fromkeys((full_res, base_res)):
        cat_grant = broker_inst.decide_action(ActionRequest(principal=principal, action="catalog.read", resource=res))
        if not cat_grant.granted:
            if raise_on_deny:
                raise AccessForbiddenError(cat_grant)
            return None
    cat_tenant = _resolve_principal_tenant(catalog_source, principal)
    cat, _ = _open_safe_catalog(request, principal, tenant=cat_tenant)
    u_base, u_sep, u_qs = uri.partition("?")
    suffix = f"{u_sep}{u_qs}" if u_sep else ""
    check_items = [uri] + [f"{u_base.rstrip('/')}/{p.lstrip('/')}{suffix}" for p in rel_paths]
    for uri_item in check_items:
        try:
            _assert_uri_confined(cat, uri_item)
            _assert_safe_store(cat, uri_item)
        except ProvuiError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from None
        except ProvcatError:
            return None
    return cat


def _extract_telemetry_governance(
    events: list[EvidenceEvent],
    *,
    has_bodies: bool,
) -> dict[str, Any]:
    """Summarize active telemetry policy, gated by evidence.bodies and with host paths redacted."""
    policy_sha256: str | None = None
    policy_source: str | None = None
    destinations: list[Any] = []
    live_info: dict[str, Any] | None = None
    variables: dict[str, Any] = {}
    overridden: dict[str, Any] = {}
    redirects: list[Any] = []
    imported_before: list[str] = []
    init_problems: list[Any] = []
    blocked_events: list[dict[str, Any]] = []
    problem_events: list[dict[str, Any]] = []

    for ev in events:
        if ev.type == "run_created" and isinstance(ev.data.get("telemetry"), dict):
            tel = ev.data["telemetry"]
            policy_sha256 = tel.get("policy") if isinstance(tel.get("policy"), str) else None
            policy_source = _redact_policy_source(tel.get("policy_source"))
            if isinstance(tel.get("destinations"), list):
                if has_bodies:
                    destinations = list(tel["destinations"])
                else:
                    destinations = [
                        {k: item[k] for k in ("name", "kind", "receives") if k in item}
                        for item in tel["destinations"]
                        if isinstance(item, dict)
                    ]
            if isinstance(tel.get("live"), dict):
                if has_bodies:
                    live_info = dict(tel["live"])
                else:
                    live_info = {k: tel["live"][k] for k in ("level",) if k in tel["live"]}
            if has_bodies:
                if isinstance(tel.get("variables"), dict):
                    variables = dict(tel["variables"])
                if isinstance(tel.get("overridden"), dict):
                    overridden = dict(tel["overridden"])
                if isinstance(tel.get("redirects"), list):
                    redirects = list(tel["redirects"])
                if isinstance(tel.get("imported_before"), list):
                    imported_before = [str(x) for x in tel["imported_before"]]
                if isinstance(tel.get("problems"), list):
                    init_problems = list(tel["problems"])
        elif ev.type == "telemetry_blocked":
            safe = shown_at(ev, "usage")
            blocked_events.append(
                {
                    "seq": ev.seq,
                    "time": ev.time,
                    "component": ev.component if has_bodies else (safe.get("component") if safe else None),
                    "data": safe.get("data", {}) if safe else {},
                }
            )
        elif ev.type == "telemetry_problem":
            safe = shown_at(ev, "usage")
            problem_events.append(
                {
                    "seq": ev.seq,
                    "time": ev.time,
                    "component": ev.component if has_bodies else (safe.get("component") if safe else None),
                    "data": safe.get("data", {}) if safe else {},
                }
            )

    return {
        "policy_sha256": policy_sha256,
        "policy_source": policy_source,
        "destinations": destinations,
        "live": live_info,
        "variables": variables,
        "overridden": overridden,
        "redirects": redirects,
        "imported_before": imported_before,
        "init_problems": init_problems,
        "blocked_events": blocked_events,
        "problem_events": problem_events,
    }


def _reject_json_constant(token: str) -> Any:
    """Reject non-standard JSON float constants such as NaN and Infinity."""
    raise ValueError(f"non-standard JSON constant {token!r}")


def _parse_finite_float(raw: str) -> float:
    """Parse a JSON float strictly, rejecting overflowing literals such as 1e309."""
    val = float(raw)
    if not math.isfinite(val):
        raise ValueError(f"non-finite JSON float {raw!r}")
    return val


def _has_lone_surrogate(text: str) -> bool:
    """Return True when text contains any lone UTF-16 surrogate code point."""
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return True
    return False


def _check_json_tree(obj: Any, *, max_depth: int = _MAX_RUNTIME_INVENTORY_DEPTH) -> str | None:
    """Iteratively verify nesting depth and reject lone UTF-16 surrogates in dict keys or strings."""
    stack: list[tuple[Any, int]] = [(obj, 0)]
    while stack:
        cur, depth = stack.pop()
        if depth > max_depth:
            return "runtime inventory payload exceeds maximum nesting depth"
        if isinstance(cur, dict):
            for k, val in cur.items():
                if isinstance(k, str) and _has_lone_surrogate(k):
                    return "runtime inventory payload contains invalid UTF-8 surrogate characters"
                if isinstance(val, str):
                    if _has_lone_surrogate(val):
                        return "runtime inventory payload contains invalid UTF-8 surrogate characters"
                elif isinstance(val, (dict, list)):
                    stack.append((val, depth + 1))
        elif isinstance(cur, list):
            for val in cur:
                if isinstance(val, str):
                    if _has_lone_surrogate(val):
                        return "runtime inventory payload contains invalid UTF-8 surrogate characters"
                elif isinstance(val, (dict, list)):
                    stack.append((val, depth + 1))
    return None


def _open_rel_file_nofollow(base_dir: Path, rel_parts: tuple[str, ...]) -> int:
    """Walk ``base_dir`` and each component in ``rel_parts`` via ``dir_fd`` + ``O_NOFOLLOW``, returning leaf fd."""
    if not rel_parts or any(not p or p in (".", "..") or "/" in p or "\\" in p or "\x00" in p for p in rel_parts):
        raise ValueError("invalid relative path components")
    dir_flags = (
        os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    )
    file_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    cur_fd = os.open(str(base_dir), dir_flags)
    try:
        for seg in rel_parts[:-1]:
            nxt_fd = os.open(seg, dir_flags, dir_fd=cur_fd)
            os.close(cur_fd)
            cur_fd = nxt_fd
        return os.open(rel_parts[-1], file_flags, dir_fd=cur_fd)
    finally:
        with contextlib.suppress(OSError):
            os.close(cur_fd)


def _read_bounded_local_payload(
    path: Path, max_bytes: int, *, base_dir: Path | None = None
) -> tuple[bytes | None, bool]:
    """Read a regular non-symlink local payload file up to max_bytes without over-buffering."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        if base_dir is not None:
            rel_parts = path.relative_to(base_dir).parts
            fd = _open_rel_file_nofollow(base_dir, rel_parts)
        else:
            fd = os.open(path, flags)
    except FileNotFoundError:
        return None, False
    except (OSError, ValueError) as exc:
        reason = getattr(exc, "strerror", None) or type(exc).__name__
        raise HTTPException(
            status_code=400, detail=f"local payload {path.name} failed integrity check: {reason}"
        ) from None
    f_obj: Any = None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise HTTPException(status_code=400, detail=f"local payload {path.name} is not a regular file")
        if st.st_size > max_bytes:
            return None, True
        f_obj = os.fdopen(fd, "rb")
    finally:
        if f_obj is None:
            with contextlib.suppress(OSError):
                os.close(fd)
    with f_obj:
        chunk = f_obj.read(max_bytes + 1)
    if len(chunk) > max_bytes:
        return None, True
    return chunk, False


def _read_bounded_bundle_file(
    catalog: Any, pinned_bundle: str, rel_path: str, max_bytes: int
) -> tuple[bytes | None, bool]:
    """Read one file from a pinned catalog bundle up to max_bytes without over-buffering."""
    from provcat import NotFound, parse

    clean = rel_path.strip().lstrip("/")
    parts = clean.split("/")
    if not clean or any(seg in ("", ".", "..") for seg in parts):
        return None, False
    try:
        target = parse(pinned_bundle)
        if target.selector is None:
            return None, False
        for seg in parts:
            target = target.child(seg)
        target_str = str(target)
        fs = catalog.fs(register=False)
        info_fn = getattr(fs, "info", None)
        if callable(info_fn):
            try:
                meta = info_fn(target_str)
            except ProvcatAccessDenied:
                raise
            except (FileNotFoundError, IsADirectoryError, NotFound, ProvcatError, OSError):
                return None, False
            if isinstance(meta, dict):
                entry_type = meta.get("type")
                if entry_type not in (None, "file"):
                    return None, False
                size_val = meta.get("size")
                if isinstance(size_val, int) and not isinstance(size_val, bool) and size_val > max_bytes:
                    return None, True
        with fs.open(target_str, "rb") as f:
            chunk = f.read(max_bytes + 1)
    except ProvcatAccessDenied:
        raise
    except (FileNotFoundError, IsADirectoryError, NotFound, ProvcatError, OSError):
        return None, False
    if len(chunk) > max_bytes:
        return None, True
    return chunk, False


def _safe_payload_bytes_bounded(
    store: QueryableEvidenceStore,
    run_id: str,
    sha256: str,
    *,
    max_bytes: int,
    catalog: Any = None,
    runs_root: Path | None = None,
    check_local: bool = True,
    pinned_bundle: str | None = None,
) -> tuple[bytes | None, bool]:
    """Read and SHA-256 verify one payload up to max_bytes before buffering, returning (bytes, too_large)."""
    if check_local:
        if _has_symlinked_local_payload(store, run_id, sha256, runs_root=runs_root):
            raise HTTPException(status_code=400, detail=f"local payload {sha256} failed integrity check (symlink)")
        run_folder = _safe_run_folder(store, run_id, runs_root=runs_root)
        if run_folder is not None:
            raw, too_large = _read_bounded_local_payload(
                run_folder / "evidence" / "payloads" / sha256, max_bytes, base_dir=run_folder
            )
            if too_large:
                return None, True
            if raw is not None:
                if sha256_bytes(raw) != sha256:
                    raise HTTPException(status_code=400, detail=f"payload {sha256} failed SHA-256 integrity check")
                return raw, False
    if catalog is None:
        return None, False
    pinned: Any = pinned_bundle.strip() if isinstance(pinned_bundle, str) else pinned_bundle
    if pinned is None:
        row = store.run(run_id)
        pinned = row.get("pinned_bundle") if isinstance(row, dict) else None
    if isinstance(pinned, str) and pinned:
        raw, too_large = _read_bounded_bundle_file(catalog, pinned, f"evidence/payloads/{sha256}", max_bytes)
        if too_large:
            return None, True
        if raw is not None:
            if sha256_bytes(raw) != sha256:
                raise HTTPException(status_code=400, detail=f"payload {sha256} failed SHA-256 integrity check")
            return raw, False
    return None, False


def _validate_runtime_inventory_doc(doc: dict[str, Any]) -> str | None:
    """Validate schema-v1 runtime_inventory.json structure so malformed payloads fail inline."""
    sv = doc.get("schema_version")
    if sv is not None and (not isinstance(sv, int) or isinstance(sv, bool) or sv < 1):
        return "runtime inventory 'schema_version' must be a positive integer"
    if not isinstance(doc.get("runtime_kind"), str) or not doc["runtime_kind"].strip():
        return "runtime inventory missing valid runtime_kind string"
    for str_key in ("os", "arch"):
        if not isinstance(doc.get(str_key), str):
            return f"runtime inventory {str_key!r} must be a string"
    interpreters = doc.get("interpreters")
    if not isinstance(interpreters, dict) or any(
        not isinstance(k, str) or (v is not None and not isinstance(v, str)) for k, v in interpreters.items()
    ):
        return "runtime inventory 'interpreters' must map strings to string or null"
    packages = doc.get("packages")
    if not isinstance(packages, list) or any(
        not isinstance(item, dict)
        or not isinstance(item.get("ecosystem"), str)
        or not isinstance(item.get("name"), str)
        or not isinstance(item.get("version"), str)
        for item in packages
    ):
        return "runtime inventory 'packages' must be a list of {ecosystem, name, version} objects"
    exes = doc.get("path_executables")
    if not isinstance(exes, list) or any(not isinstance(item, str) for item in exes):
        return "runtime inventory 'path_executables' must be a list of strings"
    img = doc.get("image")
    if img is not None:
        if not isinstance(img, dict):
            return "runtime inventory 'image' must be an object or null"
        for k in ("uri", "digest", "image_id"):
            if img.get(k) is not None and not isinstance(img.get(k), str):
                return f"runtime inventory image.{k} must be a string or null"
        lineage = img.get("lineage")
        if lineage is not None:
            if not isinstance(lineage, dict) or any(
                not isinstance(k, str) or (v is not None and not isinstance(v, str)) for k, v in lineage.items()
            ):
                return "runtime inventory image.lineage must map strings to string or null"
    cp = doc.get("code_pkg")
    if cp is not None:
        if not isinstance(cp, dict):
            return "runtime inventory 'code_pkg' must be an object or null"
        for k in ("uri", "sha256", "lockfile"):
            if cp.get(k) is not None and not isinstance(cp.get(k), str):
                return f"runtime inventory code_pkg.{k} must be a string or null"
    tm = doc.get("tools_manifest")
    if tm is not None and not isinstance(tm, dict):
        return "runtime inventory 'tools_manifest' must be an object or null"
    scanners = doc.get("scanners")
    if scanners is not None and not isinstance(scanners, list):
        return "runtime inventory 'scanners' must be a list or null"
    return None


def _extract_runtime_inventory(
    events: list[EvidenceEvent],
    *,
    store: QueryableEvidenceStore,
    run_id: str,
    pinned_bundle: str | None,
    has_bodies: bool,
    request: Request,
    principal: Principal,
    runs_root: Path | None,
) -> dict[str, Any] | None:
    """Resolve the verified runtime_inventory.json attached to sandbox_started, gated on evidence.bodies."""
    inv_event: EvidenceEvent | None = None
    inv_sha = ""
    for ev in events:
        if ev.type != "sandbox_started" or ev.confidence != "observed":
            continue
        raw_sha = ev.data.get("runtime_inventory_sha256")
        if isinstance(raw_sha, str) and _SHA256_RE.fullmatch(raw_sha):
            inv_event = ev
            inv_sha = raw_sha
    if inv_event is None:
        return None

    raw_payload_sha = inv_event.payload if isinstance(inv_event.payload, str) else ""
    payload_sha: str | None = raw_payload_sha if _SHA256_RE.fullmatch(raw_payload_sha) else None

    if not has_bodies:
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": payload_sha,
            "available": False,
            "redacted": True,
            "inventory": None,
            "error": None,
        }

    if payload_sha is None:
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": None,
            "available": False,
            "redacted": False,
            "inventory": None,
            "error": "runtime inventory payload reference is missing or invalid",
        }

    raw_bytes: bytes | None = None
    too_large = False
    try:
        raw_bytes, too_large = _safe_payload_bytes_bounded(
            store,
            run_id,
            payload_sha,
            max_bytes=_MAX_RUNTIME_INVENTORY_BYTES,
            catalog=None,
            runs_root=runs_root,
            check_local=True,
        )
        if raw_bytes is None and not too_large and isinstance(pinned_bundle, str) and pinned_bundle.strip():
            cat_opt = _open_bundle_catalog(
                request,
                principal,
                pinned_bundle,
                rel_paths=(f"evidence/payloads/{payload_sha}",),
                raise_on_deny=True,
            )
            if cat_opt is not None:
                raw_bytes, too_large = _safe_payload_bytes_bounded(
                    store,
                    run_id,
                    payload_sha,
                    max_bytes=_MAX_RUNTIME_INVENTORY_BYTES,
                    catalog=cat_opt,
                    runs_root=runs_root,
                    check_local=False,
                    pinned_bundle=pinned_bundle.strip(),
                )
    except (AccessForbiddenError, ProvcatAccessDenied):
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": payload_sha,
            "available": False,
            "redacted": True,
            "inventory": None,
            "error": "catalog access required to read pinned bundle payload",
        }
    except (HTTPException, ProvcatError) as exc:
        detail = str(exc.detail) if isinstance(exc, HTTPException) else "catalog error reading pinned bundle payload"
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": payload_sha,
            "available": False,
            "redacted": False,
            "inventory": None,
            "error": detail,
        }

    if too_large:
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": payload_sha,
            "available": False,
            "redacted": False,
            "inventory": None,
            "error": "runtime inventory payload exceeds size limit",
        }
    if raw_bytes is None:
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": payload_sha,
            "available": False,
            "redacted": False,
            "inventory": None,
            "error": "runtime inventory payload is unavailable",
        }
    try:
        parsed = json.loads(
            raw_bytes.decode("utf-8"),
            parse_constant=_reject_json_constant,
            parse_float=_parse_finite_float,
        )
    except (UnicodeDecodeError, ValueError, RecursionError):
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": payload_sha,
            "available": False,
            "redacted": False,
            "inventory": None,
            "error": "runtime inventory payload is not valid JSON",
        }
    if not isinstance(parsed, dict):
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": payload_sha,
            "available": False,
            "redacted": False,
            "inventory": None,
            "error": "runtime inventory payload must be a JSON object",
        }
    tree_err = _check_json_tree(parsed)
    if tree_err is not None:
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": payload_sha,
            "available": False,
            "redacted": False,
            "inventory": None,
            "error": tree_err,
        }
    if sha256_bytes(_canonical(parsed).encode("utf-8")) != inv_sha:
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": payload_sha,
            "available": False,
            "redacted": False,
            "inventory": None,
            "error": "runtime inventory SHA-256 mismatch",
        }
    schema_err = _validate_runtime_inventory_doc(parsed)
    if schema_err is not None:
        return {
            "seq": inv_event.seq,
            "time": inv_event.time,
            "sha256": inv_sha,
            "payload_sha256": payload_sha,
            "available": False,
            "redacted": False,
            "inventory": None,
            "error": schema_err,
        }
    return {
        "seq": inv_event.seq,
        "time": inv_event.time,
        "sha256": inv_sha,
        "payload_sha256": payload_sha,
        "available": True,
        "redacted": False,
        "inventory": parsed,
        "error": None,
    }


def _extract_code_turns(
    events: list[EvidenceEvent],
    *,
    has_bodies: bool,
) -> list[dict[str, Any]]:
    """Group code_executed turns with their host-observed MCP and LLM calls by exact code_turn_id."""
    linked_by_turn: dict[str, list[dict[str, Any]]] = {}
    for ev in events:
        if ev.type not in ("tool_called", "model_called") or ev.confidence != "observed":
            continue
        safe = shown_at(ev, "usage")
        safe_data = safe.get("data", {}) if safe else {}
        raw_tid = ev.data.get("code_turn_id") if has_bodies else safe_data.get("code_turn_id")
        if not isinstance(raw_tid, str) or not raw_tid or not raw_tid.strip():
            continue
        linked_by_turn.setdefault(raw_tid, []).append(
            {
                "seq": ev.seq,
                "time": ev.time,
                "type": ev.type,
                "confidence": ev.confidence,
                "component": ev.component if has_bodies else (safe.get("component") if safe else None),
                "code_turn_id": raw_tid,
                "payload": ev.payload,
                "data": dict(ev.data) if has_bodies else dict(safe_data),
            }
        )

    turns: list[dict[str, Any]] = []
    consumed_seqs_by_turn: dict[str, set[int]] = {}
    last_turn_seq_by_id: dict[str, int] = {}
    for ev in events:
        if ev.type != "code_executed" or ev.confidence != "observed":
            continue
        safe = shown_at(ev, "usage")
        safe_data = safe.get("data", {}) if safe else {}
        raw_tid = ev.data.get("code_turn_id") if has_bodies else safe_data.get("code_turn_id")
        tid = raw_tid if isinstance(raw_tid, str) and raw_tid and raw_tid.strip() else None
        matched_calls: list[dict[str, Any]] = []
        if tid is not None:
            prev_seq = last_turn_seq_by_id.get(tid, -1)
            consumed = consumed_seqs_by_turn.setdefault(tid, set())
            for call in linked_by_turn.get(tid, ()):
                cseq = int(call["seq"])
                if cseq not in consumed and prev_seq < cseq <= ev.seq:
                    matched_calls.append(call)
                    consumed.add(cseq)
            last_turn_seq_by_id[tid] = ev.seq
        raw_warnings = ev.data.get("warnings") if has_bodies else None
        warnings: list[str] = []
        if isinstance(raw_warnings, list):
            for w in raw_warnings[:_MAX_TURN_WARNINGS]:
                w_text = w if isinstance(w, str) else repr(w)
                clean_w = w_text[:_MAX_TURN_WARNING_CHARS].encode("utf-8", errors="replace").decode("utf-8")
                warnings.append(clean_w)
        raw_recycled = ev.data.get("container_recycled") if has_bodies else None
        container_recycled_val: bool | None = (
            (raw_recycled if isinstance(raw_recycled, bool) else False) if has_bodies else None
        )
        turns.append(
            {
                "seq": ev.seq,
                "time": ev.time,
                "orphan": False,
                "code_turn_id": tid,
                "turn_index": safe_data.get("turn_index"),
                "lang": safe_data.get("lang"),
                "exit_code": safe_data.get("exit_code"),
                "timed_out": bool(safe_data.get("timed_out", False)),
                "duration_ms": safe_data.get("duration_ms"),
                "stdout_bytes": safe_data.get("stdout_bytes"),
                "stderr_bytes": safe_data.get("stderr_bytes"),
                "truncated_inline": bool(safe_data.get("truncated_inline", False)),
                "script_sha256": safe_data.get("script_sha256"),
                "stdout_sha256": safe_data.get("stdout_sha256"),
                "stderr_sha256": safe_data.get("stderr_sha256"),
                "stdout_path": ev.data.get("stdout_path")
                if has_bodies and isinstance(ev.data.get("stdout_path"), str)
                else None,
                "stderr_path": ev.data.get("stderr_path")
                if has_bodies and isinstance(ev.data.get("stderr_path"), str)
                else None,
                "container_recycled": container_recycled_val,
                "warnings": warnings,
                "payload": ev.payload,
                "linked_calls": matched_calls,
            }
        )

    for tid, calls in linked_by_turn.items():
        consumed = consumed_seqs_by_turn.get(tid, set())
        remaining = [call for call in calls if int(call["seq"]) not in consumed]
        if not remaining:
            continue
        turns.append(
            {
                "seq": remaining[0]["seq"],
                "time": remaining[0]["time"],
                "orphan": True,
                "code_turn_id": tid,
                "turn_index": None,
                "lang": None,
                "exit_code": None,
                "timed_out": False,
                "duration_ms": None,
                "stdout_bytes": None,
                "stderr_bytes": None,
                "truncated_inline": False,
                "script_sha256": None,
                "stdout_sha256": None,
                "stderr_sha256": None,
                "stdout_path": None,
                "stderr_path": None,
                "container_recycled": None,
                "warnings": [],
                "payload": None,
                "linked_calls": remaining,
            }
        )
    turns.sort(key=lambda item: int(item["seq"]))
    return turns


def _collect_child_runs(
    store: QueryableEvidenceStore,
    parent_run_id: str,
    *,
    broker: PermissionBroker | None = None,
    principal: Principal | None = None,
) -> list[dict[str, Any]]:
    """Return sanitized summaries of authorized runs whose parent_run equals parent_run_id."""
    child_ids: list[str] = []
    for rid in store.list_runs():
        if rid == parent_run_id:
            continue
        row = store.run(rid)
        if row is not None and row.get("parent_run") == parent_run_id:
            if broker is not None and principal is not None:
                if not can_access_run(broker, principal, rid, store, action="evidence.read"):
                    continue
            child_ids.append(rid)
    return _load_sanitized_runs(store, reversed(child_ids))


def _check_bodies_permission(request: Request, principal: Principal, run_id: str) -> Grant:
    """Evaluate broker permission for evidence.bodies across canonical run:// and owning resources."""
    broker: PermissionBroker = request.app.state.broker
    store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
    last_grant: Grant | None = None
    for res in _run_resources(run_id, store):
        last_grant = broker.decide_action(ActionRequest(principal=principal, action="evidence.bodies", resource=res))
        if not last_grant.granted:
            return last_grant
    assert last_grant is not None
    return last_grant


def evidence_api_router() -> APIRouter:  # Guarded /api/v1 router for Phase 4 Evidence endpoints
    """Build the guarded /api/v1 router for the Phase 4 seven-tab Evidence and verification workspace."""
    router = api_router(tags=["evidence"])

    @router.get("/evidence/runs/{run_id}")
    @require("evidence.read", resource=from_path("run_id"))
    async def get_run_evidence(
        run_id: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return full structured workspace data for all seven Evidence tabs of one run."""
        safe_id = _validate_run_id(run_id)
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        broker: PermissionBroker = request.app.state.broker
        denied = authorize_run_resources(broker, principal, safe_id, store, action="evidence.read")
        if denied is not None:
            raise AccessForbiddenError(denied)
        bodies_grant = _check_bodies_permission(request, principal, safe_id)
        has_bodies = bodies_grant.granted

        with _domain_errors():
            row = store.run(safe_id)
            if row is None:
                raise HTTPException(status_code=404, detail=f"no run {safe_id} in evidence store")
            raw_inputs = store.inputs(safe_id)
            raw_access = store.access(safe_id)
            record = store.read_run(safe_id)
            runs_root = _runs_root_from_request(request)
            run_folder = _safe_run_folder(store, safe_id, runs_root=runs_root)
            has_pinned_bundle = isinstance(row.get("pinned_bundle"), str) and bool(row["pinned_bundle"].strip())
            child_runs = _collect_child_runs(store, safe_id, broker=broker, principal=principal)

            parsed_events: list[EvidenceEvent] = []
            events_out: list[dict[str, Any]] = []
            verified_uris: dict[str, bool] = {}
            outputs_out: list[dict[str, Any]] = []
            access_details_by_seq: dict[int, dict[str, Any]] = {}
            access_events_out: list[dict[str, Any]] = []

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
                            "prev": None,
                            "payload": None,
                            "data": {"error": "malformed evidence event line"},
                        }
                    )
                    continue

                parsed_events.append(ev)
                filtered = shown_at(ev, "usage")
                ev_entry: dict[str, Any] = {
                    "seq": ev.seq,
                    "time": ev.time,
                    "type": ev.type,
                    "component": ev.component if has_bodies else (filtered.get("component") if filtered else None),
                    "actor": ev.actor if has_bodies else (filtered.get("actor") if filtered else None),
                    "confidence": ev.confidence,
                    "refs": list(ev.refs) if has_bodies else [],
                    "prev": ev.prev,
                    "payload": ev.payload,
                    "data": filtered.get("data", {}) if filtered else {},
                }
                if has_bodies:
                    ev_entry["full_data"] = dict(ev.data)
                events_out.append(ev_entry)

                if ev.type == "input_verified":
                    unchanged = bool(ev.data.get("unchanged", True))
                    for ref in ev.refs:
                        verified_uris[ref] = unchanged
                elif ev.type == "output_artifact_created":
                    rel = _event_output_rel_path(ev, safe_id)
                    file_path = _safe_output_file(run_folder, rel) if rel else None
                    outputs_out.append(
                        {
                            "seq": ev.seq,
                            "path": ev.data.get("path") or (f"/output/{rel}" if rel else ""),
                            "rel_path": rel,
                            "size": ev.data.get("size"),
                            "sha256": ev.data.get("sha256"),
                            "uri": ev.refs[0] if ev.refs else None,
                            "available": file_path is not None or has_pinned_bundle,
                        }
                    )
                elif ev.type in ("access_requested", "access_granted", "access_denied"):
                    acc_item = {
                        "seq": ev.seq,
                        "time": ev.time,
                        "event": ev.type,
                        "uri": ev.refs[0] if ev.refs else "",
                        "decision": ev.data.get("decision")
                        or (
                            "granted"
                            if ev.type == "access_granted"
                            else "denied"
                            if ev.type == "access_denied"
                            else "requested"
                        ),
                        "mode": ev.data.get("mode"),
                        "grant_id": ev.data.get("grant_id"),
                        "policy": ev.data.get("policy"),
                        "reason": ev.data.get("reason") or ev.data.get("purpose"),
                        "expires_at": ev.data.get("expires_at"),
                    }
                    access_details_by_seq[ev.seq] = acc_item
                    access_events_out.append(acc_item)

            enriched_inputs: list[dict[str, Any]] = []
            for inp in raw_inputs:
                u = inp.get("uri") or ""
                pin = inp.get("pinned") or ""
                v = verified_uris.get(pin, verified_uris.get(u))
                enriched_inputs.append({**inp, "verified": v is True, "unchanged": v})

            enriched_access: list[dict[str, Any]] = []
            seen_seqs: set[int] = set()
            for row_acc in raw_access:
                seq = row_acc.get("seq")
                extra = access_details_by_seq.get(seq, {}) if isinstance(seq, int) else {}
                if isinstance(seq, int):
                    seen_seqs.add(seq)
                enriched_access.append(
                    {
                        **row_acc,
                        "time": extra.get("time"),
                        "grant_id": extra.get("grant_id"),
                        "policy": extra.get("policy"),
                        "expires_at": extra.get("expires_at"),
                    }
                )
            for item in access_events_out:
                if item["seq"] not in seen_seqs and item["event"] != "access_requested":
                    enriched_access.append(item)
            enriched_access.sort(key=lambda item: int(item.get("seq") or 0))

            spans, total_duration_ms = build_span_waterfall(parsed_events, has_bodies=has_bodies)
            telemetry = _extract_telemetry_governance(parsed_events, has_bodies=has_bodies)
            runtime_inventory = _extract_runtime_inventory(
                parsed_events,
                store=store,
                run_id=safe_id,
                pinned_bundle=row.get("pinned_bundle"),
                has_bodies=has_bodies,
                request=request,
                principal=principal,
                runs_root=runs_root,
            )
            code_turns = _extract_code_turns(parsed_events, has_bodies=has_bodies)

        mlflow_uri: str | None = getattr(request.app.state, "mlflow_tracking_uri", None)
        mlflow_level: str = getattr(request.app.state, "mlflow_level", "usage")
        return {
            "run": _sanitize_run_row(row),
            "child_runs": child_runs,
            "has_bodies_access": has_bodies,
            "mlflow_available": bool(mlflow_uri),
            "mlflow_level": mlflow_level,
            "events": events_out,
            "spans": spans,
            "total_duration_ms": total_duration_ms,
            "access": enriched_access,
            "inputs": enriched_inputs,
            "outputs": outputs_out,
            "telemetry": telemetry,
            "runtime_inventory": runtime_inventory,
            "code_turns": code_turns,
            "grant_id": grant.id,
        }

    @router.get("/evidence/runs/{run_id}/payloads/{sha256}")
    @require("evidence.bodies", resource=from_path("run_id"))
    async def get_run_payload(
        run_id: str,
        sha256: str,
        request: Request,
        max_bytes: int = Query(default=262144, ge=64, le=1048576),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Fetch one SHA-256 verified evidence payload catalog-first or from local evidence/payloads."""
        safe_id = _validate_run_id(run_id)
        clean_sha = sha256.strip().lower()
        if not _SHA256_RE.fullmatch(clean_sha):
            raise HTTPException(status_code=400, detail="payload sha256 must be 64 lowercase hex characters")
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        denied = authorize_run_resources(request.app.state.broker, principal, safe_id, store, action="evidence.bodies")
        if denied is not None:
            raise AccessForbiddenError(denied)
        with _domain_errors(source=getattr(request.app.state, "catalog_source", None)):
            row = store.run(safe_id)
            if row is None:
                raise HTTPException(status_code=404, detail=f"no run {safe_id} in evidence store")
            runs_root = _runs_root_from_request(request)
            raw_bytes = _safe_payload_bytes(store, safe_id, clean_sha, catalog=None, runs_root=runs_root)
            if raw_bytes is None:
                pinned_bundle_snap = row.get("pinned_bundle")
                cat_opt = _open_bundle_catalog(
                    request,
                    principal,
                    pinned_bundle_snap,
                    rel_paths=(f"evidence/payloads/{clean_sha}",),
                    raise_on_deny=True,
                )
                if cat_opt is not None:
                    raw_bytes = _safe_payload_bytes(
                        store,
                        safe_id,
                        clean_sha,
                        catalog=cat_opt,
                        runs_root=runs_root,
                        pinned_bundle=pinned_bundle_snap if isinstance(pinned_bundle_snap, str) else None,
                    )
        if raw_bytes is None:
            raise HTTPException(status_code=404, detail=f"no payload {clean_sha} for run {safe_id}")
        try:
            raw_obj: Any = json.loads(raw_bytes)
        except (ValueError, RecursionError):
            raw_obj = raw_bytes.decode("utf-8", errors="replace")
        serialized = json.dumps(raw_obj, indent=2, ensure_ascii=False, sort_keys=True)
        encoded = serialized.encode("utf-8")
        truncated = len(encoded) > max_bytes
        if truncated:
            preview = encoded[:max_bytes].decode("utf-8", errors="ignore")
            content: Any = preview
        else:
            content = raw_obj
        return {
            "run_id": safe_id,
            "sha256": clean_sha,
            "content": content,
            "size": len(encoded),
            "truncated": truncated,
            "grant_id": grant.id,
        }

    @router.get("/evidence/runs/{run_id}/outputs/{artifact_path:path}")
    @require("evidence.read", resource=from_path("run_id"))
    async def get_run_output_artifact(
        run_id: str,
        artifact_path: str,
        request: Request,
        download: bool = Query(default=False),
        max_bytes: int = Query(default=131072, ge=64, le=1048576),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> Any:
        """Preview or download one recorded output artifact catalog-first or from run_folder/output."""
        safe_id = _validate_run_id(run_id)
        rel = _request_output_rel_path(artifact_path)
        if rel is None:
            raise HTTPException(status_code=400, detail=f"invalid output path: {artifact_path!r}")
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        denied = authorize_run_resources(request.app.state.broker, principal, safe_id, store, action="evidence.read")
        if denied is not None:
            raise AccessForbiddenError(denied)
        bundle_bytes: bytes | None = None
        target: Path | None = None
        with _domain_errors(source=getattr(request.app.state, "catalog_source", None)):
            row = store.run(safe_id)
            if row is None:
                raise HTTPException(status_code=404, detail=f"no run {safe_id} in evidence store")
            record = store.read_run(safe_id)
            recorded_meta: dict[str, Any] | None = None
            for line in record.lines():
                try:
                    ev = EvidenceEvent.from_line(line)
                except (ValueError, TypeError):
                    continue
                if ev.type == "output_artifact_created" and _event_output_rel_path(ev, safe_id) == rel:
                    recorded_meta = ev.data
                    break
            if recorded_meta is None:
                raise HTTPException(status_code=404, detail=f"no recorded output {rel!r} for run {safe_id}")
            runs_root = _runs_root_from_request(request)
            if _has_symlinked_local_output(store, safe_id, rel, runs_root=runs_root):
                raise HTTPException(status_code=403, detail=f"refusing to read symlinked local output {rel!r}")
            run_folder = _safe_run_folder(store, safe_id, runs_root=runs_root)
            if run_folder is not None:
                target = _safe_output_file(run_folder, rel)
            local_f: Any = None
            if target is not None and run_folder is not None:
                try:
                    fd = _open_rel_file_nofollow(run_folder, ("output", *Path(rel).parts))
                except (OSError, ValueError):
                    raise HTTPException(
                        status_code=403, detail=f"refusing to read symlinked or unsafe local output {rel!r}"
                    ) from None
                try:
                    st = os.fstat(fd)
                    if not stat.S_ISREG(st.st_mode):
                        raise HTTPException(
                            status_code=403, detail=f"refusing to read non-regular local output {rel!r}"
                        )
                    if st.st_nlink != 1:
                        raise HTTPException(status_code=403, detail=f"refusing to read hardlinked local output {rel!r}")
                    file_size = st.st_size
                    local_f = os.fdopen(fd, "rb")
                finally:
                    if local_f is None:
                        with contextlib.suppress(OSError):
                            os.close(fd)
            else:
                pinned_bundle = row.get("pinned_bundle")
                cat_opt = _open_bundle_catalog(
                    request,
                    principal,
                    pinned_bundle,
                    rel_paths=(f"output/{rel}",),
                    raise_on_deny=True,
                )
                if cat_opt is not None and isinstance(pinned_bundle, str) and pinned_bundle:
                    try:
                        bundle_bytes = read_bundle_file(cat_opt, pinned_bundle, f"output/{rel}")
                    except ProvcatAccessDenied:
                        raise
                    except Exception:  # pragma: no cover - defensive bundle read fallback
                        bundle_bytes = None
                if bundle_bytes is None:
                    raise HTTPException(status_code=404, detail=f"output file {rel!r} is unavailable on this server")
                file_size = len(bundle_bytes)

        if download:
            headers = {
                "Content-Disposition": _content_disposition_attachment(Path(rel).name),
                "X-Content-Type-Options": "nosniff",
            }
            if bundle_bytes is not None:
                return Response(content=bundle_bytes, media_type="application/octet-stream", headers=headers)
            assert local_f is not None

            def _iter_local_file() -> Any:
                """Stream chunks from the already-opened regular file descriptor and close it on exit."""
                try:
                    while True:
                        blk = local_f.read(65536)
                        if not blk:
                            break
                        yield blk
                finally:
                    local_f.close()

            return StreamingResponse(_iter_local_file(), media_type="application/octet-stream", headers=headers)
        if bundle_bytes is not None:
            chunk = bundle_bytes[: max_bytes + 4]
        else:
            assert local_f is not None
            with local_f:
                chunk = local_f.read(max_bytes + 4)
        truncated = file_size > max_bytes
        is_text, text = _decode_utf8_preview(chunk, max_bytes=max_bytes, truncated=truncated)
        return {
            "run_id": safe_id,
            "path": rel,
            "size": file_size,
            "sha256": recorded_meta.get("sha256"),
            "truncated": truncated,
            "is_text": is_text,
            "text": text,
            "grant_id": grant.id,
        }

    @router.post("/evidence/runs/{run_id}/verify")
    @require("evidence.verify", resource=from_path("run_id"))
    async def verify_run_evidence(
        run_id: str,
        request: Request,
        payload: VerifyEvidencePayload | None = None,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Run verify_run() with optional external bundle URI and require_bundle zero-trust check."""
        safe_id = _validate_run_id(run_id)
        body = payload or VerifyEvidencePayload()
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        denied = authorize_run_resources(request.app.state.broker, principal, safe_id, store, action="evidence.verify")
        if denied is not None:
            raise AccessForbiddenError(denied)

        bundle_uri = body.bundle.strip() if isinstance(body.bundle, str) and body.bundle.strip() else None
        if bundle_uri is not None:
            broker: PermissionBroker = request.app.state.broker
            b_grant = broker.decide_action(
                ActionRequest(principal=principal, action="catalog.read", resource=_canonical_uri_str(bundle_uri))
            )
            if not b_grant.granted:
                raise AccessForbiddenError(b_grant)

        with _domain_errors(source=getattr(request.app.state, "catalog_source", None)):
            row = store.run(safe_id)
            if row is None:
                raise HTTPException(status_code=404, detail=f"no run {safe_id} in evidence store")

            def _is_unsafe_run_dir(cand: Path) -> bool:
                """Return True if cand has a mismatched name or symlinked evidence/output/bundle paths."""
                return (
                    cand.name != safe_id
                    or cand.is_symlink()
                    or (cand / "evidence").is_symlink()
                    or (cand / "output").is_symlink()
                    or (cand / "bundle.json").is_symlink()
                )

            raw_folder = store.run_folder(safe_id)
            if raw_folder is not None and _is_unsafe_run_dir(raw_folder):
                return {
                    "run_id": safe_id,
                    "ok": False,
                    "problems": ["run folder is unavailable on this server"],
                    "pinned": None,
                    "experiment": None,
                    "bundle": bundle_uri,
                    "require_bundle": body.require_bundle,
                    "grant_id": grant.id,
                }
            run_folder = raw_folder if (raw_folder is not None and (raw_folder / "evidence").is_dir()) else None
            if run_folder is None:
                runs_root = _runs_root_from_request(request)
                if runs_root is not None:
                    fb_folder = runs_root / safe_id
                    if _is_unsafe_run_dir(fb_folder):
                        return {
                            "run_id": safe_id,
                            "ok": False,
                            "problems": ["run folder is unavailable on this server"],
                            "pinned": None,
                            "experiment": None,
                            "bundle": bundle_uri,
                            "require_bundle": body.require_bundle,
                            "grant_id": grant.id,
                        }
                    if (fb_folder / "evidence").is_dir():
                        run_folder = fb_folder
            catalog_source = getattr(request.app.state, "catalog_source", None)
            has_catalog = catalog_source is not None and not isinstance(catalog_source, EmptyConfig)
            raw_pinned = row.get("pinned_bundle")
            effective_pinned = bundle_uri or (
                raw_pinned.strip() if isinstance(raw_pinned, str) and raw_pinned.strip() else None
            )
            if effective_pinned is None and run_folder is not None:
                bundle_json = run_folder / "bundle.json"
                if bundle_json.is_file() and not bundle_json.is_symlink():
                    try:
                        bdata = json.loads(bundle_json.read_text(encoding="utf-8"))
                        if isinstance(bdata, dict) and isinstance(bdata.get("pinned"), str) and bdata["pinned"].strip():
                            effective_pinned = bdata["pinned"].strip()
                    except (OSError, ValueError):
                        pass
            raw_bundle_uri = row.get("bundle_uri")
            effective_bundle_uri = (
                raw_bundle_uri.strip() if isinstance(raw_bundle_uri, str) and raw_bundle_uri.strip() else None
            )
            raw_exp_pin = row.get("experiment_pin")
            effective_exp_pin = raw_exp_pin.strip() if isinstance(raw_exp_pin, str) and raw_exp_pin.strip() else None
            if run_folder is None and not (effective_pinned and has_catalog):
                return {
                    "run_id": safe_id,
                    "ok": False,
                    "problems": ["run folder is unavailable on this server"],
                    "pinned": None,
                    "experiment": None,
                    "bundle": bundle_uri,
                    "require_bundle": body.require_bundle,
                    "grant_id": grant.id,
                }

            broker_inst: PermissionBroker = request.app.state.broker
            catalog_uris: list[tuple[str, bool]] = []
            if effective_pinned:
                catalog_uris.append((effective_pinned, False))
            if effective_exp_pin:
                catalog_uris.append((effective_exp_pin, True))

            if has_catalog and catalog_uris:
                for uri, is_exp in catalog_uris:
                    full_res = _canonical_uri_str(uri)
                    base_res = _canonical_uri_str(uri.split("?", 1)[0].rstrip("/"))
                    check_resources = [full_res, base_res]
                    if not is_exp and effective_bundle_uri:
                        check_resources.append(_canonical_uri_str(effective_bundle_uri))
                        check_resources.append(_canonical_uri_str(effective_bundle_uri.split("?", 1)[0].rstrip("/")))
                    if is_exp:
                        exp_folder, _, exp_file_base = _manifest_folder_and_file_uris(uri, "experiment.yaml")
                        check_resources.extend((exp_folder, exp_file_base))
                    for res in dict.fromkeys(check_resources):
                        cat_grant = broker_inst.decide_action(
                            ActionRequest(principal=principal, action="catalog.read", resource=res)
                        )
                        if not cat_grant.granted:
                            raise AccessForbiddenError(cat_grant)

            cat_tenant = _resolve_principal_tenant(catalog_source, principal)
            if has_catalog and catalog_uris:
                cat_check, _ = _open_safe_catalog(request, principal, tenant=cat_tenant)
                for uri, is_exp in catalog_uris:
                    if is_exp:
                        exp_folder, exp_file_sel, exp_file_base = _manifest_folder_and_file_uris(uri, "experiment.yaml")
                        check_items = tuple(dict.fromkeys((uri, exp_folder, exp_file_sel, exp_file_base)))
                    else:
                        u_base, u_sep, u_qs = uri.partition("?")
                        suffix = f"{u_sep}{u_qs}" if u_sep else ""
                        check_items = (
                            uri,
                            f"{u_base.rstrip('/')}/evidence/events.jsonl{suffix}",
                            f"{u_base.rstrip('/')}/evidence/manifest.json{suffix}",
                        )
                    for uri_item in check_items:
                        try:
                            _assert_uri_confined(cat_check, uri_item)
                        except ProvuiError as exc:
                            raise HTTPException(status_code=403, detail=str(exc)) from None
                        _assert_safe_store(cat_check, uri_item)

            def _cat_opener():
                """Open the configured catalog with unrooted file:// stores blocked."""
                cat, _ = _open_safe_catalog(request, principal, tenant=cat_tenant)
                return cat

            with contextlib.ExitStack() as stack:
                if run_folder is not None:
                    verify_target = run_folder
                else:
                    tmpdir = stack.enter_context(tempfile.TemporaryDirectory(prefix="provui-verify-"))
                    verify_target = Path(tmpdir) / safe_id
                result = await asyncio.to_thread(
                    verify_run,
                    verify_target,
                    catalog=_cat_opener,
                    bundle=bundle_uri,
                    require_bundle=body.require_bundle,
                    store=store,
                )
                out = result.to_dict()
                out["problems"] = _sanitize_problems(
                    out["problems"],
                    run_folder=verify_target,
                    store_path=store.storage_path(),
                    catalog_source=getattr(request.app.state, "catalog_source", None),
                    catalog_cache=getattr(request.app.state, "catalog_cache", None),
                )
        out["bundle"] = bundle_uri
        out["require_bundle"] = body.require_bundle
        out["grant_id"] = grant.id
        return out

    @router.post("/evidence/runs/{run_id}/mlflow")
    @require("evidence.export", resource=from_path("run_id"))
    async def export_run_to_mlflow(
        run_id: str,
        request: Request,
        payload: MlflowCopyPayload | None = None,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Copy one verified run to the server-approved MLflow destination via provevi.mlflow_copy."""
        safe_id = _validate_run_id(run_id)
        tracking_uri: str | None = getattr(request.app.state, "mlflow_tracking_uri", None)
        server_level: str = getattr(request.app.state, "mlflow_level", "usage")
        if not tracking_uri:
            raise HTTPException(status_code=503, detail="MLflow destination is not configured on this server")
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        denied = authorize_run_resources(request.app.state.broker, principal, safe_id, store, action="evidence.export")
        if denied is not None:
            raise AccessForbiddenError(denied)

        body = payload or MlflowCopyPayload()
        req_level = body.level or server_level
        if req_level not in LEVELS:
            raise HTTPException(status_code=400, detail=f"level must be one of {', '.join(LEVELS)}")
        # Never widen beyond the server's configured MLflow ceiling.
        effective_level = req_level if _LEVEL_ORDER[req_level] <= _LEVEL_ORDER[server_level] else server_level
        if effective_level == "bodies":
            bodies_grant = _check_bodies_permission(request, principal, safe_id)
            if not bodies_grant.granted:
                raise AccessForbiddenError(bodies_grant)

        with _domain_errors():
            if store.run(safe_id) is None:
                raise HTTPException(status_code=404, detail=f"no run {safe_id} in evidence store")
            runs_root = _runs_root_from_request(request)
            run_folder = _safe_run_folder(store, safe_id, runs_root=runs_root)
            evidence_folder = (run_folder / "evidence") if run_folder is not None else None
            policy = _build_mlflow_policy(tracking_uri, effective_level)
            try:
                copied = await asyncio.to_thread(
                    copy_run,
                    store,
                    safe_id,
                    policy,
                    environ={"MLFLOW_TRACKING_URI": tracking_uri},
                    folder=evidence_folder,
                )
            except ProveviError as exc:
                safe_detail = _sanitize_mlflow_error(
                    str(exc),
                    tracking_uri=tracking_uri,
                    store_path=store.storage_path(),
                    run_folder=run_folder,
                )
                raise HTTPException(status_code=400, detail=safe_detail) from None

        return {
            "run_id": copied.run_id,
            "destination": copied.destination,
            "level": copied.level,
            "tracking_uri": _redact_mlflow_tracking_uri(copied.tracking_uri),
            "experiment_id": copied.experiment_id,
            "mlflow_run_id": copied.mlflow_run_id,
            "trace_id": copied.trace_id,
            "spans": copied.spans,
            "assessments": copied.assessments,
            "replaced": list(copied.replaced),
            "grant_id": grant.id,
        }

    @router.get("/evidence/runs/{run_id}/replay")
    @require("evidence.read", resource=from_path("run_id"))
    async def replay_run_evidence(
        run_id: str,
        request: Request,
        level: str = Query(default="usage"),
        limit: int = Query(default=500, ge=1, le=2000),
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, Any]:
        """Return verified policy-filtered replay items for run_id at names, usage or bodies."""
        safe_id = _validate_run_id(run_id)
        if level not in LEVELS:
            raise HTTPException(status_code=400, detail=f"level must be one of {', '.join(LEVELS)}")
        store: QueryableEvidenceStore | None = request.app.state.evidence_store
        if store is None:
            raise HTTPException(status_code=404, detail="no evidence database configured")
        denied = authorize_run_resources(request.app.state.broker, principal, safe_id, store, action="evidence.read")
        if denied is not None:
            raise AccessForbiddenError(denied)
        if level == "bodies":
            bodies_grant = _check_bodies_permission(request, principal, safe_id)
            if not bodies_grant.granted:
                raise AccessForbiddenError(bodies_grant)
        with _domain_errors(source=getattr(request.app.state, "catalog_source", None)):
            row = store.run(safe_id)
            if row is None:
                raise HTTPException(status_code=404, detail=f"no run {safe_id} in evidence store")
            runs_root = _runs_root_from_request(request)
            if _has_symlinked_local_evidence(store, safe_id, runs_root=runs_root):
                raise HTTPException(
                    status_code=403, detail=f"refusing to replay symlinked local evidence for {safe_id}"
                )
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
                all_items = _unsealed_replay_items(store, safe_id, level, runs_root=runs_root, catalog=cat_opt)
                unsealed = True
                warning: str | None = (
                    "Run is not sealed yet (status: "
                    f"{row.get('status') or 'open'}); showing unverified recorded events."
                )
            else:
                all_items = list(replay(store, safe_id, level, folder=ev_folder, catalog=cat_opt, runs_root=runs_root))
                unsealed = False
                warning = None
        truncated = len(all_items) > limit
        return {
            "run_id": safe_id,
            "level": level,
            "items": all_items[:limit],
            "total": len(all_items),
            "truncated": truncated,
            "unsealed": unsealed,
            "warning": warning,
            "grant_id": grant.id,
        }

    return router
