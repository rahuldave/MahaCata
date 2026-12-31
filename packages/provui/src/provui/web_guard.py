"""Server-side Web URL PermissionBroker guard for the provui SPA shell.

Every non-public browser route passes through ``guard_web_request()`` before
serving ``index.html``, sharing the exact same ``app.state.broker`` instance
and unified action set used by ``/api/v1/*``, ``provrun`` and ``provcat`` hooks.
"""

from __future__ import annotations

import html
from collections.abc import Mapping
from typing import Any
from urllib.parse import quote, unquote

from fastapi import Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response

from provcat import Uri, UriError, parse as parse_uri
from provevi import QueryableEvidenceStore
from provrun.access import Grant

from .broker import ActionRequest, PermissionBroker
from .errors import ConfigError
from .identity import Principal

__all__ = [
    "DECLARED_SPA_PREFIXES",
    "PUBLIC_WEB_PATHS",
    "authorize_run_resources",
    "can_access_run",
    "canonical_run_uri",
    "guard_web_request",
    "request_canonical_segments",
    "resolve_web_route_requirements",
    "verify_web_route_coverage",
]

#: Public SPA paths that bypass authentication (plus /assets/* and /healthz).
PUBLIC_WEB_PATHS: frozenset[str] = frozenset({"/login", "/healthz"})

#: Every top-level SPA route prefix declared in ui-spec.md, verified at startup.
DECLARED_SPA_PREFIXES: tuple[str, ...] = (
    "",
    "projects",
    "apps",
    "profiles",
    "experiments",
    "evaluations",
    "models",
    "agents",
    "images",
    "prompts",
    "skills",
    "answers",
    "data",
    "runs",
    "waits",
    "audit",
    "systems",
)

_SCOPED_ASSET_TABS = frozenset({"prompts", "skills", "answers"})
_EVAL_CATALOG_TABS = frozenset({"config"}) | _SCOPED_ASSET_TABS
_EVAL_EVIDENCE_TABS = frozenset({"judges", "arena", "assessments", "pairwise"})
_URI_SAFE = "-._~!$&'()*+,;=:@"


def _encode_seg(seg: str) -> str:
    """Percent-encode one canonical segment using provcat.uri's safe character set."""
    return quote(seg, safe=_URI_SAFE)


def _encode_path(segs: list[str]) -> str:
    """Join canonical segments with '/' using provcat.uri percent-encoding."""
    return "/".join(_encode_seg(s) for s in segs)


def _accepts_html(request: Request) -> bool:
    """Return True when the client Accept header requests HTML."""
    accept = request.headers.get("accept", "")
    return "text/html" in accept.lower()


def _strip_selector(text: str) -> str:
    """Strip any ?at= query selector or #fragment from a URI string."""
    return text.split("?", 1)[0].split("#", 1)[0].rstrip("/")


def _parse_selectorless(raw: str, *, default_scheme: str | None = None) -> Uri | None:
    """Parse a URI string (with optional default scheme) via provcat.parse, dropping selectors."""
    cleaned = raw.strip()
    if not cleaned:
        return None
    if "://" not in cleaned:
        if default_scheme is None:
            return None
        cleaned = f"{default_scheme}://{cleaned.lstrip('/')}"
    try:
        parsed = parse_uri(cleaned)
    except UriError:
        return None
    return parsed.without_selector()


def _valid_uri_seg(val: Any) -> str | None:
    """Return val if it is a single safe URI segment, else None."""
    if not isinstance(val, str) or not val or val in (".", "..") or "/" in val or "\\" in val or "\0" in val:
        return None
    return val


def _canonical_run_parts(
    run_id: str,
    row: Mapping[str, Any] | None = None,
    *,
    fallback_org_domain_env: tuple[str, str, str] | None = None,
    fallback_exp_uri: str | None = None,
) -> tuple[str | None, str | None]:
    """Return ``(canonical_run_uri, custom_bundle_uri)`` validated through ``provcat.parse``."""
    safe_rid = _valid_uri_seg(run_id.strip()) if isinstance(run_id, str) else None
    if safe_rid is None:
        return None, None

    def _build(org: Any, domain: Any, env: Any, project: Any, experiment: Any) -> str | None:
        """Build a canonical 6-segment run:// URI from validated parts, or None."""
        parts = [_valid_uri_seg(x) for x in (org, domain, env, project, experiment)]
        if any(p is None for p in parts):
            return None
        return str(
            Uri(
                scheme="run",
                authority=parts[0],  # type: ignore[arg-type]
                segments=(parts[1], parts[2], parts[3], parts[4], safe_rid),  # type: ignore[arg-type]
            )
        )

    if row is not None:
        raw_bundle = row.get("bundle_uri")
        if isinstance(raw_bundle, str) and raw_bundle.strip():
            parsed = _parse_selectorless(raw_bundle)
            if parsed is not None and parsed.authority and len(parsed.segments) == 5 and parsed.segments[4] == safe_rid:
                canon = _build(
                    parsed.authority,
                    parsed.segments[0],
                    parsed.segments[1],
                    parsed.segments[2],
                    parsed.segments[3],
                )
                if canon is not None:
                    custom = str(parsed) if parsed.scheme != "run" else None
                    return canon, custom
        exp_id = row.get("experiment_id")
        if isinstance(exp_id, str) and exp_id.strip():
            parsed_exp = _parse_selectorless(exp_id, default_scheme="experiment")
            if (
                parsed_exp is not None
                and parsed_exp.scheme == "experiment"
                and parsed_exp.authority
                and len(parsed_exp.segments) == 4
            ):
                canon = _build(
                    parsed_exp.authority,
                    parsed_exp.segments[0],
                    parsed_exp.segments[1],
                    parsed_exp.segments[2],
                    parsed_exp.segments[3],
                )
                if canon is not None:
                    return canon, None
        proj_uri = row.get("project_uri")
        if isinstance(proj_uri, str) and proj_uri.strip():
            parsed_proj = _parse_selectorless(proj_uri)
            if (
                parsed_proj is not None
                and parsed_proj.scheme == "project"
                and parsed_proj.authority
                and len(parsed_proj.segments) == 3
            ):
                canon = _build(
                    parsed_proj.authority,
                    parsed_proj.segments[0],
                    parsed_proj.segments[1],
                    parsed_proj.segments[2],
                    "default",
                )
                if canon is not None:
                    return canon, None
        canon = _build(row.get("org"), row.get("domain"), row.get("env"), "default", "default")
        if canon is not None:
            return canon, None

    if isinstance(fallback_exp_uri, str) and fallback_exp_uri.strip():
        parsed_exp = _parse_selectorless(fallback_exp_uri, default_scheme="experiment")
        if (
            parsed_exp is not None
            and parsed_exp.scheme == "experiment"
            and parsed_exp.authority
            and len(parsed_exp.segments) == 4
        ):
            canon = _build(
                parsed_exp.authority,
                parsed_exp.segments[0],
                parsed_exp.segments[1],
                parsed_exp.segments[2],
                parsed_exp.segments[3],
            )
            if canon is not None:
                return canon, None

    if fallback_org_domain_env is not None:
        org, domain, env = fallback_org_domain_env
        canon = _build(org, domain, env, "default", "default")
        if canon is not None:
            return canon, None
    return None, None


def canonical_run_uri(
    run_id: str,  # Run identifier segment
    row: Mapping[str, Any] | None = None,  # Optional SQLite run row supplying bundle, experiment, project or org scope
    *,
    fallback_org_domain_env: tuple[str, str, str] | None = None,  # Optional (org, domain, env) fallback scope
    fallback_exp_uri: str | None = None,  # Optional 5-segment experiment:// URI fallback when row lacks scope
) -> str | None:  # Canonical 6-segment run:// URI, or None when insufficient valid scope exists
    """Return the canonical 6-segment ``run://org/domain/env/project/experiment/<run_id>`` URI."""
    canon, _ = _canonical_run_parts(
        run_id,
        row,
        fallback_org_domain_env=fallback_org_domain_env,
        fallback_exp_uri=fallback_exp_uri,
    )
    return canon


def _run_resources(
    run_id: str,
    store: QueryableEvidenceStore | None,
    *,
    fallback_org_domain_env: tuple[str, str, str] | None = None,
    fallback_exp_uri: str | None = None,
) -> list[str]:
    """Build canonical 6-segment run:// URI plus custom bundle, bare aliases and owning exp/project/app."""
    out: list[str] = []

    def _add(res: str | None) -> None:
        """Append one non-empty resource string without duplicates."""
        if res and res not in out:
            out.append(res)

    row: dict[str, Any] | None = None
    if store is not None:
        try:
            row = store.run(run_id)
        except Exception:  # pragma: no cover - defensive SQLite fallback
            row = None

    canon, custom = _canonical_run_parts(
        run_id,
        row,
        fallback_org_domain_env=fallback_org_domain_env,
        fallback_exp_uri=fallback_exp_uri,
    )
    _add(canon)
    _add(custom)
    _add(f"run://{run_id}")
    _add(run_id)

    if row is not None:
        exp_id = row.get("experiment_id")
        if isinstance(exp_id, str) and exp_id.strip():
            parsed_exp = _parse_selectorless(exp_id, default_scheme="experiment")
            if parsed_exp is not None and parsed_exp.scheme == "experiment":
                _add(str(parsed_exp))
        proj_uri = row.get("project_uri")
        if isinstance(proj_uri, str) and proj_uri.strip():
            parsed_proj = _parse_selectorless(proj_uri)
            if parsed_proj is not None and parsed_proj.scheme == "project":
                _add(str(parsed_proj))
        app_uri = row.get("app_uri")
        if isinstance(app_uri, str) and app_uri.strip():
            parsed_app = _parse_selectorless(app_uri)
            if parsed_app is not None and parsed_app.scheme == "app":
                _add(str(parsed_app))
    return out


def authorize_run_resources(
    broker: PermissionBroker,  # Active PermissionBroker instance evaluating each resource
    principal: Principal,  # Authenticated principal requesting access
    run_id: str,  # Run identifier to authorize
    store: QueryableEvidenceStore | None,  # Optional read-only evidence store for run lineage lookup
    *,
    action: str,  # Broker action name, such as "evidence.read" or "run.read"
    fallback_org_domain_env: tuple[str, str, str] | None = None,  # Optional (org, domain, env) fallback scope
    fallback_exp_uri: str | None = None,  # Optional 5-segment experiment:// URI fallback for unrecorded runs
) -> Grant | None:  # First denying Grant across canonical run and owning resources, or None if all grant
    """Return the first denying Grant across canonical run:// and owning resources, or None if all grant."""
    for res in _run_resources(
        run_id,
        store,
        fallback_org_domain_env=fallback_org_domain_env,
        fallback_exp_uri=fallback_exp_uri,
    ):
        grant = broker.decide_action(ActionRequest(principal=principal, action=action, resource=res))
        if not grant.granted:
            return grant
    return None


def can_access_run(
    broker: PermissionBroker,  # Active PermissionBroker instance evaluating each resource
    principal: Principal,  # Authenticated principal requesting access
    run_id: str,  # Run identifier to check
    store: QueryableEvidenceStore | None,  # Optional read-only evidence store for run lineage lookup
    *,
    action: str,  # Broker action name, such as "run.read" or "evidence.bodies"
) -> bool:  # True when every canonical run and owning resource grants action
    """Return True when every canonical resource of run_id grants action."""
    return authorize_run_resources(broker, principal, run_id, store, action=action) is None


def _resolve_dot_segments(raw_parts: list[str]) -> list[str]:
    """Resolve empty, '.' and '..' path segments without performing percent-decoding."""
    stack: list[str] = []
    for part in raw_parts:
        if not part or part == ".":
            continue
        if part == "..":
            if stack:
                stack.pop()
        else:
            stack.append(part)
    return stack


def _canonical_segments(path: str) -> list[str]:
    """Percent-decode path segments once and resolve '.' / '..' dot segments cleanly."""
    parts: list[str] = []
    for raw_seg in path.split("/"):
        if not raw_seg:
            continue
        parts.extend(unquote(raw_seg).split("/"))
    return _resolve_dot_segments(parts)


def request_canonical_segments(
    request: Request,  # Incoming FastAPI/ASGI request
) -> list[str]:  # Canonical single-decoded path segments
    """Extract canonical path segments from a FastAPI Request with exactly one percent-decode."""
    raw_bytes = request.scope.get("raw_path")
    if isinstance(raw_bytes, (bytes, bytearray)) and raw_bytes:
        raw_str = bytes(raw_bytes).decode("latin-1").split("?", 1)[0].split("#", 1)[0]
        root_path = str(request.scope.get("root_path") or "").rstrip("/")
        if root_path and (raw_str == root_path or raw_str.startswith(root_path + "/")):
            raw_str = raw_str[len(root_path) :] or "/"
        return _canonical_segments(raw_str)
    decoded_path = str(request.scope.get("path") or request.url.path or "/")
    return _resolve_dot_segments(decoded_path.split("/"))


def _canonical_uri_core(raw: str, scheme_prefix: str) -> str:
    """Strip selectors, percent-decode, resolve dot segments and re-encode a query-param URI."""
    base = _strip_selector(raw.strip())
    if base.startswith(scheme_prefix):
        base = base[len(scheme_prefix) :]
    segs = _canonical_segments(base)
    return _encode_path(segs)


def _split_tab_and_subpath(raw: str) -> tuple[str | None, str]:
    """Normalize a tab path or query value into (lowercase_tab, canonical_encoded_subpath)."""
    parts = _canonical_segments(raw)
    if not parts:
        return None, ""
    return parts[0].lower(), _encode_path(parts[1:])


def _scoped_asset_check(tab: str, scope_core: str, subpath: str = "") -> tuple[str, str]:
    """Build a canonical catalog.read check for a scoped prompt://, skill:// or answer:// URI."""
    scheme = tab[:-1]
    uri = f"{scheme}://{scope_core}/{subpath}" if subpath else f"{scheme}://{scope_core}"
    return ("catalog.read", uri)


def _eval_tab_checks(
    exp_uri: str | None,
    tab: str | None,
    run_id: str | None,
    store: QueryableEvidenceStore | None,
    fallback_org_domain_env: tuple[str, str, str] | None = None,
    asset_subpath: str = "",
) -> list[tuple[str, str]]:
    """Build broker requirements for an evaluation experiment/tab/run combination."""
    if run_id:
        out: list[tuple[str, str]] = []
        if exp_uri:
            out.append(("evidence.read", exp_uri))
        for res in _run_resources(
            run_id, store, fallback_org_domain_env=fallback_org_domain_env, fallback_exp_uri=exp_uri
        ):
            pair = ("evidence.read", res)
            if pair not in out:
                out.append(pair)
        return out
    target = exp_uri or "*"
    norm_tab = tab.strip().lower() if isinstance(tab, str) and tab.strip() else None
    if norm_tab in _SCOPED_ASSET_TABS:
        if exp_uri:
            exp_core = exp_uri.removeprefix("experiment://")
            return [("catalog.read", exp_uri), _scoped_asset_check(norm_tab, exp_core, asset_subpath)]
        return [("catalog.read", "*")]
    if norm_tab in _EVAL_CATALOG_TABS:
        return [("catalog.read", target)]
    if norm_tab in _EVAL_EVIDENCE_TABS:
        return [("evidence.read", target)]
    return [("run.read", target)]


def resolve_web_route_requirements(
    path: str,  # Request URL path, e.g. "/evaluations/acme/risk/dev/credit/qa/runs/run-1"
    query_params: Mapping[str, str] | None = None,  # Optional request query parameters
    store: QueryableEvidenceStore | None = None,  # Optional read-only evidence store for run lineage lookup
) -> list[tuple[str, str]]:  # Ordered list of (action, canonical_resource) broker checks
    """Map a non-public SPA web path to its required PermissionBroker (action, resource) checks."""
    q = query_params or {}
    clean_path = path.split("?", 1)[0].split("#", 1)[0]
    segs = _canonical_segments(clean_path)
    if not segs:
        return [("dashboard.read", "*")]

    head = segs[0]

    if head == "projects":
        if len(segs) >= 5:
            proj_core = _encode_path(segs[1:5])
            proj_uri = f"project://{proj_core}"
            rest = segs[5:]
            if rest:
                proj_tab: str | None = rest[0].lower()
                proj_subpath = _encode_path(rest[1:])
            else:
                proj_tab, proj_subpath = _split_tab_and_subpath(str(q.get("tab") or ""))
            if proj_tab in _SCOPED_ASSET_TABS:
                return [("catalog.read", proj_uri), _scoped_asset_check(proj_tab, proj_core, proj_subpath)]
            if proj_tab == "apps" and proj_subpath:
                return [("catalog.read", proj_uri), ("catalog.read", f"app://{proj_core}/{proj_subpath}")]
            return [("catalog.read", proj_uri)]
        if len(segs) >= 2:
            return [("catalog.read", f"project://{_encode_path(segs[1:])}")]
        return [("run.read", "*")]

    if head == "apps":
        if len(segs) >= 6:
            proj_uri = f"project://{_encode_path(segs[1:5])}"
            app_uri = f"app://{_encode_path(segs[1:6])}"
            tab = segs[6].lower() if len(segs) >= 7 else str(q.get("tab") or "").strip().lower()
            checks: list[tuple[str, str]] = [
                ("catalog.read", proj_uri),
                ("catalog.read", app_uri),
            ]
            if tab == "runs":
                checks.append(("run.read", proj_uri))
                checks.append(("run.read", app_uri))
            return checks
        if len(segs) >= 2:
            return [("catalog.read", f"app://{_encode_path(segs[1:])}")]
        return [("catalog.read", "*")]

    if head == "profiles":
        if len(segs) >= 2:
            prof_segs = segs[1:]
            if len(prof_segs) >= 2 and prof_segs[-1].lower() == "profile.yaml":
                prof_segs = prof_segs[:-1]
            return [("catalog.read", f"profile://{_encode_path(prof_segs)}")]
        return [("catalog.read", "*")]

    if head == "experiments":
        if len(segs) >= 2 and segs[1] == "compare":
            raw_list = list(q.getlist("uris")) if hasattr(q, "getlist") else [str(q.get("uris") or "")]
            items = [u.strip() for raw_entry in raw_list for u in str(raw_entry).split(",") if u.strip()]
            checks: list[tuple[str, str]] = []
            for item in items:
                core = _canonical_uri_core(item, "experiment://")
                if core:
                    pair = ("run.read", f"experiment://{core}")
                    if pair not in checks:
                        checks.append(pair)
            return checks or [("run.read", "*")]
        if len(segs) >= 6:
            exp_core = _encode_path(segs[1:6])
            exp_uri = f"experiment://{exp_core}"
            rest = segs[6:]
            if rest and rest[0].lower() in _SCOPED_ASSET_TABS:
                return [("run.read", exp_uri), _scoped_asset_check(rest[0].lower(), exp_core, _encode_path(rest[1:]))]
            return [("run.read", exp_uri)]
        if len(segs) >= 2:
            return [("run.read", f"experiment://{_encode_path(segs[1:])}")]
        return [("run.read", "*")]

    if head == "evaluations":
        if len(segs) >= 6:
            org, domain, env = segs[1:4]
            exp_uri = f"experiment://{_encode_path(segs[1:6])}"
            rest = segs[6:]
            if len(rest) >= 2 and rest[0] == "runs":
                return _eval_tab_checks(exp_uri, "runs", rest[1], store, fallback_org_domain_env=(org, domain, env))
            if rest:
                tab: str | None = rest[0].lower()
                subpath = _encode_path(rest[1:])
            else:
                tab, subpath = _split_tab_and_subpath(str(q.get("tab") or ""))
            q_run = str(q.get("run") or "").strip() or None if (tab is None or tab == "runs") else None
            return _eval_tab_checks(
                exp_uri, tab, q_run, store, fallback_org_domain_env=(org, domain, env), asset_subpath=subpath
            )
        raw_exp = str(q.get("experiment") or "").strip()
        exp_uri = None
        fallback_ode: tuple[str, str, str] | None = None
        if raw_exp:
            core = _canonical_uri_core(raw_exp, "experiment://")
            if core:
                exp_uri = f"experiment://{core}"
                parts = core.split("/")
                if len(parts) >= 3:
                    fallback_ode = (parts[0], parts[1], parts[2])
        if len(segs) >= 2:
            tab, subpath = segs[1].lower(), _encode_path(segs[2:])
        else:
            tab, subpath = _split_tab_and_subpath(str(q.get("tab") or ""))
        q_run = str(q.get("run") or "").strip() or None if (tab is None or tab == "runs") else None
        return _eval_tab_checks(exp_uri, tab, q_run, store, fallback_org_domain_env=fallback_ode, asset_subpath=subpath)

    if head == "runs":
        if len(segs) >= 2:
            run_id = segs[1]
            return [("evidence.read", res) for res in _run_resources(run_id, store)]
        return [("run.read", "*")]

    if head == "models":
        if len(segs) >= 2:
            model_segs = segs[1:]
            if len(model_segs) >= 2 and model_segs[-1].lower() == "model.yaml":
                model_segs = model_segs[:-1]
            return [("catalog.read", f"model://{_encode_path(model_segs)}")]
        return [("catalog.read", "*")]

    if head == "agents":
        if len(segs) >= 2:
            if segs[1].lower() == "observed":
                if len(segs) >= 3:
                    return [("run.read", f"agent://{_encode_path(segs[2:])}")]
                return [("run.read", "*")]
            agent_segs = segs[1:]
            if len(agent_segs) >= 2 and agent_segs[-1].lower() == "agent.yaml":
                agent_segs = agent_segs[:-1]
            return [("catalog.read", f"agent://{_encode_path(agent_segs)}")]
        if str(q.get("tab") or "").strip().lower() == "observed":
            return [("run.read", "*")]
        return [("catalog.read", "*")]

    if head == "images":
        if len(segs) >= 2:
            img_segs = segs[1:]
            if len(img_segs) >= 2 and img_segs[-1].lower() == "image.yaml":
                img_segs = img_segs[:-1]
            return [("catalog.read", f"image://{_encode_path(img_segs)}")]
        return [("catalog.read", "*")]

    if head in ("prompts", "skills", "answers"):
        scheme = head[:-1]  # prompt, skill, answer
        if len(segs) >= 2:
            return [("catalog.read", f"{scheme}://{_encode_path(segs[1:])}")]
        return [("catalog.read", "*")]

    if head == "data":
        if len(segs) >= 2:
            scheme = segs[1]
            is_rooted = str(q.get("root") or "") == "1"
            prefix = f"{scheme}:///" if is_rooted else f"{scheme}://"
            if len(segs) >= 3:
                return [("catalog.read", f"{prefix}{_encode_path(segs[2:])}")]
            return [("catalog.read", prefix)]
        return [("catalog.read", "*")]

    if head == "waits":
        if len(segs) >= 2:
            return [("run.read", _encode_seg(segs[1]))]
        return [("run.read", "*")]

    if head == "audit":
        return [("evidence.read", "*")]

    if head == "systems":
        return [("admin.config", "*")]

    return [("dashboard.read", "*")]


def verify_web_route_coverage() -> None:
    """Startup check confirming every declared SPA route prefix has an explicit broker mapping."""
    for prefix in DECLARED_SPA_PREFIXES:
        path = "/" if not prefix else f"/{prefix}"
        reqs = resolve_web_route_requirements(path)
        if not reqs or not all(a and r for a, r in reqs):  # pragma: no cover - defensive invariant
            raise ConfigError(f"SPA route prefix {path!r} has no PermissionBroker mapping")
        if prefix and reqs == [("dashboard.read", "*")]:  # pragma: no cover - catches unmapped prefixes
            raise ConfigError(f"SPA route prefix {path!r} fell through to the default dashboard.read fallback")


def _access_denied_html(grant_id: str, policy: str) -> str:
    """Render a minimal Access Denied HTML page with grant_id and policy (no existence leak)."""
    gid = html.escape(grant_id)
    pol = html.escape(policy)
    return (
        "<!doctype html>"
        '<html lang="en"><head><meta charset="utf-8"><title>403 Access Denied — MahaCata</title>'
        "<style>body{font-family:system-ui,sans-serif;max-width:34rem;margin:4rem auto;padding:1.5rem;"
        "color:#1f2937;background:#f9fafb}code{background:#e5e7eb;padding:.15rem .35rem;border-radius:4px}</style>"
        "</head><body>"
        "<h1>Access Denied</h1>"
        "<p>You do not have permission to view this page.</p>"
        f"<p>Grant ID: <code>{gid}</code><br>Policy: <code>{pol}</code></p>"
        '<p><a href="/">Return to Dashboard</a></p>'
        "</body></html>"
    )


async def guard_web_request(
    request: Request,  # Incoming FastAPI SPA page request
) -> Response | None:  # Redirect/401/403 denial response, or None when allowed
    """Authenticate and broker-check one SPA web request; return None when permitted."""
    segs = request_canonical_segments(request)
    if any("\x00" in seg for seg in segs):
        return JSONResponse(status_code=404, content={"detail": "not found"})
    norm_path = "/" + _encode_path(segs) if segs else "/"
    if norm_path in PUBLIC_WEB_PATHS:
        return None

    principal = await request.app.state.auth_provider.resolve_request(request)
    if principal is None:
        if _accepts_html(request):
            raw_next = norm_path + (f"?{request.url.query}" if request.url.query else "")
            return RedirectResponse(url=f"/login?next={quote(raw_next, safe='')}", status_code=302)
        return JSONResponse(status_code=401, content={"detail": "authentication required"})

    broker: PermissionBroker = request.app.state.broker
    store: QueryableEvidenceStore | None = getattr(request.app.state, "evidence_store", None)
    checks = resolve_web_route_requirements(norm_path, request.query_params, store)
    for action, resource in checks:
        grant = broker.decide_action(ActionRequest(principal=principal, action=action, resource=resource))
        if grant.decision != "grant":
            if _accepts_html(request):
                return HTMLResponse(content=_access_denied_html(grant.id, grant.policy), status_code=403)
            return JSONResponse(
                status_code=403,
                content={"detail": grant.reason, "grant_id": grant.id, "policy": grant.policy},
            )
    return None
