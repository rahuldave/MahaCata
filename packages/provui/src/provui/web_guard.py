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

from provevi import SqliteStore

from .broker import ActionRequest, PermissionBroker
from .errors import ConfigError

__all__ = [
    "DECLARED_SPA_PREFIXES",
    "PUBLIC_WEB_PATHS",
    "guard_web_request",
    "resolve_web_route_requirements",
    "verify_web_route_coverage",
]

#: Public SPA paths that bypass authentication (plus /assets/* and /healthz).
PUBLIC_WEB_PATHS: frozenset[str] = frozenset({"/login", "/healthz"})

#: Every top-level SPA route prefix declared in ui-spec.md, verified at startup.
DECLARED_SPA_PREFIXES: tuple[str, ...] = (
    "",
    "apps",
    "experiments",
    "evaluations",
    "models",
    "agents",
    "prompts",
    "skills",
    "answers",
    "data",
    "runs",
    "audit",
    "systems",
)

_EVAL_CATALOG_TABS = frozenset({"config", "prompts", "answers", "skills"})
_EVAL_EVIDENCE_TABS = frozenset({"judges", "arena", "assessments", "pairwise"})


def _accepts_html(request: Request) -> bool:
    """Return True when the client Accept header requests HTML."""
    accept = request.headers.get("accept", "")
    return "text/html" in accept.lower()


def _strip_selector(text: str) -> str:
    """Strip any ?at= query selector or #fragment from a URI string."""
    return text.split("?", 1)[0].split("#", 1)[0].rstrip("/")


def _run_resources(
    run_id: str, store: SqliteStore | None, *, fallback_org_domain_env: tuple[str, str, str] | None = None
) -> list[str]:
    """Build canonical run://{org}/{domain}/{env}/{run_id} plus Phase 3-5B aliases and owning exp/app."""
    out: list[str] = []

    def _add(res: str) -> None:
        """Append one non-empty resource string without duplicates."""
        if res and res not in out:
            out.append(res)

    row: dict[str, Any] | None = None
    if store is not None:
        try:
            row = store.run(run_id)
        except Exception:  # pragma: no cover - defensive SQLite fallback
            row = None

    if row is not None and row.get("org") and row.get("domain") and row.get("env"):
        _add(f"run://{row['org']}/{row['domain']}/{row['env']}/{run_id}")
    elif fallback_org_domain_env is not None:
        org, domain, env = fallback_org_domain_env
        _add(f"run://{org}/{domain}/{env}/{run_id}")

    _add(f"run://{run_id}")
    _add(run_id)

    if row is not None:
        exp_id = row.get("experiment_id")
        if isinstance(exp_id, str) and exp_id.strip():
            _add(f"experiment://{exp_id.strip().lstrip('/')}")
        app_uri = row.get("app_uri")
        if isinstance(app_uri, str) and app_uri.strip():
            _add(_strip_selector(app_uri.strip()))
    return out


def _canonical_segments(path: str) -> list[str]:
    """Percent-decode path segments and resolve '.' / '..' dot segments cleanly."""
    stack: list[str] = []
    for raw_seg in path.split("/"):
        if not raw_seg:
            continue
        decoded = unquote(raw_seg)
        for part in decoded.split("/"):
            if not part or part == ".":
                continue
            if part == "..":
                if stack:
                    stack.pop()
            else:
                stack.append(part)
    return stack


def _canonical_uri_core(raw: str, scheme_prefix: str) -> str:
    """Strip selectors, percent-decode, and resolve dot segments on a query-param URI."""
    base = _strip_selector(raw.strip())
    if base.startswith(scheme_prefix):
        base = base[len(scheme_prefix) :]
    segs = _canonical_segments(base)
    return "/".join(segs)


def _eval_tab_checks(
    exp_uri: str | None,
    tab: str | None,
    run_id: str | None,
    store: SqliteStore | None,
    fallback_org_domain_env: tuple[str, str, str] | None = None,
) -> list[tuple[str, str]]:
    """Build broker requirements for an evaluation experiment/tab/run combination."""
    if run_id:
        out: list[tuple[str, str]] = []
        if exp_uri:
            out.append(("evidence.read", exp_uri))
        for res in _run_resources(run_id, store, fallback_org_domain_env=fallback_org_domain_env):
            pair = ("evidence.read", res)
            if pair not in out:
                out.append(pair)
        return out
    target = exp_uri or "*"
    norm_tab = tab.strip().lower() if isinstance(tab, str) and tab.strip() else None
    if norm_tab in _EVAL_CATALOG_TABS:
        return [("catalog.read", target)]
    if norm_tab in _EVAL_EVIDENCE_TABS:
        return [("evidence.read", target)]
    return [("run.read", target)]


def resolve_web_route_requirements(
    path: str,  # Request URL path, e.g. "/evaluations/acme/risk/dev/credit/qa/runs/run-1"
    query_params: Mapping[str, str] | None = None,  # Optional request query parameters
    store: SqliteStore | None = None,  # Optional read-only evidence store for run lineage lookup
) -> list[tuple[str, str]]:  # Ordered list of (action, canonical_resource) broker checks
    """Map a non-public SPA web path to its required PermissionBroker (action, resource) checks."""
    q = query_params or {}
    segs = _canonical_segments(path)
    if not segs:
        return [("dashboard.read", "*")]

    head = segs[0]

    if head == "apps":
        if len(segs) >= 5:
            org, team, env, name = segs[1:5]
            return [("catalog.read", f"app://{org}/{team}/{env}/{name}")]
        return [("run.read", "*")]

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
            org, team, env, project, name = segs[1:6]
            return [("run.read", f"experiment://{org}/{team}/{env}/{project}/{name}")]
        return [("run.read", "*")]

    if head == "evaluations":
        if len(segs) >= 6:
            org, team, env, project, name = segs[1:6]
            exp_uri = f"experiment://{org}/{team}/{env}/{project}/{name}"
            rest = segs[6:]
            if len(rest) >= 2 and rest[0] == "runs":
                return _eval_tab_checks(exp_uri, "runs", rest[1], store, fallback_org_domain_env=(org, team, env))
            tab = rest[0] if rest else (str(q.get("tab") or "").strip() or None)
            q_run = str(q.get("run") or "").strip() or None
            return _eval_tab_checks(exp_uri, tab, q_run, store, fallback_org_domain_env=(org, team, env))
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
        q_run = str(q.get("run") or "").strip() or None
        tab = segs[1] if len(segs) >= 2 else (str(q.get("tab") or "").strip() or None)
        return _eval_tab_checks(exp_uri, tab, q_run, store, fallback_org_domain_env=fallback_ode)

    if head == "runs":
        if len(segs) >= 2:
            run_id = segs[1]
            return [("evidence.read", res) for res in _run_resources(run_id, store)]
        return [("run.read", "*")]

    if head == "models":
        if len(segs) >= 6:
            org, domain, env, provider, name = segs[1:6]
            return [("catalog.read", f"model://{org}/{domain}/{env}/{provider}/{name}")]
        return [("catalog.read", "*")]

    if head == "agents":
        if len(segs) >= 5:
            org, domain, env, name = segs[1:5]
            return [("catalog.read", f"agent://{org}/{domain}/{env}/{name}")]
        return [("catalog.read", "*")]

    if head in ("prompts", "skills", "answers"):
        scheme = head[:-1]  # prompt, skill, answer
        if len(segs) >= 5:
            org, domain, env = segs[1:4]
            tail = "/".join(segs[4:])
            return [("catalog.read", f"{scheme}://{org}/{domain}/{env}/{tail}")]
        return [("catalog.read", "*")]

    if head == "data":
        if len(segs) >= 3:
            scheme = segs[1]
            tail = "/".join(segs[2:])
            return [("catalog.read", _strip_selector(f"{scheme}://{tail}"))]
        return [("catalog.read", "*")]

    if head == "audit":
        return [("evidence.read", "*")]

    if head == "systems":
        return [("admin.config", "*")]

    return [("dashboard.read", "*")]


def verify_web_route_coverage() -> None:
    """Startup check confirming every declared SPA route prefix has a broker mapping."""
    for prefix in DECLARED_SPA_PREFIXES:
        path = "/" if not prefix else f"/{prefix}"
        reqs = resolve_web_route_requirements(path)
        if not reqs or not all(a and r for a, r in reqs):  # pragma: no cover - defensive invariant
            raise ConfigError(f"SPA route prefix {path!r} has no PermissionBroker mapping")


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
    raw_path = request.url.path or "/"
    segs = _canonical_segments(raw_path)
    norm_path = "/" + "/".join(segs) if segs else "/"
    if norm_path in PUBLIC_WEB_PATHS:
        return None

    principal = await request.app.state.auth_provider.resolve_request(request)
    if principal is None:
        if _accepts_html(request):
            raw_next = norm_path + (f"?{request.url.query}" if request.url.query else "")
            return RedirectResponse(url=f"/login?next={quote(raw_next, safe='')}", status_code=302)
        return JSONResponse(status_code=401, content={"detail": "authentication required"})

    broker: PermissionBroker = request.app.state.broker
    store: SqliteStore | None = getattr(request.app.state, "evidence_store", None)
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
