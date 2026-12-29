"""FastAPI route guard decorator, dependencies and startup coverage verification."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.routing import APIRoute, iter_route_contexts
from starlette.routing import Host, Mount, Route, WebSocketRoute

from provrun.access import Grant

from .auth import AuthProvider
from .broker import ActionRequest, PermissionBroker
from .errors import AccessForbiddenError, RouteGuardError
from .identity import Principal

__all__ = [
    "GuardedAPIRoute",
    "RequireSpec",
    "WorkerTokenAPIRoute",
    "api_router",
    "current_grant",
    "current_principal",
    "current_worker_execution_id",
    "from_literal",
    "from_path",
    "from_query",
    "internal_worker_router",
    "require",
    "require_worker_token",
    "scope_from_query",
    "verify_route_guards",
]

_F = TypeVar("_F", bound=Callable[..., Any])
_AUDIT_LOGGER = logging.getLogger("provui.audit")
_API_PREFIX = "/api/v1"
_INTERNAL_EXECUTIONS_PREFIX = "/api/v1/internal/executions"
_EXEC_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")


@dataclass(frozen=True)
class RequireSpec:
    """Authorization metadata attached to a route handler by @require."""

    action: str  # Action name sent to PermissionBroker.decide_action
    resource: str | Callable[[Request], str]  # Static resource string or extractor taking Request
    mode: str | None = None  # Optional provrun access mode
    scope: Callable[[Request], dict[str, str]] | None = None  # Optional scope extractor


def from_query(
    name: str,  # Query parameter name to read from the request
    default: str = "*",  # Fallback value when the parameter is missing
) -> Callable[[Request], str]:  # Extractor callable taking a Request
    """Build a resource extractor reading one query parameter."""

    def _extract(request: Request) -> str:
        """Read the configured query parameter or return the default."""
        return request.query_params.get(name) or default

    return _extract


def from_path(
    name: str,  # Path parameter name to read from the request
) -> Callable[[Request], str]:  # Extractor callable taking a Request
    """Build a resource extractor reading one path parameter."""

    def _extract(request: Request) -> str:
        """Read the configured path parameter from request.path_params."""
        return str(request.path_params.get(name, "*"))

    return _extract


def from_literal(
    value: str,  # Constant resource identifier
) -> Callable[[Request], str]:  # Extractor callable returning value
    """Build a resource extractor returning a constant resource string."""

    def _extract(_request: Request) -> str:
        """Return the configured literal resource value."""
        return value

    return _extract


def scope_from_query(
    *keys: str,  # Query parameter names to extract when present
) -> Callable[[Request], dict[str, str]]:  # Extractor returning a non-empty scope mapping
    """Build a scope extractor copying present query parameters into a dict."""
    names = keys or ("org", "domain", "project", "env")

    def _extract(request: Request) -> dict[str, str]:
        """Collect non-empty scope fields from request.query_params."""
        return {k: v for k in names if (v := request.query_params.get(k))}

    return _extract


def require(
    action: str,  # Action name evaluated by the PermissionBroker
    *,
    resource: str | Callable[[Request], str] = "*",  # Resource string or extractor callable
    mode: str | None = None,  # Optional provrun access mode
    scope: Callable[[Request], dict[str, str]] | None = None,  # Optional scope extractor
) -> Callable[[_F], _F]:  # Decorator attaching RequireSpec without altering the signature
    """Protect a FastAPI route handler with authentication and broker checks.

    Attach this decorator to routes registered on ``api_router()`` or a router
    using ``GuardedAPIRoute``. The guard runs before endpoint dependencies and
    stores the resolved ``Principal`` and ``Grant`` on ``request.state``.
    """
    spec = RequireSpec(action=action, resource=resource, mode=mode, scope=scope)

    def _decorate(func: _F) -> _F:
        """Attach the RequireSpec metadata to the endpoint function."""
        if getattr(func, "_provui_worker_token_auth", False):
            raise RouteGuardError("@require and @require_worker_token cannot be combined on one handler")
        setattr(func, "_provui_require", spec)
        return func

    return _decorate


def require_worker_token(
    func: _F,  # FastAPI route handler mounted under /api/v1/internal/executions/
) -> _F:  # Original handler tagged with _provui_worker_token_auth=True
    """Protect an internal control-plane route with per-execution shim bearer token auth."""
    if getattr(func, "_provui_require", None) is not None:
        raise RouteGuardError("@require_worker_token and @require cannot be combined on one handler")
    setattr(func, "_provui_worker_token_auth", True)
    return func


def _make_worker_token_dependency() -> Callable[[Request], Any]:
    """Create the FastAPI dependency enforcing per-execution shim bearer tokens without cookies or CORS."""

    async def _enforce_worker_token(request: Request) -> None:
        """Reject browser Origin/Sec-Fetch/Cookie headers and bad `execution_id` values, and check the Bearer token."""
        if request.headers.get("origin") is not None:
            raise HTTPException(status_code=403, detail="cross-origin requests are not allowed on internal routes")
        if request.headers.get("cookie") is not None:
            raise HTTPException(status_code=403, detail="session cookies are not accepted on internal worker routes")
        if any(k.lower().startswith("sec-fetch-") for k in request.headers.keys()):
            raise HTTPException(
                status_code=403, detail="browser fetch metadata headers are forbidden on internal routes"
            )
        auth_headers = request.headers.getlist("authorization")
        if len(auth_headers) != 1:
            raise HTTPException(status_code=401, detail="worker bearer token required")
        raw_auth = auth_headers[0].strip()
        scheme, sep, tok = raw_auth.partition(" ")
        token = tok.strip()
        if not sep or scheme.lower() != "bearer" or not token:
            raise HTTPException(status_code=401, detail="invalid worker bearer token")
        exec_id = str(request.path_params.get("execution_id") or "")
        if not _EXEC_ID_RE.fullmatch(exec_id) or ".." in exec_id:
            raise HTTPException(status_code=400, detail="invalid execution_id")
        sup = getattr(request.app.state, "job_supervisor", None)
        store = sup.execution_store if sup is not None else getattr(request.app.state, "execution_store", None)
        if store is None:
            raise HTTPException(status_code=503, detail="execution store is not configured")
        auth_fn = getattr(store, "authenticate_worker_token", None)
        if callable(auth_fn):
            verdict = await asyncio.to_thread(auth_fn, exec_id, token)
        else:
            verify_fn = getattr(store, "verify_worker_token", None)
            verdict = (
                "ok" if callable(verify_fn) and await asyncio.to_thread(verify_fn, exec_id, token) else "unauthorized"
            )
        if verdict == "forbidden":
            raise HTTPException(status_code=403, detail="worker token is not authorized for this execution")
        if verdict != "ok":
            raise HTTPException(status_code=401, detail="invalid worker token")
        request.state.worker_execution_id = exec_id

    return _enforce_worker_token


class WorkerTokenAPIRoute(APIRoute):
    """FastAPI APIRoute subclass that enforces @require_worker_token on internal execution routes."""

    def __init__(
        self,
        path: str,  # URL path template for the internal worker route
        endpoint: Callable[..., Any],  # Route handler function
        *,
        dependencies: list[Any] | None = None,  # Optional existing route dependencies
        **kwargs: Any,  # Remaining APIRoute keyword arguments
    ):
        has_worker_auth = bool(getattr(endpoint, "_provui_worker_token_auth", False))
        has_user_require = getattr(endpoint, "_provui_require", None) is not None
        merged = list(dependencies or ())
        self._provui_worker_token_active = has_worker_auth and not has_user_require
        if self._provui_worker_token_active:
            merged.insert(0, Depends(_make_worker_token_dependency()))
        super().__init__(path, endpoint, dependencies=merged, **kwargs)


def internal_worker_router(
    *,
    prefix: str = _INTERNAL_EXECUTIONS_PREFIX,  # URL prefix under /api/v1/internal/executions
    tags: list[str] | None = None,  # OpenAPI tag list
) -> APIRouter:  # APIRouter configured with WorkerTokenAPIRoute
    """Create an APIRouter enforcing @require_worker_token on internal execution routes."""
    return APIRouter(prefix=prefix, tags=tags, route_class=WorkerTokenAPIRoute)


def current_worker_execution_id(
    request: Request,  # Incoming HTTP request after the worker token guard ran
) -> str:  # Authenticated execution_id stored on request.state
    """FastAPI dependency returning the authenticated worker execution_id for internal routes."""
    exec_id = getattr(request.state, "worker_execution_id", None)
    if not isinstance(exec_id, str) or not exec_id:
        raise HTTPException(status_code=401, detail="worker authentication required")
    return exec_id


def _make_guard_dependency(spec: RequireSpec) -> Callable[[Request], Any]:
    """Create the FastAPI dependency enforcing auth and broker decisions for spec."""

    async def _enforce(request: Request) -> None:
        """Resolve the principal, evaluate the broker and store both on request.state."""
        auth_provider: AuthProvider = request.app.state.auth_provider
        broker: PermissionBroker = request.app.state.broker
        principal = await auth_provider.resolve_request(request)
        if principal is None:
            raise HTTPException(status_code=401, detail="authentication required")
        request.state.principal = principal
        raw_resource = spec.resource(request) if callable(spec.resource) else spec.resource
        resource_val = await raw_resource if inspect.isawaitable(raw_resource) else raw_resource
        scope_val = spec.scope(request) if spec.scope is not None else {}
        grant = broker.decide_action(
            ActionRequest(
                principal=principal,
                action=spec.action,
                resource=resource_val,
                mode=spec.mode,
                scope=scope_val,
            )
        )
        if not grant.granted:
            _AUDIT_LOGGER.warning(
                json.dumps(
                    {
                        "event": "permission_denied",
                        "principal": principal.id,
                        "action": spec.action,
                        "resource": resource_val,
                        "grant_id": grant.id,
                        "policy": grant.policy,
                        "reason": grant.reason,
                    },
                    sort_keys=True,
                )
            )
            raise AccessForbiddenError(grant)
        request.state.grant = grant

    return _enforce


class GuardedAPIRoute(APIRoute):
    """FastAPI APIRoute subclass that prepends the @require guard dependency."""

    def __init__(
        self,
        path: str,  # URL path template for the route
        endpoint: Callable[..., Any],  # Route handler function
        *,
        dependencies: list[Any] | None = None,  # Optional existing route dependencies
        **kwargs: Any,  # Remaining APIRoute keyword arguments
    ):
        spec: RequireSpec | None = getattr(endpoint, "_provui_require", None)
        merged = list(dependencies or ())
        self._provui_guard_active = spec is not None
        if spec is not None:
            merged.insert(0, Depends(_make_guard_dependency(spec)))
        super().__init__(path, endpoint, dependencies=merged, **kwargs)


def api_router(
    *,
    prefix: str = _API_PREFIX,  # URL prefix for guarded API routes
    tags: list[str] | None = None,  # OpenAPI tag list
) -> APIRouter:  # APIRouter configured with GuardedAPIRoute
    """Create an APIRouter whose routes enforce @require before handler dependencies."""
    return APIRouter(prefix=prefix, tags=tags, route_class=GuardedAPIRoute)


def current_principal(
    request: Request,  # Incoming HTTP request after the route guard ran
) -> Principal:  # Signed-in Principal stored on request.state
    """FastAPI dependency returning the authenticated Principal for the request."""
    principal = getattr(request.state, "principal", None)
    if principal is None:
        raise HTTPException(status_code=401, detail="authentication required")
    return principal


def current_grant(
    request: Request,  # Incoming HTTP request after the route guard ran
) -> Grant:  # Approved Grant stored on request.state
    """FastAPI dependency returning the broker Grant for the current route."""
    grant = getattr(request.state, "grant", None)
    if grant is None:
        raise HTTPException(status_code=403, detail="no broker grant on request")
    return grant


def _template_can_match_api(path: str, *, is_mount: bool = False) -> bool:
    """Return True when a route or mount path template can match any /api/v1 path."""
    segs = [seg for seg in path.strip("/").split("/") if seg]
    if is_mount and not segs:
        return True
    target = ("api", "v1")
    for idx, seg in enumerate(segs):
        if ":path}" in seg:
            return True
        if idx < len(target) and "{" not in seg and seg != target[idx]:
            return False
        if idx >= len(target):
            break
    return len(segs) >= len(target) or is_mount


def _check_low_priority_routes(app: FastAPI, unprotected: list[str]) -> None:
    """Reject FastAPI frontend low-priority routes that overlap /api/v1."""
    iter_low = getattr(app.router, "_iter_low_priority_routes", None)
    if not callable(iter_low):
        return  # pragma: no cover
    for entry in iter_low():
        prefix = getattr(entry, "frontend_prefix", "") or ""
        group = getattr(entry, "original_route", entry)
        for fe_route in getattr(group, "routes", ()):
            fe_path = getattr(fe_route, "path", "") or ""
            full_path = f"{prefix.rstrip('/')}/{fe_path.lstrip('/')}" if prefix else fe_path
            if _template_can_match_api(full_path, is_mount=True):
                unprotected.append(f"FRONTEND {full_path or '/'}")


def _is_internal_executions_path(path: str) -> bool:
    """Return True only when a route template sits strictly under /api/v1/internal/executions/{execution_id}."""
    segs = [seg for seg in path.strip("/").split("/") if seg]
    if len(segs) < 5:
        return False
    if tuple(segs[:4]) != ("api", "v1", "internal", "executions"):
        return False
    if segs[4] != "{execution_id}":
        return False
    return all(":path}" not in seg for seg in segs)


def verify_route_guards(
    app: FastAPI,  # FastAPI application to inspect
) -> None:  # Nothing; raises RouteGuardError on any unprotected /api/v1 route
    """Fail startup if any registered route under /api/v1 lacks an active @require or @require_worker_token guard."""
    unprotected: list[str] = []
    spa_fallback = getattr(app.state, "spa_fallback_endpoint", None)
    for ctx in iter_route_contexts(app.routes):
        route = ctx.route
        path = ctx.path or ""
        if isinstance(route, Host):
            unprotected.append(f"HOST {route.host}")
            continue
        if isinstance(route, Mount):
            if _template_can_match_api(path, is_mount=True):
                unprotected.append(f"MOUNT {path or '/'}")
            continue
        if isinstance(route, WebSocketRoute):
            if _template_can_match_api(path):
                unprotected.append(f"WS {path}")
            continue
        if not isinstance(route, Route) or not _template_can_match_api(path):
            continue
        if spa_fallback is not None and route.endpoint is spa_fallback:
            continue
        has_spec = getattr(route.endpoint, "_provui_require", None) is not None
        has_worker_auth = getattr(route.endpoint, "_provui_worker_token_auth", False) is True
        if has_worker_auth:
            worker_ok = (
                not has_spec
                and _is_internal_executions_path(path)
                and isinstance(route, WorkerTokenAPIRoute)
                and getattr(route, "_provui_worker_token_active", False)
            )
            if not worker_ok:
                methods = ",".join(sorted(route.methods or ()))
                unprotected.append(f"{methods} {path}")
            continue
        guard_active = isinstance(route, GuardedAPIRoute) and getattr(route, "_provui_guard_active", False)
        if not has_spec or not guard_active:
            methods = ",".join(sorted(route.methods or ()))
            unprotected.append(f"{methods} {path}")
    _check_low_priority_routes(app, unprotected)
    if unprotected:
        joined = ", ".join(sorted(unprotected))
        raise RouteGuardError(f"unprotected /api/v1 route(s) without @require on GuardedAPIRoute: {joined}")
