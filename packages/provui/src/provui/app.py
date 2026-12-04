"""FastAPI application factory, configuration and Phase 1 core endpoints."""

from __future__ import annotations

import os
from collections.abc import Iterable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse

from provrun.access import Grant

from .auth import AuthProvider, PasswordFileAuthProvider
from .broker import AllowAllBroker, PermissionBroker
from .errors import AccessForbiddenError, ConfigError
from .guard import (
    api_router,
    current_grant,
    current_principal,
    from_path,
    require,
    verify_route_guards,
)
from .identity import ROLES, Principal
from .tours import get_tour, list_tours

__all__ = ["AppConfig", "create_app", "create_app_from_env"]

_ROLE_DESCRIPTIONS: dict[str, dict[str, object]] = {
    "researcher": {
        "title": "Researcher",
        "focus": "Experiments, version diffs, active runs, pinned inputs and token metrics.",
        "sections": ["dashboard", "runs", "evidence", "catalog", "tours"],
    },
    "user": {
        "title": "User",
        "focus": "Ready-to-run agents, simple run launcher, recent answers and cited inputs.",
        "sections": ["dashboard", "runs", "evidence", "tours"],
    },
    "systems": {
        "title": "Systems",
        "focus": "Configured stores, cache stats, active jobs, telemetry routes and library versions.",
        "sections": ["dashboard", "catalog", "governance", "runs", "tours"],
    },
    "compliance": {
        "title": "Compliance",
        "focus": "Verification health, tamper alerts, access grants and denials, and reverse lineage.",
        "sections": ["dashboard", "evidence", "catalog", "governance"],
    },
    "executive": {
        "title": "Executive",
        "focus": "Cross-project run counts, completion and verification rates, and usage rollups.",
        "sections": ["dashboard", "runs"],
    },
}

_RESERVED_PREFIXES = ("api", "auth", "healthz", "docs", "redoc", "openapi.json")


@dataclass(frozen=True)
class AppConfig:
    """Server settings read from environment variables or passed directly."""

    users_file: Path  # Path to the server-side YAML or JSON password file
    session_secret: str  # Secret key signing session cookies and bearer tokens
    auth_mode: str = "password_file"  # Auth backend name ("password_file" in Phase 1)
    session_ttl_seconds: int = 12 * 3600  # Lifetime of session cookies and bearer tokens
    secure_cookie: bool = False  # Set True behind HTTPS
    frontend_dist: Path | None = None  # Optional built frontend dist folder
    host: str = "127.0.0.1"  # Default bind host for provu serve
    port: int = 8000  # Default bind port for provu serve

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None,  # Environment mapping; None reads os.environ
    ) -> AppConfig:  # Validated AppConfig instance
        """Build an AppConfig from PROVUI_* environment variables."""
        env = os.environ if environ is None else environ
        auth_mode = env.get("PROVUI_AUTH_MODE", "password_file").strip() or "password_file"
        if auth_mode != "password_file":
            raise ConfigError(f"unsupported PROVUI_AUTH_MODE {auth_mode!r}; supported: password_file")
        users_raw = env.get("PROVUI_USERS_FILE", "").strip()
        if not users_raw:
            raise ConfigError("PROVUI_USERS_FILE is required when starting provui")
        secret = env.get("PROVUI_SESSION_SECRET", "")
        if not secret:
            raise ConfigError("PROVUI_SESSION_SECRET is required when starting provui")
        ttl_raw = env.get("PROVUI_SESSION_TTL_SECONDS", str(12 * 3600)).strip()
        try:
            ttl = int(ttl_raw)
        except ValueError as exc:
            raise ConfigError(f"PROVUI_SESSION_TTL_SECONDS must be an integer, got {ttl_raw!r}") from exc
        if ttl < 60:
            raise ConfigError("PROVUI_SESSION_TTL_SECONDS must be at least 60")
        port_raw = env.get("PROVUI_PORT", "8000").strip()
        try:
            port = int(port_raw)
        except ValueError as exc:
            raise ConfigError(f"PROVUI_PORT must be an integer, got {port_raw!r}") from exc
        secure = env.get("PROVUI_SECURE_COOKIE", "").strip().lower() in {"1", "true", "yes"}
        dist_raw = env.get("PROVUI_FRONTEND_DIST", "").strip()
        return cls(
            users_file=Path(users_raw),
            session_secret=secret,
            auth_mode=auth_mode,
            session_ttl_seconds=ttl,
            secure_cookie=secure,
            frontend_dist=Path(dist_raw) if dist_raw else None,
            host=env.get("PROVUI_HOST", "127.0.0.1").strip() or "127.0.0.1",
            port=port,
        )


def _core_api_router() -> APIRouter:
    """Build the guarded Phase 1 /api/v1 router."""
    router = api_router(tags=["core"])

    @router.get("/system/health")
    @require("policy.read", resource="system")
    async def system_health(
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, object]:
        """Return authenticated server status, active providers and grant metadata."""
        return {
            "status": "ok",
            "phase": 1,
            "auth_provider": request.app.state.auth_provider.name,
            "broker": request.app.state.broker.name,
            "principal": principal.as_dict(),
            "grant": {"id": grant.id, "policy": grant.policy, "decision": grant.decision},
        }

    @router.get("/dashboard/{role}")
    @require("dashboard.read", resource=from_path("role"))
    async def role_dashboard(
        role: str,
        request: Request,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, object]:
        """Return stakeholder view metadata and Phase 1 status for one role."""
        if role not in ROLES:
            raise HTTPException(status_code=404, detail=f"unknown stakeholder role {role!r}")
        meta = _ROLE_DESCRIPTIONS[role]
        return {
            "role": role,
            "title": meta["title"],
            "focus": meta["focus"],
            "sections": meta["sections"],
            "available_roles": list(ROLES),
            "principal": principal.as_dict(),
            "broker_policy": grant.policy,
            "grant_id": grant.id,
            "phase": 1,
            "tours_count": len(list_tours()),
            "auth_provider": request.app.state.auth_provider.name,
        }

    @router.get("/tours")
    @require("tour.read", resource="*")
    async def tours_index(
        grant: Grant = Depends(current_grant),
    ) -> dict[str, object]:
        """List the allowlisted MahaCata tutorials and tours."""
        return {
            "tours": [entry.as_dict() for entry in list_tours()],
            "execution_enabled": False,
            "execution_note": "Interactive out-of-process tour execution arrives with the Phase 3 job queue.",
            "grant_id": grant.id,
        }

    @router.get("/tours/{tour_id}")
    @require("tour.read", resource=from_path("tour_id"))
    async def tour_detail(
        tour_id: str,
        grant: Grant = Depends(current_grant),
    ) -> dict[str, object]:
        """Return details for one allowlisted tutorial or tour."""
        entry = get_tour(tour_id)
        if entry is None:
            raise HTTPException(status_code=404, detail=f"unknown tour {tour_id!r}")
        return {
            "tour": entry.as_dict(),
            "execution_enabled": False,
            "grant_id": grant.id,
        }

    return router


def _mount_frontend(app: FastAPI, frontend_dist: Path) -> None:
    """Serve built SPA assets from frontend_dist without shadowing API routes."""
    dist_root = frontend_dist.resolve()
    index_file = dist_root / "index.html"
    if not index_file.is_file():
        return

    @app.get("/", include_in_schema=False)
    async def spa_root() -> FileResponse:
        """Serve the frontend SPA entry point."""
        return FileResponse(index_file)

    async def spa_fallback(full_path: str) -> FileResponse:
        """Serve a safe static asset under frontend_dist or fall back to index.html."""
        if "\x00" in full_path:
            raise HTTPException(status_code=404, detail="not found")
        trimmed = full_path.lstrip("/")
        head = trimmed.split("/", 1)[0]
        if head in _RESERVED_PREFIXES:
            raise HTTPException(status_code=404, detail="not found")
        candidate = (dist_root / trimmed).resolve()
        if candidate.is_relative_to(dist_root) and candidate.is_file():
            return FileResponse(candidate)
        return FileResponse(index_file)

    setattr(spa_fallback, "_provui_spa_fallback", True)
    app.add_api_route("/{full_path:path}", spa_fallback, methods=["GET"], include_in_schema=False)


def create_app(
    *,
    auth_provider: AuthProvider,  # AuthProvider authenticating requests and login routes
    broker: PermissionBroker | None = None,  # PermissionBroker; None uses AllowAllBroker
    frontend_dist: Path | None = None,  # Optional built frontend dist folder
    extra_routers: Iterable[APIRouter] = (),  # Optional additional routers to register
) -> FastAPI:  # Configured FastAPI application with verified /api/v1 route guards
    """Create the provui FastAPI application and verify all /api/v1 route guards."""

    @asynccontextmanager
    async def _lifespan(application: FastAPI):
        """Verify route guards when the ASGI server starts."""
        verify_route_guards(application)
        yield

    app = FastAPI(title="MahaCata UI", version="0.1.0", lifespan=_lifespan)
    app.state.auth_provider = auth_provider
    app.state.broker = broker or AllowAllBroker()

    @app.exception_handler(AccessForbiddenError)
    async def _forbidden_handler(_request: Request, exc: AccessForbiddenError) -> JSONResponse:
        """Return the documented 403 payload with reason, grant_id and policy."""
        return JSONResponse(
            status_code=403,
            content={"detail": exc.grant.reason, "grant_id": exc.grant.id, "policy": exc.grant.policy},
        )

    @app.get("/healthz", tags=["health"])
    async def healthz() -> dict[str, str]:
        """Return an unauthenticated liveness check outside /api/v1."""
        return {"status": "ok"}

    app.include_router(auth_provider.login_routes())
    app.include_router(_core_api_router())
    for extra in extra_routers:
        app.include_router(extra)

    verify_route_guards(app)
    if frontend_dist is not None:
        _mount_frontend(app, frontend_dist)
    return app


def create_app_from_env(
    environ: Mapping[str, str] | None = None,  # Environment mapping; None reads os.environ
) -> FastAPI:  # Configured FastAPI application built from PROVUI_* variables
    """Create the provui FastAPI application from PROVUI_* environment variables."""
    cfg = AppConfig.from_env(environ)
    provider = PasswordFileAuthProvider(
        users_file=cfg.users_file,
        session_secret=cfg.session_secret,
        session_ttl=timedelta(seconds=cfg.session_ttl_seconds),
        secure_cookie=cfg.secure_cookie,
    )
    return create_app(auth_provider=provider, frontend_dist=cfg.frontend_dist)
