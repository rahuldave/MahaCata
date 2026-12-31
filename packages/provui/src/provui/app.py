"""FastAPI application factory, configuration and Phase 1 core endpoints."""

from __future__ import annotations

import asyncio
import math
import os
import threading
from collections.abc import Iterable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, Response

from provcat import ConfigError as ProvcatConfigError
from provcat import ConfigSource, EmptyConfig, EtcdConfig, YamlConfig, open_config
from provevi import LEVELS, ProveviError, QueryableEvidenceStore, SqliteStore
from provrun.access import Grant
from provrun.orchestrator import LocalProcessOrchestrator, SqliteExecutionStore, default_executions_db
from provrun.secrets import SecretsManager, default_secrets_manager

from .auth import AuthProvider, PasswordFileAuthProvider
from .broker import AllowAllBroker, PermissionBroker
from .catalog_api import _source_display, catalog_api_router
from .errors import AccessForbiddenError, ConfigError
from .eval_api import eval_api_router
from .evidence_api import _build_mlflow_policy, evidence_api_router
from .guard import (
    api_router,
    current_grant,
    current_principal,
    from_path,
    require,
    verify_route_guards,
)
from .identity import ROLES, Principal
from .images_api import images_api_router
from .internal_executions_api import internal_executions_api_router
from .jobs import JobSupervisor
from .jobs_api import jobs_api_router
from .noun_api import noun_api_router
from .tours import get_tour, list_tours
from .waits_api import waits_api_router
from .web_guard import PUBLIC_WEB_PATHS, guard_web_request, request_canonical_segments, verify_web_route_coverage

__all__ = ["AppConfig", "create_app", "create_app_from_env"]

_ROLE_DESCRIPTIONS: dict[str, dict[str, object]] = {
    "researcher": {
        "title": "Researcher",
        "focus": "Experiments, sweeps, evaluations, active runs, pinned inputs and cost metrics.",
        "sections": ["dashboard", "evaluations", "runs", "evidence", "catalog", "tours"],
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
        "focus": "Verification health, assessments, tamper alerts, access grants and reverse lineage.",
        "sections": ["dashboard", "evaluations", "evidence", "catalog", "governance"],
    },
    "executive": {
        "title": "Executive",
        "focus": "Cross-project run counts, composite scores, cost rollups and verification rates.",
        "sections": ["dashboard", "evaluations", "runs"],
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
    catalog_config: str | None = None  # Optional provcat YAML path or etcd:// URL
    catalog_writable: bool = False  # Opt-in atomic YAML writes when catalog_config is a file
    catalog_cache: Path | None = None  # Optional provcat local cache root
    node_cache: Path | None = None  # Optional lock-free NodeBlobCache root (used instead of catalog_cache when set)
    allow_loopback_mcp: bool = False  # Operator opt-in allowing http://127.0.0.1 MCP upstreams in BrokerGateway
    evidence_db: Path | None = None  # Optional provevi SQLite evidence database path
    executions_db: Path | None = None  # Optional shared provrun ExecutionStore SQLite database path (executions.db)
    runs_root: Path | None = None  # Optional folder where worker run folders are written
    max_concurrent_jobs: int = 2  # Maximum concurrent out-of-process worker subprocesses
    repo_root: Path | None = None  # Optional repository root containing allowlisted tours/*/run.sh
    mlflow_tracking_uri: str | None = None  # Optional server-approved MLflow tracking URI
    mlflow_level: str = "usage"  # Maximum telemetry visibility level for MLflow copies
    orchestrator: str = "local_process"  # Orchestrator driver name ("local_process")
    control_plane_url: str | None = None  # Optional Control Plane HTTP base URL for trusted worker shims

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
        if not 1 <= port <= 65535:
            raise ConfigError("PROVUI_PORT must be between 1 and 65535")
        jobs_cap_raw = env.get("PROVUI_MAX_CONCURRENT_JOBS", "2").strip()
        try:
            jobs_cap = int(jobs_cap_raw)
        except ValueError as exc:
            raise ConfigError(f"PROVUI_MAX_CONCURRENT_JOBS must be an integer, got {jobs_cap_raw!r}") from exc
        if not 1 <= jobs_cap <= 32:
            raise ConfigError("PROVUI_MAX_CONCURRENT_JOBS must be between 1 and 32")
        secure = env.get("PROVUI_SECURE_COOKIE", "").strip().lower() in {"1", "true", "yes"}
        dist_raw = env.get("PROVUI_FRONTEND_DIST", "").strip()
        cat_cfg = env.get("PROVUI_CATALOG_CONFIG", "").strip() or None
        cat_writable = env.get("PROVUI_CATALOG_WRITABLE", "").strip().lower() in {"1", "true", "yes"}
        cat_cache = env.get("PROVUI_CATALOG_CACHE", "").strip()
        node_cache_raw = env.get("PROVUI_NODE_CACHE", "").strip()
        allow_loopback_mcp = env.get("PROVUI_ALLOW_LOOPBACK_MCP", "").strip().lower() in {"1", "true", "yes"}
        evidence_raw = env.get("PROVUI_EVIDENCE_DB", "").strip()
        if not evidence_raw:
            store_env = env.get("PROVEVI_STORE", "").strip()
            if store_env.startswith("sqlite:///"):
                evidence_raw = store_env.removeprefix("sqlite:///")
        exec_raw = env.get("PROVUI_EXECUTIONS_DB", "").strip() or env.get("PROVEVI_EXECUTIONS_DB", "").strip()
        runs_raw = env.get("PROVUI_RUNS_ROOT", "").strip()
        repo_raw = env.get("PROVUI_REPO_ROOT", "").strip()
        mlflow_uri = env.get("PROVUI_MLFLOW_TRACKING_URI", "").strip() or None
        mlflow_level = env.get("PROVUI_MLFLOW_LEVEL", "usage").strip() or "usage"
        if mlflow_level not in LEVELS:
            raise ConfigError(f"PROVUI_MLFLOW_LEVEL must be one of {', '.join(LEVELS)}, got {mlflow_level!r}")
        orch_name = env.get("PROVUI_ORCHESTRATOR", "local_process").strip() or "local_process"
        if orch_name != "local_process":
            raise ConfigError(
                f"PROVUI_ORCHESTRATOR must be 'local_process' (use per-run runtime='single_container' for Docker), "
                f"got {orch_name!r}"
            )
        if mlflow_uri is not None:
            try:
                _build_mlflow_policy(mlflow_uri, mlflow_level)
            except ProveviError as exc:
                raise ConfigError(f"invalid PROVUI_MLFLOW_TRACKING_URI: {exc}") from exc
        raw_ctrl_url = env.get("PROVUI_CONTROL_PLANE_URL", "").strip()
        ctrl_url: str | None = None
        if raw_ctrl_url:
            from provrun.errors import RunSettingError
            from provrun.http_execution_client import _validate_control_base_url

            try:
                ctrl_url = _validate_control_base_url(raw_ctrl_url)
            except RunSettingError as exc:
                raise ConfigError(f"invalid PROVUI_CONTROL_PLANE_URL: {exc}") from exc
        return cls(
            users_file=Path(users_raw),
            session_secret=secret,
            auth_mode=auth_mode,
            session_ttl_seconds=ttl,
            secure_cookie=secure,
            frontend_dist=Path(dist_raw) if dist_raw else None,
            host=env.get("PROVUI_HOST", "127.0.0.1").strip() or "127.0.0.1",
            port=port,
            catalog_config=cat_cfg,
            catalog_writable=cat_writable,
            catalog_cache=Path(cat_cache) if cat_cache else None,
            node_cache=Path(node_cache_raw) if node_cache_raw else None,
            allow_loopback_mcp=allow_loopback_mcp,
            evidence_db=Path(evidence_raw) if evidence_raw else None,
            executions_db=Path(exec_raw) if exec_raw else None,
            runs_root=Path(runs_raw) if runs_raw else None,
            max_concurrent_jobs=jobs_cap,
            repo_root=Path(repo_raw) if repo_raw else None,
            mlflow_tracking_uri=mlflow_uri,
            mlflow_level=mlflow_level,
            orchestrator=orch_name,
            control_plane_url=ctrl_url,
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
        source: ConfigSource = request.app.state.catalog_source
        backend, display_location = _source_display(source)
        return {
            "status": "ok",
            "phase": 5,
            "auth_provider": request.app.state.auth_provider.name,
            "broker": request.app.state.broker.name,
            "catalog_backend": backend,
            "catalog_location": display_location,
            "catalog_writable": bool(getattr(source, "writable", False)) or isinstance(source, EtcdConfig),
            "evidence_configured": request.app.state.evidence_store is not None,
            "jobs_configured": request.app.state.job_supervisor is not None,
            "executions_configured": request.app.state.job_supervisor is not None,
            "orchestrator": (
                request.app.state.job_supervisor.orchestrator.name
                if request.app.state.job_supervisor is not None
                else None
            ),
            "mlflow_configured": bool(request.app.state.mlflow_tracking_uri),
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
        """Return stakeholder view metadata and current status for one role."""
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
            "phase": 5,
            "tours_count": len(list_tours()),
            "auth_provider": request.app.state.auth_provider.name,
        }

    @router.get("/tours")
    @require("tour.read", resource="*")
    async def tours_index(
        request: Request,
        grant: Grant = Depends(current_grant),
    ) -> dict[str, object]:
        """List the allowlisted MahaCata tutorials and tours."""
        sup: JobSupervisor | None = request.app.state.job_supervisor
        enabled = sup is not None and sup.repo_root is not None
        return {
            "tours": [entry.as_dict() for entry in list_tours()],
            "execution_enabled": enabled,
            "execution_note": (
                "Out-of-process tour execution is enabled via the job queue."
                if enabled
                else "Configure a job queue and repository root to run tours from the UI."
            ),
            "grant_id": grant.id,
        }

    @router.get("/tours/{tour_id}")
    @require("tour.read", resource=from_path("tour_id"))
    async def tour_detail(
        tour_id: str,
        request: Request,
        grant: Grant = Depends(current_grant),
    ) -> dict[str, object]:
        """Return details for one allowlisted tutorial or tour."""
        entry = get_tour(tour_id)
        if entry is None:
            raise HTTPException(status_code=404, detail=f"unknown tour {tour_id!r}")
        sup: JobSupervisor | None = request.app.state.job_supervisor
        enabled = sup is not None and sup.repo_root is not None
        return {
            "tour": entry.as_dict(),
            "execution_enabled": enabled,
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
    async def spa_root(request: Request) -> Response:
        """Serve the frontend SPA entry point after Web URL PermissionBroker checks."""
        denied = await guard_web_request(request)
        if denied is not None:
            return denied
        return FileResponse(index_file)

    async def spa_fallback(full_path: str, request: Request) -> Response:
        """Serve a safe static asset under frontend_dist or gated index.html fallback."""
        norm_segs = request_canonical_segments(request)
        if any("\x00" in seg for seg in norm_segs):
            raise HTTPException(status_code=404, detail="not found")
        trimmed = full_path.lstrip("/")
        head = trimmed.split("/", 1)[0]
        if head in _RESERVED_PREFIXES:
            raise HTTPException(status_code=404, detail="not found")
        if norm_segs and norm_segs[0] in _RESERVED_PREFIXES:
            raise HTTPException(status_code=404, detail="not found")
        candidate = (dist_root / Path(*norm_segs)).resolve() if norm_segs else index_file
        if candidate != index_file and candidate.is_relative_to(dist_root) and candidate.is_file():
            rel_parts = candidate.relative_to(dist_root).parts
            is_public_static = (len(rel_parts) >= 2 and rel_parts[0] == "assets") or (
                f"/{'/'.join(rel_parts)}" in PUBLIC_WEB_PATHS
            )
            if is_public_static:
                return FileResponse(candidate)
        if norm_segs and norm_segs[0] == "assets":
            raise HTTPException(status_code=404, detail="not found")
        denied = await guard_web_request(request)
        if denied is not None:
            return denied
        if candidate != index_file and candidate.is_relative_to(dist_root) and candidate.is_file():
            return FileResponse(candidate)
        return FileResponse(index_file)

    app.state.spa_fallback_endpoint = spa_fallback
    app.add_api_route("/{full_path:path}", spa_fallback, methods=["GET"], include_in_schema=False)


def _open_catalog_source(cfg: AppConfig) -> ConfigSource:
    """Open and validate the configured provcat ConfigSource for provui."""
    if cfg.catalog_config is None:
        return EmptyConfig()
    try:
        if cfg.catalog_config.startswith("etcd://"):
            return open_config(cfg.catalog_config)
        source = YamlConfig(Path(cfg.catalog_config), writable=cfg.catalog_writable)
        source.raw()
        return source
    except ProvcatConfigError as exc:
        raise ConfigError(f"invalid PROVUI_CATALOG_CONFIG: {exc}") from exc


def _open_evidence_store(cfg: AppConfig) -> QueryableEvidenceStore | None:
    """Open the configured provevi SQLite evidence store in read-only mode."""
    if cfg.evidence_db is None:
        return None
    if not cfg.evidence_db.is_file():
        raise ConfigError(f"evidence database does not exist: {cfg.evidence_db}")
    try:
        return SqliteStore(cfg.evidence_db, create=False)
    except ProveviError as exc:
        raise ConfigError(f"cannot open PROVUI_EVIDENCE_DB: {exc}") from exc


def _detect_repo_root(explicit: Path | None) -> Path | None:
    """Locate the repository root containing allowlisted tours/*/run.sh scripts."""
    if explicit is not None:
        return explicit.resolve()
    for base in (Path.cwd(), Path(__file__).resolve().parent):
        for candidate in (base, *base.parents):
            if (candidate / "tours" / "tutorial" / "run.sh").is_file():
                return candidate
    return None


def _build_job_supervisor(
    cfg: AppConfig,
    *,
    orchestrator_factory: Any = None,
) -> JobSupervisor | None:
    """Create a JobSupervisor backed by provrun ExecutionStore and the configured Orchestrator."""
    exec_db = cfg.executions_db
    if exec_db is None and cfg.evidence_db is not None:
        exec_db = default_executions_db(cfg.evidence_db, environ={})
    if exec_db is None:
        return None
    base_dir = cfg.evidence_db.parent if cfg.evidence_db is not None else exec_db.parent
    runs_root = cfg.runs_root or (base_dir / "runs")
    from provrun.secrets import default_secrets_manager

    exec_store = SqliteExecutionStore(exec_db)
    work_dir = exec_store.storage_dir() / "executions_work"
    secrets_mgr = default_secrets_manager()
    if orchestrator_factory is not None:
        orchestrator = orchestrator_factory(exec_store, work_dir, secrets_mgr)
    elif cfg.orchestrator == "local_process":
        orchestrator = LocalProcessOrchestrator(
            exec_store,
            work_dir=work_dir / "cli",
            secrets_manager=secrets_mgr,
            control_plane_url=cfg.control_plane_url,
        )
    else:
        raise ConfigError(f"unsupported orchestrator {cfg.orchestrator!r}")
    return JobSupervisor(
        exec_store,
        work_dir=work_dir,
        max_concurrent_jobs=cfg.max_concurrent_jobs,
        catalog_config=cfg.catalog_config,
        catalog_cache=cfg.catalog_cache,
        node_cache=cfg.node_cache,
        allow_loopback_mcp=cfg.allow_loopback_mcp,
        evidence_db=cfg.evidence_db,
        runs_root=runs_root,
        repo_root=_detect_repo_root(cfg.repo_root),
        orchestrator=orchestrator,
        secrets_manager=secrets_mgr,
        control_plane_url=cfg.control_plane_url,
    )


def _sanitize_utf8_value(value: Any) -> Any:
    """Sanitize lone UTF-16 surrogates and non-finite floats so error responses encode cleanly as JSON."""
    if isinstance(value, str):
        return value.encode("utf-8", errors="replace").decode("utf-8")
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, list):
        return [_sanitize_utf8_value(item) for item in value]
    if isinstance(value, dict):
        return {_sanitize_utf8_value(k): _sanitize_utf8_value(v) for k, v in value.items()}
    return value


def create_app(
    *,
    auth_provider: AuthProvider,  # AuthProvider authenticating requests and login routes
    broker: PermissionBroker | None = None,  # PermissionBroker; None uses AllowAllBroker
    frontend_dist: Path | None = None,  # Optional built frontend dist folder
    catalog_source: ConfigSource | None = None,  # Optional provcat ConfigSource; None uses EmptyConfig
    catalog_cache: Path | None = None,  # Optional provcat local cache root directory
    node_cache: Path | None = None,  # Optional lock-free NodeBlobCache root directory
    evidence_store: QueryableEvidenceStore | None = None,  # Optional provevi queryable evidence store for lineage
    job_supervisor: JobSupervisor | None = None,  # Optional out-of-process JobSupervisor for Phase 3 jobs
    mlflow_tracking_uri: str | None = None,  # Optional server-approved MLflow tracking URI
    mlflow_level: str = "usage",  # Maximum visibility level for MLflow copies (names, usage, bodies)
    secrets_manager: SecretsManager | None = None,  # Optional host SecretsManager for image/registry operations
    extra_routers: Iterable[APIRouter] = (),  # Optional additional routers to register
) -> FastAPI:  # Configured FastAPI application with verified /api/v1 route guards
    """Create the provui FastAPI application and verify all /api/v1 route guards."""
    if mlflow_level not in LEVELS:
        raise ConfigError(f"mlflow_level must be one of {', '.join(LEVELS)}, got {mlflow_level!r}")
    if mlflow_tracking_uri is not None:
        try:
            _build_mlflow_policy(mlflow_tracking_uri, mlflow_level)
        except ProveviError as exc:
            raise ConfigError(f"invalid mlflow_tracking_uri: {exc}") from exc

    @asynccontextmanager
    async def _lifespan(application: FastAPI):
        """Verify route guards, reconcile jobs, and run periodic overdue-wait expiry sweeps."""
        verify_route_guards(application)
        sup: JobSupervisor | None = application.state.job_supervisor
        expiry_task: asyncio.Task[None] | None = None
        if sup is not None:
            await asyncio.to_thread(sup.reconcile)
            sweep_interval = float(getattr(application.state, "wait_expiry_sweep_interval_s", 5.0))
            if sweep_interval > 0:

                async def _expiry_loop() -> None:
                    """Periodically transition overdue active waits to timed_out."""
                    while True:
                        await asyncio.sleep(sweep_interval)
                        try:
                            await asyncio.to_thread(sup.expire_overdue_waits)
                        except Exception:  # pragma: no cover - defensive background sweep guard
                            pass

                expiry_task = asyncio.create_task(_expiry_loop())
        try:
            yield
        finally:
            if expiry_task is not None:
                expiry_task.cancel()
                try:
                    await expiry_task
                except asyncio.CancelledError:
                    pass
            if sup is not None:
                sup.shutdown()

    app = FastAPI(title="MahaCata UI", version="0.5.0", lifespan=_lifespan)
    app.state.auth_provider = auth_provider
    app.state.broker = broker or AllowAllBroker()
    app.state.catalog_source = catalog_source or EmptyConfig()
    app.state.catalog_cache = catalog_cache
    app.state.node_cache = node_cache
    app.state.evidence_store = evidence_store
    app.state.job_supervisor = job_supervisor
    sup_sm = getattr(job_supervisor, "secrets_manager", None) if job_supervisor is not None else None
    app.state.secrets_manager = (
        secrets_manager
        if secrets_manager is not None
        else (sup_sm if isinstance(sup_sm, SecretsManager) else default_secrets_manager())
    )
    app.state.mlflow_tracking_uri = mlflow_tracking_uri
    app.state.mlflow_level = mlflow_level
    app.state.config_lock = threading.Lock()
    app.state.spa_fallback_endpoint = None

    @app.exception_handler(AccessForbiddenError)
    async def _forbidden_handler(_request: Request, exc: AccessForbiddenError) -> JSONResponse:
        """Return the documented 403 payload with reason, grant_id and policy."""
        return JSONResponse(
            status_code=403,
            content={"detail": exc.grant.reason, "grant_id": exc.grant.id, "policy": exc.grant.policy},
        )

    @app.exception_handler(RequestValidationError)
    async def _validation_error_handler(_request: Request, exc: RequestValidationError) -> JSONResponse:
        """Return 422 validation errors safely even when raw input contains lone UTF-16 surrogates."""
        return JSONResponse(
            status_code=422,
            content={"detail": _sanitize_utf8_value(jsonable_encoder(exc.errors()))},
        )

    @app.get("/healthz", tags=["health"])
    async def healthz() -> dict[str, str]:
        """Return an unauthenticated liveness check outside /api/v1."""
        return {"status": "ok"}

    app.include_router(auth_provider.login_routes())
    app.include_router(_core_api_router())
    app.include_router(catalog_api_router())
    app.include_router(images_api_router())
    app.include_router(noun_api_router())
    app.include_router(jobs_api_router())
    app.include_router(waits_api_router())
    app.include_router(evidence_api_router())
    app.include_router(eval_api_router())
    app.include_router(internal_executions_api_router())
    for extra in extra_routers:
        app.include_router(extra)

    verify_route_guards(app)
    verify_web_route_coverage()
    if frontend_dist is not None:
        _mount_frontend(app, frontend_dist)
    return app


def _build_app_from_config(cfg: AppConfig) -> FastAPI:
    """Build a FastAPI app from a validated AppConfig instance."""
    provider = PasswordFileAuthProvider(
        users_file=cfg.users_file,
        session_secret=cfg.session_secret,
        session_ttl=timedelta(seconds=cfg.session_ttl_seconds),
        secure_cookie=cfg.secure_cookie,
    )
    return create_app(
        auth_provider=provider,
        frontend_dist=cfg.frontend_dist,
        catalog_source=_open_catalog_source(cfg),
        catalog_cache=cfg.catalog_cache,
        node_cache=cfg.node_cache,
        evidence_store=_open_evidence_store(cfg),
        job_supervisor=_build_job_supervisor(cfg),
        mlflow_tracking_uri=cfg.mlflow_tracking_uri,
        mlflow_level=cfg.mlflow_level,
    )


def create_app_from_env(
    environ: Mapping[str, str] | None = None,  # Environment mapping; None reads os.environ
) -> FastAPI:  # Configured FastAPI application built from PROVUI_* variables
    """Create the provui FastAPI application from PROVUI_* environment variables."""
    return _build_app_from_config(AppConfig.from_env(environ))
