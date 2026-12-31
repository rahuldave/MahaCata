"""Unified web interface and API server for provcat, provrun and provevi."""

from __future__ import annotations

from .app import AppConfig, create_app, create_app_from_env
from .auth import (
    AuthProvider,
    PasswordFileAuthProvider,
    UserRecord,
    add_user,
    delete_user,
    hash_password,
    is_valid_password_hash,
    load_users_file,
    save_users_file,
    set_user_password,
    sign_token,
    update_user,
    verify_password,
    verify_token,
)
from .broker import (
    CATALOG_ACTIONS,
    ActionRequest,
    AllowAllBroker,
    PermissionBroker,
    PermissionSummary,
)
from .catalog_api import catalog_api_router, sanitize_store_options
from .demo import seed_demo
from .errors import AccessForbiddenError, AuthError, ConfigError, ProvuiError, RouteGuardError
from .eval_api import eval_api_router
from .evidence_api import evidence_api_router
from .images_api import images_api_router
from .noun_api import noun_api_router
from .guard import (
    GuardedAPIRoute,
    RequireSpec,
    WorkerTokenAPIRoute,
    api_router,
    current_grant,
    current_principal,
    current_worker_execution_id,
    from_literal,
    from_path,
    from_query,
    internal_worker_router,
    require,
    require_worker_token,
    scope_from_query,
    verify_route_guards,
)
from .identity import ROLES, Principal
from .internal_executions_api import internal_executions_api_router
from .jobs import (
    EXECUTION_KINDS,
    EXECUTION_STATUSES,
    TERMINAL_EXECUTION_STATUSES,
    JobSupervisor,
    execution_to_public_dict,
)
from .jobs_api import jobs_api_router
from .tours import TOURS, TourEntry, get_tour, list_tours
from .waits_api import waits_api_router

__all__ = [
    "CATALOG_ACTIONS",
    "EXECUTION_KINDS",
    "EXECUTION_STATUSES",
    "ROLES",
    "TERMINAL_EXECUTION_STATUSES",
    "TOURS",
    "AccessForbiddenError",
    "ActionRequest",
    "AllowAllBroker",
    "AppConfig",
    "AuthError",
    "AuthProvider",
    "ConfigError",
    "GuardedAPIRoute",
    "JobSupervisor",
    "PasswordFileAuthProvider",
    "PermissionBroker",
    "PermissionSummary",
    "Principal",
    "ProvuiError",
    "RequireSpec",
    "RouteGuardError",
    "TourEntry",
    "UserRecord",
    "WorkerTokenAPIRoute",
    "add_user",
    "api_router",
    "catalog_api_router",
    "create_app",
    "create_app_from_env",
    "current_grant",
    "current_principal",
    "current_worker_execution_id",
    "delete_user",
    "eval_api_router",
    "evidence_api_router",
    "execution_to_public_dict",
    "from_literal",
    "from_path",
    "from_query",
    "get_tour",
    "hash_password",
    "images_api_router",
    "internal_executions_api_router",
    "internal_worker_router",
    "is_valid_password_hash",
    "jobs_api_router",
    "list_tours",
    "load_users_file",
    "noun_api_router",
    "require",
    "require_worker_token",
    "sanitize_store_options",
    "save_users_file",
    "scope_from_query",
    "seed_demo",
    "set_user_password",
    "sign_token",
    "update_user",
    "verify_password",
    "verify_route_guards",
    "verify_token",
    "waits_api_router",
]
