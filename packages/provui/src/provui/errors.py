"""Error types for provui."""

from __future__ import annotations

from provrun.access import Grant

__all__ = ["AccessForbiddenError", "AuthError", "ConfigError", "ProvuiError", "RouteGuardError"]


class ProvuiError(Exception):
    """Base error raised by provui."""


class ConfigError(ProvuiError):
    """Raised when server settings or the users file cannot be loaded."""


class AuthError(ProvuiError):
    """Raised when credentials, password hashes or session tokens are invalid."""


class RouteGuardError(ProvuiError):
    """Raised at startup when an API route under /api/v1 lacks a route guard."""


class AccessForbiddenError(ProvuiError):
    """Raised when the permission broker denies an API action."""

    def __init__(
        self,
        grant: Grant,  # Denied Grant with reason, grant ID and policy name
    ):
        super().__init__(grant.reason)
        self.grant = grant
