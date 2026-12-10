"""Typed exceptions raised by ``provclient`` HTTP and SSE operations."""

from __future__ import annotations

__all__ = [
    "AuthError",
    "ExecutionError",
    "NotFoundError",
    "PolicyDeniedError",
    "ProvclientError",
]


class ProvclientError(Exception):
    """Base error raised when a MahaCata platform HTTP request or stream fails."""

    def __init__(
        self,
        message: str,  # Human-readable failure summary
        *,
        status_code: int | None = None,  # Optional HTTP status code returned by provui
        detail: object = None,  # Optional structured error detail from the server response
    ) -> None:
        super().__init__(message)
        self.status_code: int | None = status_code  # HTTP status code if the error came from a response
        self.detail: object = detail  # Parsed detail field from the server payload


class AuthError(ProvclientError):
    """Raised when authentication fails or a bearer token is rejected with HTTP 401."""


class PolicyDeniedError(ProvclientError):
    """Raised when the platform broker or profile policy refuses a request with HTTP 403."""


class NotFoundError(ProvclientError):
    """Raised when the requested app, execution, run, session or output returns HTTP 404."""


class ExecutionError(ProvclientError):
    """Raised when a submitted execution finishes in a non-completed terminal state."""

    def __init__(
        self,
        message: str,  # Summary describing the failed or cancelled execution
        *,
        execution_id: str | None = None,  # Execution identifier that failed or was cancelled
        run_id: str | None = None,  # Run identifier if one was created before termination
        status: str | None = None,  # Terminal status such as "failed" or "cancelled"
    ) -> None:
        super().__init__(message)
        self.execution_id: str | None = execution_id  # Failed or cancelled execution identifier
        self.run_id: str | None = run_id  # Associated run identifier when available
        self.status: str | None = status  # Terminal status reported by the server
