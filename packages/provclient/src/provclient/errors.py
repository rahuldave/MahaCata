"""Typed exceptions raised by ``provclient`` HTTP and SSE operations."""

from __future__ import annotations

__all__ = [
    "AuthError",
    "ConflictError",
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


class ConflictError(ProvclientError):
    """Raised when a mutating request loses a compare-and-swap race or hits an HTTP 409 state conflict."""


class ExecutionError(ProvclientError):
    """Raised when a submitted execution finishes in a non-completed terminal or disallowed parked state."""

    def __init__(
        self,
        message: str,  # Summary describing the failed, cancelled or parked execution
        *,
        execution_id: str | None = None,  # Execution identifier that failed, cancelled or parked
        run_id: str | None = None,  # Run identifier if one was created before termination or pause
        status: str | None = None,  # Terminal or parked status such as "failed", "cancelled" or "waiting_human"
        wait_id: str | None = None,  # Active wait identifier when raised on a parked waiting_human execution
    ) -> None:
        super().__init__(message)
        self.execution_id: str | None = execution_id  # Failed, cancelled or parked execution identifier
        self.run_id: str | None = run_id  # Associated run identifier when available
        self.status: str | None = status  # Status reported by the server
        self.wait_id: str | None = wait_id  # Active wait identifier when execution parked on HITL
