"""Thin ``httpx``-only client SDK for external apps calling a MahaCata ``provui`` server.

``provclient`` depends only on ``httpx`` and the Python standard library. It
never imports ``provcat``, ``provevi``, ``provrun`` or ``provui``, so external
web applications and CLI tools can run against a remote MahaCata platform over
HTTP and Server-Sent Events.
"""

from .client import AsyncPlatformClient, PlatformClient
from .errors import AuthError, ExecutionError, NotFoundError, PolicyDeniedError, ProvclientError
from .types import AppSummary, ExecutionSubmission, RunCompletion, StreamEvent, VerificationResult

__all__ = [
    "AppSummary",
    "AsyncPlatformClient",
    "AuthError",
    "ExecutionError",
    "ExecutionSubmission",
    "NotFoundError",
    "PlatformClient",
    "PolicyDeniedError",
    "ProvclientError",
    "RunCompletion",
    "StreamEvent",
    "VerificationResult",
]
