"""Plain typed response models returned by ``PlatformClient`` and ``AsyncPlatformClient``."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

__all__ = [
    "AppSummary",
    "ExecutionSubmission",
    "RunCompletion",
    "StreamEvent",
    "VerificationResult",
]


@dataclass(frozen=True)
class AppSummary:
    """Cataloged application metadata returned by ``GET /api/v1/projects/apps/show``."""

    uri: str  # Canonical five-segment app:// URI
    name: str  # Application short name
    status: str  # Lifecycle status such as "active", "draft" or "retired"
    profile_uri: str | None = None  # Bound profile:// URI when declared on the app
    profile_pin: str | None = None  # Pinned profile:// URI@commit when committed on the app
    default_experiment: str | None = None  # Default experiment:// URI for runs under this app
    surfaces: tuple[str, ...] = ()  # Allowed access surfaces declared on the app
    raw: dict[str, Any] = field(default_factory=dict)  # Full JSON payload returned by provui


@dataclass(frozen=True)
class ExecutionSubmission:
    """Accepted execution response returned by ``POST /api/v1/runs``."""

    execution_id: str  # Unique execution identifier (exec-...)
    status: str  # Initial execution state such as "queued" or "running"
    grant_id: str | None = None  # Broker grant identifier authorizing submission
    execution: dict[str, Any] = field(default_factory=dict)  # Public execution summary from provui


@dataclass(frozen=True)
class StreamEvent:
    """One parsed Server-Sent Event emitted by a provui execution or run event stream."""

    type: str  # Event kind such as "event", "text", "log" or "done"
    data: dict[str, Any]  # Decoded JSON payload of the frame
    event_id: int | None = None  # Sequence number for Last-Event-ID resume
    run_id: str | None = None  # Run identifier when present in the frame


@dataclass(frozen=True)
class RunCompletion:
    """Terminal result returned by ``submit_and_wait`` after an execution completes."""

    execution_id: str  # Execution identifier that finished
    run_id: str | None  # Provrun run identifier emitted on the done frame
    status: str  # Terminal status ("completed")
    artifacts: tuple[str, ...] = ()  # Relative output paths emitted on bodies-level done frames
    events: tuple[StreamEvent, ...] = ()  # All SSE frames observed before and including done
    output: Any = None  # Optional parsed artifact payload when fetch_artifact was requested


@dataclass(frozen=True)
class VerificationResult:
    """Integrity verification outcome returned by ``POST /api/v1/evidence/runs/{run_id}/verify``."""

    run_id: str  # Verified run identifier
    ok: bool  # True when every evidence and bundle integrity check passed
    problems: tuple[str, ...] = ()  # Human-readable failure messages when ok is False
    pinned: str | None = None  # Pinned bundle URI verified on disk or in catalog
    bundle: str | None = None  # Bundle URI checked during verification
    require_bundle: bool = False  # Whether the verification required a catalog bundle
    raw: dict[str, Any] = field(default_factory=dict)  # Full JSON verification response
