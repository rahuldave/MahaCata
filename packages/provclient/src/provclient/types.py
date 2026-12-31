"""Plain typed response models returned by ``PlatformClient`` and ``AsyncPlatformClient``."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

__all__ = [
    "AppSummary",
    "ExecutionSubmission",
    "RunCompletion",
    "SteerRecord",
    "StreamEvent",
    "VerificationResult",
    "WaitDetail",
    "WaitResolution",
    "WaitSummary",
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
    input_schema: dict[str, Any] | None = None  # Optional Draft 2020-12 JSON Schema for app start forms
    ui_doc: str | None = None  # Optional constrained Markdown layout for app start forms
    ui_doc_ast: dict[str, Any] | None = None  # Optional precompiled ui_doc AST returned by provui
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
    """One parsed Server-Sent Event emitted by a provui execution, run or wait event stream."""

    type: str  # Event kind such as "event", "text", "log", "waiting_human", "wait_opened" or "done"
    data: dict[str, Any]  # Decoded JSON payload of the frame
    event_id: int | None = None  # Sequence number for Last-Event-ID resume
    run_id: str | None = None  # Run identifier when present in the frame
    event_name: str | None = None  # Optional SSE event: header name such as "wait_opened" or "resync"


@dataclass(frozen=True)
class RunCompletion:
    """Outcome returned by ``submit_and_wait`` after an execution completes or parks on a wait."""

    execution_id: str  # Execution identifier that finished or parked
    run_id: str | None  # Provrun run identifier emitted on the done or parked frame
    status: str  # Status ("completed", "waiting_human" or "paused")
    artifacts: tuple[str, ...] = ()  # Relative output paths emitted on bodies-level done frames
    events: tuple[StreamEvent, ...] = ()  # All SSE frames observed before and including done or pause
    output: Any = None  # Optional parsed artifact payload when fetch_artifact was requested on completion
    wait_id: str | None = None  # Active wait identifier when status is "waiting_human"


@dataclass(frozen=True)
class WaitSummary:
    """Serialized HITL wait record returned by ``provui`` wait endpoints."""

    wait_id: str  # Unique wait identifier
    execution_id: str  # Owning execution identifier (exec-...)
    kind: str  # Wait kind ("approval", "clarification", "artifact_review", "form", "timer" or "external_event")
    status: str  # Wait status ("active", "approved", "rejected", "answered", "timed_out" or "cancelled")
    wait_key: str | None = None  # Scoped idempotency key for this wait within its execution
    decision: str | None = None  # Resolution decision once settled
    required_roles: tuple[str, ...] = ()  # Roles required to resolve this wait
    forbid_self_approval: bool = False  # True when the requester cannot approve their own wait
    quorum_policy: str = "first"  # Approval quorum mode ("first" in Stage 2)
    deadline_at: str | None = None  # Optional UTC ISO-8601 expiry timestamp
    created_at: str | None = None  # UTC ISO-8601 wait creation timestamp
    resolved_at: str | None = None  # UTC ISO-8601 wait resolution timestamp when settled
    bodies_redacted: bool = False  # True when body fields were omitted because evidence.bodies was denied
    prompt_text: str | None = None  # Human-facing prompt text when bodies are permitted
    response_schema: dict[str, Any] | None = None  # Draft 2020-12 JSON Schema when bodies are permitted
    context: Any = None  # Structured context JSON attached to the wait when bodies are permitted
    ui_doc: str | None = None  # Optional constrained Markdown layout text when bodies are permitted
    ui_doc_ast: dict[str, Any] | None = None  # Compiled zero-JS ui_doc AST on detail views when permitted
    response: Any = None  # Validated resolution response payload when settled and bodies are permitted
    requested_by_principal_id: str | None = None  # Requester principal ID when bodies are permitted
    requested_by_actor: str | None = None  # Requester actor label when bodies are permitted
    resolved_by_principal_id: str | None = None  # Resolver principal ID when settled and bodies are permitted
    resolved_by_actor: str | None = None  # Resolver actor label when settled and bodies are permitted
    grant_id: str | None = None  # Broker grant ID associated with resolution when present
    raw: dict[str, Any] = field(default_factory=dict)  # Full wait dictionary returned by provui


@dataclass(frozen=True)
class WaitDetail:
    """Detailed wait inspection response returned by ``GET /api/v1/waits/{wait_id}``."""

    wait: WaitSummary  # Parsed wait summary including ui_doc_ast when bodies are permitted
    execution: dict[str, Any] = field(default_factory=dict)  # Redacted linked execution summary
    grant_id: str | None = None  # Broker grant identifier authorizing inspection
    raw: dict[str, Any] = field(default_factory=dict)  # Full JSON payload returned by provui


@dataclass(frozen=True)
class WaitResolution:
    """Wait resolution receipt returned by ``POST /api/v1/waits/{wait_id}/resolve``."""

    resolved: bool  # True when this call won the compare-and-swap resolution
    wait: WaitSummary  # Updated wait summary after resolution
    event_seq: int | None = None  # Monotonic provrun_wait_events sequence number for wait_resolved
    resumed: bool = False  # True when the server automatically resumed the parked execution
    execution: dict[str, Any] = field(default_factory=dict)  # Updated redacted execution summary
    resume_error: str | None = None  # Optional non-fatal resume failure message when resolved=True, resumed=False
    grant_id: str | None = None  # Broker grant identifier authorizing resolution
    raw: dict[str, Any] = field(default_factory=dict)  # Full JSON payload returned by provui


@dataclass(frozen=True)
class SteerRecord:
    """Durable steering message returned by ``GET`` or ``POST /api/v1/executions/{execution_id}/steer``."""

    steer_id: str  # Durable steering message identifier
    execution_id: str  # Target execution identifier (exec-...)
    seq: int  # Per-execution monotonic steering sequence number
    created_at: str | None = None  # UTC ISO-8601 enqueue timestamp
    consumed_attempt_id: str | None = None  # Attempt ID that drained this steering message, if consumed
    consumed_at: str | None = None  # UTC ISO-8601 consumption timestamp, if consumed
    bodies_redacted: bool = False  # True when author and body_text were redacted on GET /steer
    author_principal_id: str | None = None  # Author principal ID when permitted
    author_actor: str | None = None  # Author actor label when permitted
    body_text: str | None = None  # Steering instruction text when permitted
    idempotent_replay: bool = False  # True when POST /steer replayed an existing Idempotency-Key record
    grant_id: str | None = None  # Broker grant identifier authorizing the steer request
    raw: dict[str, Any] = field(default_factory=dict)  # Full JSON dictionary returned by provui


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
