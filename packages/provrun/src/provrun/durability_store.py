"""Define types, SQLite schema, CRUD mixin, and outbox exporter for durable executions.

The module holds the Stage 2 durability records, validation rules, and the
idempotent outbox helper `flush_journal_outbox`. It keeps them separate from
Stage 1 orchestrator lifecycle code. Its SQLite schema defines the tables
`provrun_worker_leases`, `provrun_checkpoints`, `provrun_effects`, `provrun_waits`,
`provrun_wait_events`, `provrun_steer_inbox`, `provrun_sessions`, and
`provrun_journal_outbox`.
"""

from __future__ import annotations

import contextlib
import copy
import json
import math
import re
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .errors import ExecutionFencedError, ProvrunError, RunSettingError
from .journal import JournalBackend, JournalRecord

if TYPE_CHECKING:  # pragma: no cover - static typing only
    from .orchestrator import ExecutionStore

__all__ = [
    "CHECKPOINT_BACKEND_KINDS",
    "DURABILITY_SCHEMA_SQL",
    "EFFECT_SEMANTICS",
    "EFFECT_STATUSES",
    "PARKED_EXECUTION_STATUSES",
    "TERMINAL_EXECUTION_STATUSES",
    "WAIT_EVENT_TYPES",
    "WAIT_KINDS",
    "WAIT_STATUSES",
    "CheckpointRecord",
    "EffectRecord",
    "JournalOutboxEntry",
    "SessionRecord",
    "SqliteDurabilityMixin",
    "SteerMessage",
    "WaitEventRecord",
    "WaitRecord",
    "WorkerLease",
    "flush_journal_outbox",
]

_EXEC_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_MAX_SQLITE_INT = (1 << 63) - 1
_OUTBOX_MARK_CHUNK_SIZE = 500
_ALLOWED_WAIT_EVENT_EXTRA_KEYS = frozenset({"reason", "source", "surface"})

PARKED_EXECUTION_STATUSES: frozenset[str] = frozenset({"waiting_human", "paused"})
TERMINAL_EXECUTION_STATUSES: frozenset[str] = frozenset({"completed", "failed", "cancelled"})
CHECKPOINT_BACKEND_KINDS: tuple[str, ...] = ("pydantic_ai", "workflow", "code_pkg", "harness")
EFFECT_SEMANTICS: tuple[str, ...] = (
    "idempotent_with_key",
    "connector_deduplicated",
    "at_least_once",
    "unsafe_to_retry",
)
EFFECT_STATUSES: tuple[str, ...] = ("planned", "started", "completed", "failed", "ambiguous")
WAIT_KINDS: tuple[str, ...] = ("approval", "clarification", "artifact_review", "form", "timer", "external_event")
WAIT_STATUSES: tuple[str, ...] = ("active", "approved", "rejected", "answered", "timed_out", "cancelled")
WAIT_EVENT_TYPES: tuple[str, ...] = ("wait_opened", "wait_resolved", "wait_expired")

_ALLOWED_EFFECT_TRANSITIONS: dict[str, frozenset[str]] = {
    "planned": frozenset({"planned", "started", "completed", "failed", "ambiguous"}),
    "started": frozenset({"started", "completed", "failed", "ambiguous"}),
    "failed": frozenset({"failed", "started", "completed", "ambiguous"}),
    "completed": frozenset({"completed"}),
    "ambiguous": frozenset({"ambiguous"}),
}

DURABILITY_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS provrun_worker_leases (
    execution_id         TEXT PRIMARY KEY REFERENCES provrun_executions(execution_id),
    attempt_id           TEXT NOT NULL,
    attempt_index        INTEGER NOT NULL DEFAULT 1,
    worker_node_id       TEXT NOT NULL,
    fencing_epoch        INTEGER NOT NULL DEFAULT 1,
    recovered_from_epoch INTEGER NOT NULL DEFAULT 1,
    claimed_at           TEXT NOT NULL,
    heartbeat_at         TEXT NOT NULL,
    lease_expires_at     TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS provrun_checkpoints (
    execution_id           TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    attempt_id             TEXT NOT NULL,
    step_seq               INTEGER NOT NULL,
    fencing_epoch          INTEGER NOT NULL,
    run_id                 TEXT NOT NULL,
    backend_kind           TEXT NOT NULL,
    messages_sha256        TEXT,
    messages_uri           TEXT,
    context_view_sha256    TEXT,
    external_session_id    TEXT,
    scratch_snapshot_uri   TEXT,
    workspace_snapshot_uri TEXT,
    journal_seq            INTEGER NOT NULL DEFAULT 0,
    created_at             TEXT NOT NULL,
    PRIMARY KEY (execution_id, attempt_id, step_seq)
);
CREATE TABLE IF NOT EXISTS provrun_effects (
    effect_key       TEXT PRIMARY KEY,
    execution_id     TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    attempt_id       TEXT NOT NULL,
    fencing_epoch    INTEGER NOT NULL,
    server_uri       TEXT NOT NULL,
    tool_name        TEXT NOT NULL,
    semantics        TEXT NOT NULL CHECK (semantics IN (
        'idempotent_with_key', 'connector_deduplicated', 'at_least_once', 'unsafe_to_retry'
    )),
    status           TEXT NOT NULL CHECK (status IN (
        'planned', 'started', 'completed', 'failed', 'ambiguous'
    )),
    request_sha256   TEXT NOT NULL,
    response_sha256  TEXT,
    response_uri     TEXT,
    grant_id         TEXT,
    grant_consumed   INTEGER NOT NULL DEFAULT 0,
    updated_at       TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS provrun_waits (
    wait_id                   TEXT PRIMARY KEY,
    execution_id              TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    attempt_id                TEXT NOT NULL,
    fencing_epoch             INTEGER NOT NULL,
    run_id                    TEXT NOT NULL,
    step_seq                  INTEGER NOT NULL,
    wait_key                  TEXT,
    kind                      TEXT NOT NULL CHECK (kind IN (
        'approval', 'clarification', 'artifact_review', 'form', 'timer', 'external_event'
    )),
    prompt_text               TEXT NOT NULL,
    context_json              TEXT NOT NULL DEFAULT '{}',
    response_schema_json      TEXT NOT NULL,
    ui_doc_text               TEXT,
    ui_doc_ast_json           TEXT,
    ui_hints_json             TEXT NOT NULL DEFAULT '{}',
    policy_rule               TEXT,
    required_roles_json       TEXT NOT NULL DEFAULT '[]',
    quorum_policy             TEXT NOT NULL DEFAULT 'first' CHECK (quorum_policy IN ('first')),
    forbid_self_approval      INTEGER NOT NULL DEFAULT 0,
    requested_by_principal_id TEXT NOT NULL,
    requested_by_actor        TEXT NOT NULL,
    status                    TEXT NOT NULL CHECK (status IN (
        'active', 'approved', 'rejected', 'answered', 'timed_out', 'cancelled'
    )),
    deadline_at               TEXT,
    resolved_by_principal_id  TEXT,
    resolved_by_actor         TEXT,
    decision                  TEXT,
    response_json             TEXT,
    grant_id                  TEXT,
    created_at                TEXT NOT NULL,
    resolved_at               TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_provrun_waits_one_active
    ON provrun_waits(execution_id) WHERE status = 'active';
CREATE UNIQUE INDEX IF NOT EXISTS idx_provrun_waits_key
    ON provrun_waits(execution_id, wait_key) WHERE wait_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS provrun_wait_events (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    wait_id      TEXT NOT NULL REFERENCES provrun_waits(wait_id),
    execution_id TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    event_type   TEXT NOT NULL CHECK (event_type IN ('wait_opened', 'wait_resolved', 'wait_expired')),
    payload_json TEXT NOT NULL DEFAULT '{}',
    created_at   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS provrun_steer_inbox (
    steer_id            TEXT PRIMARY KEY,
    execution_id        TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    seq                 INTEGER NOT NULL,
    author_principal_id TEXT NOT NULL,
    author_actor        TEXT NOT NULL,
    body_text           TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    consumed_attempt_id TEXT,
    consumed_at         TEXT,
    UNIQUE (execution_id, seq)
);
CREATE TABLE IF NOT EXISTS provrun_sessions (
    session_id           TEXT PRIMARY KEY,
    scope_id             TEXT NOT NULL DEFAULT '',
    app_uri              TEXT,
    latest_execution_id  TEXT REFERENCES provrun_executions(execution_id),
    latest_run_id        TEXT,
    latest_checkpoint_at TEXT,
    context_pack_uri     TEXT,
    updated_at           TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS provrun_journal_outbox (
    outbox_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id     TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    fencing_epoch    INTEGER NOT NULL DEFAULT 1,
    seq              INTEGER NOT NULL,
    attempt_id       TEXT NOT NULL,
    event_type       TEXT NOT NULL,
    payload_json     TEXT NOT NULL DEFAULT '{}',
    domain_refs_json TEXT NOT NULL DEFAULT '[]',
    idempotency_key  TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    flushed_at       TEXT,
    UNIQUE (execution_id, idempotency_key),
    UNIQUE (execution_id, fencing_epoch, seq)
);
CREATE INDEX IF NOT EXISTS idx_provrun_outbox_pending
    ON provrun_journal_outbox(execution_id, outbox_id)
    WHERE flushed_at IS NULL;
"""


def _format_utc_iso(dt: datetime) -> str:
    """Format a timezone-aware datetime as fixed-width zero-padded UTC ISO-8601 microseconds."""
    utc = dt.astimezone(timezone.utc)
    return (
        f"{utc.year:04d}-{utc.month:02d}-{utc.day:02d}"
        f"T{utc.hour:02d}:{utc.minute:02d}:{utc.second:02d}.{utc.microsecond:06d}Z"
    )


def _utc_now() -> str:
    """Return the current UTC timestamp in fixed-width ISO-8601 microsecond format."""
    return _format_utc_iso(datetime.now(timezone.utc))


def _utc_after(seconds: float) -> str:
    """Return a UTC ISO-8601 timestamp offset by a validated non-negative number of seconds."""
    return _format_utc_iso(datetime.now(timezone.utc) + timedelta(seconds=_require_finite_lease_seconds(seconds)))


def _normalize_utc_iso(value: str, *, field_name: str) -> str:
    """Parse a timezone-aware ISO-8601 timestamp and normalize it to UTC microseconds."""
    if not isinstance(value, str) or not value.strip():
        raise RunSettingError(f"{field_name} must be a non-empty ISO-8601 UTC timestamp")
    raw = value.strip()
    if raw.endswith(("Z", "z")):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise RunSettingError(f"invalid {field_name} timestamp {value!r}: {exc}") from None
    if dt.tzinfo is None:
        raise RunSettingError(f"{field_name} timestamp {value!r} must include a timezone offset or 'Z'")
    return _format_utc_iso(dt)


def _normalize_optional_utc_iso(value: Any, *, field_name: str) -> str:
    """Allow empty string before persistence, or normalize a non-empty UTC ISO-8601 timestamp."""
    if not isinstance(value, str):
        raise RunSettingError(f"{field_name} must be a string")
    if value == "":
        return ""
    return _normalize_utc_iso(value, field_name=field_name)


def _validate_exec_id(execution_id: str) -> str:
    """Validate `execution_id` against `_EXEC_ID_RE` and reject `'..'` segments."""
    if not isinstance(execution_id, str) or not _EXEC_ID_RE.fullmatch(execution_id) or ".." in execution_id:
        raise RunSettingError(f"invalid execution_id {execution_id!r}")
    return execution_id


def _require_non_empty_str(name: str, value: Any) -> str:
    """Validate that `value` is a non-empty, non-whitespace string and return it stripped."""
    if not isinstance(value, str) or not value.strip():
        raise RunSettingError(f"{name} must be a non-empty string")
    return value.strip()


def _require_positive_int(name: str, value: Any) -> int:
    """Validate that `value` is a non-bool integer in `[1, _MAX_SQLITE_INT]`."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1 or value > _MAX_SQLITE_INT:
        raise RunSettingError(f"{name} must be an integer in [1, {_MAX_SQLITE_INT}], got {value!r}")
    return value


def _require_non_negative_int(name: str, value: Any) -> int:
    """Validate that `value` is a non-bool integer in `[0, _MAX_SQLITE_INT]`."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value > _MAX_SQLITE_INT:
        raise RunSettingError(f"{name} must be an integer in [0, {_MAX_SQLITE_INT}], got {value!r}")
    return value


def _require_finite_lease_seconds(value: Any) -> float:
    """Validate that `value` is a finite, non-negative real number (rejecting `bool`)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise RunSettingError(f"lease_seconds must be a finite non-negative number, got {value!r}")
    out = float(value)
    if not math.isfinite(out) or out < 0.0:
        raise RunSettingError(f"lease_seconds must be a finite non-negative number, got {value!r}")
    return out


def _reject_non_finite_constant(token: str) -> Any:
    """Reject `NaN`, `Infinity`, and `-Infinity` tokens during JSON parsing."""
    raise ValueError(f"non-finite JSON constant {token!r}")


def _require_finite_json_str(
    name: str,
    value: Any,
    *,
    expect_type: type | None = None,
) -> Any:
    """Parse `value` as strict finite JSON and optionally enforce the top-level JSON type."""
    if not isinstance(value, str):
        raise RunSettingError(f"{name} must be a valid JSON string")
    try:
        parsed = json.loads(value, parse_constant=_reject_non_finite_constant)
    except ValueError as exc:
        raise RunSettingError(f"{name} must be finite JSON: {exc}") from None
    if expect_type is not None and not isinstance(parsed, expect_type):
        raise RunSettingError(f"{name} must decode to a JSON {expect_type.__name__}")
    return parsed


def _dumps_finite_json(value: Any, *, name: str) -> str:
    """Serialize `value` to deterministic finite JSON or raise `RunSettingError`."""
    try:
        return json.dumps(value, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise RunSettingError(f"{name} must be finite JSON: {exc}") from None


def _require_finite_json_mapping(name: str, value: Any) -> dict[str, Any]:
    """Validate that `value` is a mapping of finite JSON values and return an isolated deep copy."""
    if not isinstance(value, Mapping):
        raise RunSettingError(f"{name} must be a mapping")
    copied = copy.deepcopy(dict(value))
    _dumps_finite_json(copied, name=name)
    return copied


def _validate_effect_transition(existing: EffectRecord, incoming: EffectRecord) -> bool:
    """Validate an effect state transition, and return `True` for an identical replay of a frozen effect."""
    if existing.execution_id != incoming.execution_id:
        raise ExecutionFencedError(f"effect_key {incoming.effect_key!r} belongs to another execution")
    if (
        existing.server_uri != incoming.server_uri
        or existing.tool_name != incoming.tool_name
        or existing.semantics != incoming.semantics
        or existing.request_sha256 != incoming.request_sha256
    ):
        raise ExecutionFencedError(f"cannot mutate immutable identity or semantics of effect {incoming.effect_key!r}")
    if existing.grant_consumed and not incoming.grant_consumed:
        raise ExecutionFencedError(f"cannot reset grant_consumed on effect {incoming.effect_key!r}")
    if existing.grant_id is not None and incoming.grant_id != existing.grant_id:
        raise ExecutionFencedError(f"cannot mutate grant_id on effect {incoming.effect_key!r}")
    if existing.grant_consumed and existing.attempt_id != incoming.attempt_id:
        raise ExecutionFencedError(f"cannot mutate attempt_id after grant_consumed on effect {incoming.effect_key!r}")
    is_frozen = existing.status in ("completed", "ambiguous") or (
        existing.status == "failed" and existing.semantics == "unsafe_to_retry"
    )
    if is_frozen:
        same = (
            existing.status == incoming.status
            and existing.attempt_id == incoming.attempt_id
            and existing.response_sha256 == incoming.response_sha256
            and existing.response_uri == incoming.response_uri
            and existing.grant_id == incoming.grant_id
            and existing.grant_consumed == incoming.grant_consumed
        )
        if same:
            return True
        if existing.status == "failed" and existing.semantics == "unsafe_to_retry":
            raise ExecutionFencedError(f"cannot retry failed unsafe_to_retry effect {incoming.effect_key!r}")
        raise ExecutionFencedError(f"cannot overwrite {existing.status} effect {incoming.effect_key!r}")
    allowed_next = _ALLOWED_EFFECT_TRANSITIONS.get(existing.status, frozenset())
    if incoming.status not in allowed_next:
        raise ExecutionFencedError(
            f"cannot revert effect {incoming.effect_key!r} from {existing.status!r} to {incoming.status!r}"
        )
    if existing.status == "started":
        if existing.attempt_id != incoming.attempt_id:
            raise ExecutionFencedError(
                f"cannot mutate attempt_id on started {existing.semantics} effect {incoming.effect_key!r}"
            )
        if existing.semantics == "unsafe_to_retry" and existing.grant_id != incoming.grant_id:
            raise ExecutionFencedError(
                f"cannot mutate grant_id on started unsafe_to_retry effect {incoming.effect_key!r}"
            )
    return False


@dataclass(frozen=True)
class WorkerLease:
    """Hold a fenced single-writer worker lease stored in `provrun_worker_leases`."""

    execution_id: str  # Owning execution ID
    attempt_id: str  # Current attempt identifier
    attempt_index: int  # 1-based attempt number
    worker_node_id: str  # Host or node identifier holding the lease
    fencing_epoch: int  # Monotonic fencing epoch enforced on mutating writes
    recovered_from_epoch: int  # Last epoch whose crash recovery finished; differs from fencing_epoch while recovering
    claimed_at: str  # ISO-8601 UTC timestamp when this lease was claimed
    heartbeat_at: str  # ISO-8601 UTC timestamp of latest lease renewal
    lease_expires_at: str  # ISO-8601 UTC timestamp after which reconcilers may take over

    def __post_init__(self) -> None:
        _validate_exec_id(self.execution_id)
        object.__setattr__(self, "attempt_id", _require_non_empty_str("attempt_id", self.attempt_id))
        _require_positive_int("attempt_index", self.attempt_index)
        object.__setattr__(self, "worker_node_id", _require_non_empty_str("worker_node_id", self.worker_node_id))
        _require_positive_int("fencing_epoch", self.fencing_epoch)
        _require_positive_int("recovered_from_epoch", self.recovered_from_epoch)
        if self.recovered_from_epoch > self.fencing_epoch:
            raise RunSettingError(
                f"recovered_from_epoch ({self.recovered_from_epoch}) cannot exceed fencing_epoch ({self.fencing_epoch})"
            )
        object.__setattr__(self, "claimed_at", _normalize_utc_iso(self.claimed_at, field_name="claimed_at"))
        object.__setattr__(self, "heartbeat_at", _normalize_utc_iso(self.heartbeat_at, field_name="heartbeat_at"))
        object.__setattr__(
            self, "lease_expires_at", _normalize_utc_iso(self.lease_expires_at, field_name="lease_expires_at")
        )

    def to_dict(self) -> dict[str, Any]:  # JSON-serializable lease mapping
        """Return a JSON-serializable dictionary for this worker lease."""
        return {
            "execution_id": self.execution_id,
            "attempt_id": self.attempt_id,
            "attempt_index": self.attempt_index,
            "worker_node_id": self.worker_node_id,
            "fencing_epoch": self.fencing_epoch,
            "recovered_from_epoch": self.recovered_from_epoch,
            "claimed_at": self.claimed_at,
            "heartbeat_at": self.heartbeat_at,
            "lease_expires_at": self.lease_expires_at,
        }


@dataclass(frozen=True)
class CheckpointRecord:
    """Hold a thin per-turn checkpoint pointer stored in `provrun_checkpoints`."""

    execution_id: str  # Owning execution ID
    attempt_id: str  # Attempt identifier that wrote this checkpoint
    step_seq: int  # Monotonic non-negative step counter within attempt_id
    fencing_epoch: int  # Fencing epoch under which this checkpoint was committed
    run_id: str  # Linked provevi run_id for this attempt
    backend_kind: str  # Backend kind: pydantic_ai, workflow, code_pkg, or harness
    messages_sha256: str | None = None  # Optional SHA-256 of serialized message history blob
    messages_uri: str | None = None  # Optional host-only 0o700 blob URI outside sandbox mounts
    context_view_sha256: str | None = None  # Reserved for Stage 4 stratified context hash
    external_session_id: str | None = None  # Reserved for Stage 3 external CLI --resume session ID
    scratch_snapshot_uri: str | None = None  # Optional Stage 1.5 /scratch/turns/ snapshot URI
    workspace_snapshot_uri: str | None = None  # Optional /workspace delta snapshot URI
    journal_seq: int = 0  # Highest JournalBackend sequence number included in this checkpoint
    created_at: str = ""  # ISO-8601 UTC creation timestamp

    def __post_init__(self) -> None:
        _validate_exec_id(self.execution_id)
        object.__setattr__(self, "attempt_id", _require_non_empty_str("attempt_id", self.attempt_id))
        _require_non_negative_int("step_seq", self.step_seq)
        _require_positive_int("fencing_epoch", self.fencing_epoch)
        object.__setattr__(self, "run_id", _require_non_empty_str("run_id", self.run_id))
        if self.backend_kind not in CHECKPOINT_BACKEND_KINDS:
            raise RunSettingError(
                f"checkpoint backend_kind must be one of {CHECKPOINT_BACKEND_KINDS}, got {self.backend_kind!r}"
            )
        _require_non_negative_int("journal_seq", self.journal_seq)
        object.__setattr__(self, "created_at", _normalize_optional_utc_iso(self.created_at, field_name="created_at"))

    def to_dict(self) -> dict[str, Any]:  # JSON-serializable checkpoint mapping
        """Return a JSON-serializable dictionary for this checkpoint pointer."""
        return {
            "execution_id": self.execution_id,
            "attempt_id": self.attempt_id,
            "step_seq": self.step_seq,
            "fencing_epoch": self.fencing_epoch,
            "run_id": self.run_id,
            "backend_kind": self.backend_kind,
            "messages_sha256": self.messages_sha256,
            "messages_uri": self.messages_uri,
            "context_view_sha256": self.context_view_sha256,
            "external_session_id": self.external_session_id,
            "scratch_snapshot_uri": self.scratch_snapshot_uri,
            "workspace_snapshot_uri": self.workspace_snapshot_uri,
            "journal_seq": self.journal_seq,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class EffectRecord:
    """Hold an epoch-fenced external effect barrier or memoized step stored in `provrun_effects`."""

    effect_key: str  # Stable deterministic key identifying this effect
    execution_id: str  # Owning execution ID
    attempt_id: str  # Attempt that last mutated this effect
    fencing_epoch: int  # Fencing epoch of the last mutation
    server_uri: str  # Target MCP server URI or workflow:// step namespace
    tool_name: str  # Tool or workflow step name
    semantics: str  # idempotent_with_key | connector_deduplicated | at_least_once | unsafe_to_retry
    status: str  # planned | started | completed | failed | ambiguous
    request_sha256: str  # SHA-256 of canonical request arguments
    response_sha256: str | None = None  # Optional SHA-256 of stored response payload
    response_uri: str | None = None  # Optional host-confined response payload URI
    grant_id: str | None = None  # Optional human approval grant_id authorizing this effect
    grant_consumed: bool = False  # True once the single-use grant was dispatched upstream
    updated_at: str = ""  # ISO-8601 UTC update timestamp

    def __post_init__(self) -> None:
        object.__setattr__(self, "effect_key", _require_non_empty_str("effect_key", self.effect_key))
        _validate_exec_id(self.execution_id)
        object.__setattr__(self, "attempt_id", _require_non_empty_str("attempt_id", self.attempt_id))
        _require_positive_int("fencing_epoch", self.fencing_epoch)
        object.__setattr__(self, "server_uri", _require_non_empty_str("server_uri", self.server_uri))
        object.__setattr__(self, "tool_name", _require_non_empty_str("tool_name", self.tool_name))
        if self.semantics not in EFFECT_SEMANTICS:
            raise RunSettingError(f"invalid effect semantics {self.semantics!r}")
        if self.status not in EFFECT_STATUSES:
            raise RunSettingError(f"invalid effect status {self.status!r}")
        object.__setattr__(self, "request_sha256", _require_non_empty_str("request_sha256", self.request_sha256))
        if self.grant_id is not None:
            object.__setattr__(self, "grant_id", _require_non_empty_str("grant_id", self.grant_id))
        if not isinstance(self.grant_consumed, bool):
            raise RunSettingError(f"grant_consumed must be a bool, got {self.grant_consumed!r}")
        if self.grant_consumed and self.grant_id is None:
            raise RunSettingError("grant_consumed=True requires a non-empty grant_id")
        if self.grant_consumed and self.status == "planned":
            raise RunSettingError("grant_consumed cannot be True while effect status is 'planned'")
        object.__setattr__(self, "updated_at", _normalize_optional_utc_iso(self.updated_at, field_name="updated_at"))

    def to_dict(self) -> dict[str, Any]:  # JSON-serializable effect mapping
        """Return a JSON-serializable dictionary for this effect record."""
        return {
            "effect_key": self.effect_key,
            "execution_id": self.execution_id,
            "attempt_id": self.attempt_id,
            "fencing_epoch": self.fencing_epoch,
            "server_uri": self.server_uri,
            "tool_name": self.tool_name,
            "semantics": self.semantics,
            "status": self.status,
            "request_sha256": self.request_sha256,
            "response_sha256": self.response_sha256,
            "response_uri": self.response_uri,
            "grant_id": self.grant_id,
            "grant_consumed": self.grant_consumed,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class WaitRecord:
    """Hold a durable typed human-in-the-loop or pause wait stored in `provrun_waits`."""

    wait_id: str  # Unique wait identifier
    execution_id: str  # Owning execution ID
    attempt_id: str  # Attempt that opened this wait
    fencing_epoch: int  # Fencing epoch that opened this wait
    run_id: str  # provevi run_id of the paused attempt
    step_seq: int  # Step sequence number at pause time
    kind: str  # approval | clarification | artifact_review | form | timer | external_event
    prompt_text: str  # Prompt shown to the human reviewer
    response_schema_json: str  # Draft 2020-12 JSON Schema string validating response_json
    requested_by_principal_id: str  # Submitting principal ID (enforced by forbid_self_approval)
    requested_by_actor: str  # Submitting actor label (enforced by forbid_self_approval)
    status: str = "active"  # active | approved | rejected | answered | timed_out | cancelled
    wait_key: str | None = None  # Optional host-prefixed idempotency key (policy:/deferred:/worker:)
    context_json: str = "{}"  # Structured JSON context rendered by ui_doc
    ui_doc_text: str | None = None  # Optional pure-data ui_doc Markdown layout
    ui_doc_ast_json: str | None = None  # Optional validated JSON AST parsed from ui_doc_text
    ui_hints_json: str = "{}"  # Optional renderer hints JSON
    policy_rule: str | None = None  # Optional ProfilePolicy approval rule ID
    required_roles_json: str = "[]"  # JSON list of roles authorized to resolve this wait
    quorum_policy: str = "first"  # Resolution policy ("first" in Stage 2)
    forbid_self_approval: bool = False  # True to block self-approval by requester principal or actor
    deadline_at: str | None = None  # Optional ISO-8601 UTC expiry deadline
    resolved_by_principal_id: str | None = None  # Resolving principal ID
    resolved_by_actor: str | None = None  # Resolving actor label
    decision: str | None = None  # Decision summary (for example approved, rejected, answered)
    response_json: str | None = None  # Validated response JSON matching response_schema_json
    grant_id: str | None = None  # Optional approval grant ID minted on resolution
    created_at: str = ""  # ISO-8601 UTC creation timestamp
    resolved_at: str | None = None  # ISO-8601 UTC resolution timestamp

    def __post_init__(self) -> None:
        object.__setattr__(self, "wait_id", _require_non_empty_str("wait_id", self.wait_id))
        _validate_exec_id(self.execution_id)
        object.__setattr__(self, "attempt_id", _require_non_empty_str("attempt_id", self.attempt_id))
        _require_positive_int("fencing_epoch", self.fencing_epoch)
        object.__setattr__(self, "run_id", _require_non_empty_str("run_id", self.run_id))
        _require_non_negative_int("step_seq", self.step_seq)
        if self.kind not in WAIT_KINDS:
            raise RunSettingError(f"invalid wait kind {self.kind!r}")
        object.__setattr__(self, "prompt_text", _require_non_empty_str("prompt_text", self.prompt_text))
        _require_finite_json_str("response_schema_json", self.response_schema_json, expect_type=dict)
        object.__setattr__(
            self,
            "requested_by_principal_id",
            _require_non_empty_str("requested_by_principal_id", self.requested_by_principal_id),
        )
        object.__setattr__(
            self, "requested_by_actor", _require_non_empty_str("requested_by_actor", self.requested_by_actor)
        )
        if self.status not in WAIT_STATUSES:
            raise RunSettingError(f"invalid wait status {self.status!r}")
        if self.wait_key is not None:
            object.__setattr__(self, "wait_key", _require_non_empty_str("wait_key", self.wait_key))
        _require_finite_json_str("context_json", self.context_json, expect_type=dict)
        if self.ui_doc_ast_json is not None:
            _require_finite_json_str("ui_doc_ast_json", self.ui_doc_ast_json)
        _require_finite_json_str("ui_hints_json", self.ui_hints_json, expect_type=dict)
        roles = _require_finite_json_str("required_roles_json", self.required_roles_json, expect_type=list)
        if any(not isinstance(r, str) or not r.strip() for r in roles):
            raise RunSettingError("required_roles_json entries must be non-empty strings")
        if self.quorum_policy != "first":
            raise RunSettingError(f"Stage 2 supports quorum_policy='first' only, got {self.quorum_policy!r}")
        if not isinstance(self.forbid_self_approval, bool):
            raise RunSettingError(f"forbid_self_approval must be a bool, got {self.forbid_self_approval!r}")
        if self.deadline_at is not None:
            object.__setattr__(self, "deadline_at", _normalize_utc_iso(self.deadline_at, field_name="deadline_at"))
        if self.response_json is not None:
            _require_finite_json_str("response_json", self.response_json)
        if self.status == "active":
            for res_field in (
                "resolved_by_principal_id",
                "resolved_by_actor",
                "decision",
                "response_json",
                "grant_id",
                "resolved_at",
            ):
                if getattr(self, res_field) is not None:
                    raise RunSettingError(f"active wait cannot have {res_field} set")
        object.__setattr__(self, "created_at", _normalize_optional_utc_iso(self.created_at, field_name="created_at"))

    def to_dict(self) -> dict[str, Any]:  # JSON-serializable wait mapping
        """Return a JSON-serializable dictionary for this wait record."""
        return {
            "wait_id": self.wait_id,
            "execution_id": self.execution_id,
            "attempt_id": self.attempt_id,
            "fencing_epoch": self.fencing_epoch,
            "run_id": self.run_id,
            "step_seq": self.step_seq,
            "wait_key": self.wait_key,
            "kind": self.kind,
            "prompt_text": self.prompt_text,
            "context_json": self.context_json,
            "response_schema_json": self.response_schema_json,
            "ui_doc_text": self.ui_doc_text,
            "ui_doc_ast_json": self.ui_doc_ast_json,
            "ui_hints_json": self.ui_hints_json,
            "policy_rule": self.policy_rule,
            "required_roles_json": self.required_roles_json,
            "quorum_policy": self.quorum_policy,
            "forbid_self_approval": self.forbid_self_approval,
            "requested_by_principal_id": self.requested_by_principal_id,
            "requested_by_actor": self.requested_by_actor,
            "status": self.status,
            "deadline_at": self.deadline_at,
            "resolved_by_principal_id": self.resolved_by_principal_id,
            "resolved_by_actor": self.resolved_by_actor,
            "decision": self.decision,
            "response_json": self.response_json,
            "grant_id": self.grant_id,
            "created_at": self.created_at,
            "resolved_at": self.resolved_at,
        }


@dataclass(frozen=True)
class WaitEventRecord:
    """Hold a monotonic numbered SSE wait event in `provrun_wait_events` with non-body metadata only."""

    seq: int  # Autoincrement monotonic SSE sequence ID
    wait_id: str  # Referenced wait_id
    execution_id: str  # Owning execution_id
    event_type: str  # wait_opened | wait_resolved | wait_expired
    payload: dict[str, Any] = field(default_factory=dict)  # Non-body summary metadata only
    created_at: str = ""  # ISO-8601 UTC event timestamp

    def __post_init__(self) -> None:
        _require_positive_int("seq", self.seq)
        object.__setattr__(self, "wait_id", _require_non_empty_str("wait_id", self.wait_id))
        _validate_exec_id(self.execution_id)
        if self.event_type not in WAIT_EVENT_TYPES:
            raise RunSettingError(f"invalid wait event_type {self.event_type!r}")
        object.__setattr__(self, "payload", _require_finite_json_mapping("payload", self.payload))
        object.__setattr__(self, "created_at", _normalize_optional_utc_iso(self.created_at, field_name="created_at"))

    def to_dict(self) -> dict[str, Any]:  # JSON-serializable wait event mapping
        """Return a JSON-serializable dictionary for this wait event."""
        return {
            "seq": self.seq,
            "wait_id": self.wait_id,
            "execution_id": self.execution_id,
            "event_type": self.event_type,
            "payload": copy.deepcopy(self.payload),
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class SteerMessage:
    """Hold a crash-safe operator steering message stored in `provrun_steer_inbox`."""

    steer_id: str  # Unique steering message ID
    execution_id: str  # Owning execution ID
    seq: int  # 1-based monotonic sequence within execution_id
    author_principal_id: str  # Author principal ID
    author_actor: str  # Author actor label
    body_text: str  # Steering text injected between turns or steps
    created_at: str  # ISO-8601 UTC creation timestamp
    consumed_attempt_id: str | None = None  # Attempt ID that drained this message
    consumed_at: str | None = None  # ISO-8601 UTC consumption timestamp

    def __post_init__(self) -> None:
        object.__setattr__(self, "steer_id", _require_non_empty_str("steer_id", self.steer_id))
        _validate_exec_id(self.execution_id)
        _require_positive_int("seq", self.seq)
        object.__setattr__(
            self, "author_principal_id", _require_non_empty_str("author_principal_id", self.author_principal_id)
        )
        object.__setattr__(self, "author_actor", _require_non_empty_str("author_actor", self.author_actor))
        object.__setattr__(self, "body_text", _require_non_empty_str("body_text", self.body_text))
        object.__setattr__(self, "created_at", _normalize_utc_iso(self.created_at, field_name="created_at"))
        if self.consumed_attempt_id is not None:
            object.__setattr__(
                self, "consumed_attempt_id", _require_non_empty_str("consumed_attempt_id", self.consumed_attempt_id)
            )
        if self.consumed_at is not None:
            object.__setattr__(self, "consumed_at", _normalize_utc_iso(self.consumed_at, field_name="consumed_at"))

    def to_dict(self) -> dict[str, Any]:  # JSON-serializable steer message mapping
        """Return a JSON-serializable dictionary for this steering message."""
        return {
            "steer_id": self.steer_id,
            "execution_id": self.execution_id,
            "seq": self.seq,
            "author_principal_id": self.author_principal_id,
            "author_actor": self.author_actor,
            "body_text": self.body_text,
            "created_at": self.created_at,
            "consumed_attempt_id": self.consumed_attempt_id,
            "consumed_at": self.consumed_at,
        }


@dataclass(frozen=True)
class SessionRecord:
    """Hold a lightweight multi-run session head pointer stored in `provrun_sessions`."""

    session_id: str  # Stable conversation or workflow session identifier
    scope_id: str = ""  # project:// or session:// URI scoping this session
    app_uri: str | None = None  # Optional app:// URI owning this session
    latest_execution_id: str | None = None  # Most recent execution_id in this session
    latest_run_id: str | None = None  # Most recent provevi run_id in this session
    latest_checkpoint_at: str | None = None  # ISO-8601 UTC timestamp of latest checkpoint
    context_pack_uri: str | None = None  # Optional catalog context pack URI
    updated_at: str = ""  # ISO-8601 UTC update timestamp

    def __post_init__(self) -> None:
        object.__setattr__(self, "session_id", _require_non_empty_str("session_id", self.session_id))
        if not isinstance(self.scope_id, str):
            raise RunSettingError("scope_id must be a string")
        object.__setattr__(self, "scope_id", self.scope_id.strip())
        if self.latest_execution_id is not None:
            _validate_exec_id(self.latest_execution_id)
        object.__setattr__(self, "updated_at", _normalize_optional_utc_iso(self.updated_at, field_name="updated_at"))

    def to_dict(self) -> dict[str, Any]:  # JSON-serializable session mapping
        """Return a JSON-serializable dictionary for this session pointer."""
        return {
            "session_id": self.session_id,
            "scope_id": self.scope_id,
            "app_uri": self.app_uri,
            "latest_execution_id": self.latest_execution_id,
            "latest_run_id": self.latest_run_id,
            "latest_checkpoint_at": self.latest_checkpoint_at,
            "context_pack_uri": self.context_pack_uri,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class JournalOutboxEntry:
    """Hold a transactional outbox row committed atomically in `provrun_journal_outbox` for archive export."""

    outbox_id: int  # Autoincrement SQLite outbox row identifier
    record: JournalRecord  # Deterministic JournalRecord ready for idempotent JournalBackend export
    flushed_at: str | None = None  # ISO-8601 UTC timestamp when exported to JournalBackend, or None

    def __post_init__(self) -> None:
        _require_positive_int("outbox_id", self.outbox_id)
        if not isinstance(self.record, JournalRecord):
            raise RunSettingError(f"record must be a JournalRecord, got {type(self.record).__name__}")
        if self.flushed_at is not None and not isinstance(self.flushed_at, str):
            raise RunSettingError("flushed_at must be a string or None")


def _safe_wait_event_payload(
    wait: WaitRecord,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build non-body metadata for `provrun_wait_events` so caller extras cannot spoof authoritative fields."""
    req_roles = json.loads(wait.required_roles_json)
    summary: dict[str, Any] = {}
    if extra is not None:
        if not isinstance(extra, Mapping):
            raise RunSettingError("event_payload must be a mapping or None")
        for key, value in extra.items():
            key_s = str(key)
            if key_s in _ALLOWED_WAIT_EVENT_EXTRA_KEYS:
                summary[key_s] = copy.deepcopy(value)
    # Apply authoritative WaitRecord fields last so caller extras can never overwrite them.
    summary.update(
        {
            "wait_id": wait.wait_id,
            "execution_id": wait.execution_id,
            "kind": wait.kind,
            "status": wait.status,
            "decision": wait.decision,
            "required_roles": req_roles,
            "policy_rule": wait.policy_rule,
            "deadline_at": wait.deadline_at,
            "run_id": wait.run_id,
            "attempt_id": wait.attempt_id,
            "fencing_epoch": wait.fencing_epoch,
        }
    )
    _dumps_finite_json(summary, name="event_payload")
    return summary


class SqliteDurabilityMixin:
    """Give SQLite CRUD, fencing, and transactional outbox methods for `SqliteExecutionStore`."""

    if TYPE_CHECKING:  # pragma: no cover - static typing only
        path: Path
        _create: bool

        def _connect(self, *, readonly: bool = False) -> sqlite3.Connection:
            """Open a SQLite connection for durability queries."""
            ...

    @staticmethod
    def _check_lease_epoch(
        conn: sqlite3.Connection,
        execution_id: str,
        fencing_epoch: int | None,
        *,
        require_lease: bool = False,
        allow_recovering: bool = False,
    ) -> tuple[bool, int]:
        """Verify `fencing_epoch` against `provrun_worker_leases` when a lease or explicit epoch is present."""
        if fencing_epoch is not None:
            _require_positive_int("fencing_epoch", fencing_epoch)
        row = conn.execute(
            "SELECT fencing_epoch, recovered_from_epoch FROM provrun_worker_leases WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        if row is None:
            if require_lease or fencing_epoch is not None:
                return False, 0
            return True, 0
        cur_epoch = int(row["fencing_epoch"])
        rec_epoch = int(row["recovered_from_epoch"])
        if fencing_epoch is None or cur_epoch != fencing_epoch:
            return False, cur_epoch
        if not allow_recovering and rec_epoch != cur_epoch:
            return False, cur_epoch
        return True, cur_epoch

    @staticmethod
    def _check_active_execution_status(conn: sqlite3.Connection, execution_id: str) -> None:
        """Raise `ExecutionFencedError` if `execution_id` is missing, terminal, or parked."""
        row = conn.execute(
            "SELECT status FROM provrun_executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        if row is None:  # pragma: no cover - worker lease FK guarantees execution row exists
            raise ExecutionFencedError(f"execution {execution_id!r} not found")
        st = str(row["status"])
        if st in TERMINAL_EXECUTION_STATUSES or st in PARKED_EXECUTION_STATUSES:
            raise ExecutionFencedError(f"cannot mutate execution {execution_id!r} in status {st!r}")

    @staticmethod
    def _check_no_blocking_unsafe_effects(conn: sqlite3.Connection, execution_id: str, *, action: str) -> None:
        """Raise `ExecutionFencedError` if any ambiguous or in-flight `unsafe_to_retry` effect exists."""
        row = conn.execute(
            """
            SELECT effect_key, status FROM provrun_effects
            WHERE execution_id = ?
              AND (status = 'ambiguous' OR (semantics = 'unsafe_to_retry' AND status = 'started'))
            LIMIT 1
            """,
            (execution_id,),
        ).fetchone()
        if row is not None:
            raise ExecutionFencedError(
                f"cannot {action} execution {execution_id!r}: {row['status']} unsafe_to_retry effect "
                f"{row['effect_key']!r} requires resolution"
            )

    @staticmethod
    def _row_to_lease(row: sqlite3.Row) -> WorkerLease:
        """Convert one `provrun_worker_leases` row into a `WorkerLease`."""
        return WorkerLease(
            execution_id=row["execution_id"],
            attempt_id=row["attempt_id"],
            attempt_index=int(row["attempt_index"]),
            worker_node_id=row["worker_node_id"],
            fencing_epoch=int(row["fencing_epoch"]),
            recovered_from_epoch=int(row["recovered_from_epoch"]),
            claimed_at=row["claimed_at"],
            heartbeat_at=row["heartbeat_at"],
            lease_expires_at=row["lease_expires_at"],
        )

    @staticmethod
    def _row_to_checkpoint(row: sqlite3.Row) -> CheckpointRecord:
        """Convert one `provrun_checkpoints` row into a `CheckpointRecord`."""
        return CheckpointRecord(
            execution_id=row["execution_id"],
            attempt_id=row["attempt_id"],
            step_seq=int(row["step_seq"]),
            fencing_epoch=int(row["fencing_epoch"]),
            run_id=row["run_id"],
            backend_kind=row["backend_kind"],
            messages_sha256=row["messages_sha256"],
            messages_uri=row["messages_uri"],
            context_view_sha256=row["context_view_sha256"],
            external_session_id=row["external_session_id"],
            scratch_snapshot_uri=row["scratch_snapshot_uri"],
            workspace_snapshot_uri=row["workspace_snapshot_uri"],
            journal_seq=int(row["journal_seq"]),
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_effect(row: sqlite3.Row) -> EffectRecord:
        """Convert one `provrun_effects` row into an `EffectRecord`."""
        return EffectRecord(
            effect_key=row["effect_key"],
            execution_id=row["execution_id"],
            attempt_id=row["attempt_id"],
            fencing_epoch=int(row["fencing_epoch"]),
            server_uri=row["server_uri"],
            tool_name=row["tool_name"],
            semantics=row["semantics"],
            status=row["status"],
            request_sha256=row["request_sha256"],
            response_sha256=row["response_sha256"],
            response_uri=row["response_uri"],
            grant_id=row["grant_id"],
            grant_consumed=bool(row["grant_consumed"]),
            updated_at=row["updated_at"],
        )

    @staticmethod
    def _row_to_wait(row: sqlite3.Row) -> WaitRecord:
        """Convert one `provrun_waits` row into a `WaitRecord`."""
        return WaitRecord(
            wait_id=row["wait_id"],
            execution_id=row["execution_id"],
            attempt_id=row["attempt_id"],
            fencing_epoch=int(row["fencing_epoch"]),
            run_id=row["run_id"],
            step_seq=int(row["step_seq"]),
            wait_key=row["wait_key"],
            kind=row["kind"],
            prompt_text=row["prompt_text"],
            context_json=row["context_json"],
            response_schema_json=row["response_schema_json"],
            ui_doc_text=row["ui_doc_text"],
            ui_doc_ast_json=row["ui_doc_ast_json"],
            ui_hints_json=row["ui_hints_json"],
            policy_rule=row["policy_rule"],
            required_roles_json=row["required_roles_json"],
            quorum_policy=row["quorum_policy"],
            forbid_self_approval=bool(row["forbid_self_approval"]),
            requested_by_principal_id=row["requested_by_principal_id"],
            requested_by_actor=row["requested_by_actor"],
            status=row["status"],
            deadline_at=row["deadline_at"],
            resolved_by_principal_id=row["resolved_by_principal_id"],
            resolved_by_actor=row["resolved_by_actor"],
            decision=row["decision"],
            response_json=row["response_json"],
            grant_id=row["grant_id"],
            created_at=row["created_at"],
            resolved_at=row["resolved_at"],
        )

    @staticmethod
    def _row_to_wait_event(row: sqlite3.Row) -> WaitEventRecord:
        """Convert one `provrun_wait_events` row into a `WaitEventRecord`."""
        try:
            payload = json.loads(row["payload_json"] or "{}")
        except ValueError:  # pragma: no cover - defensive corrupt JSON fallback
            payload = {}
        return WaitEventRecord(
            seq=int(row["seq"]),
            wait_id=row["wait_id"],
            execution_id=row["execution_id"],
            event_type=row["event_type"],
            payload=payload if isinstance(payload, dict) else {},
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_steer(row: sqlite3.Row) -> SteerMessage:
        """Convert one `provrun_steer_inbox` row into a `SteerMessage`."""
        return SteerMessage(
            steer_id=row["steer_id"],
            execution_id=row["execution_id"],
            seq=int(row["seq"]),
            author_principal_id=row["author_principal_id"],
            author_actor=row["author_actor"],
            body_text=row["body_text"],
            created_at=row["created_at"],
            consumed_attempt_id=row["consumed_attempt_id"],
            consumed_at=row["consumed_at"],
        )

    @staticmethod
    def _row_to_session(row: sqlite3.Row) -> SessionRecord:
        """Convert one `provrun_sessions` row into a `SessionRecord`."""
        return SessionRecord(
            session_id=row["session_id"],
            scope_id=row["scope_id"],
            app_uri=row["app_uri"],
            latest_execution_id=row["latest_execution_id"],
            latest_run_id=row["latest_run_id"],
            latest_checkpoint_at=row["latest_checkpoint_at"],
            context_pack_uri=row["context_pack_uri"],
            updated_at=row["updated_at"],
        )

    def acquire_lease(
        self,
        execution_id: str,  # Execution ID acquiring a fenced worker lease
        *,
        attempt_id: str,  # Unique attempt identifier
        worker_node_id: str,  # Worker host or node identifier
        lease_seconds: float = 60.0,  # Lease TTL in seconds
    ) -> WorkerLease:  # Persisted WorkerLease
        """Acquire an initial lease, or bump attempt and epoch to reclaim a clean queued execution."""
        _validate_exec_id(execution_id)
        clean_attempt_id = _require_non_empty_str("attempt_id", attempt_id)
        clean_worker_node = _require_non_empty_str("worker_node_id", worker_node_id)
        now = _utc_now()
        exp = _utc_after(lease_seconds)
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                exec_row = conn.execute(
                    "SELECT status, metadata_json FROM provrun_executions WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if exec_row is None:
                    conn.execute("ROLLBACK")
                    raise ProvrunError(f"execution {execution_id!r} not found")
                if exec_row["status"] in TERMINAL_EXECUTION_STATUSES:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(f"cannot acquire lease for terminal execution {execution_id!r}")
                if exec_row["status"] in PARKED_EXECUTION_STATUSES:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(f"cannot acquire lease for parked execution {execution_id!r}")
                meta = json.loads(exec_row["metadata_json"] or "{}")
                if bool(meta.get("cancel_requested")):
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(f"cannot acquire lease for {execution_id!r}: cancellation was requested")
                self._check_no_blocking_unsafe_effects(conn, execution_id, action="acquire lease for")
                active_wait = conn.execute(
                    "SELECT wait_id FROM provrun_waits WHERE execution_id = ? AND status = 'active' LIMIT 1",
                    (execution_id,),
                ).fetchone()
                if active_wait is not None:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(
                        f"cannot acquire lease for {execution_id!r} while wait {active_wait['wait_id']!r} is active"
                    )
                existing = conn.execute(
                    "SELECT * FROM provrun_worker_leases WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if existing is None:
                    lease = WorkerLease(
                        execution_id=execution_id,
                        attempt_id=clean_attempt_id,
                        attempt_index=1,
                        worker_node_id=clean_worker_node,
                        fencing_epoch=1,
                        recovered_from_epoch=1,
                        claimed_at=now,
                        heartbeat_at=now,
                        lease_expires_at=exp,
                    )
                    conn.execute(
                        """
                        INSERT INTO provrun_worker_leases (
                            execution_id, attempt_id, attempt_index, worker_node_id,
                            fencing_epoch, recovered_from_epoch, claimed_at, heartbeat_at, lease_expires_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            lease.execution_id,
                            lease.attempt_id,
                            lease.attempt_index,
                            lease.worker_node_id,
                            lease.fencing_epoch,
                            lease.recovered_from_epoch,
                            lease.claimed_at,
                            lease.heartbeat_at,
                            lease.lease_expires_at,
                        ),
                    )
                else:
                    cur_lease = self._row_to_lease(existing)
                    if cur_lease.recovered_from_epoch != cur_lease.fencing_epoch:
                        conn.execute("ROLLBACK")
                        raise ExecutionFencedError(
                            f"cannot acquire lease for {execution_id!r}: prior epoch recovery is unfinished"
                        )
                    if exec_row["status"] != "queued":
                        conn.execute("ROLLBACK")
                        raise ExecutionFencedError(
                            f"cannot re-acquire lease for {execution_id!r} in status {exec_row['status']!r}"
                        )
                    new_epoch = cur_lease.fencing_epoch + 1
                    new_attempt_index = cur_lease.attempt_index + 1
                    lease = WorkerLease(
                        execution_id=execution_id,
                        attempt_id=clean_attempt_id,
                        attempt_index=new_attempt_index,
                        worker_node_id=clean_worker_node,
                        fencing_epoch=new_epoch,
                        recovered_from_epoch=new_epoch,
                        claimed_at=now,
                        heartbeat_at=now,
                        lease_expires_at=exp,
                    )
                    conn.execute(
                        """
                        UPDATE provrun_worker_leases
                        SET attempt_id = ?, attempt_index = ?, worker_node_id = ?,
                            fencing_epoch = ?, recovered_from_epoch = ?,
                            claimed_at = ?, heartbeat_at = ?, lease_expires_at = ?
                        WHERE execution_id = ?
                        """,
                        (
                            lease.attempt_id,
                            lease.attempt_index,
                            lease.worker_node_id,
                            lease.fencing_epoch,
                            lease.recovered_from_epoch,
                            lease.claimed_at,
                            lease.heartbeat_at,
                            lease.lease_expires_at,
                            execution_id,
                        ),
                    )
                    conn.execute(
                        "UPDATE provrun_executions SET shim_token_sha256 = NULL WHERE execution_id = ?",
                        (execution_id,),
                    )
                meta["fencing_epoch"] = lease.fencing_epoch
                meta["attempt_id"] = lease.attempt_id
                meta["attempt_index"] = lease.attempt_index
                meta["recovered_from_epoch"] = lease.recovered_from_epoch
                conn.execute(
                    "UPDATE provrun_executions SET metadata_json = ?, updated_at = ? WHERE execution_id = ?",
                    (_dumps_finite_json(meta, name="metadata"), now, execution_id),
                )
                conn.execute("COMMIT")
                return lease
            except BaseException:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def get_lease(
        self,
        execution_id: str,  # Execution ID to look up
    ) -> WorkerLease | None:  # Stored WorkerLease or None
        """Fetch the current `WorkerLease` row for `execution_id`, or `None`."""
        if not self._create and not self.path.is_file():
            return None
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            row = conn.execute(
                "SELECT * FROM provrun_worker_leases WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
        return self._row_to_lease(row) if row is not None else None

    def renew_lease(
        self,
        execution_id: str,  # Execution ID whose lease is renewed
        *,
        fencing_epoch: int,  # Expected fencing epoch held by the caller
        lease_seconds: float = 60.0,  # New lease TTL in seconds
    ) -> WorkerLease:  # Renewed WorkerLease
        """Renew a lease fenced by `fencing_epoch`.

        It rejects rows in terminal or parked states. It also rejects mid-recovery
        rows and rows with cancellation requested.
        """
        _require_positive_int("fencing_epoch", fencing_epoch)
        now = _utc_now()
        exp = _utc_after(lease_seconds)
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                exec_row = conn.execute(
                    "SELECT status, metadata_json FROM provrun_executions WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if exec_row is None:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(f"lease renewal fenced for {execution_id!r} at epoch {fencing_epoch}")
                st = str(exec_row["status"])
                if st in TERMINAL_EXECUTION_STATUSES or st in PARKED_EXECUTION_STATUSES:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(f"cannot renew lease for {execution_id!r} in status {st!r}")
                meta = json.loads(exec_row["metadata_json"] or "{}")
                if bool(meta.get("cancel_requested")):
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(f"cannot renew lease for {execution_id!r}: cancellation was requested")
                cur = conn.execute(
                    """
                    UPDATE provrun_worker_leases
                    SET heartbeat_at = ?, lease_expires_at = ?
                    WHERE execution_id = ? AND fencing_epoch = ? AND recovered_from_epoch = fencing_epoch
                    """,
                    (now, exp, execution_id, fencing_epoch),
                )
                if cur.rowcount != 1:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(f"lease renewal fenced for {execution_id!r} at epoch {fencing_epoch}")
                row = conn.execute(
                    "SELECT * FROM provrun_worker_leases WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                conn.execute("COMMIT")
                assert row is not None
                return self._row_to_lease(row)
            except BaseException:
                if conn.in_transaction:  # pragma: no cover - error rollback guard
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def claim_recovery_lease(
        self,
        execution_id: str,  # Execution ID undergoing crash recovery
        *,
        expected_fencing_epoch: int,  # Current fencing_epoch precondition for atomic CAS
        recovery_attempt_id: str,  # Attempt identifier performing recovery
        worker_node_id: str,  # Reconciler host or node identifier
        lease_seconds: float = 60.0,  # Recovery lease TTL in seconds
        expected_status: str | Iterable[str] | None = None,  # Optional current status precondition
    ) -> tuple[WorkerLease | None, bool]:  # (latest_lease_or_None, cas_won)
        """Atomically CAS-bump `fencing_epoch`, sync metadata, and revoke `shim_token_sha256` for recovery."""
        _require_positive_int("expected_fencing_epoch", expected_fencing_epoch)
        clean_attempt_id = _require_non_empty_str("recovery_attempt_id", recovery_attempt_id)
        clean_worker_node = _require_non_empty_str("worker_node_id", worker_node_id)
        now = _utc_now()
        exp = _utc_after(lease_seconds)
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                exec_row = conn.execute(
                    "SELECT status, metadata_json FROM provrun_executions WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                cur_lease_row = conn.execute(
                    "SELECT * FROM provrun_worker_leases WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if exec_row is None or cur_lease_row is None:
                    conn.execute("COMMIT")
                    return None, False
                cur_lease = self._row_to_lease(cur_lease_row)
                mid_recovery = cur_lease.recovered_from_epoch != cur_lease.fencing_epoch
                exec_status = str(exec_row["status"])
                if not mid_recovery:
                    if exec_status in TERMINAL_EXECUTION_STATUSES or exec_status in PARKED_EXECUTION_STATUSES:
                        conn.execute("COMMIT")
                        return cur_lease, False
                    if expected_status is not None:
                        allowed_st = {expected_status} if isinstance(expected_status, str) else set(expected_status)
                        if exec_status not in allowed_st:
                            conn.execute("COMMIT")
                            return cur_lease, False
                cur = conn.execute(
                    """
                    UPDATE provrun_worker_leases
                    SET fencing_epoch = fencing_epoch + 1,
                        attempt_id = ?,
                        worker_node_id = ?,
                        heartbeat_at = ?,
                        lease_expires_at = ?
                    WHERE execution_id = ? AND fencing_epoch = ?
                    """,
                    (clean_attempt_id, clean_worker_node, now, exp, execution_id, expected_fencing_epoch),
                )
                won = cur.rowcount == 1
                row = conn.execute(
                    "SELECT * FROM provrun_worker_leases WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                assert row is not None
                lease = self._row_to_lease(row)
                if won:
                    meta = json.loads(exec_row["metadata_json"] or "{}")
                    meta["fencing_epoch"] = lease.fencing_epoch
                    meta["attempt_id"] = lease.attempt_id
                    meta["recovered_from_epoch"] = lease.recovered_from_epoch
                    conn.execute(
                        "UPDATE provrun_executions "
                        "SET shim_token_sha256 = NULL, metadata_json = ?, updated_at = ? "
                        "WHERE execution_id = ?",
                        (_dumps_finite_json(meta, name="metadata"), now, execution_id),
                    )
                conn.execute("COMMIT")
                return lease, won
            except BaseException:  # pragma: no cover - transaction rollback guard
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def mark_recovery_complete(
        self,
        execution_id: str,  # Execution ID whose prior-epoch recovery finished
        *,
        fencing_epoch: int,  # Recovery epoch that completed sealing
    ) -> bool:  # True when recovered_from_epoch was atomically set to fencing_epoch
        """Atomically CAS-set `recovered_from_epoch = fencing_epoch` after recovery sealing finishes."""
        _require_positive_int("fencing_epoch", fencing_epoch)
        now = _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                cur = conn.execute(
                    """
                    UPDATE provrun_worker_leases
                    SET recovered_from_epoch = fencing_epoch
                    WHERE execution_id = ? AND fencing_epoch = ? AND recovered_from_epoch != fencing_epoch
                    """,
                    (execution_id, fencing_epoch),
                )
                done = cur.rowcount == 1
                if done:
                    exec_row = conn.execute(
                        "SELECT metadata_json FROM provrun_executions WHERE execution_id = ?",
                        (execution_id,),
                    ).fetchone()
                    if exec_row is not None:
                        meta = json.loads(exec_row["metadata_json"] or "{}")
                        meta["fencing_epoch"] = fencing_epoch
                        meta["recovered_from_epoch"] = fencing_epoch
                        conn.execute(
                            "UPDATE provrun_executions SET metadata_json = ?, updated_at = ? WHERE execution_id = ?",
                            (_dumps_finite_json(meta, name="metadata"), now, execution_id),
                        )
                conn.execute("COMMIT")
                return done
            except BaseException:  # pragma: no cover - transaction rollback guard
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def record_checkpoint(
        self,
        checkpoint: CheckpointRecord,  # Epoch-fenced checkpoint pointer to commit
    ) -> CheckpointRecord:  # Persisted CheckpointRecord
        """Commit a thin checkpoint pointer fenced by `provrun_worker_leases.fencing_epoch`."""
        if not isinstance(checkpoint, CheckpointRecord):
            raise RunSettingError(f"checkpoint must be a CheckpointRecord, got {type(checkpoint).__name__}")
        created = checkpoint.created_at or _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                ok, cur_epoch = self._check_lease_epoch(
                    conn, checkpoint.execution_id, checkpoint.fencing_epoch, require_lease=True
                )
                if not ok:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(
                        f"checkpoint write fenced for {checkpoint.execution_id!r}: "
                        f"got epoch {checkpoint.fencing_epoch}, active epoch {cur_epoch}"
                    )
                self._check_active_execution_status(conn, checkpoint.execution_id)
                conn.execute(
                    """
                    INSERT INTO provrun_checkpoints (
                        execution_id, attempt_id, step_seq, fencing_epoch, run_id, backend_kind,
                        messages_sha256, messages_uri, context_view_sha256, external_session_id,
                        scratch_snapshot_uri, workspace_snapshot_uri, journal_seq, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        checkpoint.execution_id,
                        checkpoint.attempt_id,
                        checkpoint.step_seq,
                        checkpoint.fencing_epoch,
                        checkpoint.run_id,
                        checkpoint.backend_kind,
                        checkpoint.messages_sha256,
                        checkpoint.messages_uri,
                        checkpoint.context_view_sha256,
                        checkpoint.external_session_id,
                        checkpoint.scratch_snapshot_uri,
                        checkpoint.workspace_snapshot_uri,
                        checkpoint.journal_seq,
                        created,
                    ),
                )
                conn.execute("COMMIT")
                return CheckpointRecord(**{**checkpoint.__dict__, "created_at": created})
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise ExecutionFencedError(f"cannot record checkpoint: {exc}") from None
            except BaseException:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def get_latest_checkpoint(
        self,
        execution_id: str,  # Execution ID to query
    ) -> CheckpointRecord | None:  # Most recent CheckpointRecord or None
        """Return the latest committed `CheckpointRecord` for `execution_id`, or `None`."""
        if not self._create and not self.path.is_file():
            return None
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            row = conn.execute(
                """
                SELECT * FROM provrun_checkpoints
                WHERE execution_id = ?
                ORDER BY fencing_epoch DESC, step_seq DESC, rowid DESC
                LIMIT 1
                """,
                (execution_id,),
            ).fetchone()
        return self._row_to_checkpoint(row) if row is not None else None

    def list_checkpoints(
        self,
        execution_id: str,  # Execution ID to query
    ) -> list[CheckpointRecord]:  # Checkpoints ordered by (fencing_epoch, step_seq, rowid) ascending
        """List committed `CheckpointRecord` rows for `execution_id`."""
        if not self._create and not self.path.is_file():
            return []
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            rows = conn.execute(
                """
                SELECT * FROM provrun_checkpoints
                WHERE execution_id = ?
                ORDER BY fencing_epoch ASC, step_seq ASC, rowid ASC
                """,
                (execution_id,),
            ).fetchall()
        return [self._row_to_checkpoint(r) for r in rows]

    def upsert_effect(
        self,
        effect: EffectRecord,  # Epoch-fenced effect record to insert or update
    ) -> EffectRecord:  # Persisted EffectRecord
        """Insert or update an effect barrier fenced by `provrun_worker_leases.fencing_epoch`."""
        if not isinstance(effect, EffectRecord):
            raise RunSettingError(f"effect must be an EffectRecord, got {type(effect).__name__}")
        now = effect.updated_at or _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                ok, cur_epoch = self._check_lease_epoch(
                    conn, effect.execution_id, effect.fencing_epoch, require_lease=True
                )
                if not ok:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(
                        f"effect write fenced for {effect.execution_id!r}: "
                        f"got epoch {effect.fencing_epoch}, active epoch {cur_epoch}"
                    )
                self._check_active_execution_status(conn, effect.execution_id)
                existing = conn.execute(
                    "SELECT * FROM provrun_effects WHERE effect_key = ?",
                    (effect.effect_key,),
                ).fetchone()
                if existing is not None:
                    existing_rec = self._row_to_effect(existing)
                    if _validate_effect_transition(existing_rec, effect):
                        conn.execute("COMMIT")
                        return existing_rec
                conn.execute(
                    """
                    INSERT INTO provrun_effects (
                        effect_key, execution_id, attempt_id, fencing_epoch, server_uri, tool_name,
                        semantics, status, request_sha256, response_sha256, response_uri,
                        grant_id, grant_consumed, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(effect_key) DO UPDATE SET
                        attempt_id=excluded.attempt_id,
                        fencing_epoch=excluded.fencing_epoch,
                        server_uri=excluded.server_uri,
                        tool_name=excluded.tool_name,
                        semantics=excluded.semantics,
                        status=excluded.status,
                        request_sha256=excluded.request_sha256,
                        response_sha256=excluded.response_sha256,
                        response_uri=excluded.response_uri,
                        grant_id=excluded.grant_id,
                        grant_consumed=excluded.grant_consumed,
                        updated_at=excluded.updated_at
                    """,
                    (
                        effect.effect_key,
                        effect.execution_id,
                        effect.attempt_id,
                        effect.fencing_epoch,
                        effect.server_uri,
                        effect.tool_name,
                        effect.semantics,
                        effect.status,
                        effect.request_sha256,
                        effect.response_sha256,
                        effect.response_uri,
                        effect.grant_id,
                        1 if effect.grant_consumed else 0,
                        now,
                    ),
                )
                conn.execute("COMMIT")
                return EffectRecord(**{**effect.__dict__, "updated_at": now})
            except BaseException:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def claim_effect_start(
        self,
        effect: EffectRecord,  # Epoch-fenced EffectRecord with status='started' to claim atomically
    ) -> tuple[EffectRecord, bool]:  # (persisted_or_existing_record, claimed)
        """Atomically claim ``status='started'`` under ``BEGIN IMMEDIATE``, never allowing ``started -> started``."""
        if not isinstance(effect, EffectRecord):
            raise RunSettingError(f"effect must be an EffectRecord, got {type(effect).__name__}")
        if effect.status != "started":
            raise RunSettingError(f"claim_effect_start requires status='started', got {effect.status!r}")
        now = effect.updated_at or _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                ok, cur_epoch = self._check_lease_epoch(
                    conn, effect.execution_id, effect.fencing_epoch, require_lease=True
                )
                if not ok:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(
                        f"effect claim fenced for {effect.execution_id!r}: "
                        f"got epoch {effect.fencing_epoch}, active epoch {cur_epoch}"
                    )
                self._check_active_execution_status(conn, effect.execution_id)
                existing = conn.execute(
                    "SELECT * FROM provrun_effects WHERE effect_key = ?",
                    (effect.effect_key,),
                ).fetchone()
                if existing is not None:
                    existing_rec = self._row_to_effect(existing)
                    if existing_rec.status == "started":
                        conn.execute("ROLLBACK")
                        return existing_rec, False
                    try:
                        _validate_effect_transition(existing_rec, effect)
                    except ExecutionFencedError:
                        conn.execute("ROLLBACK")
                        return existing_rec, False
                    conn.execute(
                        """
                        UPDATE provrun_effects
                        SET attempt_id = ?, fencing_epoch = ?, status = 'started',
                            grant_id = ?, grant_consumed = ?, updated_at = ?
                        WHERE effect_key = ? AND execution_id = ?
                        """,
                        (
                            effect.attempt_id,
                            effect.fencing_epoch,
                            effect.grant_id,
                            1 if effect.grant_consumed else 0,
                            now,
                            effect.effect_key,
                            effect.execution_id,
                        ),
                    )
                    conn.execute("COMMIT")
                    return (
                        EffectRecord(
                            **{
                                **existing_rec.__dict__,
                                "attempt_id": effect.attempt_id,
                                "fencing_epoch": effect.fencing_epoch,
                                "status": "started",
                                "grant_id": effect.grant_id,
                                "grant_consumed": effect.grant_consumed,
                                "updated_at": now,
                            }
                        ),
                        True,
                    )
                conn.execute(
                    """
                    INSERT INTO provrun_effects (
                        effect_key, execution_id, attempt_id, fencing_epoch, server_uri, tool_name,
                        semantics, status, request_sha256, response_sha256, response_uri,
                        grant_id, grant_consumed, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'started', ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        effect.effect_key,
                        effect.execution_id,
                        effect.attempt_id,
                        effect.fencing_epoch,
                        effect.server_uri,
                        effect.tool_name,
                        effect.semantics,
                        effect.request_sha256,
                        effect.response_sha256,
                        effect.response_uri,
                        effect.grant_id,
                        1 if effect.grant_consumed else 0,
                        now,
                    ),
                )
                conn.execute("COMMIT")
                return EffectRecord(**{**effect.__dict__, "updated_at": now}), True
            except BaseException:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def get_effect(
        self,
        effect_key: str,  # Effect barrier primary key
    ) -> EffectRecord | None:  # Stored EffectRecord or None
        """Fetch one `EffectRecord` by `effect_key`."""
        if not self._create and not self.path.is_file():
            return None
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            row = conn.execute(
                "SELECT * FROM provrun_effects WHERE effect_key = ?",
                (effect_key,),
            ).fetchone()
        return self._row_to_effect(row) if row is not None else None

    def list_effects(
        self,
        execution_id: str,  # Owning execution ID
        *,
        status: str | None = None,  # Optional status filter
    ) -> list[EffectRecord]:  # Matching EffectRecord rows
        """List `EffectRecord` rows for `execution_id`, optionally filtered by `status`."""
        if status is not None and status not in EFFECT_STATUSES:
            raise RunSettingError(f"invalid effect status {status!r}")
        if not self._create and not self.path.is_file():
            return []
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            if status is not None:
                rows = conn.execute(
                    "SELECT * FROM provrun_effects WHERE execution_id = ? AND status = ? ORDER BY updated_at ASC",
                    (execution_id, status),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM provrun_effects WHERE execution_id = ? ORDER BY updated_at ASC",
                    (execution_id,),
                ).fetchall()
        return [self._row_to_effect(r) for r in rows]

    def reconcile_started_effects(
        self,
        execution_id: str,  # Execution ID undergoing crash recovery
        *,
        fencing_epoch: int,  # Active recovery fencing epoch
    ) -> tuple[list[EffectRecord], list[EffectRecord]]:  # (ambiguous_effects, failed_effects)
        """Mark started effects under `fencing_epoch` as `ambiguous` for `unsafe_to_retry` and `failed` otherwise."""
        _require_positive_int("fencing_epoch", fencing_epoch)
        now = _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                lease_row = conn.execute(
                    "SELECT fencing_epoch, recovered_from_epoch FROM provrun_worker_leases WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if (
                    lease_row is None
                    or int(lease_row["fencing_epoch"]) != fencing_epoch
                    or int(lease_row["recovered_from_epoch"]) == int(lease_row["fencing_epoch"])
                ):
                    conn.execute("ROLLBACK")
                    cur_epoch = int(lease_row["fencing_epoch"]) if lease_row is not None else 0
                    raise ExecutionFencedError(
                        f"effect recovery fenced for {execution_id!r}: requires active recovery lease at epoch "
                        f"{fencing_epoch} (active epoch {cur_epoch})"
                    )
                rows = conn.execute(
                    "SELECT * FROM provrun_effects WHERE execution_id = ? AND status = 'started'",
                    (execution_id,),
                ).fetchall()
                ambiguous: list[EffectRecord] = []
                failed: list[EffectRecord] = []
                for row in rows:
                    eff = self._row_to_effect(row)
                    new_status = "ambiguous" if eff.semantics == "unsafe_to_retry" else "failed"
                    conn.execute(
                        """
                        UPDATE provrun_effects
                        SET status = ?, fencing_epoch = ?, updated_at = ?
                        WHERE effect_key = ? AND execution_id = ? AND status = 'started'
                        """,
                        (new_status, fencing_epoch, now, eff.effect_key, execution_id),
                    )
                    updated = EffectRecord(
                        **{**eff.__dict__, "status": new_status, "fencing_epoch": fencing_epoch, "updated_at": now}
                    )
                    if new_status == "ambiguous":
                        ambiguous.append(updated)
                    else:
                        failed.append(updated)
                conn.execute("COMMIT")
                return ambiguous, failed
            except BaseException:  # pragma: no cover - transaction rollback guard
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def open_wait(
        self,
        wait: WaitRecord,  # Typed wait record fenced by fencing_epoch
        *,
        event_payload: Mapping[str, Any] | None = None,  # Optional non-body metadata (reason/source/surface)
    ) -> tuple[WaitRecord, int]:  # (persisted WaitRecord, wait_event_seq)
        """Open a durable wait, append `wait_opened` to `provrun_wait_events`, and enqueue an outbox row."""
        if not isinstance(wait, WaitRecord):
            raise RunSettingError(f"wait must be a WaitRecord, got {type(wait).__name__}")
        if wait.status != "active":
            raise RunSettingError(f"open_wait requires status='active', got {wait.status!r}")
        now = wait.created_at or _utc_now()
        persisted = WaitRecord(**{**wait.__dict__, "created_at": now})
        summary = _safe_wait_event_payload(persisted, event_payload)
        encoded_summary = _dumps_finite_json(summary, name="event_payload")
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                ok, cur_epoch = self._check_lease_epoch(
                    conn, persisted.execution_id, persisted.fencing_epoch, require_lease=True
                )
                if not ok:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(
                        f"open_wait fenced for {persisted.execution_id!r}: "
                        f"got epoch {persisted.fencing_epoch}, active epoch {cur_epoch}"
                    )
                self._check_active_execution_status(conn, persisted.execution_id)
                conn.execute(
                    """
                    INSERT INTO provrun_waits (
                        wait_id, execution_id, attempt_id, fencing_epoch, run_id, step_seq, wait_key,
                        kind, prompt_text, context_json, response_schema_json, ui_doc_text, ui_doc_ast_json,
                        ui_hints_json, policy_rule, required_roles_json, quorum_policy, forbid_self_approval,
                        requested_by_principal_id, requested_by_actor, status, deadline_at,
                        resolved_by_principal_id, resolved_by_actor, decision, response_json, grant_id,
                        created_at, resolved_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        persisted.wait_id,
                        persisted.execution_id,
                        persisted.attempt_id,
                        persisted.fencing_epoch,
                        persisted.run_id,
                        persisted.step_seq,
                        persisted.wait_key,
                        persisted.kind,
                        persisted.prompt_text,
                        persisted.context_json,
                        persisted.response_schema_json,
                        persisted.ui_doc_text,
                        persisted.ui_doc_ast_json,
                        persisted.ui_hints_json,
                        persisted.policy_rule,
                        persisted.required_roles_json,
                        persisted.quorum_policy,
                        1 if persisted.forbid_self_approval else 0,
                        persisted.requested_by_principal_id,
                        persisted.requested_by_actor,
                        persisted.status,
                        persisted.deadline_at,
                        persisted.resolved_by_principal_id,
                        persisted.resolved_by_actor,
                        persisted.decision,
                        persisted.response_json,
                        persisted.grant_id,
                        persisted.created_at,
                        persisted.resolved_at,
                    ),
                )
                cur_ev = conn.execute(
                    """
                    INSERT INTO provrun_wait_events (wait_id, execution_id, event_type, payload_json, created_at)
                    VALUES (?, ?, 'wait_opened', ?, ?)
                    """,
                    (persisted.wait_id, persisted.execution_id, encoded_summary, now),
                )
                seq = int(cur_ev.lastrowid or 0)
                self._enqueue_outbox_in_tx(
                    conn,
                    execution_id=persisted.execution_id,
                    fencing_epoch=persisted.fencing_epoch,
                    attempt_id=persisted.attempt_id,
                    event_type="wait_opened",
                    payload=summary,
                    idempotency_key=f"wait-opened-{persisted.wait_id}",
                    created_at=now,
                )
                conn.execute("COMMIT")
                return persisted, seq
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise ExecutionFencedError(f"cannot open wait {persisted.wait_id!r}: {exc}") from None
            except BaseException:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def get_wait(
        self,
        wait_id: str,  # Wait identifier
    ) -> WaitRecord | None:  # Stored WaitRecord or None
        """Fetch one `WaitRecord` by `wait_id`."""
        if not self._create and not self.path.is_file():
            return None
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            row = conn.execute("SELECT * FROM provrun_waits WHERE wait_id = ?", (wait_id,)).fetchone()
        return self._row_to_wait(row) if row is not None else None

    def get_active_wait(
        self,
        execution_id: str,  # Owning execution ID
    ) -> WaitRecord | None:  # Active WaitRecord or None
        """Fetch the active `WaitRecord` for `execution_id`, if any."""
        if not self._create and not self.path.is_file():
            return None
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            row = conn.execute(
                "SELECT * FROM provrun_waits WHERE execution_id = ? AND status = 'active' LIMIT 1",
                (execution_id,),
            ).fetchone()
        return self._row_to_wait(row) if row is not None else None

    def get_wait_by_key(
        self,
        execution_id: str,  # Owning execution ID
        wait_key: str,  # Host-prefixed wait_key
    ) -> WaitRecord | None:  # Matching WaitRecord or None
        """Fetch a `WaitRecord` by `(execution_id, wait_key)`."""
        if not self._create and not self.path.is_file():
            return None
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            row = conn.execute(
                "SELECT * FROM provrun_waits WHERE execution_id = ? AND wait_key = ? LIMIT 1",
                (execution_id, wait_key),
            ).fetchone()
        return self._row_to_wait(row) if row is not None else None

    def list_waits_by_key_prefix(
        self,
        execution_id: str,  # Owning execution ID
        wait_key_prefix: str,  # Host-prefixed wait_key prefix (for example "deferred:1:")
    ) -> list[WaitRecord]:  # Matching WaitRecord rows ordered newest first without truncation
        """Return every `WaitRecord` for `execution_id` whose `wait_key` starts with `wait_key_prefix`."""
        _validate_exec_id(execution_id)
        prefix = _require_non_empty_str("wait_key_prefix", wait_key_prefix)
        if not self._create and not self.path.is_file():
            return []
        upper = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            rows = conn.execute(
                """
                SELECT * FROM provrun_waits
                WHERE execution_id = ? AND wait_key >= ? AND wait_key < ?
                ORDER BY created_at DESC, rowid DESC
                """,
                (execution_id, prefix, upper),
            ).fetchall()
        return [self._row_to_wait(r) for r in rows]

    def list_waits(
        self,
        *,
        status: str | None = None,  # Optional status filter
        execution_id: str | None = None,  # Optional execution_id filter
        kind: str | None = None,  # Optional wait kind filter
        limit: int = 100,  # Maximum waits returned
    ) -> list[WaitRecord]:  # Matching waits ordered newest first
        """List `WaitRecord` rows with optional `status`, `execution_id`, and `kind` filters."""
        if status is not None and status not in WAIT_STATUSES:
            raise RunSettingError(f"invalid wait status {status!r}")
        if execution_id is not None:
            _validate_exec_id(execution_id)
        if kind is not None and kind not in WAIT_KINDS:
            raise RunSettingError(f"invalid wait kind {kind!r}")
        safe_limit = _require_positive_int("limit", limit)
        if not self._create and not self.path.is_file():
            return []
        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if execution_id is not None:
            clauses.append("execution_id = ?")
            params.append(execution_id)
        if kind is not None:
            clauses.append("kind = ?")
            params.append(kind)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(safe_limit)
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            rows = conn.execute(
                f"SELECT * FROM provrun_waits {where} ORDER BY created_at DESC, rowid DESC LIMIT ?",
                params,
            ).fetchall()
        return [self._row_to_wait(r) for r in rows]

    def resolve_wait(
        self,
        wait_id: str,  # Active wait identifier to resolve
        *,
        status: str,  # Resolved status ("approved", "rejected", "answered", or "cancelled")
        decision: str,  # Decision label recorded on the wait
        response_json: str,  # Validated JSON response string
        resolved_by_principal_id: str,  # Resolving principal ID
        resolved_by_actor: str,  # Resolving actor label
        grant_id: str | None = None,  # Optional grant ID minted on approval
        now_iso: str | None = None,  # Optional UTC ISO comparison timestamp
    ) -> tuple[WaitRecord | None, bool, int | None]:  # (wait_or_None, resolved, event_seq_or_None)
        """Atomically resolve an active wait before `deadline_at` and emit `wait_resolved` once.

        Refuses non-cancelled resolution when the owning execution is already terminal.
        """
        clean_wait_id = _require_non_empty_str("wait_id", wait_id)
        if status not in ("approved", "rejected", "answered", "cancelled"):
            raise RunSettingError(f"invalid resolved wait status {status!r}")
        clean_decision = _require_non_empty_str("decision", decision)
        _require_finite_json_str("response_json", response_json)
        clean_principal = _require_non_empty_str("resolved_by_principal_id", resolved_by_principal_id)
        clean_actor = _require_non_empty_str("resolved_by_actor", resolved_by_actor)
        clean_grant = _require_non_empty_str("grant_id", grant_id) if grant_id is not None else None
        now = _normalize_utc_iso(now_iso, field_name="now_iso") if now_iso is not None else _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if status != "cancelled":
                    exec_row = conn.execute(
                        """
                        SELECT w.execution_id, e.status AS exec_status
                        FROM provrun_waits w
                        JOIN provrun_executions e ON e.execution_id = w.execution_id
                        WHERE w.wait_id = ?
                        """,
                        (clean_wait_id,),
                    ).fetchone()
                    if exec_row is not None and str(exec_row["exec_status"]) in TERMINAL_EXECUTION_STATUSES:
                        conn.execute("ROLLBACK")
                        raise ExecutionFencedError(
                            f"cannot resolve wait {clean_wait_id!r} as {status!r}: "
                            f"execution {exec_row['execution_id']!r} is terminal ({exec_row['exec_status']!r})"
                        )
                cur = conn.execute(
                    """
                    UPDATE provrun_waits
                    SET status = ?, decision = ?, response_json = ?,
                        resolved_by_principal_id = ?, resolved_by_actor = ?,
                        grant_id = ?, resolved_at = ?
                    WHERE wait_id = ? AND status = 'active'
                      AND (deadline_at IS NULL OR deadline_at > ?)
                    """,
                    (
                        status,
                        clean_decision,
                        response_json,
                        clean_principal,
                        clean_actor,
                        clean_grant,
                        now,
                        clean_wait_id,
                        now,
                    ),
                )
                won = cur.rowcount == 1
                row = conn.execute("SELECT * FROM provrun_waits WHERE wait_id = ?", (clean_wait_id,)).fetchone()
                if row is None:
                    conn.execute("COMMIT")
                    return None, False, None
                wait = self._row_to_wait(row)
                seq: int | None = None
                if won:
                    summary = _safe_wait_event_payload(wait)
                    ev_cur = conn.execute(
                        """
                        INSERT INTO provrun_wait_events (wait_id, execution_id, event_type, payload_json, created_at)
                        VALUES (?, ?, 'wait_resolved', ?, ?)
                        """,
                        (wait.wait_id, wait.execution_id, _dumps_finite_json(summary, name="event_payload"), now),
                    )
                    seq = int(ev_cur.lastrowid or 0)
                conn.execute("COMMIT")
                return wait, won, seq
            except BaseException:  # pragma: no cover - transaction rollback guard
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def expire_overdue_waits(
        self,
        *,
        now_iso: str | None = None,  # Optional UTC ISO comparison timestamp
        execution_id: str | None = None,  # Optional execution_id filter
    ) -> list[tuple[WaitRecord, int]]:  # List of (expired_wait, wait_event_seq)
        """Atomically transition overdue active waits to `timed_out` and append `wait_expired`."""
        now = _normalize_utc_iso(now_iso, field_name="now_iso") if now_iso is not None else _utc_now()
        if execution_id is not None:
            _validate_exec_id(execution_id)
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if execution_id is not None:
                    rows = conn.execute(
                        """
                        SELECT wait_id FROM provrun_waits
                        WHERE status = 'active' AND deadline_at IS NOT NULL AND deadline_at <= ?
                          AND execution_id = ?
                        """,
                        (now, execution_id),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT wait_id FROM provrun_waits
                        WHERE status = 'active' AND deadline_at IS NOT NULL AND deadline_at <= ?
                        """,
                        (now,),
                    ).fetchall()
                expired: list[tuple[WaitRecord, int]] = []
                for r in rows:
                    wid = r["wait_id"]
                    cur = conn.execute(
                        """
                        UPDATE provrun_waits
                        SET status = 'timed_out',
                            resolved_by_principal_id = NULL,
                            resolved_by_actor = NULL,
                            decision = NULL,
                            response_json = NULL,
                            grant_id = NULL,
                            resolved_at = ?
                        WHERE wait_id = ? AND status = 'active' AND deadline_at IS NOT NULL AND deadline_at <= ?
                        """,
                        (now, wid, now),
                    )
                    if cur.rowcount == 1:
                        w_row = conn.execute("SELECT * FROM provrun_waits WHERE wait_id = ?", (wid,)).fetchone()
                        assert w_row is not None
                        wait = self._row_to_wait(w_row)
                        summary = _safe_wait_event_payload(wait)
                        ev_cur = conn.execute(
                            """
                            INSERT INTO provrun_wait_events
                                (wait_id, execution_id, event_type, payload_json, created_at)
                            VALUES (?, ?, 'wait_expired', ?, ?)
                            """,
                            (wait.wait_id, wait.execution_id, _dumps_finite_json(summary, name="event_payload"), now),
                        )
                        expired.append((wait, int(ev_cur.lastrowid or 0)))
                conn.execute("COMMIT")
                return expired
            except BaseException:  # pragma: no cover - transaction rollback guard
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def list_wait_events(
        self,
        *,
        after_seq: int = 0,  # Return wait events strictly after after_seq
        limit: int = 200,  # Maximum events returned
    ) -> list[WaitEventRecord]:  # WaitEventRecord rows ordered by seq ascending
        """List numbered wait events after `after_seq` for restart-safe SSE replay."""
        safe_after = _require_non_negative_int("after_seq", after_seq)
        safe_limit = _require_positive_int("limit", limit)
        if not self._create and not self.path.is_file():
            return []
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            rows = conn.execute(
                "SELECT * FROM provrun_wait_events WHERE seq > ? ORDER BY seq ASC LIMIT ?",
                (safe_after, safe_limit),
            ).fetchall()
        return [self._row_to_wait_event(r) for r in rows]

    def enqueue_steer(
        self,
        execution_id: str,  # Execution ID receiving the steering message
        *,
        steer_id: str,  # Unique steering message ID
        author_principal_id: str,  # Author principal ID
        author_actor: str,  # Author actor label
        body_text: str,  # Steering message body
    ) -> SteerMessage:  # Persisted SteerMessage with assigned seq
        """Enqueue a crash-safe steering message with a monotonic sequence number."""
        _validate_exec_id(execution_id)
        clean_steer_id = _require_non_empty_str("steer_id", steer_id)
        clean_principal = _require_non_empty_str("author_principal_id", author_principal_id)
        clean_actor = _require_non_empty_str("author_actor", author_actor)
        clean_body = _require_non_empty_str("body_text", body_text)
        now = _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                exec_row = conn.execute(
                    "SELECT status FROM provrun_executions WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if exec_row is None:
                    conn.execute("ROLLBACK")
                    raise ProvrunError(f"execution {execution_id!r} not found")
                if exec_row["status"] in TERMINAL_EXECUTION_STATUSES:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(f"cannot steer terminal execution {execution_id!r}")
                seq_row = conn.execute(
                    "SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM provrun_steer_inbox WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                seq = int(seq_row["next_seq"]) if seq_row is not None else 1
                conn.execute(
                    """
                    INSERT INTO provrun_steer_inbox (
                        steer_id, execution_id, seq, author_principal_id, author_actor, body_text, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (clean_steer_id, execution_id, seq, clean_principal, clean_actor, clean_body, now),
                )
                conn.execute("COMMIT")
                return SteerMessage(
                    steer_id=clean_steer_id,
                    execution_id=execution_id,
                    seq=seq,
                    author_principal_id=clean_principal,
                    author_actor=clean_actor,
                    body_text=clean_body,
                    created_at=now,
                )
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise ExecutionFencedError(f"cannot enqueue steer {clean_steer_id!r}: {exc}") from None
            except BaseException:
                if conn.in_transaction:  # pragma: no cover - error rollback guard
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def get_steer_message(
        self,
        steer_id: str,  # Steering message identifier to look up
    ) -> SteerMessage | None:  # Persisted SteerMessage, or None when absent
        """Return one persisted steering message by `steer_id`, or `None` when absent."""
        clean_steer_id = _require_non_empty_str("steer_id", steer_id)
        if not self._create and not self.path.is_file():
            return None
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            row = conn.execute(
                "SELECT * FROM provrun_steer_inbox WHERE steer_id = ?",
                (clean_steer_id,),
            ).fetchone()
        return self._row_to_steer(row) if row is not None else None

    def list_unconsumed_steer(
        self,
        execution_id: str,  # Execution ID whose pending steering inbox is read
    ) -> list[SteerMessage]:  # Unconsumed SteerMessage rows in seq order without mutating consumed_at
        """Return pending unconsumed steering messages for `execution_id` without marking them consumed."""
        _validate_exec_id(execution_id)
        if not self._create and not self.path.is_file():
            return []
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            rows = conn.execute(
                """
                SELECT * FROM provrun_steer_inbox
                WHERE execution_id = ? AND consumed_at IS NULL
                ORDER BY seq ASC
                """,
                (execution_id,),
            ).fetchall()
        return [self._row_to_steer(r) for r in rows]

    def mark_steer_consumed(
        self,
        execution_id: str,  # Execution ID whose steering messages are marked consumed
        steer_ids: Sequence[str],  # Specific steer_id values already persisted in a checkpoint
        *,
        attempt_id: str,  # Attempt consuming the messages
        fencing_epoch: int,  # Active fencing epoch of the worker
    ) -> list[SteerMessage]:  # Newly consumed SteerMessage rows in seq order
        """Atomically mark specific unconsumed steering rows consumed under `fencing_epoch`."""
        _validate_exec_id(execution_id)
        clean_attempt_id = _require_non_empty_str("attempt_id", attempt_id)
        _require_positive_int("fencing_epoch", fencing_epoch)
        clean_ids: list[str] = []
        seen: set[str] = set()
        for raw_id in steer_ids:
            cid = _require_non_empty_str("steer_id", raw_id)
            if cid not in seen:
                seen.add(cid)
                clean_ids.append(cid)
        if not clean_ids:
            return []
        now = _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                ok, cur_epoch = self._check_lease_epoch(conn, execution_id, fencing_epoch, require_lease=True)
                if not ok:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(
                        f"mark_steer_consumed fenced for {execution_id!r}: "
                        f"got epoch {fencing_epoch}, active epoch {cur_epoch}"
                    )
                self._check_active_execution_status(conn, execution_id)
                placeholders = ",".join("?" for _ in clean_ids)
                rows = conn.execute(
                    f"""
                    SELECT * FROM provrun_steer_inbox
                    WHERE execution_id = ? AND consumed_at IS NULL AND steer_id IN ({placeholders})
                    ORDER BY seq ASC
                    """,
                    (execution_id, *clean_ids),
                ).fetchall()
                if rows:
                    row_ids = [str(r["steer_id"]) for r in rows]
                    upd_placeholders = ",".join("?" for _ in row_ids)
                    conn.execute(
                        f"""
                        UPDATE provrun_steer_inbox
                        SET consumed_attempt_id = ?, consumed_at = ?
                        WHERE execution_id = ? AND consumed_at IS NULL AND steer_id IN ({upd_placeholders})
                        """,
                        (clean_attempt_id, now, execution_id, *row_ids),
                    )
                conn.execute("COMMIT")
                return [
                    SteerMessage(
                        **{
                            **self._row_to_steer(r).__dict__,
                            "consumed_attempt_id": clean_attempt_id,
                            "consumed_at": now,
                        }
                    )
                    for r in rows
                ]
            except BaseException:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def drain_steer_inbox(
        self,
        execution_id: str,  # Execution ID draining unconsumed messages
        *,
        attempt_id: str,  # Attempt consuming the messages
        fencing_epoch: int,  # Active fencing epoch of the worker
    ) -> list[SteerMessage]:  # Newly consumed SteerMessage rows in seq order
        """Atomically mark and return unconsumed steering messages fenced by `fencing_epoch`."""
        clean_attempt_id = _require_non_empty_str("attempt_id", attempt_id)
        _require_positive_int("fencing_epoch", fencing_epoch)
        now = _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                ok, cur_epoch = self._check_lease_epoch(conn, execution_id, fencing_epoch, require_lease=True)
                if not ok:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(
                        f"drain_steer_inbox fenced for {execution_id!r}: "
                        f"got epoch {fencing_epoch}, active epoch {cur_epoch}"
                    )
                self._check_active_execution_status(conn, execution_id)
                rows = conn.execute(
                    """
                    SELECT * FROM provrun_steer_inbox
                    WHERE execution_id = ? AND consumed_at IS NULL
                    ORDER BY seq ASC
                    """,
                    (execution_id,),
                ).fetchall()
                if rows:
                    conn.execute(
                        """
                        UPDATE provrun_steer_inbox
                        SET consumed_attempt_id = ?, consumed_at = ?
                        WHERE execution_id = ? AND consumed_at IS NULL
                        """,
                        (clean_attempt_id, now, execution_id),
                    )
                conn.execute("COMMIT")
                return [
                    SteerMessage(
                        **{
                            **self._row_to_steer(r).__dict__,
                            "consumed_attempt_id": clean_attempt_id,
                            "consumed_at": now,
                        }
                    )
                    for r in rows
                ]
            except BaseException:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def upsert_session(
        self,
        session: SessionRecord,  # Session head pointer to insert or update
    ) -> SessionRecord:  # Persisted SessionRecord
        """Insert or update a multi-run session head pointer in `provrun_sessions`."""
        if not isinstance(session, SessionRecord):
            raise RunSettingError(f"session must be a SessionRecord, got {type(session).__name__}")
        now = session.updated_at or _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    """
                    INSERT INTO provrun_sessions (
                        session_id, scope_id, app_uri, latest_execution_id, latest_run_id,
                        latest_checkpoint_at, context_pack_uri, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(session_id) DO UPDATE SET
                        scope_id=CASE
                            WHEN excluded.scope_id != '' THEN excluded.scope_id
                            ELSE provrun_sessions.scope_id
                        END,
                        app_uri=COALESCE(excluded.app_uri, provrun_sessions.app_uri),
                        latest_execution_id=COALESCE(
                            excluded.latest_execution_id, provrun_sessions.latest_execution_id
                        ),
                        latest_run_id=COALESCE(excluded.latest_run_id, provrun_sessions.latest_run_id),
                        latest_checkpoint_at=COALESCE(
                            excluded.latest_checkpoint_at, provrun_sessions.latest_checkpoint_at
                        ),
                        context_pack_uri=COALESCE(excluded.context_pack_uri, provrun_sessions.context_pack_uri),
                        updated_at=excluded.updated_at
                    """,
                    (
                        session.session_id,
                        session.scope_id,
                        session.app_uri,
                        session.latest_execution_id,
                        session.latest_run_id,
                        session.latest_checkpoint_at,
                        session.context_pack_uri,
                        now,
                    ),
                )
                row = conn.execute(
                    "SELECT * FROM provrun_sessions WHERE session_id = ?",
                    (session.session_id,),
                ).fetchone()
                conn.execute("COMMIT")
                assert row is not None
                return self._row_to_session(row)
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise ProvrunError(f"cannot upsert session {session.session_id!r}: {exc}") from None
            except BaseException:  # pragma: no cover - transaction rollback guard
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    def get_session(
        self,
        session_id: str,  # Session identifier
    ) -> SessionRecord | None:  # Stored SessionRecord or None
        """Fetch one `SessionRecord` by `session_id`."""
        if not self._create and not self.path.is_file():
            return None
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            row = conn.execute("SELECT * FROM provrun_sessions WHERE session_id = ?", (session_id,)).fetchone()
        return self._row_to_session(row) if row is not None else None

    def list_sessions(
        self,
        *,
        scope_id: str | None = None,  # Optional scope_id filter
        app_uri: str | None = None,  # Optional app_uri filter
        limit: int = 100,  # Maximum sessions returned
    ) -> list[SessionRecord]:  # Matching SessionRecord rows ordered newest first
        """List `SessionRecord` rows filtered by optional `scope_id` and `app_uri`."""
        safe_limit = _require_positive_int("limit", limit)
        if not self._create and not self.path.is_file():
            return []
        clauses: list[str] = []
        params: list[Any] = []
        if scope_id is not None:
            clauses.append("scope_id = ?")
            params.append(scope_id)
        if app_uri is not None:
            clauses.append("app_uri = ?")
            params.append(app_uri)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(safe_limit)
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            rows = conn.execute(
                f"SELECT * FROM provrun_sessions {where} ORDER BY updated_at DESC LIMIT ?",
                params,
            ).fetchall()
        return [self._row_to_session(r) for r in rows]

    @staticmethod
    def _enqueue_outbox_in_tx(
        conn: sqlite3.Connection,
        *,
        execution_id: str,
        fencing_epoch: int,
        attempt_id: str,
        event_type: str,
        payload: Mapping[str, Any],
        idempotency_key: str,
        created_at: str,
        domain_refs: Sequence[str] = (),
    ) -> None:
        """Append one idempotent outbox entry inside an open `BEGIN IMMEDIATE` transaction."""
        _validate_exec_id(execution_id)
        eff_epoch = _require_positive_int("fencing_epoch", fencing_epoch)
        clean_attempt_id = _require_non_empty_str("attempt_id", attempt_id)
        clean_event_type = _require_non_empty_str("event_type", event_type)
        clean_idem = _require_non_empty_str("idempotency_key", idempotency_key)
        existing = conn.execute(
            "SELECT outbox_id FROM provrun_journal_outbox WHERE execution_id = ? AND idempotency_key = ?",
            (execution_id, clean_idem),
        ).fetchone()
        if existing is not None:
            return
        row = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM provrun_journal_outbox "
            "WHERE execution_id = ? AND fencing_epoch = ?",
            (execution_id, eff_epoch),
        ).fetchone()
        next_seq = int(row["next_seq"]) if row is not None else 1
        conn.execute(
            """
            INSERT INTO provrun_journal_outbox (
                execution_id, fencing_epoch, seq, attempt_id, event_type,
                payload_json, domain_refs_json, idempotency_key, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                execution_id,
                eff_epoch,
                next_seq,
                clean_attempt_id,
                clean_event_type,
                _dumps_finite_json(dict(payload), name="payload"),
                _dumps_finite_json(list(domain_refs), name="domain_refs"),
                clean_idem,
                created_at,
            ),
        )

    def list_pending_outbox(
        self,
        execution_id: str | None = None,  # Optional execution_id filter
        *,
        limit: int = 500,  # Maximum pending outbox entries returned (capped at 5000)
    ) -> list[JournalOutboxEntry]:  # Unflushed JournalOutboxEntry rows ordered by outbox_id ascending
        """Return unflushed journal outbox entries committed atomically with execution state."""
        if execution_id is not None:
            _validate_exec_id(execution_id)
        safe_limit = min(_require_positive_int("limit", limit), 5000)
        if not self._create and not self.path.is_file():
            return []
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            if execution_id is not None:
                rows = conn.execute(
                    "SELECT * FROM provrun_journal_outbox WHERE execution_id = ? AND flushed_at IS NULL "
                    "ORDER BY outbox_id ASC LIMIT ?",
                    (execution_id, safe_limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM provrun_journal_outbox WHERE flushed_at IS NULL ORDER BY outbox_id ASC LIMIT ?",
                    (safe_limit,),
                ).fetchall()
        entries: list[JournalOutboxEntry] = []
        for row in rows:
            payload = json.loads(row["payload_json"]) if row["payload_json"] else {}
            refs = tuple(json.loads(row["domain_refs_json"])) if row["domain_refs_json"] else ()
            entries.append(
                JournalOutboxEntry(
                    outbox_id=int(row["outbox_id"]),
                    record=JournalRecord(
                        execution_id=str(row["execution_id"]),
                        fencing_epoch=int(row["fencing_epoch"]),
                        seq=int(row["seq"]),
                        attempt_id=str(row["attempt_id"]),
                        event_type=str(row["event_type"]),
                        payload=payload if isinstance(payload, dict) else {},
                        domain_refs=refs,
                        idempotency_key=str(row["idempotency_key"]),
                        created_at=str(row["created_at"]),
                    ),
                    flushed_at=row["flushed_at"],
                )
            )
        return entries

    def mark_outbox_flushed(
        self,
        outbox_ids: Sequence[int],  # Outbox row identifiers already exported to JournalBackend
    ) -> int:  # Number of outbox rows marked flushed
        """Mark committed journal outbox rows as exported to the archive `JournalBackend`."""
        ids: list[int] = []
        seen: set[int] = set()
        for raw_id in outbox_ids:
            valid_id = _require_positive_int("outbox_id", raw_id)
            if valid_id not in seen:
                seen.add(valid_id)
                ids.append(valid_id)
        if not ids:
            return 0
        now = _utc_now()
        updated = 0
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                for start in range(0, len(ids), _OUTBOX_MARK_CHUNK_SIZE):
                    chunk = ids[start : start + _OUTBOX_MARK_CHUNK_SIZE]
                    placeholders = ",".join("?" for _ in chunk)
                    cur = conn.execute(
                        f"UPDATE provrun_journal_outbox SET flushed_at = ? "
                        f"WHERE outbox_id IN ({placeholders}) AND flushed_at IS NULL",
                        (now, *chunk),
                    )
                    updated += int(cur.rowcount)
                conn.execute("COMMIT")
                return updated
            except BaseException:  # pragma: no cover - transaction rollback guard
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise


def flush_journal_outbox(
    store: ExecutionStore,  # ExecutionStore holding committed transactional outbox rows
    journal: JournalBackend,  # Archive JournalBackend receiving idempotent epoch batches
    execution_id: str | None = None,  # Optional execution_id to flush, or None for all pending
) -> int:  # Number of outbox records exported and marked flushed
    """Drain committed `provrun_journal_outbox` rows into `JournalBackend` idempotently."""
    flushed = 0
    stalled_ids: set[int] = set()
    while True:
        pending = store.list_pending_outbox(execution_id)
        if not pending:
            return flushed
        current_ids = {entry.outbox_id for entry in pending}
        if stalled_ids and (current_ids & stalled_ids):
            raise ProvrunError("journal outbox flush made no progress")
        batch_marked = 0
        for entry in pending:
            rec = entry.record
            for attempt in range(3):
                existing_recs = journal.read_since(rec.execution_id, fencing_epoch=rec.fencing_epoch)
                matched = next((r for r in existing_recs if r.idempotency_key == rec.idempotency_key), None)
                target_seq = (
                    matched.seq if matched is not None else ((existing_recs[-1].seq + 1) if existing_recs else 1)
                )
                out_rec = JournalRecord(
                    execution_id=rec.execution_id,
                    fencing_epoch=rec.fencing_epoch,
                    seq=target_seq,
                    attempt_id=rec.attempt_id,
                    event_type=rec.event_type,
                    payload=dict(rec.payload),
                    domain_refs=rec.domain_refs,
                    idempotency_key=rec.idempotency_key,
                    created_at=rec.created_at,
                )
                try:
                    journal.append_batch(
                        rec.execution_id,
                        rec.fencing_epoch,
                        [out_rec],
                        expected_seq=target_seq - 1,
                        idempotency_key=rec.idempotency_key,
                    )
                    break
                except ExecutionFencedError:
                    if attempt == 2:
                        raise
            marked = int(store.mark_outbox_flushed([entry.outbox_id]))
            batch_marked += marked
            flushed += marked
        stalled_ids = current_ids if batch_marked == 0 else set()
