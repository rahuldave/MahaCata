"""Execution orchestrator control plane, sibling ExecutionStore and LocalProcessOrchestrator.

`Orchestrator` is the controlling and tracking seam shared by `provr` CLI runs,
Python callers, `provui` web jobs, future local Docker/Compose drivers and remote
controllers. Mutable execution state lives in a sibling SQLite file (`executions.db`)
separate from immutable `provevi` evidence (`evidence.db`).
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import uuid
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from provevi import ProfilePolicy, ProveviError

from .context import default_runs_root
from .durability_store import (
    CHECKPOINT_BACKEND_KINDS,
    DURABILITY_SCHEMA_SQL,
    EFFECT_SEMANTICS,
    EFFECT_STATUSES,
    PARKED_EXECUTION_STATUSES,
    TERMINAL_EXECUTION_STATUSES,
    WAIT_EVENT_TYPES,
    WAIT_KINDS,
    WAIT_STATUSES,
    CheckpointRecord,
    EffectRecord,
    JournalOutboxEntry,
    SessionRecord,
    SqliteDurabilityMixin,
    SteerMessage,
    WaitEventRecord,
    WaitRecord,
    WorkerLease,
    _dumps_finite_json,
    _require_finite_lease_seconds,
    _require_non_empty_str,
    _safe_wait_event_payload,
    _utc_after,
    _validate_exec_id,
    flush_journal_outbox,
)
from .errors import ExecutionFencedError, ProvrunError, RunSettingError
from .secrets import SecretLease, SecretsManager, default_secrets_manager
from .spec import RunSettings

__all__ = [
    "CHECKPOINT_BACKEND_KINDS",
    "CheckpointRecord",
    "DagNodePlan",
    "EFFECT_SEMANTICS",
    "EFFECT_STATUSES",
    "EXECUTION_KINDS",
    "EXECUTION_STATUSES",
    "EXECUTION_TOPOLOGIES",
    "EffectRecord",
    "ExecutionHandle",
    "ExecutionOutcome",
    "ExecutionPlan",
    "ExecutionStore",
    "JournalOutboxEntry",
    "LocalProcessOrchestrator",
    "Orchestrator",
    "PARKED_EXECUTION_STATUSES",
    "RuntimeConfig",
    "SessionRecord",
    "SqliteExecutionStore",
    "SteerMessage",
    "TERMINAL_EXECUTION_STATUSES",
    "WAIT_EVENT_TYPES",
    "WAIT_KINDS",
    "WAIT_STATUSES",
    "WaitEventRecord",
    "WaitRecord",
    "WorkerLease",
    "build_worker_env",
    "default_executions_db",
    "flush_journal_outbox",
    "new_execution_id",
]


def _atomic_write_json(path: Path, doc: Any, *, mode: int = 0o600) -> None:
    """Atomically write JSON to path with restricted permissions via mkstemp + os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        os.chmod(tmp_path, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, indent=2)
        os.replace(tmp_path, path)
        os.chmod(path, mode)
    except BaseException:  # pragma: no cover - atomic write cleanup guard
        tmp_path.unlink(missing_ok=True)
        raise


EXECUTION_KINDS: tuple[str, ...] = ("single_run", "dag_sweep", "judge_pass", "mlflow_copy", "tour")
EXECUTION_STATUSES: tuple[str, ...] = (
    "queued",
    "running",
    "waiting_human",
    "paused",
    "completed",
    "failed",
    "cancelled",
)
EXECUTION_TOPOLOGIES: tuple[str, ...] = ("in_process", "subprocess", "single_container", "compose", "remote")

_SAFE_BASE_ENV_KEYS: tuple[str, ...] = (
    "PATH",
    "HOME",
    "LANG",
    "LC_ALL",
    "TMPDIR",
    "VIRTUAL_ENV",
    "PYTHONPATH",
    "XDG_CACHE_HOME",
    "XDG_DATA_HOME",
)
_SAFE_CONFIG_ENV_KEYS: tuple[str, ...] = (
    "PROVCAT_CONFIG",
    "PROVCAT_CACHE",
    "PROVCAT_TENANT",
    "PROVCAT_APP",
    "PROVCAT_HOOKS",
    "PROVEVI_STORE",
    "PROVEVI_EXECUTIONS_DB",
    "PROVRUN_RUNS",
    "PROVRUN_TELEMETRY_POLICY",
)


def _atomic_write_text_secret(path: Path, text: str, *, mode: int = 0o600) -> None:
    """Atomically write a host-only secret file inside a 0o700 directory with restricted permissions."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(OSError):
        os.chmod(path.parent, 0o700)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        os.chmod(fd, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
        os.replace(tmp_path, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink(missing_ok=True)
        raise


def _append_ndjson_nofollow(path: Path, lines: Sequence[str]) -> None:
    """Append NDJSON lines under flock while refusing symlinks and looping partial os.write() calls."""
    if not lines:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(str(path), flags, 0o600)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ProvrunError(f"event_log_path {path} is not a regular file")
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            payload = "".join(lines).encode("utf-8")
            view = memoryview(payload)
            written = 0
            while written < len(payload):
                n = os.write(fd, view[written:])
                if n <= 0:
                    raise OSError(f"short write appending to {path}")
                written += n
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


_EXEC_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_MAX_SQLITE_INT = (1 << 63) - 1
_MIN_EXIT_CODE = -(1 << 31)
_MAX_EXIT_CODE = (1 << 31) - 1
_QUEUED_RECONCILE_GRACE_SECONDS = 5.0
_UNSET: Any = object()
_PROTECTED_EXECUTION_METADATA_KEYS = frozenset(
    {
        "active_wait_id",
        "parked_at",
        "fencing_epoch",
        "attempt_id",
        "attempt_index",
        "recovered_from_epoch",
        "cancel_requested",
        "recoverable",
        "queued_for_dispatch",
    }
)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS provrun_executions (
    execution_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    orchestrator_name TEXT NOT NULL,
    topology TEXT NOT NULL,
    status TEXT NOT NULL,
    run_ids_json TEXT NOT NULL,
    external_ref TEXT,
    requested_by TEXT NOT NULL,
    event_log_path TEXT,
    log_path TEXT,
    started_at TEXT,
    finished_at TEXT,
    heartbeat_at TEXT,
    shim_token_sha256 TEXT,
    exit_code INTEGER,
    result_json TEXT,
    error TEXT,
    metadata_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_provrun_executions_status ON provrun_executions(status, updated_at DESC);
CREATE TABLE IF NOT EXISTS provrun_execution_event_seqs (
    execution_id TEXT NOT NULL,
    fencing_epoch INTEGER NOT NULL DEFAULT 0,
    seq INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (execution_id, fencing_epoch, seq)
);
"""


def _utc_now() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def new_execution_id() -> str:  # Stable orchestration ID shaped exec-YYYYMMDDTHHMMSSZ-xxxxxxxx
    """Generate a unique orchestration execution ID."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"exec-{ts}-{uuid.uuid4().hex[:8]}"


def _parse_sqlite_store_path(ref: str | Path) -> Path | None:
    """Extract a filesystem path from a SQLite store URI or plain path, ignoring file store markers."""
    if isinstance(ref, Path):
        return ref.expanduser().resolve()
    raw = ref.strip()
    if not raw or raw == "file" or raw.startswith("file:"):
        return None
    if raw.startswith("sqlite:///"):
        raw = raw.removeprefix("sqlite:///")
    elif "://" in raw:
        return None
    if not raw:
        return None
    return Path(raw).expanduser().resolve()


def default_executions_db(
    evidence_db: str | Path | None = None,  # Optional provevi SQLite path or sqlite:/// URI
    *,
    environ: Mapping[str, str] | None = None,  # Optional env override for PROVEVI_EXECUTIONS_DB / PROVEVI_STORE
) -> Path:  # Path to the sibling executions.db SQLite file
    """Resolve the sibling `executions.db` path from env or alongside `evidence.db`."""
    env = os.environ if environ is None else environ
    explicit = (env.get("PROVEVI_EXECUTIONS_DB") or "").strip()
    if explicit:
        return Path(explicit).expanduser().resolve()
    ref_db = evidence_db if evidence_db is not None else (env.get("PROVEVI_STORE") or "").strip() or None
    if ref_db is not None:
        parsed = _parse_sqlite_store_path(ref_db)
        if parsed is not None:
            parent = parsed if parsed.is_dir() else parsed.parent
            return parent / "executions.db"
    return default_runs_root().resolve() / "executions.db"


@dataclass(frozen=True)
class RuntimeConfig:
    """Runtime execution settings attached to an ExecutionPlan."""

    topology: str = "in_process"  # in_process | subprocess | single_container | compose | remote
    image: str | None = None  # Optional container image reference for Docker/remote drivers
    network_mode: str = "none"  # Container network policy (none, internal, host)
    env_allowlist: tuple[str, ...] = ()  # Explicit non-secret host env var names forwarded to subprocesses
    credential_refs: tuple[str, ...] = ()  # Secret references resolved host-side via SecretsManager
    extra: Mapping[str, Any] = field(default_factory=dict)  # Driver-specific non-secret options

    def __post_init__(self) -> None:
        if self.topology not in EXECUTION_TOPOLOGIES:
            raise RunSettingError(f"runtime topology must be one of {EXECUTION_TOPOLOGIES}; got {self.topology!r}")


@dataclass(frozen=True)
class DagNodePlan:
    """One scheduled node inside an ExecutionPlan."""

    node_id: str  # Unique node key (e.g. setup:question_id or single)
    setup_name: str  # Agent setup or agent name
    question_id: str  # Question identifier (or "single" for single_run)
    depends_on: tuple[str, ...] = ()  # Upstream node IDs (question_id or setup:question_id)
    inputs: tuple[str, ...] = ()  # Declared catalog input URIs for this node


@dataclass(frozen=True)
class ExecutionPlan:
    """Declarative unit of work submitted to an Orchestrator."""

    kind: str  # "single_run" | "dag_sweep" | "judge_pass"
    run_settings: RunSettings  # Common org/domain/env/actor/mode/store settings
    execution_id: str = field(default_factory=new_execution_id)  # Stable orchestration ID
    nodes: tuple[DagNodePlan, ...] = ()  # 1 node for single_run, topological nodes for dag_sweep
    profile: ProfilePolicy | None = None  # Optional compiled governance ProfilePolicy enforced at submit()
    runtime_config: RuntimeConfig = field(default_factory=RuntimeConfig)  # Topology, env allowlist and secrets
    requested_by: str = ""  # Submitting actor or principal
    max_parallel: int = 1  # Maximum concurrent cells per wavefront (>= 1)
    payload: Mapping[str, Any] = field(default_factory=dict)  # Serializable plan payload for subprocess workers

    def __post_init__(self) -> None:
        if self.kind not in EXECUTION_KINDS:
            raise RunSettingError(f"execution kind must be one of {EXECUTION_KINDS}; got {self.kind!r}")
        if not isinstance(self.execution_id, str) or not _EXEC_ID_RE.fullmatch(self.execution_id):
            raise RunSettingError(f"invalid execution_id {self.execution_id!r}")
        if isinstance(self.max_parallel, bool) or not isinstance(self.max_parallel, int) or self.max_parallel < 1:
            raise RunSettingError(f"max_parallel must be >= 1; got {self.max_parallel!r}")
        if self.profile is not None and not isinstance(self.profile, ProfilePolicy):
            raise RunSettingError(f"profile must be a ProfilePolicy or None; got {type(self.profile).__name__}")


@dataclass(frozen=True)
class ExecutionHandle:
    """Persistent tracking handle returned immediately by Orchestrator.submit()."""

    execution_id: str  # Stable orchestration execution ID
    kind: str  # "single_run" | "dag_sweep" | "judge_pass"
    orchestrator_name: str  # Driver name, e.g. "local_process"
    topology: str  # Execution topology, e.g. "in_process" or "subprocess"
    status: str = "queued"  # queued | running | waiting_human | paused | completed | failed | cancelled
    run_ids: tuple[str, ...] = ()  # Associated provevi run IDs (root, coordinator or child runs)
    external_ref: str | None = None  # Local PID ("pid:123"), container ID or remote job UID
    requested_by: str = ""  # Actor who submitted the execution
    event_log_path: str | None = None  # Path to NDJSON event stream for this execution
    log_path: str | None = None  # Optional path to worker stdout/stderr log file (server-internal)
    started_at: str | None = None  # ISO-8601 UTC start timestamp
    finished_at: str | None = None  # ISO-8601 UTC completion timestamp
    heartbeat_at: str | None = None  # ISO-8601 UTC timestamp of latest trusted-shim heartbeat
    exit_code: int | None = None  # Optional subprocess exit status code
    result: Any = None  # Optional JSON-serializable summary result
    error: str | None = None  # Optional failure or cancellation reason
    metadata: Mapping[str, Any] = field(default_factory=dict)  # Non-secret tracking metadata

    def to_dict(self) -> dict[str, Any]:  # JSON-serializable dictionary representation
        """Return a JSON-serializable dictionary representing this handle."""
        return {
            "execution_id": self.execution_id,
            "kind": self.kind,
            "orchestrator_name": self.orchestrator_name,
            "topology": self.topology,
            "status": self.status,
            "run_ids": list(self.run_ids),
            "external_ref": self.external_ref,
            "requested_by": self.requested_by,
            "event_log_path": self.event_log_path,
            "log_path": self.log_path,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "heartbeat_at": self.heartbeat_at,
            "exit_code": self.exit_code,
            "result": self.result,
            "error": self.error,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class ExecutionOutcome:
    """Final result returned by Orchestrator.wait()."""

    handle: ExecutionHandle  # Terminal ExecutionHandle
    result: Any = None  # Underlying RunOutcome, SweepResult, judge results or subprocess summary dict
    error: str | None = None  # Optional error summary when handle.status != "completed"


class ExecutionStore(ABC):
    """Abstract persistence seam for mutable ExecutionHandle records and execution events."""

    def storage_dir(self) -> Path | None:  # Local directory holding store artifacts, or None for remote stores
        """Return the local directory associated with this store, or None when non-local."""
        return None

    def db_path(self) -> Path | None:  # Local SQLite database path, or None for non-SQLite stores
        """Return the local database file path if backed by a local file, or None otherwise."""
        return None

    @abstractmethod
    def upsert(
        self,
        handle: ExecutionHandle,  # ExecutionHandle to insert or replace
        *,
        preserve_terminal: bool = False,  # When True, refuse to overwrite an already-terminal row
    ) -> ExecutionHandle:  # The persisted ExecutionHandle
        """Insert or replace an ExecutionHandle record."""

    @abstractmethod
    def get(
        self,
        execution_id: str,  # Execution ID to look up
    ) -> ExecutionHandle | None:  # Stored ExecutionHandle or None
        """Fetch one ExecutionHandle by execution_id."""

    @abstractmethod
    def list(
        self,
        *,
        status: str | None = None,  # Optional status filter
        kind: str | None = None,  # Optional kind filter
        limit: int = 100,  # Maximum handles returned
    ) -> list[ExecutionHandle]:  # Matching ExecutionHandle rows ordered most-recent first
        """List ExecutionHandle records with optional status and kind filters."""

    @abstractmethod
    def list_reconcilable(
        self,
        *,
        limit: int = 500,  # Maximum non-terminal rows returned for crash reconciliation
    ) -> list[ExecutionHandle]:  # Running, stale queued, or mid-recovery rows ordered most-recent first
        """List running rows, stale queued rows, and executions with unfinished prior-epoch recovery."""

    @abstractmethod
    def count_running(
        self,
        *,
        orchestrator_name: str | None = None,  # Optional orchestrator_name filter
    ) -> int:  # Number of currently running executions in the store
        """Return the number of executions currently in status='running'."""

    @abstractmethod
    def find_by_run_id(
        self,
        run_id: str,  # provevi run_id to search inside run_ids
        *,
        kinds: Iterable[str] | None = None,  # Optional execution kind filter (e.g. ("single_run", "dag_sweep"))
    ) -> ExecutionHandle | None:  # Most recent ExecutionHandle linked to run_id, or None
        """Return the most recent ExecutionHandle whose run_ids include run_id."""

    @abstractmethod
    def attach_run_id(
        self,
        execution_id: str,  # Execution ID to update
        run_id: str,  # provevi run_id to append if not already linked
    ) -> ExecutionHandle | None:  # Updated ExecutionHandle or None when execution_id is absent
        """Atomically append run_id to an execution's run_ids list."""

    @abstractmethod
    def mark_cancel_requested(
        self,
        execution_id: str,  # Execution ID to flag for cancellation
    ) -> ExecutionHandle | None:  # Latest persisted ExecutionHandle, or None when absent
        """Atomically record cancel_requested=True in metadata without changing status."""

    @abstractmethod
    def claim_next_queued(
        self,
        *,
        orchestrator_name: str,  # Orchestrator name owning the bounded queue
        max_concurrent: int,  # Maximum concurrent running rows allowed for this orchestrator
    ) -> ExecutionHandle | None:  # Claimed ExecutionHandle transitioned to running, or None
        """Atomically claim the oldest dispatchable queued execution when running count < max_concurrent.

        Excludes rows with `cancel_requested`, unfinished prior-epoch recovery, active waits,
        `ambiguous` effects, or `started` `unsafe_to_retry` effects.
        """

    @abstractmethod
    def transition_status(
        self,
        execution_id: str,  # Execution ID to update
        status: str,  # New status value from EXECUTION_STATUSES
        *,
        run_ids: tuple[str, ...] | list[str] | None = None,  # Optional updated run IDs
        external_ref: str | None = None,  # Optional updated external_ref
        event_log_path: str | None = None,  # Optional updated event_log_path
        log_path: str | None = None,  # Optional updated server-internal worker log path
        started_at: str | None = None,  # Optional updated start timestamp
        finished_at: str | None = None,  # Optional terminal timestamp
        exit_code: int | None = None,  # Optional process exit code
        result: Any = _UNSET,  # Optional JSON-serializable summary result
        error: str | None = None,  # Optional error message
        metadata: Mapping[str, Any] | None = None,  # Optional metadata keys to merge
        expected_status: str | Iterable[str] | None = None,  # Optional current status precondition
        allow_from_terminal: bool = False,  # When False, refuses to overwrite an already terminal row
        allow_from_parked: bool = False,  # When False, refuses to leave waiting_human or paused rows
        fencing_epoch: int | None = None,  # Optional worker lease fencing epoch checked atomically
        allow_recovering: bool = False,  # When True, allows transitions while prior-epoch recovery is active
        require_no_lease: bool = False,  # When True, refuses transition if a worker lease now exists
    ) -> tuple[ExecutionHandle | None, bool]:  # (ExecutionHandle or None, True if row was updated)
        """Atomically update status and report whether a state transition occurred.

        Rejects direct moves into `waiting_human` or `paused`. To leave a parked row,
        pass `allow_from_parked=True` with target `failed` or `cancelled`.
        """

    def update_status(
        self,
        execution_id: str,  # Execution ID to update
        status: str,  # New status value from EXECUTION_STATUSES
        *,
        run_ids: tuple[str, ...] | list[str] | None = None,  # Optional updated run IDs
        external_ref: str | None = None,  # Optional updated external_ref
        event_log_path: str | None = None,  # Optional updated event_log_path
        log_path: str | None = None,  # Optional updated server-internal worker log path
        started_at: str | None = None,  # Optional updated start timestamp
        finished_at: str | None = None,  # Optional terminal timestamp
        exit_code: int | None = None,  # Optional process exit code
        result: Any = _UNSET,  # Optional JSON-serializable summary result
        error: str | None = None,  # Optional error message
        metadata: Mapping[str, Any] | None = None,  # Optional metadata keys to merge
        expected_status: str | Iterable[str] | None = None,  # Optional current status precondition
        allow_from_terminal: bool = False,  # When False, refuses to overwrite an already terminal row
        allow_from_parked: bool = False,  # When False, refuses to leave waiting_human or paused rows
        fencing_epoch: int | None = None,  # Optional worker lease fencing epoch checked atomically
        allow_recovering: bool = False,  # When True, allows transitions while prior-epoch recovery is active
        require_no_lease: bool = False,  # When True, refuses transition if a worker lease now exists
    ) -> ExecutionHandle | None:  # Updated ExecutionHandle or None when execution_id is unknown
        """Atomically update status and optional fields through `transition_status`."""
        extra_kw: dict[str, Any] = {}
        if allow_from_parked:
            extra_kw["allow_from_parked"] = True
        if fencing_epoch is not None:
            extra_kw["fencing_epoch"] = fencing_epoch
        if allow_recovering:
            extra_kw["allow_recovering"] = True
        if require_no_lease:
            extra_kw["require_no_lease"] = True
        updated, _ = self.transition_status(
            execution_id,
            status,
            run_ids=run_ids,
            external_ref=external_ref,
            event_log_path=event_log_path,
            log_path=log_path,
            started_at=started_at,
            finished_at=finished_at,
            exit_code=exit_code,
            result=result,
            error=error,
            metadata=metadata,
            expected_status=expected_status,
            allow_from_terminal=allow_from_terminal,
            **extra_kw,
        )
        return updated

    @abstractmethod
    def append_event(
        self,
        event_log_path: str | Path,  # Event stream path or identifier
        event: Mapping[str, Any],  # Event dictionary to record
    ) -> None:  # Nothing
        """Append one execution lifecycle event."""

    @abstractmethod
    def read_events(
        self,
        event_log_path: str | Path | None,  # Event stream path or identifier
        *,
        offset: int = 0,  # 0-based event offset to resume reading from
    ) -> list[dict[str, Any]]:  # Parsed event dictionaries from offset onward
        """Read execution events starting at offset."""

    def read_events_with_offset(
        self,
        event_log_path: str | Path | None,  # Event stream path or identifier
        *,
        offset: int = 0,  # 0-based offset to resume reading from
    ) -> tuple[list[dict[str, Any]], int]:  # (events, next_offset)
        """Read execution events starting at offset and return the next resume offset."""
        events = self.read_events(event_log_path, offset=offset)
        return events, offset + len(events)

    def acquire_lease(
        self,
        execution_id: str,  # Execution ID acquiring a fenced worker lease
        *,
        attempt_id: str,  # Unique attempt identifier
        worker_node_id: str,  # Worker host or node identifier
        lease_seconds: float = 60.0,  # Lease TTL in seconds
    ) -> WorkerLease:  # Persisted WorkerLease
        """Acquire an initial lease, or bump attempt and epoch to reclaim a clean queued execution."""
        raise NotImplementedError(f"{type(self).__name__} does not implement acquire_lease")

    def get_lease(
        self,
        execution_id: str,  # Execution ID to look up
    ) -> WorkerLease | None:  # Stored WorkerLease or None
        """Fetch the current `WorkerLease` row for `execution_id`, or `None`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement get_lease")

    def renew_lease(
        self,
        execution_id: str,  # Execution ID whose lease is renewed
        *,
        fencing_epoch: int,  # Expected fencing epoch held by the caller
        lease_seconds: float = 60.0,  # New lease TTL in seconds
    ) -> WorkerLease:  # Renewed WorkerLease
        """Renew an active worker lease fenced by `fencing_epoch`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement renew_lease")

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
        """Atomically CAS-bump `fencing_epoch` for crash recovery."""
        raise NotImplementedError(f"{type(self).__name__} does not implement claim_recovery_lease")

    def mark_recovery_complete(
        self,
        execution_id: str,  # Execution ID whose prior-epoch recovery finished
        *,
        fencing_epoch: int,  # Recovery epoch that completed sealing
    ) -> bool:  # True when recovered_from_epoch was atomically set to fencing_epoch
        """Atomically record that crash recovery for `fencing_epoch` finished."""
        raise NotImplementedError(f"{type(self).__name__} does not implement mark_recovery_complete")

    def record_checkpoint(
        self,
        checkpoint: CheckpointRecord,  # Epoch-fenced checkpoint pointer to commit
    ) -> CheckpointRecord:  # Persisted CheckpointRecord
        """Commit a thin checkpoint pointer fenced by `fencing_epoch`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement record_checkpoint")

    def get_latest_checkpoint(
        self,
        execution_id: str,  # Execution ID to query
    ) -> CheckpointRecord | None:  # Most recent CheckpointRecord or None
        """Return the latest committed `CheckpointRecord` for `execution_id`, or `None`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement get_latest_checkpoint")

    def list_checkpoints(
        self,
        execution_id: str,  # Execution ID to query
    ) -> list[CheckpointRecord]:  # Checkpoints ordered by (fencing_epoch, step_seq, rowid) ascending
        """List committed `CheckpointRecord` rows for `execution_id`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement list_checkpoints")

    def upsert_effect(
        self,
        effect: EffectRecord,  # Epoch-fenced effect record to insert or update
    ) -> EffectRecord:  # Persisted EffectRecord
        """Insert or update an effect barrier fenced by `fencing_epoch`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement upsert_effect")

    def get_effect(
        self,
        effect_key: str,  # Effect barrier primary key
    ) -> EffectRecord | None:  # Stored EffectRecord or None
        """Fetch one `EffectRecord` by `effect_key`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement get_effect")

    def list_effects(
        self,
        execution_id: str,  # Owning execution ID
        *,
        status: str | None = None,  # Optional status filter
    ) -> list[EffectRecord]:  # Matching EffectRecord rows
        """List `EffectRecord` rows for `execution_id`, optionally filtered by `status`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement list_effects")

    def reconcile_started_effects(
        self,
        execution_id: str,  # Execution ID undergoing crash recovery
        *,
        fencing_epoch: int,  # Active recovery fencing epoch
    ) -> tuple[list[EffectRecord], list[EffectRecord]]:  # (ambiguous_effects, failed_effects)
        """Transition in-flight started effects on crash recovery under `fencing_epoch`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement reconcile_started_effects")

    def open_wait(
        self,
        wait: WaitRecord,  # Typed wait record fenced by fencing_epoch
        *,
        event_payload: Mapping[str, Any] | None = None,  # Optional non-body metadata (reason/source/surface)
    ) -> tuple[WaitRecord, int]:  # (persisted WaitRecord, wait_event_seq)
        """Open a durable wait and emit a `wait_opened` event."""
        raise NotImplementedError(f"{type(self).__name__} does not implement open_wait")

    def get_wait(
        self,
        wait_id: str,  # Wait identifier
    ) -> WaitRecord | None:  # Stored WaitRecord or None
        """Fetch one `WaitRecord` by `wait_id`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement get_wait")

    def get_active_wait(
        self,
        execution_id: str,  # Owning execution ID
    ) -> WaitRecord | None:  # Active WaitRecord or None
        """Fetch the active `WaitRecord` for `execution_id`, if any."""
        raise NotImplementedError(f"{type(self).__name__} does not implement get_active_wait")

    def get_wait_by_key(
        self,
        execution_id: str,  # Owning execution ID
        wait_key: str,  # Host-prefixed wait_key
    ) -> WaitRecord | None:  # Matching WaitRecord or None
        """Fetch a `WaitRecord` by `(execution_id, wait_key)`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement get_wait_by_key")

    def list_waits(
        self,
        *,
        status: str | None = None,  # Optional status filter
        execution_id: str | None = None,  # Optional execution_id filter
        kind: str | None = None,  # Optional wait kind filter
        limit: int = 100,  # Maximum waits returned
    ) -> list[WaitRecord]:  # Matching waits ordered newest first
        """List `WaitRecord` rows with optional `status`, `execution_id`, and `kind` filters."""
        raise NotImplementedError(f"{type(self).__name__} does not implement list_waits")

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
        raise NotImplementedError(f"{type(self).__name__} does not implement resolve_wait")

    def expire_overdue_waits(
        self,
        *,
        now_iso: str | None = None,  # Optional UTC ISO comparison timestamp
        execution_id: str | None = None,  # Optional execution_id filter
    ) -> list[tuple[WaitRecord, int]]:  # List of (expired_wait, wait_event_seq)
        """Atomically transition overdue active waits to `timed_out` and emit `wait_expired`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement expire_overdue_waits")

    def list_wait_events(
        self,
        *,
        after_seq: int = 0,  # Return wait events strictly after after_seq
        limit: int = 200,  # Maximum events returned
    ) -> list[WaitEventRecord]:  # WaitEventRecord rows ordered by seq ascending
        """List numbered wait events after `after_seq` for restart-safe SSE replay."""
        raise NotImplementedError(f"{type(self).__name__} does not implement list_wait_events")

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
        raise NotImplementedError(f"{type(self).__name__} does not implement enqueue_steer")

    def drain_steer_inbox(
        self,
        execution_id: str,  # Execution ID draining unconsumed messages
        *,
        attempt_id: str,  # Attempt consuming the messages
        fencing_epoch: int,  # Active fencing epoch of the worker
    ) -> list[SteerMessage]:  # Newly consumed SteerMessage rows in seq order
        """Atomically mark and return unconsumed steering messages fenced by `fencing_epoch`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement drain_steer_inbox")

    def upsert_session(
        self,
        session: SessionRecord,  # Session head pointer to insert or update
    ) -> SessionRecord:  # Persisted SessionRecord
        """Insert or update a multi-run session head pointer in `provrun_sessions`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement upsert_session")

    def get_session(
        self,
        session_id: str,  # Session identifier
    ) -> SessionRecord | None:  # Stored SessionRecord or None
        """Fetch one `SessionRecord` by `session_id`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement get_session")

    def list_sessions(
        self,
        *,
        scope_id: str | None = None,  # Optional scope_id filter
        app_uri: str | None = None,  # Optional app_uri filter
        limit: int = 100,  # Maximum sessions returned
    ) -> list[SessionRecord]:  # Matching SessionRecord rows ordered newest first
        """List `SessionRecord` rows filtered by optional `scope_id` and `app_uri`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement list_sessions")

    def list_pending_outbox(
        self,
        execution_id: str | None = None,  # Optional execution_id filter
        *,
        limit: int = 500,  # Maximum pending outbox entries returned (capped at 5000)
    ) -> list[JournalOutboxEntry]:  # Unflushed JournalOutboxEntry rows ordered by outbox_id ascending
        """Return unflushed journal outbox entries committed atomically with execution state."""
        raise NotImplementedError(f"{type(self).__name__} does not implement list_pending_outbox")

    def mark_outbox_flushed(
        self,
        outbox_ids: Sequence[int],  # Outbox row identifiers already exported to JournalBackend
    ) -> int:  # Number of outbox rows marked flushed
        """Mark committed journal outbox rows as exported to the archive `JournalBackend`."""
        raise NotImplementedError(f"{type(self).__name__} does not implement mark_outbox_flushed")

    def prepare_resume(
        self,
        execution_id: str,  # Parked or crash-recovered execution ID to resume
        *,
        worker_node_id: str = "local",  # Node identifier recording the resumed attempt lease
        lease_seconds: float = 60.0,  # Lease TTL in seconds
    ) -> tuple[ExecutionHandle, WorkerLease, str]:  # (queued handle, new lease, fresh raw shim token)
        """Atomically rotate `shim_token_sha256`, bump epoch and attempt, and requeue for resume.

        Accepts parked rows (`waiting_human` or `paused`) or `failed` rows with `recoverable` set.
        Rejects `cancel_requested`, active waits, `ambiguous` or `started` `unsafe_to_retry`
        effects, and unfinished prior-epoch recovery. Starts at epoch and attempt `2` when no
        lease row exists, clears pause metadata, records `parent_run_id` from `run_ids[-1]`, sets
        `queued_for_dispatch=1`, and enqueues `execution_resumed` in `provrun_journal_outbox`.
        """
        raise NotImplementedError(f"{type(self).__name__} does not implement prepare_resume")

    def park_execution(
        self,
        execution_id: str,  # Active execution ID to park
        *,
        target_status: str | None = None,  # Optional explicit parked status ("waiting_human" or "paused")
        reason: str = "",  # Human-readable pause or wait reason
        metadata: Mapping[str, Any] | None = None,  # Metadata keys merged into handle.metadata
        active_wait_id: str | None = None,  # Optional explicit active wait_id
        run_ids: Sequence[str] | None = None,  # Optional child run_ids attached atomically during park
        exit_code: int | None = None,  # Optional clean pause exit code
        result: Any = _UNSET,  # Optional structured pause result payload
        fencing_epoch: int | None = None,  # Optional lease epoch checked atomically
    ) -> tuple[ExecutionHandle, WorkerLease | None, bool]:  # (handle, active_lease_or_None, transitioned)
        """Atomically park `execution_id` while verifying waits, effects, and lifecycle state."""
        raise NotImplementedError(f"{type(self).__name__} does not implement park_execution")


class SqliteExecutionStore(SqliteDurabilityMixin, ExecutionStore):
    """Store mutable `ExecutionHandle` state and durability tables in a sibling SQLite `executions.db`."""

    def __init__(
        self,
        path: str | Path,  # Path to executions.db
        *,
        create: bool = True,  # When False, read-only callers avoid creating directories or DB files
    ) -> None:
        self.path = Path(path).expanduser().resolve()
        self._create = create
        if create:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with contextlib.closing(self._connect()) as conn:
                conn.executescript(_SCHEMA_SQL)
                conn.executescript(DURABILITY_SCHEMA_SQL)
                cols = {r[1] for r in conn.execute("PRAGMA table_info(provrun_executions)").fetchall()}
                for col, ddl in (
                    ("log_path", "TEXT"),
                    ("heartbeat_at", "TEXT"),
                    ("shim_token_sha256", "TEXT"),
                    ("exit_code", "INTEGER"),
                    ("result_json", "TEXT"),
                ):
                    if col not in cols:
                        conn.execute(f"ALTER TABLE provrun_executions ADD COLUMN {col} {ddl}")
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_provrun_executions_shim_token "
                    "ON provrun_executions(shim_token_sha256)"
                )
                conn.execute("BEGIN IMMEDIATE")
                try:
                    seq_cols = {
                        r[1] for r in conn.execute("PRAGMA table_info(provrun_execution_event_seqs)").fetchall()
                    }
                    if seq_cols and "fencing_epoch" not in seq_cols:
                        conn.execute(
                            """
                            CREATE TABLE provrun_execution_event_seqs_v2 (
                                execution_id  TEXT NOT NULL,
                                fencing_epoch INTEGER NOT NULL DEFAULT 0,
                                seq           INTEGER NOT NULL,
                                created_at    TEXT NOT NULL,
                                PRIMARY KEY (execution_id, fencing_epoch, seq)
                            )
                            """
                        )
                        conn.execute(
                            """
                            INSERT INTO provrun_execution_event_seqs_v2 (
                                execution_id, fencing_epoch, seq, created_at
                            )
                            SELECT execution_id, 0, seq, created_at FROM provrun_execution_event_seqs
                            """
                        )
                        conn.execute("DROP TABLE provrun_execution_event_seqs")
                        conn.execute(
                            "ALTER TABLE provrun_execution_event_seqs_v2 RENAME TO provrun_execution_event_seqs"
                        )
                    conn.execute("COMMIT")
                except BaseException:  # pragma: no cover - schema migration rollback guard
                    if conn.in_transaction:
                        with contextlib.suppress(sqlite3.Error):
                            conn.execute("ROLLBACK")
                    raise

    def storage_dir(self) -> Path | None:  # Parent directory of executions.db
        """Return the local directory containing executions.db."""
        return self.path.parent

    def db_path(self) -> Path | None:  # Resolved Path to executions.db
        """Return the resolved path to executions.db."""
        return self.path

    def _connect(self, *, readonly: bool = False) -> sqlite3.Connection:
        """Open a SQLite connection with row factory and foreign keys (WAL for writers, read-only URI otherwise)."""
        if readonly:
            conn = sqlite3.connect(f"{self.path.as_uri()}?mode=ro", uri=True, timeout=5.0)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA foreign_keys=ON")
            return conn
        conn = sqlite3.connect(str(self.path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    @contextlib.contextmanager
    def _immediate_tx(self) -> Iterator[sqlite3.Connection]:
        """Open a SQLite connection in a `BEGIN IMMEDIATE` transaction and roll back on error."""
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                if conn.in_transaction:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                raise

    @staticmethod
    def _row_to_handle(row: sqlite3.Row) -> ExecutionHandle:
        """Convert one SQLite row into an ExecutionHandle."""
        keys = row.keys()
        raw_res = row["result_json"] if "result_json" in keys else None
        try:
            parsed_res = json.loads(raw_res) if raw_res else None
        except ValueError:  # pragma: no cover - corrupt JSON guard
            parsed_res = None
        return ExecutionHandle(
            execution_id=row["execution_id"],
            kind=row["kind"],
            orchestrator_name=row["orchestrator_name"],
            topology=row["topology"],
            status=row["status"],
            run_ids=tuple(json.loads(row["run_ids_json"] or "[]")),
            external_ref=row["external_ref"],
            requested_by=row["requested_by"],
            event_log_path=row["event_log_path"],
            log_path=row["log_path"] if "log_path" in keys else None,
            started_at=row["started_at"],
            finished_at=row["finished_at"],
            heartbeat_at=row["heartbeat_at"] if "heartbeat_at" in keys else None,
            exit_code=row["exit_code"] if "exit_code" in keys else None,
            result=parsed_res,
            error=row["error"],
            metadata=json.loads(row["metadata_json"] or "{}"),
        )

    _UPSERT_SQL = """
        INSERT INTO provrun_executions (
            execution_id, kind, orchestrator_name, topology, status,
            run_ids_json, external_ref, requested_by, event_log_path, log_path,
            started_at, finished_at, heartbeat_at, exit_code, result_json, error, metadata_json, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(execution_id) DO UPDATE SET
            kind=excluded.kind,
            orchestrator_name=excluded.orchestrator_name,
            topology=excluded.topology,
            status=excluded.status,
            run_ids_json=excluded.run_ids_json,
            external_ref=excluded.external_ref,
            requested_by=excluded.requested_by,
            event_log_path=excluded.event_log_path,
            log_path=excluded.log_path,
            started_at=excluded.started_at,
            finished_at=excluded.finished_at,
            heartbeat_at=COALESCE(excluded.heartbeat_at, provrun_executions.heartbeat_at),
            exit_code=excluded.exit_code,
            result_json=excluded.result_json,
            error=excluded.error,
            metadata_json=excluded.metadata_json,
            updated_at=excluded.updated_at
    """

    def upsert(
        self,
        handle: ExecutionHandle,  # ExecutionHandle to insert or replace
        *,
        preserve_terminal: bool = False,  # When True, refuse to overwrite an already-terminal row
    ) -> ExecutionHandle:  # The persisted ExecutionHandle
        """Insert or replace an ExecutionHandle row."""
        now = _utc_now()
        row_values = (
            handle.execution_id,
            handle.kind,
            handle.orchestrator_name,
            handle.topology,
            handle.status,
            json.dumps(list(handle.run_ids)),
            handle.external_ref,
            handle.requested_by,
            handle.event_log_path,
            handle.log_path,
            handle.started_at,
            handle.finished_at,
            handle.heartbeat_at,
            handle.exit_code,
            json.dumps(handle.result) if handle.result is not None else None,
            handle.error,
            json.dumps(dict(handle.metadata)),
            now,
        )
        with contextlib.closing(self._connect()) as conn:
            if preserve_terminal:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    row = conn.execute(
                        "SELECT * FROM provrun_executions WHERE execution_id = ?",
                        (handle.execution_id,),
                    ).fetchone()
                    if row is not None:
                        existing = self._row_to_handle(row)
                        if existing.status in TERMINAL_EXECUTION_STATUSES:
                            conn.execute("COMMIT")
                            return existing
                    conn.execute(self._UPSERT_SQL, row_values)
                    conn.execute("COMMIT")
                    return handle
                except BaseException:  # pragma: no cover - sqlite rollback guard
                    conn.execute("ROLLBACK")
                    raise
            conn.execute(self._UPSERT_SQL, row_values)
            conn.commit()
        return handle

    def get(
        self,
        execution_id: str,  # Execution ID to look up
    ) -> ExecutionHandle | None:  # Stored ExecutionHandle or None
        """Fetch one ExecutionHandle by execution_id."""
        if not self._create and not self.path.is_file():
            return None
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            row = conn.execute(
                "SELECT * FROM provrun_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
        return self._row_to_handle(row) if row is not None else None

    def list(
        self,
        *,
        status: str | None = None,  # Optional status filter
        kind: str | None = None,  # Optional kind filter
        limit: int = 100,  # Maximum handles returned
    ) -> list[ExecutionHandle]:  # Matching ExecutionHandle rows ordered most-recent first
        """List ExecutionHandle records with optional status and kind filters."""
        if not self._create and not self.path.is_file():
            return []
        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if kind is not None:
            clauses.append("kind = ?")
            params.append(kind)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, int(limit)))
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            rows = conn.execute(
                f"SELECT * FROM provrun_executions {where} ORDER BY updated_at DESC LIMIT ?",
                params,
            ).fetchall()
        return [self._row_to_handle(r) for r in rows]

    def list_reconcilable(
        self,
        *,
        limit: int = 500,  # Maximum non-terminal rows returned for crash reconciliation
    ) -> list[ExecutionHandle]:  # Running, stale queued, or mid-recovery rows ordered most-recent first
        """List running rows, stale queued rows, and executions with unfinished prior-epoch recovery."""
        if not self._create and not self.path.is_file():
            return []
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            rows = conn.execute(
                """
                SELECT e.* FROM provrun_executions e
                LEFT JOIN provrun_worker_leases l ON l.execution_id = e.execution_id
                WHERE e.status = 'running'
                   OR (e.status = 'queued' AND COALESCE(json_extract(e.metadata_json, '$.queued_for_dispatch'), 0) = 0)
                   OR (l.execution_id IS NOT NULL AND l.recovered_from_epoch != l.fencing_epoch)
                ORDER BY e.updated_at DESC LIMIT ?
                """,
                (max(1, int(limit)),),
            ).fetchall()
        return [self._row_to_handle(r) for r in rows]

    def count_running(
        self,
        *,
        orchestrator_name: str | None = None,  # Optional orchestrator_name filter
    ) -> int:  # Number of currently running executions in the store
        """Return the number of executions currently in status='running'."""
        if not self._create and not self.path.is_file():
            return 0
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            if orchestrator_name is not None:
                row = conn.execute(
                    "SELECT COUNT(*) AS n FROM provrun_executions WHERE status = 'running' AND orchestrator_name = ?",
                    (orchestrator_name,),
                ).fetchone()
            else:
                row = conn.execute("SELECT COUNT(*) AS n FROM provrun_executions WHERE status = 'running'").fetchone()
        return int(row["n"]) if row is not None else 0

    def find_by_run_id(
        self,
        run_id: str,  # provevi run_id to search inside run_ids_json
        *,
        kinds: Iterable[str] | None = None,  # Optional execution kind filter (e.g. ("single_run", "dag_sweep"))
    ) -> ExecutionHandle | None:  # Most recent ExecutionHandle linked to run_id, or None
        """Return the most recent ExecutionHandle whose run_ids include run_id."""
        if not self._create and not self.path.is_file():
            return None
        params: list[Any] = [run_id]
        kind_clause = ""
        if kinds is not None:
            kind_list = list(kinds)
            if not kind_list:
                return None
            placeholders = ", ".join("?" for _ in kind_list)
            kind_clause = f" AND kind IN ({placeholders})"
            params.extend(kind_list)
        with contextlib.closing(self._connect(readonly=not self._create)) as conn:
            row = conn.execute(
                f"""
                SELECT * FROM provrun_executions
                WHERE EXISTS (SELECT 1 FROM json_each(run_ids_json) WHERE value = ?)
                {kind_clause}
                ORDER BY updated_at DESC, rowid DESC LIMIT 1
                """,
                params,
            ).fetchone()
        return self._row_to_handle(row) if row is not None else None

    def attach_run_id(
        self,
        execution_id: str,  # Execution ID to update
        run_id: str,  # provevi run_id to append if not already linked
    ) -> ExecutionHandle | None:  # Updated ExecutionHandle or None when execution_id is absent
        """Atomically append run_id to an execution's run_ids list."""
        now = _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT * FROM provrun_executions WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if row is None:
                    conn.execute("ROLLBACK")
                    return None
                cur = self._row_to_handle(row)
                rids = list(cur.run_ids)
                if run_id not in rids:
                    rids.append(run_id)
                conn.execute(
                    "UPDATE provrun_executions SET run_ids_json = ?, updated_at = ? WHERE execution_id = ?",
                    (json.dumps(rids), now, execution_id),
                )
                conn.execute("COMMIT")
                return ExecutionHandle(**{**cur.__dict__, "run_ids": tuple(rids)})
            except BaseException:  # pragma: no cover - sqlite rollback guard
                conn.execute("ROLLBACK")
                raise

    def mark_cancel_requested(
        self,
        execution_id: str,  # Execution ID to flag for cancellation
    ) -> ExecutionHandle | None:  # Latest persisted ExecutionHandle, or None when absent
        """Atomically record cancel_requested=True in metadata without changing status."""
        now = _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT * FROM provrun_executions WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if row is None:
                    conn.execute("ROLLBACK")
                    return None
                cur = self._row_to_handle(row)
                if cur.status in TERMINAL_EXECUTION_STATUSES:
                    conn.execute("COMMIT")
                    return cur
                merged_meta = dict(cur.metadata)
                merged_meta["cancel_requested"] = True
                conn.execute(
                    "UPDATE provrun_executions SET metadata_json = ?, updated_at = ? WHERE execution_id = ?",
                    (json.dumps(merged_meta), now, execution_id),
                )
                conn.execute("COMMIT")
                return ExecutionHandle(**{**cur.__dict__, "metadata": merged_meta})
            except BaseException:  # pragma: no cover - sqlite rollback guard
                conn.execute("ROLLBACK")
                raise

    def claim_next_queued(
        self,
        *,
        orchestrator_name: str,  # Orchestrator name owning the bounded queue
        max_concurrent: int,  # Maximum concurrent running rows allowed for this orchestrator
    ) -> ExecutionHandle | None:  # Claimed ExecutionHandle transitioned to running, or None
        """Atomically claim the oldest dispatchable queued execution when running count < max_concurrent.

        Excludes rows with `cancel_requested`, unfinished prior-epoch recovery, active waits,
        `ambiguous` effects, or `started` `unsafe_to_retry` effects.
        """
        now = _utc_now()
        with contextlib.closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                cnt_row = conn.execute(
                    "SELECT COUNT(*) AS n FROM provrun_executions WHERE status = 'running' AND orchestrator_name = ?",
                    (orchestrator_name,),
                ).fetchone()
                if cnt_row is not None and int(cnt_row["n"]) >= max_concurrent:
                    conn.execute("COMMIT")
                    return None
                row = conn.execute(
                    """
                    SELECT e.* FROM provrun_executions e
                    WHERE e.status = 'queued'
                      AND e.orchestrator_name = ?
                      AND COALESCE(json_extract(e.metadata_json, '$.queued_for_dispatch'), 0) = 1
                      AND COALESCE(json_extract(e.metadata_json, '$.cancel_requested'), 0) = 0
                      AND NOT EXISTS (
                          SELECT 1 FROM provrun_worker_leases l
                          WHERE l.execution_id = e.execution_id AND l.recovered_from_epoch != l.fencing_epoch
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM provrun_waits w
                          WHERE w.execution_id = e.execution_id AND w.status = 'active'
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM provrun_effects eff
                          WHERE eff.execution_id = e.execution_id
                            AND (
                                eff.status = 'ambiguous'
                                OR (eff.semantics = 'unsafe_to_retry' AND eff.status = 'started')
                            )
                      )
                    ORDER BY e.started_at ASC, e.rowid ASC
                    LIMIT 1
                    """,
                    (orchestrator_name,),
                ).fetchone()
                if row is None:
                    conn.execute("COMMIT")
                    return None
                cur = self._row_to_handle(row)
                conn.execute(
                    """
                    UPDATE provrun_executions
                    SET status = 'running', started_at = ?, updated_at = ?
                    WHERE execution_id = ?
                    """,
                    (now, now, cur.execution_id),
                )
                conn.execute("COMMIT")
                return ExecutionHandle(**{**cur.__dict__, "status": "running", "started_at": now})
            except BaseException:  # pragma: no cover - sqlite rollback guard
                conn.execute("ROLLBACK")
                raise

    def transition_status(
        self,
        execution_id: str,  # Execution ID to update
        status: str,  # New status value from EXECUTION_STATUSES
        *,
        run_ids: tuple[str, ...] | list[str] | None = None,  # Optional updated run IDs
        external_ref: str | None = None,  # Optional updated external_ref
        event_log_path: str | None = None,  # Optional updated event_log_path
        log_path: str | None = None,  # Optional updated server-internal worker log path
        started_at: str | None = None,  # Optional updated start timestamp
        finished_at: str | None = None,  # Optional terminal timestamp
        exit_code: int | None = None,  # Optional process exit code
        result: Any = _UNSET,  # Optional JSON-serializable summary result
        error: str | None = None,  # Optional error message
        metadata: Mapping[str, Any] | None = None,  # Optional metadata keys to merge
        expected_status: str | Iterable[str] | None = None,  # Optional current status precondition
        allow_from_terminal: bool = False,  # When False, refuses to overwrite an already terminal row
        allow_from_parked: bool = False,  # When False, refuses to leave waiting_human or paused rows
        respect_cancel_requested: bool = False,  # When True, atomically force cancelled if cancel_requested is set
        fencing_epoch: int | None = None,  # Optional worker lease fencing epoch checked atomically
        allow_recovering: bool = False,  # When True, allows transitions while prior-epoch recovery is active
        require_no_lease: bool = False,  # When True, refuses transition if a worker lease now exists
    ) -> tuple[ExecutionHandle | None, bool]:  # (ExecutionHandle or None, True if row was updated)
        """Atomically update status inside `BEGIN IMMEDIATE` and enforce Stage 2 state-machine invariants.

        Rejects passing both `fencing_epoch` and `require_no_lease`, rejects direct transitions into
        parked states, and leaves parked states only for `failed` or `cancelled` when
        `allow_from_parked=True`. Blocks `completed` when an active wait, `ambiguous` effect,
        `started` `unsafe_to_retry` effect, or unfinished recovery exists. Merges and deduplicates
        `run_ids`, cancels active waits on `failed` or `cancelled`, and enqueues
        `execution_cancelled` in `provrun_journal_outbox` on `cancelled` when a lease row exists.
        """
        if status not in EXECUTION_STATUSES:
            raise RunSettingError(f"invalid execution status {status!r}")
        if fencing_epoch is not None and require_no_lease:
            raise RunSettingError("cannot pass both fencing_epoch and require_no_lease")
        now = _utc_now()
        with self._immediate_tx() as conn:
            row = conn.execute(
                "SELECT * FROM provrun_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                return None, False
            cur = self._row_to_handle(row)
            if fencing_epoch is not None:
                epoch_ok, _ = self._check_lease_epoch(
                    conn,
                    execution_id,
                    fencing_epoch,
                    allow_recovering=allow_recovering,
                )
                if not epoch_ok:
                    conn.execute("COMMIT")
                    return cur, False
            elif require_no_lease:
                lease_exists = conn.execute(
                    "SELECT 1 FROM provrun_worker_leases WHERE execution_id = ? LIMIT 1",
                    (execution_id,),
                ).fetchone()
                if lease_exists is not None:
                    conn.execute("COMMIT")
                    return cur, False
            elif not allow_recovering:
                rec_row = conn.execute(
                    "SELECT fencing_epoch, recovered_from_epoch FROM provrun_worker_leases WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if rec_row is not None and int(rec_row["recovered_from_epoch"]) != int(rec_row["fencing_epoch"]):
                    conn.execute("COMMIT")
                    return cur, False
            if expected_status is not None:
                allowed = {expected_status} if isinstance(expected_status, str) else set(expected_status)
                if cur.status not in allowed:
                    conn.execute("COMMIT")
                    return cur, False
            if status in PARKED_EXECUTION_STATUSES:
                conn.execute("COMMIT")
                return cur, False
            if not allow_from_terminal and cur.status in TERMINAL_EXECUTION_STATUSES:
                conn.execute("COMMIT")
                return cur, False
            eff_status = status
            eff_error = error
            eff_finished = finished_at
            merged_meta = dict(cur.metadata)
            if metadata:
                merged_meta.update(metadata)
            if (
                respect_cancel_requested
                and bool((cur.metadata or {}).get("cancel_requested"))
                and eff_status != "cancelled"
            ):
                eff_status = "cancelled"
                eff_error = "cancelled by user"
                eff_finished = eff_finished or now
                merged_meta["recoverable"] = False
            if cur.status in PARKED_EXECUTION_STATUSES and (
                not allow_from_parked or eff_status not in ("failed", "cancelled")
            ):
                conn.execute("COMMIT")
                return cur, False
            if eff_status == "completed" and self._blocking_completion_reason(conn, execution_id) is not None:
                conn.execute("COMMIT")
                return cur, False
            if eff_status in ("cancelled", "failed"):
                merged_meta.pop("active_wait_id", None)
            merged_run_ids = tuple(dict.fromkeys((*cur.run_ids, *run_ids))) if run_ids is not None else cur.run_ids
            new_result = cur.result if result is _UNSET else result
            updated = ExecutionHandle(
                execution_id=cur.execution_id,
                kind=cur.kind,
                orchestrator_name=cur.orchestrator_name,
                topology=cur.topology,
                status=eff_status,
                run_ids=merged_run_ids,
                external_ref=external_ref if external_ref is not None else cur.external_ref,
                requested_by=cur.requested_by,
                event_log_path=event_log_path if event_log_path is not None else cur.event_log_path,
                log_path=log_path if log_path is not None else cur.log_path,
                started_at=started_at if started_at is not None else cur.started_at,
                finished_at=eff_finished if eff_finished is not None else cur.finished_at,
                heartbeat_at=cur.heartbeat_at,
                exit_code=exit_code if exit_code is not None else cur.exit_code,
                result=new_result,
                error=eff_error if eff_error is not None else cur.error,
                metadata=merged_meta,
            )
            conn.execute(
                """
                UPDATE provrun_executions
                SET status = ?, run_ids_json = ?, external_ref = ?, event_log_path = ?,
                    log_path = ?, started_at = ?, finished_at = ?, exit_code = ?,
                    result_json = ?, error = ?, metadata_json = ?, updated_at = ?
                WHERE execution_id = ?
                """,
                (
                    updated.status,
                    json.dumps(list(updated.run_ids)),
                    updated.external_ref,
                    updated.event_log_path,
                    updated.log_path,
                    updated.started_at,
                    updated.finished_at,
                    updated.exit_code,
                    json.dumps(updated.result) if updated.result is not None else None,
                    updated.error,
                    json.dumps(dict(updated.metadata)),
                    now,
                    execution_id,
                ),
            )
            if updated.status in ("cancelled", "failed"):
                self._cancel_active_waits_in_tx(conn, execution_id, now=now, reason=f"execution_{updated.status}")
            if updated.status == "cancelled":
                lease_row = conn.execute(
                    "SELECT fencing_epoch, attempt_id FROM provrun_worker_leases WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if lease_row is not None:
                    self._enqueue_outbox_in_tx(
                        conn,
                        execution_id=execution_id,
                        fencing_epoch=int(lease_row["fencing_epoch"]),
                        attempt_id=str(lease_row["attempt_id"]),
                        event_type="execution_cancelled",
                        payload={"reason": updated.error or "cancelled"},
                        idempotency_key=f"cancel-{execution_id}-epoch-{int(lease_row['fencing_epoch'])}",
                        created_at=now,
                    )
            conn.execute("COMMIT")
            return updated, True

    def mint_worker_token(
        self,
        execution_id: str,  # Execution ID to bind a freshly minted per-execution shim token to
        *,
        fencing_epoch: int | None = None,  # Optional worker lease fencing epoch checked atomically
    ) -> str:  # Raw 256-bit URL-safe token; only its SHA-256 digest is persisted in SQLite
        """Mint and store a SHA-256 hashed shim token.

        Fences minting against terminal, parked, recovering, or stale-epoch rows.
        """
        token = secrets.token_urlsafe(32)
        token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
        now = _utc_now()
        with self._immediate_tx() as conn:
            row = conn.execute(
                "SELECT status FROM provrun_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                raise ProvrunError(f"execution {execution_id!r} not found")
            if row["status"] in TERMINAL_EXECUTION_STATUSES:
                conn.execute("ROLLBACK")
                raise ProvrunError(f"cannot mint worker token for terminal execution {execution_id!r}")
            if row["status"] in PARKED_EXECUTION_STATUSES:
                conn.execute("ROLLBACK")
                raise ExecutionFencedError(f"cannot mint worker token for parked execution {execution_id!r}")
            if fencing_epoch is not None:
                epoch_ok, _ = self._check_lease_epoch(conn, execution_id, fencing_epoch)
                if not epoch_ok:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(
                        f"cannot mint worker token for execution {execution_id!r} "
                        f"at stale fencing_epoch {fencing_epoch}"
                    )
            else:
                rec_row = conn.execute(
                    "SELECT fencing_epoch, recovered_from_epoch FROM provrun_worker_leases WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if rec_row is not None and int(rec_row["recovered_from_epoch"]) != int(rec_row["fencing_epoch"]):
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(
                        f"cannot mint worker token for execution {execution_id!r} while recovery is in progress"
                    )
            conn.execute(
                "UPDATE provrun_executions SET shim_token_sha256 = ?, updated_at = ? WHERE execution_id = ?",
                (token_hash, now, execution_id),
            )
            conn.execute("COMMIT")
            return token

    def authenticate_worker_token(
        self,
        execution_id: str,  # Execution ID from the internal control-plane request path
        token: str,  # Raw bearer token presented by a host or VM execution shim
    ) -> str:  # "ok" when valid for execution_id, "forbidden" when valid for another execution, else "unauthorized"
        """Authenticate a per-execution shim token in constant time and distinguish cross-execution attempts."""
        if not isinstance(token, str) or not token or not isinstance(execution_id, str) or not execution_id:
            return "unauthorized"
        if not self.path.is_file():
            return "unauthorized"
        token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
        try:
            with contextlib.closing(self._connect(readonly=True)) as conn:
                row = conn.execute(
                    "SELECT execution_id, shim_token_sha256 FROM provrun_executions "
                    "WHERE shim_token_sha256 = ? LIMIT 1",
                    (token_hash,),
                ).fetchone()
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            if "no such column" in msg or "no such table" in msg:
                return "unauthorized"
            raise
        if row is None:
            return "unauthorized"
        stored_hash = row["shim_token_sha256"]
        if not isinstance(stored_hash, str) or not hmac.compare_digest(stored_hash, token_hash):
            return "unauthorized"
        owner_eid = str(row["execution_id"])
        if hmac.compare_digest(owner_eid, execution_id):
            return "ok"
        return "forbidden"

    def verify_worker_token(
        self,
        execution_id: str,  # Execution ID to verify against
        token: str,  # Raw per-execution shim bearer token
    ) -> bool:  # True only when token matches the SHA-256 digest stored on execution_id
        """Return True when token is valid for execution_id."""
        return self.authenticate_worker_token(execution_id, token) == "ok"

    @staticmethod
    def _blocking_completion_reason(conn: sqlite3.Connection, execution_id: str) -> str | None:
        """Return a rejection reason if an active wait, blocking effect, or unfinished recovery prevents completion."""
        wait_row = conn.execute(
            "SELECT 1 FROM provrun_waits WHERE execution_id = ? AND status = 'active' LIMIT 1",
            (execution_id,),
        ).fetchone()
        if wait_row is not None:
            return "active_wait"
        eff_row = conn.execute(
            """
            SELECT 1 FROM provrun_effects
            WHERE execution_id = ?
              AND (status = 'ambiguous' OR (semantics = 'unsafe_to_retry' AND status = 'started'))
            LIMIT 1
            """,
            (execution_id,),
        ).fetchone()
        if eff_row is not None:
            return "blocking_unsafe_effect"
        rec_row = conn.execute(
            "SELECT 1 FROM provrun_worker_leases "
            "WHERE execution_id = ? AND recovered_from_epoch != fencing_epoch LIMIT 1",
            (execution_id,),
        ).fetchone()
        if rec_row is not None:
            return "recovering"
        return None

    def _cancel_active_waits_in_tx(
        self,
        conn: sqlite3.Connection,
        execution_id: str,
        *,
        now: str,
        reason: str = "execution_cancelled",
    ) -> None:
        """Cancel active `provrun_waits` rows for `execution_id` and emit `wait_resolved` in the open transaction."""
        active_rows = conn.execute(
            "SELECT * FROM provrun_waits WHERE execution_id = ? AND status = 'active'",
            (execution_id,),
        ).fetchall()
        for wrow in active_rows:
            wid = str(wrow["wait_id"])
            conn.execute(
                """
                UPDATE provrun_waits
                SET status = 'cancelled', decision = ?, response_json = '{}',
                    resolved_by_principal_id = 'system:orchestrator',
                    resolved_by_actor = 'orchestrator', resolved_at = ?
                WHERE wait_id = ? AND status = 'active'
                """,
                (reason, now, wid),
            )
            updated_w = conn.execute("SELECT * FROM provrun_waits WHERE wait_id = ?", (wid,)).fetchone()
            if updated_w is not None:
                summary = _safe_wait_event_payload(self._row_to_wait(updated_w))
                conn.execute(
                    """
                    INSERT INTO provrun_wait_events (wait_id, execution_id, event_type, payload_json, created_at)
                    VALUES (?, ?, 'wait_resolved', ?, ?)
                    """,
                    (wid, execution_id, _dumps_finite_json(summary, name="event_payload"), now),
                )

    def heartbeat(
        self,
        execution_id: str,  # Execution ID whose liveness timestamp should be refreshed
        *,
        external_ref: str | None = None,  # Optional updated remote job reference (host pid: changes require opt-in)
        allow_host_pid_update: bool = False,  # When True (host-trusted callers only), allow updating host pid: refs
        fencing_epoch: int | None = None,  # Optional worker lease fencing epoch checked atomically
        lease_seconds: float = 60.0,  # Lease renewal TTL in seconds (applied when fencing_epoch is provided)
    ) -> tuple[ExecutionHandle | None, bool, str]:  # (handle_or_None, accepted, reason)
        """Atomically refresh `heartbeat_at` unless execution is missing, terminal, parked, cancelling, or fenced."""
        if fencing_epoch is not None:
            _require_finite_lease_seconds(lease_seconds)
        now = _utc_now()
        with self._immediate_tx() as conn:
            row = conn.execute(
                "SELECT * FROM provrun_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                return None, False, "not_found"
            cur = self._row_to_handle(row)
            if cur.status in TERMINAL_EXECUTION_STATUSES:
                conn.execute("COMMIT")
                return cur, False, "terminal"
            if cur.status in PARKED_EXECUTION_STATUSES:
                conn.execute("COMMIT")
                return cur, False, "parked"
            if bool((cur.metadata or {}).get("cancel_requested")):
                conn.execute("COMMIT")
                return cur, False, "cancel_requested"
            epoch_ok, _ = self._check_lease_epoch(conn, execution_id, fencing_epoch)
            if not epoch_ok:
                conn.execute("COMMIT")
                return cur, False, "fenced_epoch_mismatch"
            cand_ext = (
                external_ref.strip() if isinstance(external_ref, str) and external_ref.strip() else cur.external_ref
            )
            if (
                cand_ext != cur.external_ref
                and not allow_host_pid_update
                and (cur.external_ref is not None or _pid_from_ref(cand_ext) is not None)
            ):
                new_ext = cur.external_ref
            else:
                new_ext = cand_ext
            merged_meta = dict(cur.metadata)
            if new_ext != cur.external_ref:
                new_pid = _pid_from_ref(new_ext)
                new_ticks = _pid_start_ticks(new_pid) if (new_pid is not None and allow_host_pid_update) else None
                if new_ticks is not None:
                    merged_meta["pid_start_ticks"] = new_ticks
                else:
                    merged_meta.pop("pid_start_ticks", None)
            conn.execute(
                "UPDATE provrun_executions SET heartbeat_at = ?, external_ref = ?, metadata_json = ?, "
                "updated_at = ? WHERE execution_id = ?",
                (now, new_ext, json.dumps(merged_meta, default=str), now, execution_id),
            )
            if fencing_epoch is not None:
                conn.execute(
                    "UPDATE provrun_worker_leases SET heartbeat_at = ?, lease_expires_at = ? "
                    "WHERE execution_id = ? AND fencing_epoch = ?",
                    (now, _utc_after(lease_seconds), execution_id, fencing_epoch),
                )
            conn.execute("COMMIT")
            updated = ExecutionHandle(
                **{**cur.__dict__, "heartbeat_at": now, "external_ref": new_ext, "metadata": merged_meta}
            )
            return updated, True, "ok"

    def attach_run_id_checked(
        self,
        execution_id: str,  # Execution ID claiming ownership of run_id
        run_id: str,  # Validated provevi run_id minted by this execution shim
        *,
        fencing_epoch: int | None = None,  # Optional worker lease fencing epoch checked atomically
    ) -> tuple[ExecutionHandle | None, bool, str]:  # (handle_or_None, attached_or_already_owned, reason)
        """Validate `run_id`, reject terminal, parked, or fenced rows and collisions, and attach atomically."""
        if not isinstance(run_id, str) or not _RUN_ID_RE.fullmatch(run_id):
            raise RunSettingError(f"invalid run_id {run_id!r}")
        now = _utc_now()
        with self._immediate_tx() as conn:
            row = conn.execute(
                "SELECT * FROM provrun_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                return None, False, "not_found"
            cur = self._row_to_handle(row)
            if cur.status in TERMINAL_EXECUTION_STATUSES:
                conn.execute("COMMIT")
                return cur, False, "terminal"
            if cur.status in PARKED_EXECUTION_STATUSES:
                conn.execute("COMMIT")
                return cur, False, "parked"
            epoch_ok, _ = self._check_lease_epoch(conn, execution_id, fencing_epoch)
            if not epoch_ok:
                conn.execute("COMMIT")
                return cur, False, "fenced_epoch_mismatch"
            owner = conn.execute(
                """
                SELECT execution_id FROM provrun_executions
                WHERE execution_id != ?
                  AND EXISTS (SELECT 1 FROM json_each(run_ids_json) WHERE value = ?)
                LIMIT 1
                """,
                (execution_id, run_id),
            ).fetchone()
            if owner is not None:
                conn.execute("COMMIT")
                return cur, False, "run_id_owned_by_other_execution"
            rids = list(cur.run_ids)
            if run_id not in rids:
                rids.append(run_id)
                conn.execute(
                    "UPDATE provrun_executions SET run_ids_json = ?, updated_at = ? WHERE execution_id = ?",
                    (json.dumps(rids), now, execution_id),
                )
            conn.execute("COMMIT")
            return ExecutionHandle(**{**cur.__dict__, "run_ids": tuple(rids)}), True, "ok"

    def append_events_batch(
        self,
        execution_id: str,  # Execution ID whose event log receives the events
        events: Sequence[Mapping[str, Any]],  # Bounded sequence of event dicts (optional integer seq)
        *,
        event_log_path: str | Path | None = None,  # Optional override path; defaults to handle.event_log_path
        fencing_epoch: int | None = None,  # Optional worker lease fencing epoch checked atomically
    ) -> tuple[int, int, str]:  # (accepted_count, deduped_count, reason)
        """Atomically deduplicate events by `(execution_id, fencing_epoch, seq)` and append lines.

        Uses the active lease's `fencing_epoch`, or `0` when no worker lease row exists.
        """
        now = _utc_now()
        with self._immediate_tx() as conn:
            row = conn.execute(
                "SELECT status, event_log_path FROM provrun_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                return 0, 0, "not_found"
            if row["status"] in TERMINAL_EXECUTION_STATUSES:
                conn.execute("COMMIT")
                return 0, 0, "terminal"
            if row["status"] in PARKED_EXECUTION_STATUSES:
                conn.execute("COMMIT")
                return 0, 0, "parked"
            epoch_ok, active_epoch = self._check_lease_epoch(conn, execution_id, fencing_epoch)
            if not epoch_ok:
                conn.execute("COMMIT")
                return 0, 0, "fenced_epoch_mismatch"
            raw_path = event_log_path if event_log_path is not None else row["event_log_path"]
            target_path = Path(raw_path) if raw_path else None
            lines_to_write: list[str] = []
            accepted = 0
            deduped = 0
            for item in events:
                if not isinstance(item, Mapping):
                    raise RunSettingError("each execution event must be a mapping")
                stream_seq_val = item.get("stream_seq")
                dedup_seq = stream_seq_val if stream_seq_val is not None else item.get("seq")
                if dedup_seq is not None:
                    if (
                        isinstance(dedup_seq, bool)
                        or not isinstance(dedup_seq, int)
                        or dedup_seq < 0
                        or dedup_seq > _MAX_SQLITE_INT
                    ):
                        raise RunSettingError(
                            f"event seq must be an integer in [0, {_MAX_SQLITE_INT}], got {dedup_seq!r}"
                        )
                    cur_ins = conn.execute(
                        "INSERT OR IGNORE INTO provrun_execution_event_seqs"
                        "(execution_id, fencing_epoch, seq, created_at) "
                        "VALUES (?, ?, ?, ?)",
                        (execution_id, active_epoch, dedup_seq, now),
                    )
                    if cur_ins.rowcount == 0:
                        deduped += 1
                        continue
                record = {"time": now, **dict(item)}
                try:
                    serialized = json.dumps(record, sort_keys=True, allow_nan=False)
                except (TypeError, ValueError) as exc:
                    raise RunSettingError(f"event payload must be finite JSON: {exc}") from None
                lines_to_write.append(serialized + "\n")
                accepted += 1
            if target_path is not None and lines_to_write:
                _append_ndjson_nofollow(target_path, lines_to_write)
            conn.execute("COMMIT")
            return accepted, deduped, "ok"

    def report_execution_status(
        self,
        execution_id: str,  # Execution ID transitioning to a terminal or parked state
        status: str,  # Terminal or parked status ("completed", "failed", "cancelled", "waiting_human", "paused")
        *,
        exit_code: int | None = None,  # Optional process exit code
        run_ids: Sequence[str] | None = None,  # Optional child run_ids validated for format and ownership
        result: Any = _UNSET,  # Optional structured summary result payload
        error: str | None = None,  # Optional error summary string
        metadata: Mapping[str, Any] | None = None,  # Optional metadata keys merged (protected keys ignored)
        finished_at: str | None = None,  # Optional terminal UTC timestamp (ignored for parked statuses)
        fencing_epoch: int | None = None,  # Optional worker lease fencing epoch checked atomically
    ) -> tuple[ExecutionHandle | None, bool, str]:  # (handle_or_None, transitioned, reason)
        """Atomically validate terminal or parked status, `fencing_epoch`, and `run_ids`, then transition.

        Parked updates run through `_park_in_tx()` with strict epoch checking. They reject
        already-parked rows and do not finalize `cancel_requested` automatically. Terminal
        updates block `completed` on `cancel_requested`, active waits, `ambiguous` or `started`
        `unsafe_to_retry` effects, or unfinished recovery. They cancel active waits on `failed`
        or `cancelled`, and enqueue `execution_cancelled` on `cancelled` when a lease row exists.
        """
        allowed = TERMINAL_EXECUTION_STATUSES | PARKED_EXECUTION_STATUSES
        if status not in allowed:
            raise RunSettingError(f"reported status must be one of {sorted(allowed)}, got {status!r}")
        if exit_code is not None and (
            isinstance(exit_code, bool)
            or not isinstance(exit_code, int)
            or exit_code < _MIN_EXIT_CODE
            or exit_code > _MAX_EXIT_CODE
        ):
            raise RunSettingError(f"exit_code must be a 32-bit integer, got {exit_code!r}")
        validated_rids: list[str] | None = None
        if run_ids is not None:
            validated_rids = []
            for rid in run_ids:
                if not isinstance(rid, str) or not _RUN_ID_RE.fullmatch(rid):
                    raise RunSettingError(f"invalid run_id {rid!r}")
                if rid not in validated_rids:
                    validated_rids.append(rid)
        now = _utc_now()
        if status in PARKED_EXECUTION_STATUSES:
            with self._immediate_tx() as conn:
                updated, _lease, ok, reason = self._park_in_tx(
                    conn,
                    execution_id,
                    now=now,
                    target_status=status,
                    reason=str((metadata or {}).get("pause_reason") or ""),
                    metadata=metadata,
                    active_wait_id=None,
                    validated_rids=validated_rids,
                    exit_code=exit_code,
                    result=result,
                    error=error,
                    fencing_epoch=fencing_epoch,
                    check_fencing_epoch=True,
                    allow_idempotent_parked=False,
                    finalize_cancel_on_request=False,
                )
                if ok:
                    conn.execute("COMMIT")
                else:
                    conn.execute("ROLLBACK")
                return updated, ok, reason.split(":", 1)[0]
        fin = finished_at or now
        with self._immediate_tx() as conn:
            row = conn.execute(
                "SELECT * FROM provrun_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                return None, False, "not_found"
            cur = self._row_to_handle(row)
            if cur.status in TERMINAL_EXECUTION_STATUSES:
                conn.execute("COMMIT")
                return cur, False, "terminal"
            if cur.status in PARKED_EXECUTION_STATUSES:
                conn.execute("COMMIT")
                return cur, False, "parked"
            epoch_ok, _ = self._check_lease_epoch(conn, execution_id, fencing_epoch)
            if not epoch_ok:
                conn.execute("COMMIT")
                return cur, False, "fenced_epoch_mismatch"
            if bool((cur.metadata or {}).get("cancel_requested")) and status == "completed":
                conn.execute("COMMIT")
                return cur, False, "cancel_requested"
            if status == "completed":
                block_reason = self._blocking_completion_reason(conn, execution_id)
                if block_reason is not None:
                    conn.execute("COMMIT")
                    return cur, False, block_reason
            merged_rids = list(cur.run_ids)
            if validated_rids is not None:
                for rid in validated_rids:
                    owner = conn.execute(
                        """
                        SELECT execution_id FROM provrun_executions
                        WHERE execution_id != ?
                          AND EXISTS (SELECT 1 FROM json_each(run_ids_json) WHERE value = ?)
                        LIMIT 1
                        """,
                        (execution_id, rid),
                    ).fetchone()
                    if owner is not None:
                        conn.execute("COMMIT")
                        return cur, False, "run_id_owned_by_other_execution"
                    if rid not in merged_rids:
                        merged_rids.append(rid)
            merged_meta = dict(cur.metadata)
            if metadata:
                for mk, mv in metadata.items():
                    if mk not in _PROTECTED_EXECUTION_METADATA_KEYS:
                        merged_meta[mk] = mv
            if status in ("cancelled", "failed"):
                merged_meta.pop("active_wait_id", None)
            new_result = cur.result if result is _UNSET else result
            updated = ExecutionHandle(
                execution_id=cur.execution_id,
                kind=cur.kind,
                orchestrator_name=cur.orchestrator_name,
                topology=cur.topology,
                status=status,
                run_ids=tuple(merged_rids),
                external_ref=cur.external_ref,
                requested_by=cur.requested_by,
                event_log_path=cur.event_log_path,
                log_path=cur.log_path,
                started_at=cur.started_at,
                finished_at=fin,
                heartbeat_at=cur.heartbeat_at,
                exit_code=exit_code if exit_code is not None else cur.exit_code,
                result=new_result,
                error=error if error is not None else cur.error,
                metadata=merged_meta,
            )
            try:
                encoded_result = json.dumps(updated.result, allow_nan=False) if updated.result is not None else None
                encoded_meta = json.dumps(dict(updated.metadata), allow_nan=False)
            except (TypeError, ValueError) as exc:
                raise RunSettingError(f"status payload must be finite JSON: {exc}") from None
            conn.execute(
                """
                UPDATE provrun_executions
                SET status = ?, run_ids_json = ?, finished_at = ?, exit_code = ?,
                    result_json = ?, error = ?, metadata_json = ?, updated_at = ?
                WHERE execution_id = ?
                """,
                (
                    updated.status,
                    json.dumps(list(updated.run_ids)),
                    updated.finished_at,
                    updated.exit_code,
                    encoded_result,
                    updated.error,
                    encoded_meta,
                    now,
                    execution_id,
                ),
            )
            if updated.status in ("cancelled", "failed"):
                self._cancel_active_waits_in_tx(conn, execution_id, now=now, reason=f"execution_{updated.status}")
            if updated.status == "cancelled":
                lease_row = conn.execute(
                    "SELECT fencing_epoch, attempt_id FROM provrun_worker_leases WHERE execution_id = ?",
                    (execution_id,),
                ).fetchone()
                if lease_row is not None:
                    self._enqueue_outbox_in_tx(
                        conn,
                        execution_id=execution_id,
                        fencing_epoch=int(lease_row["fencing_epoch"]),
                        attempt_id=str(lease_row["attempt_id"]),
                        event_type="execution_cancelled",
                        payload={"reason": updated.error or "cancelled"},
                        idempotency_key=f"cancel-{execution_id}-epoch-{int(lease_row['fencing_epoch'])}",
                        created_at=now,
                    )
            conn.execute("COMMIT")
            return updated, True, "ok"

    def report_terminal_status(
        self,
        execution_id: str,  # Execution ID to transition to a terminal state
        status: str,  # Terminal status ("completed", "failed", or "cancelled")
        *,
        exit_code: int | None = None,  # Optional process exit code
        run_ids: Sequence[str] | None = None,  # Optional child run_ids validated for format and ownership
        result: Any = _UNSET,  # Optional structured summary result payload
        error: str | None = None,  # Optional error summary string
        metadata: Mapping[str, Any] | None = None,  # Optional metadata keys merged into handle.metadata
        finished_at: str | None = None,  # Optional terminal UTC timestamp (defaults to now)
        fencing_epoch: int | None = None,  # Optional worker lease fencing epoch checked atomically
    ) -> tuple[ExecutionHandle | None, bool, str]:  # (handle_or_None, transitioned, reason)
        """Atomically validate terminal status and `run_ids` ownership through `report_execution_status()`."""
        if status not in TERMINAL_EXECUTION_STATUSES:
            raise RunSettingError(
                f"terminal status must be one of {sorted(TERMINAL_EXECUTION_STATUSES)}, got {status!r}"
            )
        return self.report_execution_status(
            execution_id,
            status,
            exit_code=exit_code,
            run_ids=run_ids,
            result=result,
            error=error,
            metadata=metadata,
            finished_at=finished_at,
            fencing_epoch=fencing_epoch,
        )

    def prepare_resume(
        self,
        execution_id: str,  # Parked or crash-recovered execution ID to resume
        *,
        worker_node_id: str = "local",  # Node identifier recording the resumed attempt lease
        lease_seconds: float = 60.0,  # Lease TTL in seconds
    ) -> tuple[ExecutionHandle, WorkerLease, str]:  # (queued handle, new lease, fresh raw shim token)
        """Atomically rotate `shim_token_sha256`, bump epoch and attempt, and requeue for resume.

        Accepts parked rows (`waiting_human` or `paused`) or `failed` rows with `recoverable` set.
        Rejects `cancel_requested`, active waits, `ambiguous` or `started` `unsafe_to_retry`
        effects, and unfinished prior-epoch recovery. Starts at epoch and attempt `2` when no
        lease row exists, clears pause metadata, records `parent_run_id` from `run_ids[-1]`, sets
        `queued_for_dispatch=1`, and enqueues `execution_resumed` in `provrun_journal_outbox`.
        """
        _validate_exec_id(execution_id)
        clean_worker_node = _require_non_empty_str("worker_node_id", worker_node_id)
        now = _utc_now()
        exp = _utc_after(lease_seconds)
        new_token = secrets.token_urlsafe(32)
        token_hash = hashlib.sha256(new_token.encode("utf-8")).hexdigest()
        with self._immediate_tx() as conn:
            row = conn.execute(
                "SELECT * FROM provrun_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                raise ProvrunError(f"execution {execution_id!r} not found")
            cur = self._row_to_handle(row)
            if bool((cur.metadata or {}).get("cancel_requested")):
                conn.execute("ROLLBACK")
                raise ExecutionFencedError(f"cannot resume execution {execution_id!r}: cancellation was requested")
            self._check_no_blocking_unsafe_effects(conn, execution_id, action="resume")
            is_recoverable_failed = cur.status == "failed" and bool((cur.metadata or {}).get("recoverable"))
            if cur.status not in PARKED_EXECUTION_STATUSES and not is_recoverable_failed:
                conn.execute("ROLLBACK")
                raise ExecutionFencedError(f"cannot resume execution {execution_id!r} from status {cur.status!r}")
            active_wait = conn.execute(
                "SELECT wait_id FROM provrun_waits WHERE execution_id = ? AND status = 'active' LIMIT 1",
                (execution_id,),
            ).fetchone()
            if active_wait is not None:
                conn.execute("ROLLBACK")
                raise ExecutionFencedError(
                    f"cannot resume execution {execution_id!r} while wait {active_wait['wait_id']!r} is active"
                )
            lease_row = conn.execute(
                "SELECT * FROM provrun_worker_leases WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if lease_row is not None:
                cur_lease = self._row_to_lease(lease_row)
                if cur_lease.recovered_from_epoch != cur_lease.fencing_epoch:
                    conn.execute("ROLLBACK")
                    raise ExecutionFencedError(
                        f"cannot resume execution {execution_id!r}: prior epoch recovery is unfinished"
                    )
                new_attempt_index = cur_lease.attempt_index + 1
                new_epoch = cur_lease.fencing_epoch + 1
                new_attempt_id = f"att-{new_attempt_index}-{uuid.uuid4().hex[:8]}"
                lease = WorkerLease(
                    execution_id=execution_id,
                    attempt_id=new_attempt_id,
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
            else:
                new_attempt_id = f"att-2-{uuid.uuid4().hex[:8]}"
                lease = WorkerLease(
                    execution_id=execution_id,
                    attempt_id=new_attempt_id,
                    attempt_index=2,
                    worker_node_id=clean_worker_node,
                    fencing_epoch=2,
                    recovered_from_epoch=2,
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
            merged_meta = dict(cur.metadata)
            merged_meta["queued_for_dispatch"] = 1
            merged_meta["attempt_index"] = lease.attempt_index
            merged_meta["attempt_id"] = lease.attempt_id
            merged_meta["fencing_epoch"] = lease.fencing_epoch
            merged_meta["recovered_from_epoch"] = lease.recovered_from_epoch
            if cur.run_ids:
                merged_meta["parent_run_id"] = cur.run_ids[-1]
            merged_meta.pop("pause_reason", None)
            merged_meta.pop("active_wait_id", None)
            merged_meta.pop("parked_at", None)
            merged_meta.pop("recoverable", None)
            conn.execute(
                """
                UPDATE provrun_executions
                SET status = 'queued', external_ref = NULL, finished_at = NULL,
                    exit_code = NULL, result_json = NULL,
                    error = NULL, shim_token_sha256 = ?, metadata_json = ?, updated_at = ?
                WHERE execution_id = ?
                """,
                (token_hash, _dumps_finite_json(merged_meta, name="metadata"), now, execution_id),
            )
            self._enqueue_outbox_in_tx(
                conn,
                execution_id=execution_id,
                fencing_epoch=lease.fencing_epoch,
                attempt_id=lease.attempt_id,
                event_type="execution_resumed",
                payload={
                    "attempt_index": lease.attempt_index,
                    "fencing_epoch": lease.fencing_epoch,
                    "parent_run_id": merged_meta.get("parent_run_id"),
                },
                idempotency_key=f"resume-{execution_id}-epoch-{lease.fencing_epoch}",
                created_at=now,
            )
            updated_row = conn.execute(
                "SELECT * FROM provrun_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            conn.execute("COMMIT")
            assert updated_row is not None
            return self._row_to_handle(updated_row), lease, new_token

    def _park_in_tx(
        self,
        conn: sqlite3.Connection,
        execution_id: str,
        *,
        now: str,
        target_status: str | None,
        reason: str,
        metadata: Mapping[str, Any] | None,
        active_wait_id: str | None,
        validated_rids: list[str] | None,
        exit_code: int | None,
        result: Any,
        error: str | None,
        fencing_epoch: int | None,
        check_fencing_epoch: bool,
        allow_idempotent_parked: bool,
        finalize_cancel_on_request: bool,
    ) -> tuple[ExecutionHandle | None, WorkerLease | None, bool, str]:
        """Single state-machine gate validating and writing parked transitions within an open transaction."""
        row = conn.execute(
            "SELECT * FROM provrun_executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        if row is None:
            return None, None, False, "not_found"
        cur = self._row_to_handle(row)
        if cur.status in TERMINAL_EXECUTION_STATUSES:
            return cur, None, False, "terminal"
        lease_row = conn.execute(
            "SELECT * FROM provrun_worker_leases WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        lease = self._row_to_lease(lease_row) if lease_row is not None else None
        if lease is not None and lease.recovered_from_epoch != lease.fencing_epoch:
            return cur, lease, False, "recovery_in_progress"
        if check_fencing_epoch or fencing_epoch is not None:
            epoch_ok, _ = self._check_lease_epoch(conn, execution_id, fencing_epoch)
            if not epoch_ok:
                return cur, lease, False, "fenced_epoch_mismatch"
        if bool((cur.metadata or {}).get("cancel_requested")):
            if finalize_cancel_on_request:
                merged_cancel_meta = {**dict(cur.metadata), "recoverable": False}
                merged_cancel_meta.pop("active_wait_id", None)
                conn.execute(
                    "UPDATE provrun_executions SET status = 'cancelled', finished_at = ?, "
                    "error = 'cancelled by user', metadata_json = ?, updated_at = ? WHERE execution_id = ?",
                    (now, json.dumps(merged_cancel_meta, default=str), now, execution_id),
                )
                self._cancel_active_waits_in_tx(conn, execution_id, now=now, reason="execution_cancelled")
                if lease is not None:
                    self._enqueue_outbox_in_tx(
                        conn,
                        execution_id=execution_id,
                        fencing_epoch=lease.fencing_epoch,
                        attempt_id=lease.attempt_id,
                        event_type="execution_cancelled",
                        payload={"reason": "cancelled by user"},
                        idempotency_key=f"cancel-{execution_id}-epoch-{lease.fencing_epoch}",
                        created_at=now,
                    )
                cancelled = ExecutionHandle(
                    **{
                        **cur.__dict__,
                        "status": "cancelled",
                        "finished_at": now,
                        "error": "cancelled by user",
                        "metadata": merged_cancel_meta,
                    }
                )
                return cancelled, lease, False, "cancel_finalized"
            return cur, lease, False, "cancel_requested"
        active_row = conn.execute(
            "SELECT wait_id FROM provrun_waits WHERE execution_id = ? AND status = 'active' LIMIT 1",
            (execution_id,),
        ).fetchone()
        db_active_wait: str | None = str(active_row["wait_id"]) if active_row is not None else None
        if cur.status in PARKED_EXECUTION_STATUSES:
            if not allow_idempotent_parked:
                return cur, lease, False, "parked"
            cur_wait = db_active_wait or (cur.metadata or {}).get("active_wait_id")
            if cur.status == "waiting_human":
                if target_status == "paused":
                    return cur, lease, False, "already_waiting_human"
                if active_wait_id is None or active_wait_id == cur_wait:
                    return cur, lease, False, "already_parked"
                return cur, lease, False, f"already_waiting_other:{cur_wait!r}"
            if active_wait_id is None and db_active_wait is None and target_status in (None, "paused"):
                return cur, lease, False, "already_parked"
            return cur, lease, False, "already_paused"
        if cur.status != "running":
            return cur, lease, False, f"not_running:{cur.status}"
        if active_wait_id is not None and db_active_wait != active_wait_id:
            return cur, lease, False, "wait_not_active"
        eff_wait = db_active_wait
        eff_status = "waiting_human" if eff_wait is not None else "paused"
        if target_status is not None and target_status != eff_status:
            return cur, lease, False, f"target_mismatch:{eff_wait!r}:{eff_status}"
        try:
            self._check_no_blocking_unsafe_effects(conn, execution_id, action="park")
        except ExecutionFencedError as exc:
            return cur, lease, False, f"blocking_unsafe_effect:{exc}"
        merged_rids = list(cur.run_ids)
        if validated_rids is not None:
            for rid in validated_rids:
                owner = conn.execute(
                    """
                    SELECT execution_id FROM provrun_executions
                    WHERE execution_id != ?
                      AND EXISTS (SELECT 1 FROM json_each(run_ids_json) WHERE value = ?)
                    LIMIT 1
                    """,
                    (execution_id, rid),
                ).fetchone()
                if owner is not None:
                    return cur, lease, False, "run_id_owned_by_other_execution"
                if rid not in merged_rids:
                    merged_rids.append(rid)
        merged_meta = dict(cur.metadata)
        if metadata:
            for mk, mv in metadata.items():
                if mk not in _PROTECTED_EXECUTION_METADATA_KEYS:
                    merged_meta[mk] = mv
        if reason:
            merged_meta["pause_reason"] = reason
        merged_meta["parked_at"] = now
        if eff_wait is not None:
            merged_meta["active_wait_id"] = eff_wait
        else:
            merged_meta.pop("active_wait_id", None)
        new_result = cur.result if result is _UNSET else result
        updated = ExecutionHandle(
            execution_id=cur.execution_id,
            kind=cur.kind,
            orchestrator_name=cur.orchestrator_name,
            topology=cur.topology,
            status=eff_status,
            run_ids=tuple(merged_rids),
            external_ref=cur.external_ref,
            requested_by=cur.requested_by,
            event_log_path=cur.event_log_path,
            log_path=cur.log_path,
            started_at=cur.started_at,
            finished_at=None,
            heartbeat_at=cur.heartbeat_at,
            exit_code=exit_code if exit_code is not None else cur.exit_code,
            result=new_result,
            error=error if error is not None else cur.error,
            metadata=merged_meta,
        )
        try:
            encoded_result = json.dumps(updated.result, allow_nan=False) if updated.result is not None else None
            encoded_meta = json.dumps(dict(updated.metadata), allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise RunSettingError(f"status payload must be finite JSON: {exc}") from None
        conn.execute(
            """
            UPDATE provrun_executions
            SET status = ?, run_ids_json = ?, finished_at = NULL, exit_code = ?,
                result_json = ?, error = ?, metadata_json = ?, updated_at = ?
            WHERE execution_id = ?
            """,
            (
                updated.status,
                json.dumps(list(updated.run_ids)),
                updated.exit_code,
                encoded_result,
                updated.error,
                encoded_meta,
                now,
                execution_id,
            ),
        )
        if lease is not None:
            eff_reason = str(merged_meta.get("pause_reason") or reason)
            park_idem = f"park-{execution_id}-epoch-{lease.fencing_epoch}-wait-{eff_wait or 'pause'}"
            self._enqueue_outbox_in_tx(
                conn,
                execution_id=execution_id,
                fencing_epoch=lease.fencing_epoch,
                attempt_id=lease.attempt_id,
                event_type="execution_parked" if eff_wait is not None else "execution_paused",
                payload={"reason": eff_reason, "wait_id": eff_wait, "status": eff_status},
                idempotency_key=park_idem,
                created_at=now,
            )
        return updated, lease, True, "ok"

    def park_execution(
        self,
        execution_id: str,  # Active execution ID to park
        *,
        target_status: str | None = None,  # Optional explicit parked status ("waiting_human" or "paused")
        reason: str = "",  # Human-readable pause or wait reason
        metadata: Mapping[str, Any] | None = None,  # Metadata keys merged into handle.metadata
        active_wait_id: str | None = None,  # Optional explicit active wait_id
        run_ids: Sequence[str] | None = None,  # Optional child run_ids attached atomically during park
        exit_code: int | None = None,  # Optional clean pause exit code
        result: Any = _UNSET,  # Optional structured pause result payload
        fencing_epoch: int | None = None,  # Optional lease epoch checked when provided
    ) -> tuple[ExecutionHandle, WorkerLease | None, bool]:  # (handle, active_lease_or_None, transitioned)
        """Atomically park `execution_id` inside `BEGIN IMMEDIATE` while verifying waits, effects, and lifecycle.

        Moves a `running` execution to `waiting_human` when an active wait exists, or to `paused`
        otherwise, and ignores protected keys in incoming metadata. Repeating an identical park is
        idempotent (`transitioned=False`). When `cancel_requested` is set, it commits `cancelled`,
        cancels active waits, enqueues `execution_cancelled`, and raises `ExecutionFencedError`.
        Fails closed on terminal, non-`running`, mismatched `target_status` or `active_wait_id`,
        stale `fencing_epoch`, unfinished recovery, blocking effects, or foreign `run_ids`.
        """
        if target_status is not None and target_status not in PARKED_EXECUTION_STATUSES:
            raise RunSettingError(
                f"target_status must be one of {sorted(PARKED_EXECUTION_STATUSES)}, got {target_status!r}"
            )
        if exit_code is not None and (
            isinstance(exit_code, bool)
            or not isinstance(exit_code, int)
            or exit_code < _MIN_EXIT_CODE
            or exit_code > _MAX_EXIT_CODE
        ):
            raise RunSettingError(f"exit_code must be a 32-bit integer, got {exit_code!r}")
        validated_rids: list[str] | None = None
        if run_ids is not None:
            validated_rids = []
            for rid in run_ids:
                if not isinstance(rid, str) or not _RUN_ID_RE.fullmatch(rid):
                    raise RunSettingError(f"invalid run_id {rid!r}")
                if rid not in validated_rids:
                    validated_rids.append(rid)
        now = _utc_now()
        with self._immediate_tx() as conn:
            handle, lease, transitioned, code = self._park_in_tx(
                conn,
                execution_id,
                now=now,
                target_status=target_status,
                reason=reason,
                metadata=metadata,
                active_wait_id=active_wait_id,
                validated_rids=validated_rids,
                exit_code=exit_code,
                result=result,
                error=None,
                fencing_epoch=fencing_epoch,
                check_fencing_epoch=False,
                allow_idempotent_parked=True,
                finalize_cancel_on_request=True,
            )
            if code in ("ok", "already_parked"):
                conn.execute("COMMIT")
                assert handle is not None
                return handle, lease, transitioned
            if code == "cancel_finalized":
                conn.execute("COMMIT")
                raise ExecutionFencedError(f"cannot park execution {execution_id!r}: cancellation was requested")
            conn.execute("ROLLBACK")
            if code == "not_found":
                raise ProvrunError(f"execution {execution_id!r} not found")
            if code == "terminal":
                assert handle is not None
                raise ExecutionFencedError(
                    f"cannot park terminal execution {execution_id!r} (status={handle.status!r})"
                )
            if code == "recovery_in_progress":
                raise ExecutionFencedError(f"cannot park execution {execution_id!r}: crash recovery is in progress")
            if code == "fenced_epoch_mismatch":
                raise ExecutionFencedError(f"cannot park execution {execution_id!r}: fenced_epoch_mismatch")
            if code == "already_waiting_human":
                raise ExecutionFencedError(f"execution {execution_id!r} is already parked in status 'waiting_human'")
            if code.startswith("already_waiting_other:"):
                cur_w = code.split(":", 1)[1]
                raise ExecutionFencedError(
                    f"execution {execution_id!r} is already waiting on {cur_w}, not {active_wait_id!r}"
                )
            if code == "already_paused":
                assert handle is not None
                raise ExecutionFencedError(f"execution {execution_id!r} is already parked in status {handle.status!r}")
            if code.startswith("not_running:"):
                st = code.split(":", 1)[1]
                raise ExecutionFencedError(
                    f"cannot park execution {execution_id!r} from status {st!r}; expected 'running'"
                )
            if code == "wait_not_active":
                raise ExecutionFencedError(
                    f"cannot park execution {execution_id!r}: wait {active_wait_id!r} is not active"
                )
            if code.startswith("target_mismatch:"):
                _, eff_w, eff_s = code.split(":", 2)
                raise ExecutionFencedError(
                    f"cannot park execution {execution_id!r} as {target_status!r} "
                    f"(active wait={eff_w} requires {eff_s!r})"
                )
            if code.startswith("blocking_unsafe_effect:"):
                raise ExecutionFencedError(code.split(":", 1)[1])
            raise ExecutionFencedError(f"cannot park execution {execution_id!r}: {code}")

    @staticmethod
    def append_event(
        event_log_path: str | Path,  # NDJSON log file path
        event: Mapping[str, Any],  # Event dictionary to serialize as one JSON line
    ) -> None:  # Nothing
        """Append one NDJSON event line to event_log_path."""
        p = Path(event_log_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        record = {"time": _utc_now(), **dict(event)}
        with p.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, sort_keys=True) + "\n")

    @staticmethod
    def _read_events_raw(
        event_log_path: str | Path | None,
        *,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """Read NDJSON events from line offset and return (events, next_raw_line_offset)."""
        if not event_log_path:
            return [], offset
        p = Path(event_log_path)
        if not p.is_file():
            return [], offset
        events: list[dict[str, Any]] = []
        next_offset = offset
        with p.open("r", encoding="utf-8") as fh:
            for idx, line in enumerate(fh):
                if idx < offset:
                    continue
                if not line.endswith("\n"):  # pragma: no cover - incomplete write guard
                    break
                next_offset = idx + 1
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    item = json.loads(stripped)
                except ValueError:  # pragma: no cover - corrupt line guard
                    continue
                if isinstance(item, dict):
                    events.append(item)
        return events, next_offset

    @staticmethod
    def read_events(
        event_log_path: str | Path | None,  # NDJSON log file path
        *,
        offset: int = 0,  # 0-based line offset to resume reading from
    ) -> list[dict[str, Any]]:  # Parsed event dictionaries from offset onward
        """Read NDJSON events starting at line index offset."""
        events, _ = SqliteExecutionStore._read_events_raw(event_log_path, offset=offset)
        return events

    def read_events_with_offset(
        self,
        event_log_path: str | Path | None,  # NDJSON log file path
        *,
        offset: int = 0,  # 0-based line offset to resume reading from
    ) -> tuple[list[dict[str, Any]], int]:  # (events, next_raw_line_offset)
        """Read NDJSON events and return the exact raw line offset for subsequent polling."""
        return self._read_events_raw(event_log_path, offset=offset)


def _extract_run_ids(result: Any) -> tuple[str, ...]:
    """Extract recorded provevi run IDs from a RunOutcome, SweepResult, judge list or dict."""
    if result is None:
        return ()
    if hasattr(result, "run_id") and isinstance(result.run_id, str):
        return (result.run_id,)
    if hasattr(result, "dag_run_id") and hasattr(result, "cells"):
        ids: list[str] = []
        if isinstance(result.dag_run_id, str) and result.dag_run_id:
            ids.append(result.dag_run_id)
        for cell in result.cells:
            rid = getattr(cell, "run_id", None)
            if isinstance(rid, str) and rid and rid not in ids:
                ids.append(rid)
        return tuple(ids)
    if isinstance(result, dict):
        raw_ids = result.get("run_ids")
        if isinstance(raw_ids, list):
            return tuple(str(x) for x in raw_ids if x)
        if "dag_run_id" in result or "cells" in result:
            ids_d: list[str] = []
            dag_id = result.get("dag_run_id")
            if isinstance(dag_id, str) and dag_id:
                ids_d.append(dag_id)
            raw_cells = result.get("cells")
            if isinstance(raw_cells, list):
                for cell in raw_cells:
                    if isinstance(cell, dict):
                        cid = cell.get("run_id")
                        if isinstance(cid, str) and cid and cid not in ids_d:
                            ids_d.append(cid)
            if ids_d:
                return tuple(ids_d)
        rid = result.get("run_id")
        if isinstance(rid, str) and rid:
            return (rid,)
    if isinstance(result, list):
        found: list[str] = []
        for item in result:
            if isinstance(item, dict):
                tid = item.get("target_id") or item.get("run_id")
                if isinstance(tid, str) and tid and tid not in found:
                    found.append(tid)
        return tuple(found)
    return ()


def _pid_from_ref(external_ref: str | None) -> int | None:
    """Parse an integer PID from an external_ref string shaped `pid:<int>`."""
    if not external_ref or not external_ref.startswith("pid:"):
        return None
    try:
        pid = int(external_ref.split(":", 1)[1])
    except ValueError:
        return None
    return pid if pid > 0 else None


def _pid_start_ticks(pid: int) -> int | None:
    """Read Linux process start ticks (field 22 of /proc/<pid>/stat) to defeat PID reuse."""
    stat_path = Path(f"/proc/{pid}/stat")
    if not stat_path.is_file():
        return None
    try:
        text = stat_path.read_text(encoding="utf-8", errors="replace")
        rparen = text.rfind(")")
        if rparen < 0:  # pragma: no cover - malformed procfs guard
            return None
        fields = text[rparen + 2 :].split()
        if len(fields) > 19:
            return int(fields[19])
    except (OSError, ValueError):  # pragma: no cover - transient procfs race
        return None
    return None  # pragma: no cover - short procfs line guard


def _is_pid_alive(pid: int) -> bool:
    """Return True if process pid currently exists and is not a zombie."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # pragma: no cover - foreign-owner PID guard
        return True
    stat_path = Path(f"/proc/{pid}/stat")
    if stat_path.is_file():
        try:
            text = stat_path.read_text(encoding="utf-8", errors="replace")
            rparen = text.rfind(")")
            if rparen >= 0 and text[rparen + 2 : rparen + 3] == "Z":
                return False
        except OSError:  # pragma: no cover - transient procfs race
            pass
    return True


def _is_handle_pid_alive(handle: ExecutionHandle) -> bool:
    """Return True only when handle's PID is alive and matches any recorded pid_start_ticks."""
    pid = _pid_from_ref(handle.external_ref)
    if pid is None or not _is_pid_alive(pid):
        return False
    expected_ticks = handle.metadata.get("pid_start_ticks")
    if isinstance(expected_ticks, int):
        cur_ticks = _pid_start_ticks(pid)
        if cur_ticks is not None and cur_ticks != expected_ticks:
            return False
    return True


_NEVER_FORWARD_ENV_KEYS: frozenset[str] = frozenset(
    {
        "PROVUI_SESSION_SECRET",
        "PROVUI_USERS_FILE",
        "PROVRUN_LEASED_REFS",
        "PROVRUN_VAULT_PASSPHRASE",
        "PROVRUN_VAULT_PATH",
        "PROVRUN_CONTROL_TOKEN",
        "PROVRUN_CONTROL_TOKEN_FILE",
        "PROVRUN_CONTROL_URL",
        "PROVRUN_FENCING_EPOCH",
        "AZURE_CLIENT_SECRET",
    }
)


def _is_never_forwarded_env_key(key: str) -> bool:
    """Return True if key is a forbidden secret or control-plane env var."""
    return key in _NEVER_FORWARD_ENV_KEYS or key.upper().startswith("PROVRUN_CONTROL")


def build_worker_env(
    runtime_config: RuntimeConfig,  # Runtime config specifying explicit env_allowlist
    leases: list[SecretLease],  # Active host SecretLeases whose env vars are injected
    *,
    base_environ: Mapping[str, str] | None = None,  # Optional host environment mapping override
) -> dict[str, str]:  # Clean allowlisted worker environment without ambient secrets
    """Construct a clean allowlisted worker environment without forwarding ambient secrets."""
    src = os.environ if base_environ is None else base_environ
    env: dict[str, str] = {"PYTHONUNBUFFERED": "1"}
    for key in _SAFE_BASE_ENV_KEYS:
        if key in src:
            env[key] = src[key]
    for key in _SAFE_CONFIG_ENV_KEYS:
        if key in src:
            env[key] = src[key]
    for key in runtime_config.env_allowlist:
        if _is_never_forwarded_env_key(key):
            continue
        if key in src:
            env[key] = src[key]
    leased_map: dict[str, list[str]] = {}
    for lease in leases:
        keys: list[str] = []
        for k, v in lease.env_vars.items():
            if _is_never_forwarded_env_key(k) or not k or any(ch in k for ch in ("=", "\x00", "\r", "\n")):
                continue
            env[k] = v
            keys.append(k)
        if keys:
            leased_map[lease.ref] = keys
    if leased_map:
        env["PROVRUN_LEASED_REFS"] = json.dumps(leased_map, sort_keys=True)
    return env


_build_worker_env = build_worker_env


def _is_current_attempt_epoch(
    store: ExecutionStore,
    execution_id: str,
    attempt_epoch: int | None,
) -> bool:
    """Return True when `attempt_epoch` still owns the active non-recovering worker lease.

    Treats `NotImplementedError` from legacy stores without leases as True, and requires
    no active lease when `attempt_epoch` is None.
    """
    try:
        cur_lease = store.get_lease(execution_id)
    except NotImplementedError:
        return True
    if attempt_epoch is None:
        return cur_lease is None
    return cur_lease is None or (
        cur_lease.fencing_epoch == attempt_epoch and cur_lease.recovered_from_epoch == attempt_epoch
    )


class Orchestrator(ABC):
    """Controlling and tracking seam for local processes, local Docker, Compose and remote controllers."""

    name: str = "orchestrator"

    @abstractmethod
    async def submit(
        self,
        plan: ExecutionPlan,  # Declarative execution plan to launch
        *,
        callable_fn: Callable[[], Awaitable[Any]] | None = None,  # Optional in-process coroutine factory
    ) -> ExecutionHandle:  # Persistent tracking handle returned immediately
        """Submit plan for execution and return its tracking handle."""

    @abstractmethod
    async def status(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> ExecutionHandle:  # Latest persisted ExecutionHandle
        """Return the latest status of an execution."""

    @abstractmethod
    async def list_executions(
        self,
        *,
        status: str | None = None,  # Optional status filter
        kind: str | None = None,  # Optional kind filter
        limit: int = 100,  # Maximum handles returned
    ) -> list[ExecutionHandle]:  # Matching handles ordered most-recent first
        """List tracked executions from the backing store."""

    @abstractmethod
    def stream_events(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> AsyncIterator[dict[str, Any]]:  # Async iterator yielding NDJSON event dicts until terminal status
        """Stream execution lifecycle and progress events until completion."""

    @abstractmethod
    async def cancel(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> ExecutionHandle:  # Updated ExecutionHandle after cancellation
        """Cancel a running or queued execution."""

    @abstractmethod
    async def wait(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> ExecutionOutcome:  # Terminal ExecutionOutcome with result or error
        """Wait until the execution reaches a terminal status and return its outcome."""

    @abstractmethod
    async def reconcile(
        self,
        *,
        predicate: Callable[[ExecutionHandle], bool] | None = None,  # Optional per-handle filter
        skip_ids: Iterable[str] = (),  # Optional execution IDs actively supervised in-memory
    ) -> list[ExecutionHandle]:  # Handles transitioned during crash reconciliation
        """Detect orphaned running executions whose backing worker died and mark them failed."""

    def release_leases(
        self,
        execution_id: str,  # Execution ID whose active SecretLeases should be revoked
    ) -> None:  # Nothing
        """Revoke any host SecretLeases tracked for execution_id (no-op by default)."""
        return None

    def storage_roots(self) -> tuple[Path, ...]:  # Local working directories owned by this orchestrator
        """Return local storage roots owned by this orchestrator for confined log reads."""
        return ()

    def launch_claimed(
        self,
        handle: ExecutionHandle,  # Claimed ExecutionHandle already persisted in ExecutionStore
        *,
        cmd: list[str],  # Worker argv to launch
        runtime_config: RuntimeConfig | None = None,  # Runtime config carrying env_allowlist and credential_refs
        log_path: Path,  # Confined stdout/stderr worker log file path
        event_log_path: Path,  # Confined JSONL stream file path
        extra_metadata: Mapping[str, Any] | None = None,  # Optional metadata merged on transition to running
        control_plane_url: str | None = None,  # Optional Control Plane HTTP base URL for trusted host shims
    ) -> tuple[Any, ExecutionHandle | None, bool]:  # (worker_handle, updated_handle, transitioned)
        """Launch a pre-claimed worker handle when supported by this orchestrator."""
        raise NotImplementedError(f"orchestrator {type(self).__name__} cannot spawn local workers")


class LocalProcessOrchestrator(Orchestrator):
    """Local orchestrator supporting `in_process` and isolated `subprocess` execution."""

    name = "local_process"

    def __init__(
        self,
        store: ExecutionStore | None = None,  # Optional ExecutionStore; None opens default_executions_db()
        *,
        work_dir: str | Path | None = None,  # Folder storing NDJSON event logs and subprocess payloads
        secrets_manager: SecretsManager | None = None,  # Host-side SecretsManager for credential_refs
        environ: Mapping[str, str] | None = None,  # Optional host environment mapping
        control_plane_url: str | None = None,  # Optional Control Plane HTTP base URL for trusted host shims
    ) -> None:
        self.store = store if store is not None else SqliteExecutionStore(default_executions_db(environ=environ))
        base_dir = self.store.storage_dir()
        if base_dir is None:
            base_dir = default_executions_db(environ=environ).parent
        self.work_dir = Path(work_dir).expanduser().resolve() if work_dir is not None else base_dir / "executions"
        self.secrets_manager = (
            secrets_manager if secrets_manager is not None else default_secrets_manager(environ=environ)
        )
        self._environ = environ
        self.control_plane_url = control_plane_url.rstrip("/") if control_plane_url else None
        self._tasks: dict[str, asyncio.Task[Any]] = {}
        self._procs: dict[str, asyncio.subprocess.Process] = {}
        self._proc_waiters: dict[str, asyncio.Task[ExecutionHandle]] = {}
        self._cancelling: set[str] = set()
        self._results: dict[str, Any] = {}
        self._leases: dict[str, list[SecretLease]] = {}
        self._control_token_files: dict[str, Path] = {}
        self._max_cached_entries: int = 256

    def _evict_finished(self) -> None:
        """Bound in-memory task, waiter, and result caches by evicting oldest completed entries."""
        for eid in [k for k, t in list(self._tasks.items()) if t.done()]:
            if len(self._tasks) <= self._max_cached_entries:
                break
            self._tasks.pop(eid, None)
        for eid in [k for k, t in list(self._proc_waiters.items()) if t.done()]:
            if len(self._proc_waiters) <= self._max_cached_entries:
                break
            self._proc_waiters.pop(eid, None)
        while len(self._results) > self._max_cached_entries:
            oldest = next(iter(self._results))
            self._results.pop(oldest, None)

    @staticmethod
    def _id_of(handle_or_id: ExecutionHandle | str) -> str:
        """Extract the execution_id string from an ExecutionHandle or raw string."""
        return handle_or_id.execution_id if isinstance(handle_or_id, ExecutionHandle) else str(handle_or_id)

    def _resolve_ref_list(self, refs: Iterable[str]) -> list[SecretLease]:
        """Resolve credential references incrementally, revoking earlier leases on any error."""
        leases: list[SecretLease] = []
        try:
            for ref in refs:
                leases.append(self.secrets_manager.resolve(ref))
        except BaseException:
            for lease in leases:
                try:
                    self.secrets_manager.revoke(lease)
                except Exception:  # pragma: no cover - defensive cleanup guard
                    pass
            raise
        if any(lease.mount_paths for lease in leases):
            for lease in leases:
                try:
                    self.secrets_manager.revoke(lease)
                except Exception:  # pragma: no cover - defensive cleanup guard
                    pass
            raise RunSettingError(
                "LocalProcessOrchestrator cannot mount auth-file: leases; use a container orchestrator"
            )
        return leases

    def _resolve_leases(self, plan: ExecutionPlan) -> list[SecretLease]:
        """Resolve all credential_refs declared on plan.runtime_config via host SecretsManager."""
        return self._resolve_ref_list(plan.runtime_config.credential_refs)

    def _revoke_leases(self, execution_id: str) -> None:
        """Revoke leases and unlink any host-only control-plane shim token file for execution_id."""
        for lease in self._leases.pop(execution_id, ()):
            try:
                self.secrets_manager.revoke(lease)
            except Exception:
                pass
        tok_file = self._control_token_files.pop(execution_id, None)
        if tok_file is not None:
            with contextlib.suppress(OSError):
                tok_file.unlink(missing_ok=True)

    def _prepare_control_plane_env(
        self,
        execution_id: str,
        *,
        control_plane_url: str | None = None,
    ) -> dict[str, str]:
        """Mint a per-execution shim token, write a host-only 0o600 token file, and return trusted-shim env vars."""
        if not isinstance(execution_id, str) or not _EXEC_ID_RE.fullmatch(execution_id):
            raise RunSettingError(f"invalid execution_id {execution_id!r}")
        mint_fn = getattr(self.store, "mint_worker_token", None)
        if not callable(mint_fn):
            return {}
        raw_token = str(mint_fn(execution_id))
        token_dir = (self.work_dir / ".control_tokens").resolve()
        token_path = (token_dir / f"{execution_id}.control.token").resolve()
        if token_path.parent != token_dir:
            raise RunSettingError(f"control token path escaped .control_tokens for {execution_id!r}")
        _atomic_write_text_secret(token_path, raw_token, mode=0o600)
        self._control_token_files[execution_id] = token_path
        ctrl_env: dict[str, str] = {"PROVRUN_CONTROL_TOKEN_FILE": str(token_path)}
        eff_url = (control_plane_url or self.control_plane_url or "").strip().rstrip("/")
        if eff_url:
            ctrl_env["PROVRUN_CONTROL_URL"] = eff_url
        return ctrl_env

    @staticmethod
    def _is_recent_queued(handle: ExecutionHandle) -> bool:
        """Return True when a queued or freshly claimed (external_ref=None) handle is within startup grace."""
        is_startup = handle.status == "queued" or (handle.status == "running" and handle.external_ref is None)
        if not is_startup or not handle.started_at:
            return False
        try:
            started = datetime.strptime(handle.started_at, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
        except ValueError:  # pragma: no cover - legacy timestamp format guard
            return False
        return (datetime.now(timezone.utc) - started).total_seconds() < _QUEUED_RECONCILE_GRACE_SECONDS

    async def submit(
        self,
        plan: ExecutionPlan,  # Declarative execution plan to launch
        *,
        callable_fn: Callable[[], Awaitable[Any]] | None = None,  # Optional in-process coroutine factory
    ) -> ExecutionHandle:  # Persistent tracking handle returned immediately
        """Submit plan in-process (when callable_fn is supplied) or as an isolated subprocess."""
        topology = plan.runtime_config.topology
        if topology not in {"in_process", "subprocess"}:
            raise RunSettingError(
                f"LocalProcessOrchestrator supports 'in_process' and 'subprocess' topologies; got {topology!r}"
            )
        if topology == "in_process" and callable_fn is None:
            raise RunSettingError("in_process topology requires callable_fn")
        if topology == "subprocess" and not plan.payload:
            raise RunSettingError("subprocess topology requires a non-empty plan.payload")
        store_db: Path | None = None
        if topology == "subprocess":
            store_db = self.store.db_path()
            if store_db is None and not self.control_plane_url:
                raise RunSettingError(
                    "subprocess topology requires a local ExecutionStore with db_path() or control_plane_url; "
                    f"got {type(self.store).__name__}"
                )
        if plan.profile is not None:
            try:
                plan.profile.check_runtime(
                    topology=topology,
                    network_mode=plan.runtime_config.network_mode,
                    read_only_rootfs=bool(plan.runtime_config.extra.get("read_only_rootfs", False)),
                    privileged=bool(plan.runtime_config.extra.get("privileged", False)),
                    node_count=max(1, len(plan.nodes)),
                )
            except ProveviError as exc:
                raise RunSettingError(str(exc)) from exc
            if not plan.profile.ambient_credentials_allowed and topology == "in_process":
                raise RunSettingError(
                    "profile policy forbids ambient credentials with topology 'in_process'; "
                    "use 'subprocess' or a container topology"
                )
        leases = self._resolve_leases(plan)
        try:
            self.work_dir.mkdir(parents=True, exist_ok=True)
            event_log = self.work_dir / f"{plan.execution_id}.ndjson"
            lease_audit = [lease.redacted_dict() for lease in leases]
            now = _utc_now()
            base_meta: dict[str, Any] = {
                "org": plan.run_settings.org,
                "domain": plan.run_settings.domain,
                "env": plan.run_settings.env,
                "max_parallel": plan.max_parallel,
                "nodes_count": len(plan.nodes),
                "leases": lease_audit,
            }
            if plan.profile is not None:
                if plan.profile.profile_pin:
                    base_meta["profile_pin"] = plan.profile.profile_pin
                if plan.profile.profile_sha256:
                    base_meta["profile_sha256"] = plan.profile.profile_sha256
            if topology == "in_process":
                ticks = _pid_start_ticks(os.getpid())
                if ticks is not None:
                    base_meta["pid_start_ticks"] = ticks
            handle = ExecutionHandle(
                execution_id=plan.execution_id,
                kind=plan.kind,
                orchestrator_name=self.name,
                topology=topology,
                status="running" if topology == "in_process" else "queued",
                run_ids=(),
                external_ref=f"pid:{os.getpid()}" if topology == "in_process" else None,
                requested_by=plan.requested_by or plan.run_settings.actor,
                event_log_path=str(event_log),
                started_at=now,
                metadata=base_meta,
            )
            self.store.upsert(handle)
            self.store.append_event(
                event_log,
                {
                    "type": "execution_started",
                    "execution_id": plan.execution_id,
                    "kind": plan.kind,
                    "topology": topology,
                },
            )
        except BaseException:
            for lease in leases:
                try:
                    self.secrets_manager.revoke(lease)
                except Exception:  # pragma: no cover - defensive cleanup guard
                    pass
            raise
        self._leases[plan.execution_id] = leases

        if topology == "in_process":
            assert callable_fn is not None

            async def _runner() -> Any:
                """Run the in-process callable and seal handle state in ExecutionStore."""
                try:
                    res = await callable_fn()
                except (asyncio.CancelledError, KeyboardInterrupt, SystemExit) as exc:
                    reason = "cancelled" if isinstance(exc, asyncio.CancelledError) else exc.__class__.__name__
                    self.store.append_event(
                        event_log,
                        {"type": "execution_cancelled", "execution_id": plan.execution_id, "reason": reason},
                    )
                    self.store.update_status(
                        plan.execution_id,
                        "cancelled",
                        finished_at=_utc_now(),
                        error=reason,
                    )
                    raise
                except Exception as exc:
                    err_text = f"{exc.__class__.__name__}: {exc}"
                    self.store.append_event(
                        event_log,
                        {
                            "type": "execution_failed",
                            "execution_id": plan.execution_id,
                            "error": err_text,
                        },
                    )
                    self.store.update_status(
                        plan.execution_id,
                        "failed",
                        finished_at=_utc_now(),
                        error=err_text,
                    )
                    raise
                finally:
                    self._revoke_leases(plan.execution_id)
                self._results[plan.execution_id] = res
                self._evict_finished()
                run_ids = _extract_run_ids(res)
                self.store.append_event(
                    event_log,
                    {
                        "type": "execution_completed",
                        "execution_id": plan.execution_id,
                        "run_ids": list(run_ids),
                    },
                )
                self.store.update_status(
                    plan.execution_id,
                    "completed",
                    run_ids=run_ids,
                    finished_at=_utc_now(),
                )
                return res

            self._tasks[plan.execution_id] = asyncio.create_task(_runner())
            return handle

        # Subprocess topology: serialize plan payload and spawn isolated worker in its own process group.
        payload_path = self.work_dir / f"{plan.execution_id}.payload.json"
        result_path = self.work_dir / f"{plan.execution_id}.result.json"
        worker_doc = {
            "execution_id": plan.execution_id,
            "kind": plan.kind,
            "executions_db": str(store_db) if store_db is not None else None,
            "event_log_path": str(event_log),
            "result_path": str(result_path),
            "max_parallel": plan.max_parallel,
            "payload": dict(plan.payload),
        }
        try:
            _atomic_write_json(payload_path, worker_doc, mode=0o600)
            worker_env = _build_worker_env(plan.runtime_config, leases, base_environ=self._environ)
            worker_env.update(self._prepare_control_plane_env(plan.execution_id))
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "provrun.orchestrator_worker",
                str(payload_path),
                env=worker_env,
                start_new_session=True,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except BaseException as exc:
            err_text = f"{exc.__class__.__name__}: {exc}"
            self.store.append_event(
                event_log,
                {"type": "execution_failed", "execution_id": plan.execution_id, "error": err_text},
            )
            self.store.update_status(
                plan.execution_id,
                "failed",
                finished_at=_utc_now(),
                error=err_text,
            )
            self._revoke_leases(plan.execution_id)
            raise

        self._procs[plan.execution_id] = proc
        proc_meta: dict[str, Any] = {}
        proc_ticks = _pid_start_ticks(proc.pid)
        if proc_ticks is not None:
            proc_meta["pid_start_ticks"] = proc_ticks
        try:
            updated = self.store.update_status(
                plan.execution_id,
                "running",
                external_ref=f"pid:{proc.pid}",
                metadata=proc_meta or None,
            )
        except BaseException:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):  # pragma: no cover - already exited
                pass
            try:
                await proc.communicate()
            except Exception:  # pragma: no cover - defensive cleanup guard
                pass
            self._procs.pop(plan.execution_id, None)
            self._revoke_leases(plan.execution_id)
            raise
        assert updated is not None
        if updated.status == "cancelled":
            try:
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except (ProcessLookupError, PermissionError):  # pragma: no cover - already exited
                    pass
                try:
                    await asyncio.wait_for(proc.communicate(), timeout=2.0)
                except asyncio.TimeoutError:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except (ProcessLookupError, PermissionError, OSError):  # pragma: no cover - already exited
                        pass
                    await proc.communicate()
            finally:
                self._procs.pop(plan.execution_id, None)
                self._revoke_leases(plan.execution_id)
            return updated
        self._proc_waiters[plan.execution_id] = asyncio.create_task(self._watch_subprocess(plan.execution_id, proc))
        return updated

    def storage_roots(self) -> tuple[Path, ...]:  # Tuple containing this orchestrator's work_dir
        """Return this orchestrator's working directory for confined log reads."""
        return (self.work_dir,)

    def release_leases(
        self,
        execution_id: str,  # Execution ID whose active SecretLeases should be revoked
    ) -> None:  # Nothing; revokes and clears tracked leases for execution_id
        """Revoke and discard any active SecretLeases held for execution_id."""
        self._revoke_leases(execution_id)

    def launch_claimed(
        self,
        handle: ExecutionHandle,  # Claimed ExecutionHandle already persisted in ExecutionStore
        *,
        cmd: list[str],  # Worker argv to launch in its own process group
        runtime_config: RuntimeConfig | None = None,  # Runtime config carrying env_allowlist and credential_refs
        log_path: Path,  # Confined stdout/stderr worker log file path
        event_log_path: Path,  # Confined JSONL stream file path
        extra_metadata: Mapping[str, Any] | None = None,  # Optional metadata merged on transition to running
        control_plane_url: str | None = None,  # Optional Control Plane HTTP base URL for trusted host shims
    ) -> tuple[subprocess.Popen[bytes], ExecutionHandle | None, bool]:  # (proc, updated_handle, transitioned)
        """Resolve leases, mint shim token, build a clean allowlisted env, spawn cmd and transition to running."""
        eid = handle.execution_id
        rc = runtime_config or RuntimeConfig(topology="subprocess")
        leases = self._resolve_ref_list(rc.credential_refs)
        worker_env = build_worker_env(rc, leases, base_environ=self._environ)
        log_handle = None
        try:
            worker_env.update(self._prepare_control_plane_env(eid, control_plane_url=control_plane_url))
            log_handle = log_path.open("ab")
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                env=worker_env,
                start_new_session=True,
            )
        except BaseException:
            if log_handle is not None:
                log_handle.close()
            for lease in leases:
                try:
                    self.secrets_manager.revoke(lease)
                except Exception:  # pragma: no cover - defensive cleanup guard
                    pass
            tok_file = self._control_token_files.pop(eid, None)
            if tok_file is not None:
                with contextlib.suppress(OSError):
                    tok_file.unlink(missing_ok=True)
            raise
        log_handle.close()
        if leases:
            self._leases[eid] = leases
        proc_meta: dict[str, Any] = dict(extra_metadata or {})
        ticks = _pid_start_ticks(proc.pid)
        if ticks is not None:
            proc_meta["pid_start_ticks"] = ticks
        if leases:
            proc_meta["leases"] = [lease.redacted_dict() for lease in leases]
        try:
            updated, transitioned = self.store.transition_status(
                eid,
                "running",
                external_ref=f"pid:{proc.pid}",
                event_log_path=str(event_log_path),
                log_path=str(log_path),
                metadata=proc_meta or None,
            )
        except BaseException:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):  # pragma: no cover - already exited
                pass
            try:
                proc.wait(timeout=2)
            except Exception:  # pragma: no cover - defensive cleanup guard
                pass
            self._revoke_leases(eid)
            raise
        return proc, updated, transitioned

    async def _watch_subprocess(self, execution_id: str, proc: asyncio.subprocess.Process) -> ExecutionHandle:
        """Single-flight drain of subprocess pipes and final handle reconciliation."""
        try:
            try:
                _, stderr_bytes = await proc.communicate()
            finally:
                self._procs.pop(execution_id, None)
            result_path = self.work_dir / f"{execution_id}.result.json"
            if result_path.is_file():
                try:
                    self._results[execution_id] = json.loads(result_path.read_text(encoding="utf-8"))
                    self._evict_finished()
                except ValueError:  # pragma: no cover - corrupt worker result guard
                    pass
            cur = self.store.get(execution_id)
            if execution_id not in self._results and cur is not None and cur.result is not None:
                self._results[execution_id] = cur.result
                self._evict_finished()
            if cur is not None and cur.status not in TERMINAL_EXECUTION_STATUSES:
                err_text = (stderr_bytes or b"").decode("utf-8", errors="replace").strip()
                cancel_requested = execution_id in self._cancelling or bool(
                    (cur.metadata or {}).get("cancel_requested")
                )
                if cancel_requested:
                    final_status = "cancelled"
                    err_val: str | None = "cancelled"
                elif proc.returncode == 0:
                    final_status = "completed"
                    err_val = None
                else:
                    final_status = "failed"
                    err_val = err_text or f"worker exited with code {proc.returncode}"
                run_ids = _extract_run_ids(self._results.get(execution_id))
                updated, transitioned = self.store.transition_status(
                    execution_id,
                    final_status,
                    run_ids=run_ids,
                    finished_at=_utc_now(),
                    exit_code=proc.returncode,
                    error=err_val,
                    metadata={"exit_code": proc.returncode},
                )
                if transitioned and cur.event_log_path:
                    self.store.append_event(
                        cur.event_log_path,
                        {
                            "type": f"execution_{final_status}",
                            "execution_id": execution_id,
                            "exit_code": proc.returncode,
                        },
                    )
                assert updated is not None
                return updated
            assert cur is not None
            return cur
        finally:
            self._revoke_leases(execution_id)

    async def status(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> ExecutionHandle:  # Latest persisted ExecutionHandle
        """Return the latest persisted ExecutionHandle, raising ProvrunError if unknown."""
        eid = self._id_of(handle_or_id)
        waiter = self._proc_waiters.get(eid)
        if waiter is not None and waiter.done():
            await waiter
        found = self.store.get(eid)
        if found is None:
            raise ProvrunError(f"execution {eid!r} not found")
        return found

    async def list_executions(
        self,
        *,
        status: str | None = None,  # Optional status filter
        kind: str | None = None,  # Optional kind filter
        limit: int = 100,  # Maximum handles returned
    ) -> list[ExecutionHandle]:  # Matching ExecutionHandle rows ordered most-recent first
        """List ExecutionHandle records from ExecutionStore."""
        return self.store.list(status=status, kind=kind, limit=limit)

    async def stream_events(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> AsyncIterator[dict[str, Any]]:  # Async iterator yielding NDJSON event dicts until terminal status
        """Tail the execution's NDJSON event log until it reaches a terminal status."""
        eid = self._id_of(handle_or_id)
        offset = 0
        while True:
            cur = await self.status(eid)
            batch, offset = self.store.read_events_with_offset(cur.event_log_path, offset=offset)
            for item in batch:
                yield item
            if cur.status in TERMINAL_EXECUTION_STATUSES:
                # One final drain after observing terminal status so no trailing line is ever dropped.
                tail, offset = self.store.read_events_with_offset(cur.event_log_path, offset=offset)
                for item in tail:  # pragma: no cover - concurrent tail race guard
                    yield item
                break
            await asyncio.sleep(0.05)

    async def cancel(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> ExecutionHandle:  # Updated ExecutionHandle after cancellation
        """Cancel an active task, managed subprocess, parked execution, or cross-process subprocess PID."""
        eid = self._id_of(handle_or_id)
        cur = self.store.get(eid)
        if cur is None:
            raise ProvrunError(f"execution {eid!r} not found")
        if cur.status in TERMINAL_EXECUTION_STATUSES:
            return cur

        task = self._tasks.get(eid)
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                cur_task = asyncio.current_task()
                if cur_task is not None and cur_task.cancelling() > 0:
                    raise
            except Exception:
                pass
            finally:
                self._revoke_leases(eid)
            cur_after = self.store.get(eid)
            if cur_after is not None and cur_after.status not in TERMINAL_EXECUTION_STATUSES:
                if cur_after.event_log_path:
                    self.store.append_event(
                        cur_after.event_log_path,
                        {"type": "execution_cancelled", "execution_id": eid, "reason": "cancelled"},
                    )
                self.store.update_status(
                    eid,
                    "cancelled",
                    finished_at=_utc_now(),
                    error="cancelled",
                    allow_from_parked=cur_after.status in PARKED_EXECUTION_STATUSES,
                )
            return await self.status(eid)

        proc = self._procs.get(eid)
        if proc is not None and proc.returncode is None:
            self._cancelling.add(eid)
            try:
                mark_fn = getattr(self.store, "mark_cancel_requested", None)
                if callable(mark_fn):
                    with contextlib.suppress(Exception):
                        mark_fn(eid)
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except (ProcessLookupError, PermissionError):  # pragma: no cover - already exited or permission guard
                    pass
                waiter = self._proc_waiters.get(eid)
                try:
                    await asyncio.wait_for(asyncio.shield(waiter) if waiter is not None else proc.wait(), timeout=2.0)
                except TimeoutError:  # pragma: no cover - unresponsive child escalation
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except (ProcessLookupError, PermissionError):
                        pass
                    await (waiter if waiter is not None else proc.wait())
            finally:
                self._cancelling.discard(eid)
            self._procs.pop(eid, None)
            try:
                cur_after = self.store.get(eid)
                if cur_after is not None and cur_after.status not in TERMINAL_EXECUTION_STATUSES:
                    if cur_after.event_log_path:
                        self.store.append_event(
                            cur_after.event_log_path, {"type": "execution_cancelled", "execution_id": eid}
                        )
                    self.store.update_status(
                        eid,
                        "cancelled",
                        finished_at=_utc_now(),
                        error="cancelled",
                        allow_from_parked=cur_after.status in PARKED_EXECUTION_STATUSES,
                    )
            finally:
                self._revoke_leases(eid)
            return await self.status(eid)

        if cur.status in PARKED_EXECUTION_STATUSES:
            updated, transitioned = self.store.transition_status(
                eid,
                "cancelled",
                expected_status=PARKED_EXECUTION_STATUSES,
                allow_from_parked=True,
                finished_at=_utc_now(),
                error="cancelled",
            )
            if transitioned and updated is not None:
                try:
                    if updated.event_log_path:
                        self.store.append_event(
                            updated.event_log_path,
                            {"type": "execution_cancelled", "execution_id": eid, "reason": "cancelled"},
                        )
                finally:
                    self._revoke_leases(eid)
                return updated
            if updated is None or updated.status in TERMINAL_EXECUTION_STATUSES:
                return updated or cur
            cur = updated

        if cur.topology == "in_process":
            raise ProvrunError(f"cannot cancel in_process execution {eid!r} from another process")

        # Cross-process cancellation: atomically cancel queued rows or mark running rows before signaling.
        if cur.status == "queued":
            updated, transitioned = self.store.transition_status(
                eid,
                "cancelled",
                expected_status="queued",
                finished_at=_utc_now(),
                error="cancelled",
            )
            if transitioned and updated is not None:
                try:
                    if updated.event_log_path:
                        self.store.append_event(
                            updated.event_log_path,
                            {"type": "execution_cancelled", "execution_id": eid, "reason": "cancelled"},
                        )
                finally:
                    self._revoke_leases(eid)
                return updated
            if updated is None or updated.status in TERMINAL_EXECUTION_STATUSES:
                return updated or cur
            cur = updated

        async def _signal_handle_pid(target: ExecutionHandle) -> int | None:
            """Send SIGTERM then SIGKILL to a live cross-process subprocess handle PID."""
            target_pid = _pid_from_ref(target.external_ref)
            if target_pid is None or target_pid == os.getpid() or not _is_handle_pid_alive(target):
                return target_pid
            try:
                os.killpg(target_pid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError):
                try:
                    os.kill(target_pid, signal.SIGTERM)
                except (ProcessLookupError, PermissionError):  # pragma: no cover - race with exit
                    pass
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 2.0
            while loop.time() < deadline and _is_handle_pid_alive(target):
                await asyncio.sleep(0.05)
            if _is_handle_pid_alive(target):  # pragma: no cover - unresponsive child escalation
                try:
                    os.killpg(target_pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    try:
                        os.kill(target_pid, signal.SIGKILL)
                    except (ProcessLookupError, PermissionError):
                        pass
            return target_pid

        marked = self.store.mark_cancel_requested(eid)
        if marked is None:  # pragma: no cover - row existed immediately above
            return cur
        if marked.status in TERMINAL_EXECUTION_STATUSES:
            return marked
        cur = marked
        pid = await _signal_handle_pid(cur)
        fin_cancel = _utc_now()
        updated, transitioned = self.store.transition_status(
            eid, "cancelled", finished_at=fin_cancel, error="cancelled"
        )
        if not transitioned and updated is not None and updated.status in PARKED_EXECUTION_STATUSES:
            updated, transitioned = self.store.transition_status(
                eid, "cancelled", finished_at=fin_cancel, error="cancelled", allow_from_parked=True
            )
        if pid is None and updated is not None:
            await _signal_handle_pid(updated)
        try:
            if transitioned and updated is not None and (updated.event_log_path or cur.event_log_path):
                self.store.append_event(
                    updated.event_log_path or cur.event_log_path or "",
                    {"type": "execution_cancelled", "execution_id": eid, "reason": "cancelled"},
                )
        finally:
            self._revoke_leases(eid)
        assert updated is not None
        return updated

    async def wait(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> ExecutionOutcome:  # Terminal ExecutionOutcome carrying handle and result or error
        """Await completion of handle_or_id (locally or cross-process) and return its ExecutionOutcome."""
        eid = self._id_of(handle_or_id)
        task = self._tasks.get(eid)
        waiter = self._proc_waiters.get(eid)
        if task is not None:
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cur_task = asyncio.current_task()
                if cur_task is not None and cur_task.cancelling() > 0:
                    raise
            except Exception:
                pass
        elif waiter is not None:
            try:
                await asyncio.shield(waiter)
            except asyncio.CancelledError:
                cur_task = asyncio.current_task()
                if cur_task is not None and cur_task.cancelling() > 0:
                    raise
        else:
            # Cross-process wait: poll until terminal or the backing process exits.
            while True:
                cur = await self.status(eid)
                if cur.status in TERMINAL_EXECUTION_STATUSES:
                    break
                if not _is_handle_pid_alive(cur) and not self._is_recent_queued(cur):
                    await self.reconcile()
                    break
                await asyncio.sleep(0.05)
        final = await self.status(eid)
        result = self._results.get(eid)
        if result is None:
            result_path = self.work_dir / f"{eid}.result.json"
            if result_path.is_file():
                try:
                    result = json.loads(result_path.read_text(encoding="utf-8"))
                except ValueError:  # pragma: no cover - corrupt result file guard
                    result = None
        if result is None and final.result is not None:
            result = final.result
        return ExecutionOutcome(handle=final, result=result, error=final.error)

    async def reconcile(
        self,
        *,
        predicate: Callable[[ExecutionHandle], bool] | None = None,  # Optional per-handle filter
        skip_ids: Iterable[str] = (),  # Optional execution IDs actively supervised in-memory
    ) -> list[ExecutionHandle]:  # Orphaned handles transitioned to failed or cancelled
        """Reconcile orphaned `local_process` handles whose PID is no longer alive.

        Skips `queued_for_dispatch` and mid-recovery rows, fences transitions with `fencing_epoch`
        or `require_no_lease`, and marks handles `cancelled` if `cancel_requested` is set or
        `failed` otherwise.
        """
        reconciled: list[ExecutionHandle] = []
        skipped = set(skip_ids)
        active = self.store.list_reconcilable(limit=500)
        for handle in active:
            if handle.orchestrator_name != self.name:
                continue
            is_stage1_candidate = handle.status == "running" or (
                handle.status == "queued" and not bool((handle.metadata or {}).get("queued_for_dispatch"))
            )
            if not is_stage1_candidate:
                continue
            supports_leases = True
            try:
                lease = self.store.get_lease(handle.execution_id)
            except NotImplementedError:
                lease = None
                supports_leases = False
            if lease is not None and lease.recovered_from_epoch != lease.fencing_epoch:
                continue
            if handle.execution_id in skipped:
                continue
            if predicate is not None and not predicate(handle):
                continue
            if handle.execution_id in self._tasks and not self._tasks[handle.execution_id].done():
                continue
            if handle.execution_id in self._procs:
                continue
            if self._is_recent_queued(handle):
                continue
            if not _is_handle_pid_alive(handle):
                cancel_requested = bool((handle.metadata or {}).get("cancel_requested"))
                target_status = "cancelled" if cancel_requested else "failed"
                target_error = (
                    "cancelled" if cancel_requested else "process exited unexpectedly before sealing execution"
                )
                trans_kw: dict[str, Any] = {
                    "finished_at": _utc_now(),
                    "error": target_error,
                }
                if lease is not None:
                    trans_kw["fencing_epoch"] = lease.fencing_epoch
                elif supports_leases:
                    trans_kw["require_no_lease"] = True
                updated, transitioned = self.store.transition_status(
                    handle.execution_id,
                    target_status,
                    **trans_kw,
                )
                if transitioned and updated is not None:
                    if handle.event_log_path:
                        event_doc = (
                            {
                                "type": "execution_cancelled",
                                "execution_id": handle.execution_id,
                                "reason": "cancelled",
                            }
                            if cancel_requested
                            else {
                                "type": "execution_failed",
                                "execution_id": handle.execution_id,
                                "error": "reconciled orphaned process",
                            }
                        )
                        self.store.append_event(handle.event_log_path, event_doc)
                    self._revoke_leases(handle.execution_id)
                    reconciled.append(updated)
        self._sweep_orphan_control_tokens(skip_ids=skipped)
        return reconciled

    def _sweep_orphan_control_tokens(self, *, skip_ids: set[str]) -> None:
        """Unlink stale `.control_tokens/<eid>.control.token` files whose execution is terminal or gone."""
        token_dir = self.work_dir / ".control_tokens"
        try:
            st_dir = os.lstat(token_dir)
        except OSError:
            return
        if not stat.S_ISDIR(st_dir.st_mode) or stat.S_ISLNK(st_dir.st_mode):
            return
        suffix = ".control.token"
        try:
            entries = list(os.listdir(token_dir))
        except OSError:
            return
        for name in entries:
            if not name.endswith(suffix):
                continue
            eid = name[: -len(suffix)]
            if not _EXEC_ID_RE.fullmatch(eid):
                continue
            if eid in skip_ids or eid in self._procs or (eid in self._tasks and not self._tasks[eid].done()):
                continue
            existing = self.store.get(eid)
            if existing is not None and existing.status not in TERMINAL_EXECUTION_STATUSES:
                continue
            fpath = token_dir / name
            try:
                st_f = os.lstat(fpath)
                if not stat.S_ISLNK(st_f.st_mode) and stat.S_ISREG(st_f.st_mode):
                    fpath.unlink(missing_ok=True)
            except OSError:
                pass
            self._control_token_files.pop(eid, None)
