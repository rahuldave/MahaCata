"""Persistent SQLite job store and bounded out-of-process worker supervisor."""

from __future__ import annotations

import json
import os
import re
import secrets
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .errors import ProvuiError
from .tours import get_tour

__all__ = [
    "JOB_KINDS",
    "JOB_STATUSES",
    "TERMINAL_STATUSES",
    "JobRecord",
    "JobStore",
    "JobSupervisor",
]

#: Allowed job kinds recorded in the persistent jobs table.
JOB_KINDS: tuple[str, ...] = ("run", "tour", "sweep", "judge", "mlflow_copy")

#: Allowed job lifecycle statuses.
JOB_STATUSES: tuple[str, ...] = ("queued", "running", "completed", "failed", "cancelled", "error")

#: Terminal statuses that cannot transition further.
TERMINAL_STATUSES: frozenset[str] = frozenset({"completed", "failed", "cancelled", "error"})

_JOB_ID_RE = re.compile(r"^job-[a-z0-9]{8,32}\Z")
_STRIP_ENV_KEYS = frozenset({"PROVUI_SESSION_SECRET", "PROVUI_USERS_FILE"})

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS provui_jobs (
    job_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    actor TEXT NOT NULL,
    app_uri TEXT,
    experiment_uri TEXT,
    run_id TEXT,
    parent_run TEXT,
    command TEXT NOT NULL DEFAULT '',
    params_json TEXT NOT NULL DEFAULT '{}',
    pid INTEGER,
    log_path TEXT,
    stream_path TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    completed_at TEXT,
    result_json TEXT,
    error_message TEXT,
    exit_code INTEGER
);
CREATE INDEX IF NOT EXISTS idx_provui_jobs_status ON provui_jobs (status, created_at);
CREATE INDEX IF NOT EXISTS idx_provui_jobs_run_id ON provui_jobs (run_id);
CREATE INDEX IF NOT EXISTS idx_provui_jobs_created ON provui_jobs (created_at DESC);
"""


def _now_iso() -> str:
    """Return the current UTC timestamp in ISO 8601 format."""
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _new_job_id() -> str:
    """Generate a unique URL-safe job identifier."""
    return f"job-{secrets.token_hex(8)}"


@contextmanager
def _connect(db_path: Path) -> Iterator[sqlite3.Connection]:
    """Open a WAL-mode SQLite connection, commit or roll back, and always close it."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=5000")
        with conn:
            yield conn
    finally:
        conn.close()


def _parse_json_or_none(raw: str | None) -> Any:
    """Decode a JSON string column or return None when empty or invalid."""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return None


def _pid_alive(pid: int | None, *, expect_worker: bool = False) -> bool:
    """Return True when pid refers to a live, non-zombie worker process."""
    if pid is None or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        stat_text = stat_path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return True
    rparen = stat_text.rfind(")")
    if rparen >= 0:
        parts = stat_text[rparen + 2 :].split()
        if parts and parts[0] == "Z":
            return False
    if expect_worker:
        cmdline_path = Path(f"/proc/{pid}/cmdline")
        try:
            cmdline = cmdline_path.read_bytes().decode("utf-8", errors="ignore")
        except OSError:
            return True
        if cmdline and "provui.worker" not in cmdline:
            return False
    return True


def _append_done_if_missing(
    stream_path: Path,
    *,
    status: str,
    run_id: str | None = None,
    exit_code: int | None = None,
) -> None:
    """Ensure a stream JSONL file terminates with a numbered done event."""
    stream_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    has_done = False
    if stream_path.is_file():
        with stream_path.open("r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                text = line.strip()
                if not text:
                    continue
                count += 1
                try:
                    item = json.loads(text)
                except ValueError:
                    continue
                if isinstance(item, dict) and item.get("type") == "done":
                    has_done = True
    if has_done:
        return
    done_item: dict[str, Any] = {"n": count + 1, "type": "done", "status": status}
    if run_id is not None:
        done_item["run_id"] = run_id
    if exit_code is not None:
        done_item["exit_code"] = exit_code
    with stream_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(done_item) + "\n")
        handle.flush()


@dataclass(frozen=True)
class JobRecord:
    """One persistent job row stored in SQLite."""

    job_id: str  # Unique job identifier (job-<hex>)
    kind: str  # One of JOB_KINDS ("run", "tour", "sweep", "judge", "mlflow_copy")
    status: str  # One of JOB_STATUSES
    actor: str  # Signed-in actor who submitted the job
    app_uri: str | None  # Optional cataloged app:// URI
    experiment_uri: str | None  # Optional experiment:// URI
    run_id: str | None  # Associated provevi run_id once created
    parent_run: str | None  # Optional parent run ID for re-runs or child jobs
    command: str  # Worker command label (internal)
    params_json: str  # JSON-encoded job parameters
    pid: int | None  # Worker OS process ID when running
    log_path: str | None  # Server-local log file path (never exposed publicly)
    stream_path: str | None  # Server-local JSONL live stream path (never exposed publicly)
    created_at: str  # UTC ISO timestamp when enqueued
    started_at: str | None  # UTC ISO timestamp when worker started
    completed_at: str | None  # UTC ISO timestamp when job finished
    result_json: str | None  # JSON-encoded result summary
    error_message: str | None  # Human-readable error message when failed or errored
    exit_code: int | None  # Worker process exit code

    @classmethod
    def from_row(
        cls,
        row: sqlite3.Row,  # SQLite row selected from provui_jobs
    ) -> JobRecord:  # Hydrated JobRecord dataclass instance
        """Build a JobRecord from one sqlite3.Row."""
        return cls(
            job_id=row["job_id"],
            kind=row["kind"],
            status=row["status"],
            actor=row["actor"],
            app_uri=row["app_uri"],
            experiment_uri=row["experiment_uri"],
            run_id=row["run_id"],
            parent_run=row["parent_run"],
            command=row["command"],
            params_json=row["params_json"],
            pid=row["pid"],
            log_path=row["log_path"],
            stream_path=row["stream_path"],
            created_at=row["created_at"],
            started_at=row["started_at"],
            completed_at=row["completed_at"],
            result_json=row["result_json"],
            error_message=row["error_message"],
            exit_code=row["exit_code"],
        )

    def to_public_dict(self) -> dict[str, Any]:  # JSON-safe dict omitting server filesystem paths
        """Return a JSON-safe job summary without leaking server filesystem paths."""
        return {
            "job_id": self.job_id,
            "kind": self.kind,
            "status": self.status,
            "actor": self.actor,
            "app_uri": self.app_uri,
            "experiment_uri": self.experiment_uri,
            "run_id": self.run_id,
            "parent_run": self.parent_run,
            "params": _parse_json_or_none(self.params_json) or {},
            "created_at": self.created_at,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "result": _parse_json_or_none(self.result_json),
            "error_message": self.error_message,
            "exit_code": self.exit_code,
        }


class JobStore:
    """Thread-safe SQLite persistence for out-of-process provui jobs."""

    def __init__(
        self,
        db_path: Path,  # SQLite database file storing provui_jobs
    ) -> None:
        self.path = Path(db_path).resolve()
        self._lock = threading.Lock()
        with _connect(self.path) as conn:
            conn.executescript(_SCHEMA_SQL)

    def create_job(
        self,
        kind: str,  # One of JOB_KINDS
        *,
        actor: str,  # Submitting principal actor
        app_uri: str | None = None,  # Optional cataloged app:// URI
        experiment_uri: str | None = None,  # Optional experiment:// URI
        parent_run: str | None = None,  # Optional parent run ID
        command: str = "",  # Internal worker label
        params: Mapping[str, Any] | None = None,  # Safe JSON parameters stored with the job
    ) -> JobRecord:  # Newly inserted queued JobRecord
        """Insert a new queued job row and return it."""
        if kind not in JOB_KINDS:
            raise ProvuiError(f"unsupported job kind {kind!r}; expected one of {', '.join(JOB_KINDS)}")
        job_id = _new_job_id()
        created_at = _now_iso()
        params_json = json.dumps(dict(params or {}), sort_keys=True)
        with self._lock, _connect(self.path) as conn:
            conn.execute(
                "INSERT INTO provui_jobs "
                "(job_id, kind, status, actor, app_uri, experiment_uri, parent_run, command, params_json, created_at) "
                "VALUES (?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?)",
                (job_id, kind, actor, app_uri, experiment_uri, parent_run, command, params_json, created_at),
            )
            row = conn.execute("SELECT * FROM provui_jobs WHERE job_id = ?", (job_id,)).fetchone()
        return JobRecord.from_row(row)

    def get(
        self,
        job_id: str,  # Job identifier to look up
    ) -> JobRecord | None:  # Matching JobRecord, or None when absent
        """Fetch one job row by job_id, or return None if absent."""
        with _connect(self.path) as conn:
            row = conn.execute("SELECT * FROM provui_jobs WHERE job_id = ?", (job_id,)).fetchone()
        return JobRecord.from_row(row) if row is not None else None

    def find_by_run_id(
        self,
        run_id: str,  # Associated provevi run_id
    ) -> JobRecord | None:  # Most recent JobRecord linked to run_id, or None
        """Return the most recent job linked to run_id, or None."""
        with _connect(self.path) as conn:
            row = conn.execute(
                "SELECT * FROM provui_jobs WHERE run_id = ? ORDER BY created_at DESC LIMIT 1",
                (run_id,),
            ).fetchone()
        return JobRecord.from_row(row) if row is not None else None

    def list_jobs(
        self,
        *,
        status: str | None = None,  # Optional status filter
        kind: str | None = None,  # Optional job kind filter
        actor: str | None = None,  # Optional actor filter
        limit: int = 100,  # Maximum number of rows returned (1..500)
    ) -> list[JobRecord]:  # Matching JobRecords ordered newest first
        """List jobs newest-first with optional status, kind and actor filters."""
        clauses: list[str] = []
        args: list[Any] = []
        if status:
            clauses.append("status = ?")
            args.append(status)
        if kind:
            clauses.append("kind = ?")
            args.append(kind)
        if actor:
            clauses.append("actor = ?")
            args.append(actor)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        args.append(max(1, min(limit, 500)))
        with _connect(self.path) as conn:
            rows = conn.execute(
                f"SELECT * FROM provui_jobs {where} ORDER BY created_at DESC, job_id DESC LIMIT ?",
                tuple(args),
            ).fetchall()
        return [JobRecord.from_row(r) for r in rows]

    def count_running(self) -> int:  # Number of rows currently in running status
        """Count jobs currently in running state."""
        with _connect(self.path) as conn:
            row = conn.execute("SELECT COUNT(*) FROM provui_jobs WHERE status = 'running'").fetchone()
        return int(row[0])

    def list_running(self) -> list[JobRecord]:  # All running JobRecords ordered oldest first
        """Return all jobs currently marked running, oldest first."""
        with _connect(self.path) as conn:
            rows = conn.execute("SELECT * FROM provui_jobs WHERE status = 'running' ORDER BY created_at ASC").fetchall()
        return [JobRecord.from_row(r) for r in rows]

    def next_queued(self) -> JobRecord | None:  # Oldest queued JobRecord, or None
        """Return the oldest queued job waiting for a worker slot."""
        with _connect(self.path) as conn:
            row = conn.execute(
                "SELECT * FROM provui_jobs WHERE status = 'queued' ORDER BY created_at ASC, job_id ASC LIMIT 1"
            ).fetchone()
        return JobRecord.from_row(row) if row is not None else None

    def mark_running(
        self,
        job_id: str,  # Queued job identifier to mark running
        *,
        pid: int,  # Worker OS process ID
        log_path: Path,  # Path to worker log file
        stream_path: Path,  # Path to worker JSONL stream file
        command: str,  # Internal command label
    ) -> JobRecord | None:  # Updated JobRecord, or None if not queued
        """Transition a queued job to running with worker process metadata."""
        started_at = _now_iso()
        with self._lock, _connect(self.path) as conn:
            cur = conn.execute(
                "UPDATE provui_jobs SET status = 'running', pid = ?, log_path = ?, stream_path = ?, "
                "command = ?, started_at = ? WHERE job_id = ? AND status = 'queued'",
                (pid, str(log_path), str(stream_path), command, started_at, job_id),
            )
            if cur.rowcount == 0:
                return None
            row = conn.execute("SELECT * FROM provui_jobs WHERE job_id = ?", (job_id,)).fetchone()
        return JobRecord.from_row(row) if row is not None else None

    def update_run_id(
        self,
        job_id: str,  # Active job identifier
        run_id: str,  # Assigned provevi run_id
    ) -> None:
        """Attach a provevi run_id to an active job as soon as the run opens."""
        with self._lock, _connect(self.path) as conn:
            conn.execute("UPDATE provui_jobs SET run_id = ? WHERE job_id = ?", (run_id, job_id))

    def cancel_queued(
        self,
        job_id: str,  # Queued job identifier to cancel
        *,
        reason: str = "cancelled before execution",  # Cancellation reason recorded in error_message
    ) -> bool:  # True when the job transitioned from queued to cancelled
        """Cancel a queued job atomically, returning True when cancelled."""
        completed_at = _now_iso()
        with self._lock, _connect(self.path) as conn:
            cur = conn.execute(
                "UPDATE provui_jobs SET status = 'cancelled', completed_at = ?, error_message = ? "
                "WHERE job_id = ? AND status = 'queued'",
                (completed_at, reason, job_id),
            )
        return cur.rowcount > 0

    def finish(
        self,
        job_id: str,  # Job identifier to finalize
        *,
        status: str,  # Terminal status from TERMINAL_STATUSES
        exit_code: int | None = None,  # Optional worker process exit code
        result: Mapping[str, Any] | None = None,  # Optional JSON-serializable result summary
        error_message: str | None = None,  # Optional error or cancellation detail
        run_id: str | None = None,  # Optional final provevi run_id
    ) -> JobRecord | None:  # Finalized JobRecord, or None if job_id is absent
        """Transition an active job to a terminal status if not already finished."""
        if status not in TERMINAL_STATUSES:
            raise ProvuiError(f"finish status must be terminal, got {status!r}")
        completed_at = _now_iso()
        result_json = json.dumps(dict(result), sort_keys=True) if result is not None else None
        with self._lock, _connect(self.path) as conn:
            existing = conn.execute("SELECT * FROM provui_jobs WHERE job_id = ?", (job_id,)).fetchone()
            if existing is None:
                return None
            if existing["status"] in TERMINAL_STATUSES:
                return JobRecord.from_row(existing)
            next_run_id = run_id if run_id is not None else existing["run_id"]
            conn.execute(
                "UPDATE provui_jobs SET status = ?, completed_at = ?, exit_code = ?, "
                "result_json = COALESCE(?, result_json), error_message = COALESCE(?, error_message), "
                "run_id = ? WHERE job_id = ?",
                (status, completed_at, exit_code, result_json, error_message, next_run_id, job_id),
            )
            row = conn.execute("SELECT * FROM provui_jobs WHERE job_id = ?", (job_id,)).fetchone()
        return JobRecord.from_row(row)

    def tail_log(
        self,
        job_id: str,  # Job identifier whose worker log should be tailed
        *,
        max_lines: int = 200,  # Maximum trailing lines to return
        max_bytes: int = 32768,  # Maximum trailing bytes read from disk
        redact_roots: Iterable[Path] = (),  # Server directory roots replaced with <work>
    ) -> list[str]:  # Bounded, path-redacted trailing log lines
        """Return up to max_lines from the end of a job's log file with host paths redacted."""
        rec = self.get(job_id)
        if rec is None or not rec.log_path:
            return []
        path = Path(rec.log_path)
        if not path.is_file():
            return []
        size = path.stat().st_size
        with path.open("rb") as handle:
            if size > max_bytes:
                handle.seek(size - max_bytes)
            raw = handle.read(max_bytes)
        text = raw.decode("utf-8", errors="replace")
        roots = sorted(
            {str(p.resolve()) for p in redact_roots if p} | {str(p) for p in redact_roots if p},
            key=len,
            reverse=True,
        )
        for root in roots:
            text = text.replace(root, "<work>")
        lines = text.splitlines()
        return lines[-max(1, min(max_lines, 1000)) :]


class JobSupervisor:
    """Bounded out-of-process worker supervisor backed by JobStore."""

    def __init__(
        self,
        store: JobStore,  # Persistent SQLite job store
        *,
        work_dir: Path,  # Server-local folder for job specs, logs, streams and scratch dirs
        max_concurrent_jobs: int = 2,  # Concurrency cap (PROVUI_MAX_CONCURRENT_JOBS)
        catalog_config: str | None = None,  # Optional provcat YAML path or etcd:// URL
        catalog_cache: Path | None = None,  # Optional provcat cache root
        evidence_db: Path | None = None,  # Optional provevi SQLite evidence DB path
        runs_root: Path | None = None,  # Folder where worker run folders are written
        repo_root: Path | None = None,  # Repository root containing allowlisted tours/*/run.sh scripts
        cancel_grace_seconds: float = 5.0,  # Seconds between SIGTERM and SIGKILL on cancel
    ) -> None:
        if max_concurrent_jobs < 1:
            raise ProvuiError("max_concurrent_jobs must be at least 1")
        self.store = store
        self.work_dir = Path(work_dir).resolve()
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.max_concurrent_jobs = max_concurrent_jobs
        self.catalog_config = catalog_config
        self.catalog_cache = Path(catalog_cache).resolve() if catalog_cache else None
        self.evidence_db = Path(evidence_db).resolve() if evidence_db else None
        self.runs_root = Path(runs_root).resolve() if runs_root else (self.work_dir / "runs")
        self.runs_root.mkdir(parents=True, exist_ok=True)
        self.repo_root = Path(repo_root).resolve() if repo_root else None
        self.cancel_grace_seconds = cancel_grace_seconds
        self._lock = threading.Lock()
        self._procs: dict[str, subprocess.Popen[bytes]] = {}
        self._cancelling: set[str] = set()
        self._closing = False

    def redact_roots(self) -> tuple[Path, ...]:  # Server-local paths scrubbed from public log tails
        """Return server-local directory roots redacted from public job logs."""
        roots = [self.work_dir, self.runs_root, self.store.path.parent]
        if self.repo_root is not None:
            roots.append(self.repo_root)
        if self.evidence_db is not None:
            roots.append(self.evidence_db.parent)
        return tuple(roots)

    def _worker_env(self) -> dict[str, str]:
        """Build a sanitized child environment without server auth secrets."""
        env = {k: v for k, v in os.environ.items() if k not in _STRIP_ENV_KEYS}
        env.setdefault("PYTHONUNBUFFERED", "1")
        return env

    def _job_dir(self, job_id: str) -> Path:
        """Return and create the server-local working directory for one job."""
        if not _JOB_ID_RE.fullmatch(job_id):
            raise ProvuiError(f"invalid job_id: {job_id!r}")
        folder = self.work_dir / job_id
        folder.mkdir(parents=True, exist_ok=True)
        return folder

    def reconcile_jobs(self) -> list[str]:  # Job IDs whose dead workers were marked error
        """Mark dead running worker PIDs as error and dispatch any waiting queued jobs."""
        reconciled: list[str] = []
        for rec in self.store.list_running():
            if not _pid_alive(rec.pid, expect_worker=True):
                if rec.stream_path:
                    _append_done_if_missing(Path(rec.stream_path), status="error", run_id=rec.run_id)
                self.store.finish(
                    rec.job_id,
                    status="error",
                    error_message="worker process exited before reporting completion",
                )
                reconciled.append(rec.job_id)
        self.dispatch()
        return reconciled

    def enqueue_run(
        self,
        *,
        actor: str,  # Authenticated principal actor recorded on the job
        run_file_dict: Mapping[str, Any],  # Validated RunFile mapping serialized for the worker
        app_uri: str | None = None,  # Optional cataloged app:// URI
        experiment_uri: str | None = None,  # Optional experiment:// URI
        parent_run: str | None = None,  # Optional parent run ID
        profile_pin: str | None = None,  # Optional resolved profile:// pin forwarded to run_agent
        mock_response: str | None = None,  # Optional offline mock response for litellm runs
        live_level: str | None = "bodies",  # Live telemetry visibility level, or None for no live feed
        dispatch_now: bool = True,  # Spawn a worker immediately when capacity allows
    ) -> JobRecord:  # Enqueued or newly started JobRecord
        """Persist a queued kind=run job, write its spec file and dispatch if capacity allows."""
        agent_block = run_file_dict.get("agent") if isinstance(run_file_dict, Mapping) else {}
        summary_params: dict[str, Any] = {
            "agent": agent_block.get("name") if isinstance(agent_block, Mapping) else None,
            "model": agent_block.get("model") if isinstance(agent_block, Mapping) else None,
            "backend": agent_block.get("backend") if isinstance(agent_block, Mapping) else None,
            "live_level": live_level,
            "mock": mock_response is not None,
        }
        if profile_pin:
            summary_params["profile_pin"] = profile_pin
        # Hold _lock across create_job + spec.json write so dispatch() never sees a missing spec file.
        with self._lock:
            rec = self.store.create_job(
                "run",
                actor=actor,
                app_uri=app_uri,
                experiment_uri=experiment_uri,
                parent_run=parent_run,
                command="provui.worker run",
                params=summary_params,
            )
            job_dir = self._job_dir(rec.job_id)
            spec_payload = {
                "run_file": dict(run_file_dict),
                "parent_run": parent_run,
                "profile_pin": profile_pin,
                "mock_response": mock_response,
                "live_level": live_level,
            }
            spec_path = job_dir / "spec.json"
            spec_path.write_text(json.dumps(spec_payload, sort_keys=True), encoding="utf-8")
            os.chmod(spec_path, 0o600)
        if dispatch_now:
            self.dispatch()
        return self.store.get(rec.job_id) or rec

    def enqueue_tour(
        self,
        *,
        actor: str,  # Authenticated principal actor
        tour_id: str,  # Allowlisted tutorial or tour identifier
        online: bool = False,  # Pass --online when the tour supports it
        app_uri: str | None = None,  # Optional catalog app:// URI linked to this walkthrough
        dispatch_now: bool = True,  # Spawn a worker immediately when capacity allows
    ) -> JobRecord:  # Enqueued or newly started tour JobRecord
        """Validate an allowlisted tour_id, enqueue a kind=tour job and dispatch if capacity allows."""
        entry = get_tour(tour_id)
        if entry is None:
            raise ProvuiError(f"unknown tour {tour_id!r}")
        if online and not entry.supports_online:
            raise ProvuiError(f"tour {tour_id!r} does not support --online mode")
        if self.repo_root is None:
            raise ProvuiError("tour execution is not configured (no repository root available)")
        script_path = (self.repo_root / entry.script).resolve()
        if not script_path.is_relative_to(self.repo_root) or not script_path.is_file():
            raise ProvuiError(f"tour script for {tour_id!r} is unavailable")
        with self._lock:
            rec = self.store.create_job(
                "tour",
                actor=actor,
                app_uri=app_uri or f"app://mahacata/tours/dev/{entry.id}",
                command=f"provui.worker tour {entry.id}",
                params={"tour_id": entry.id, "online": online, "title": entry.title},
            )
            self._job_dir(rec.job_id)
        if dispatch_now:
            self.dispatch()
        return self.store.get(rec.job_id) or rec

    def enqueue_sweep(
        self,
        *,
        actor: str,  # Authenticated principal actor recorded on the job
        sweep_dict: Mapping[str, Any],  # Validated SweepSpec mapping serialized for the worker
        app_uri: str | None = None,  # Optional cataloged app:// URI
        project_uri: str | None = None,  # Optional cataloged project:// URI
        experiment_uri: str | None = None,  # Optional experiment:// URI
        mode: str | None = None,  # Optional evidence mode override
        bundle_scheme: str | None = None,  # Optional bundle scheme override
        skip_existing: bool | None = None,  # Optional idempotent gap-fill override
        profile_pin: str | None = None,  # Optional resolved profile:// pin forwarded to run_sweep
        dispatch_now: bool = True,  # Spawn a worker immediately when capacity allows
    ) -> JobRecord:  # Enqueued or newly started sweep JobRecord
        """Persist a queued kind=sweep job, write its spec file and dispatch if capacity allows."""
        if self.evidence_db is None:
            raise ProvuiError("sweep jobs require a configured SQLite evidence database")
        setups = sweep_dict.get("setups") if isinstance(sweep_dict, Mapping) else []
        questions = sweep_dict.get("questions") if isinstance(sweep_dict, Mapping) else []
        summary_params: dict[str, Any] = {
            "setups": len(setups) if isinstance(setups, list) else 0,
            "questions": len(questions) if isinstance(questions, list) else 0,
            "skip_existing": skip_existing
            if skip_existing is not None
            else bool(sweep_dict.get("skip_existing", True)),
            "mode": mode,
        }
        if profile_pin:
            summary_params["profile_pin"] = profile_pin
        with self._lock:
            rec = self.store.create_job(
                "sweep",
                actor=actor,
                app_uri=project_uri or app_uri,
                experiment_uri=experiment_uri,
                command="provui.worker sweep",
                params=summary_params,
            )
            job_dir = self._job_dir(rec.job_id)
            spec_payload = {
                "sweep": dict(sweep_dict),
                "app_uri": app_uri,
                "project_uri": project_uri,
                "mode": mode,
                "bundle_scheme": bundle_scheme,
                "skip_existing": skip_existing,
                "profile_pin": profile_pin,
            }
            spec_path = job_dir / "spec.json"
            spec_path.write_text(json.dumps(spec_payload, sort_keys=True), encoding="utf-8")
            os.chmod(spec_path, 0o600)
        if dispatch_now:
            self.dispatch()
        return self.store.get(rec.job_id) or rec

    def enqueue_judge(
        self,
        *,
        actor: str,  # Authenticated principal actor recorded on the job
        run_ids: Iterable[str],  # Target completed run IDs to evaluate
        metric_name: str,  # Assessment metric name
        rubric: str = "",  # Grading rubric text
        mode: str = "contains",  # Evaluator mode: contains, regex, llm, reference, agentic, or elo
        contains: str | None = None,  # Substring needle when mode == "contains"
        regex: str | None = None,  # Regular expression when mode == "regex"
        model: str | None = None,  # Judge model identifier for llm/agentic or optional reference/elo
        backend: str = "litellm",  # Judge backend when an LLM model is used
        instructions: str | None = None,  # Optional system instructions for LLM judge
        mock_response: str | None = None,  # Optional mock response for offline LLM judge testing
        reference_uri: str | None = None,  # Optional catalog answer:// URI when mode == "reference"
        reference_text: str | None = None,  # Optional inline gold text when mode == "reference"
        tools: Iterable[str] | None = None,  # Optional tool names when mode == "agentic"
        stage_candidate_bundle: bool = True,  # Stage candidate pinned_bundle for agentic judges
        scale_min: float = 0.0,  # Lower bound of numeric score scale
        scale_max: float = 1.0,  # Upper bound of numeric score scale
        experiment_uri: str | None = None,  # Optional experiment URI context
        dispatch_now: bool = True,  # Spawn a worker immediately when capacity allows
    ) -> JobRecord:  # Enqueued or newly started judge JobRecord
        """Persist a queued kind=judge job, write its spec file and dispatch if capacity allows."""
        if self.evidence_db is None:
            raise ProvuiError("judge jobs require a configured SQLite evidence database")
        targets = [str(r) for r in run_ids]
        if not targets:
            raise ProvuiError("judge jobs require at least one target run_id")
        if mode not in {"contains", "regex", "llm", "reference", "agentic", "elo"}:
            raise ProvuiError(
                f"unsupported judge mode {mode!r}; expected contains, regex, llm, reference, agentic or elo"
            )
        summary_params = {
            "metric_name": metric_name,
            "mode": mode,
            "model": model,
            "run_count": len(targets),
        }
        with self._lock:
            rec = self.store.create_job(
                "judge",
                actor=actor,
                experiment_uri=experiment_uri,
                command="provui.worker judge",
                params=summary_params,
            )
            job_dir = self._job_dir(rec.job_id)
            spec_payload = {
                "run_ids": targets,
                "metric_name": metric_name,
                "rubric": rubric,
                "mode": mode,
                "contains": contains,
                "regex": regex,
                "model": model,
                "backend": backend,
                "instructions": instructions,
                "mock_response": mock_response,
                "reference_uri": reference_uri,
                "reference_text": reference_text,
                "tools": list(tools) if tools is not None else [],
                "stage_candidate_bundle": bool(stage_candidate_bundle),
                "actor": actor,
                "scale_min": scale_min,
                "scale_max": scale_max,
            }
            spec_path = job_dir / "spec.json"
            spec_path.write_text(json.dumps(spec_payload, sort_keys=True), encoding="utf-8")
            os.chmod(spec_path, 0o600)
        if dispatch_now:
            self.dispatch()
        return self.store.get(rec.job_id) or rec

    def enqueue_mlflow_copy(
        self,
        *,
        actor: str,  # Authenticated principal actor recorded on the job
        run_ids: Iterable[str],  # Sealed run IDs to copy into MLflow
        tracking_uri: str,  # Server-approved MLflow tracking URI (kept inside 0o600 spec.json)
        level: str = "usage",  # Maximum telemetry visibility level for the copy
        redacted_uri: str | None = None,  # Safe display URI stored in public params
        experiment_uri: str | None = None,  # Optional experiment URI context
        dispatch_now: bool = True,  # Spawn a worker immediately when capacity allows
    ) -> JobRecord:  # Enqueued or newly started mlflow_copy JobRecord
        """Persist a queued kind=mlflow_copy job, write its spec file and dispatch if capacity allows."""
        if self.evidence_db is None:
            raise ProvuiError("mlflow_copy jobs require a configured SQLite evidence database")
        targets = [str(r) for r in run_ids]
        if not targets:
            raise ProvuiError("mlflow_copy jobs require at least one target run_id")
        if not tracking_uri:
            raise ProvuiError("mlflow_copy jobs require a configured MLflow tracking URI")
        summary_params = {
            "run_count": len(targets),
            "level": level,
            "tracking_uri": redacted_uri or "configured",
        }
        with self._lock:
            rec = self.store.create_job(
                "mlflow_copy",
                actor=actor,
                experiment_uri=experiment_uri,
                command="provui.worker mlflow_copy",
                params=summary_params,
            )
            job_dir = self._job_dir(rec.job_id)
            spec_payload = {
                "run_ids": targets,
                "tracking_uri": tracking_uri,
                "level": level,
            }
            spec_path = job_dir / "spec.json"
            spec_path.write_text(json.dumps(spec_payload, sort_keys=True), encoding="utf-8")
            os.chmod(spec_path, 0o600)
        if dispatch_now:
            self.dispatch()
        return self.store.get(rec.job_id) or rec

    def dispatch(self) -> list[str]:  # Job IDs launched during this dispatch pass
        """Spawn isolated worker subprocesses for queued jobs up to max_concurrent_jobs."""
        started: list[str] = []
        with self._lock:
            if self._closing:
                return started
            while self.store.count_running() < self.max_concurrent_jobs:
                nxt = self.store.next_queued()
                if nxt is None:
                    break
                if self._spawn_locked(nxt):
                    started.append(nxt.job_id)
                else:
                    # Failed spawns mark nxt terminal; continue so later queued jobs are not stalled.
                    continue
        return started

    def _build_worker_cmd(self, rec: JobRecord, job_dir: Path, log_path: Path, stream_path: Path) -> list[str]:
        """Construct the isolated python -m provui.worker command line for rec."""
        if rec.kind == "run":
            spec_path = job_dir / "spec.json"
            cmd = [
                sys.executable,
                "-m",
                "provui.worker",
                "run",
                "--jobs-db",
                str(self.store.path),
                "--job-id",
                rec.job_id,
                "--spec-file",
                str(spec_path),
                "--stream-file",
                str(stream_path),
                "--runs-root",
                str(self.runs_root),
            ]
            if self.evidence_db is not None:
                cmd.extend(["--evidence-db", str(self.evidence_db)])
            if self.catalog_config is not None:
                cmd.extend(["--catalog-config", self.catalog_config])
            if self.catalog_cache is not None:
                cmd.extend(["--catalog-cache", str(self.catalog_cache)])
            return cmd
        if rec.kind == "tour":
            params = _parse_json_or_none(rec.params_json) or {}
            tour_id = str(params.get("tour_id", ""))
            scratch_dir = job_dir / "scratch"
            scratch_dir.mkdir(parents=True, exist_ok=True)
            cmd = [
                sys.executable,
                "-m",
                "provui.worker",
                "tour",
                "--jobs-db",
                str(self.store.path),
                "--job-id",
                rec.job_id,
                "--tour-id",
                tour_id,
                "--repo-root",
                str(self.repo_root),
                "--stream-file",
                str(stream_path),
                "--log-file",
                str(log_path),
                "--scratch-dir",
                str(scratch_dir),
            ]
            if params.get("online"):
                cmd.append("--online")
            return cmd
        if rec.kind in {"sweep", "judge", "mlflow_copy"}:
            spec_path = job_dir / "spec.json"
            if self.evidence_db is None or not spec_path.is_file():
                raise ProvuiError(f"job kind {rec.kind!r} requires evidence_db and spec.json")
            cmd = [
                sys.executable,
                "-m",
                "provui.worker",
                rec.kind,
                "--jobs-db",
                str(self.store.path),
                "--job-id",
                rec.job_id,
                "--spec-file",
                str(spec_path),
                "--stream-file",
                str(stream_path),
                "--runs-root",
                str(self.runs_root),
                "--evidence-db",
                str(self.evidence_db),
            ]
            if rec.kind in {"sweep", "judge"}:
                if self.catalog_config is not None:
                    cmd.extend(["--catalog-config", self.catalog_config])
                if self.catalog_cache is not None:
                    cmd.extend(["--catalog-cache", str(self.catalog_cache)])
            return cmd
        raise ProvuiError(f"job kind {rec.kind!r} has no worker dispatcher yet")

    def _spawn_locked(self, rec: JobRecord) -> bool:
        """Launch one worker subprocess while holding self._lock."""
        job_dir = self._job_dir(rec.job_id)
        log_path = job_dir / "worker.log"
        stream_path = job_dir / "stream.jsonl"
        stream_path.touch(exist_ok=True)
        try:
            cmd = self._build_worker_cmd(rec, job_dir, log_path, stream_path)
        except ProvuiError as exc:
            _append_done_if_missing(stream_path, status="error")
            self.store.finish(rec.job_id, status="error", error_message=str(exc))
            return False
        log_handle = log_path.open("ab")
        try:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                env=self._worker_env(),
                start_new_session=True,
            )
        except OSError as exc:
            log_handle.close()
            _append_done_if_missing(stream_path, status="error")
            self.store.finish(rec.job_id, status="error", error_message=f"failed to spawn worker: {exc}")
            return False
        log_handle.close()
        updated = self.store.mark_running(
            rec.job_id,
            pid=proc.pid,
            log_path=log_path,
            stream_path=stream_path,
            command=rec.command,
        )
        if updated is None:
            self._terminate_pid(proc.pid)
            return False
        self._procs[rec.job_id] = proc
        watcher = threading.Thread(
            target=self._watch_process,
            args=(rec.job_id, proc, stream_path),
            daemon=True,
            name=f"provui-job-{rec.job_id}",
        )
        watcher.start()
        return True

    def _watch_process(self, job_id: str, proc: subprocess.Popen[bytes], stream_path: Path) -> None:
        """Wait for a worker subprocess to exit, finalize unrecorded crashes and dispatch next."""
        exit_code = proc.wait()
        with self._lock:
            self._procs.pop(job_id, None)
            was_cancelled = job_id in self._cancelling
            self._cancelling.discard(job_id)
        rec = self.store.get(job_id)
        if rec is not None and rec.status not in TERMINAL_STATUSES:
            if was_cancelled:
                final_status = "cancelled"
                err: str | None = "cancelled by user"
            elif exit_code == 0:
                final_status = "completed"
                err = None
            else:
                final_status = "error"
                err = f"worker exited with code {exit_code}"
            _append_done_if_missing(stream_path, status=final_status, run_id=rec.run_id, exit_code=exit_code)
            rec = self.store.finish(job_id, status=final_status, exit_code=exit_code, error_message=err)
        elif rec is not None:
            _append_done_if_missing(stream_path, status=rec.status, run_id=rec.run_id, exit_code=rec.exit_code)
        self.dispatch()

    def _terminate_pid(self, pid: int) -> None:
        """Send SIGTERM to a worker process group, escalating to SIGKILL after grace period."""
        if not _pid_alive(pid, expect_worker=True):
            return
        try:
            os.killpg(pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            return
        deadline = time.monotonic() + self.cancel_grace_seconds
        while time.monotonic() < deadline:
            if not _pid_alive(pid, expect_worker=True):
                return
            time.sleep(0.05)
        try:
            os.killpg(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass

    def cancel(
        self,
        job_id: str,  # Job identifier to cancel
    ) -> JobRecord | None:  # Updated JobRecord, or None if absent
        """Cancel a queued or running job, sending SIGTERM then SIGKILL to active workers."""
        rec = self.store.get(job_id)
        if rec is None:
            return None
        if rec.status in TERMINAL_STATUSES:
            return rec
        if rec.status == "queued" and self.store.cancel_queued(job_id):
            if rec.stream_path:
                _append_done_if_missing(Path(rec.stream_path), status="cancelled", run_id=rec.run_id)
            return self.store.get(job_id)
        with self._lock:
            self._cancelling.add(job_id)
            proc = self._procs.get(job_id)
        # Re-read record in case dispatch() transitioned it from queued to running mid-cancel.
        fresh = self.store.get(job_id) or rec
        pid = proc.pid if proc is not None else fresh.pid
        if pid is not None:
            self._terminate_pid(pid)
        if proc is not None:
            try:
                proc.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                pass
        if fresh.stream_path:
            _append_done_if_missing(Path(fresh.stream_path), status="cancelled", run_id=fresh.run_id)
        updated = self.store.finish(
            job_id,
            status="cancelled",
            error_message="cancelled by user",
        )
        with self._lock:
            self._cancelling.discard(job_id)
        self.dispatch()
        return updated

    def shutdown(self) -> None:
        """Stop dispatching new jobs and terminate active child workers owned by this supervisor."""
        with self._lock:
            self._closing = True
            active = list(self._procs.items())
            for job_id, _ in active:
                self._cancelling.add(job_id)
        for job_id, proc in active:
            self._terminate_pid(proc.pid)
            try:
                proc.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                pass
            rec = self.store.get(job_id)
            if rec is not None and rec.stream_path:
                _append_done_if_missing(Path(rec.stream_path), status="cancelled", run_id=rec.run_id)
            self.store.finish(job_id, status="cancelled", error_message="server shutting down")
