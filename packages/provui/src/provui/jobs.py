"""Single-store web execution supervisor backed directly by provrun ExecutionStore and Orchestrator."""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import re
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Coroutine, Iterable, Mapping
from pathlib import Path
from typing import Any, TypeVar

from provrun.errors import ExecutionFencedError, ProvrunError
from provrun.orchestrator import (
    EXECUTION_KINDS,
    EXECUTION_STATUSES,
    PARKED_EXECUTION_STATUSES,
    TERMINAL_EXECUTION_STATUSES,
    ExecutionHandle,
    ExecutionStore,
    LocalProcessOrchestrator,
    Orchestrator,
    RuntimeConfig,
    SqliteExecutionStore,
    _is_current_attempt_epoch,
    _is_pid_alive as _orch_pid_alive,
    _utc_now,
    default_executions_db,
    new_execution_id,
)

from .errors import ProvuiError
from .tours import get_tour

__all__ = [
    "EXECUTION_KINDS",
    "EXECUTION_STATUSES",
    "TERMINAL_EXECUTION_STATUSES",
    "JobSupervisor",
    "execution_to_public_dict",
]

_EXEC_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_AUTO_EPOCH: Any = object()
_HIDDEN_META_TOKENS = (
    "secret",
    "token",
    "password",
    "passwd",
    "key",
    "auth",
    "credential",
    "path",
    "config",
    "store",
    "policy",
    "executions_db",
    "work_dir",
    "pid_start_ticks",
    "catalog",
    "folder",
    "location",
    "queued_for_dispatch",
)
_HIDDEN_META_WORDS: frozenset[str] = frozenset({"file", "files", "dir", "dirs", "root", "roots", "cwd", "db", "runs"})
_META_WORD_SPLIT_RE = re.compile(r"[^a-z0-9]+")
_LOCAL_URI_RE = re.compile(r"(?<![A-Za-z0-9_.-])(?:file|sqlite):/{1,4}[^\s'\"<>]+")
_QUOTED_ABS_POSIX_PATH_RE = re.compile(r"(['\"])/(?!api/)[^'\"\r\n]+/[^'\"\r\n]+\1")
_ABS_POSIX_PATH_RE = re.compile(r"(?<![A-Za-z0-9_./@+~-])/(?!api/)(?:[A-Za-z0-9._@+~-]+/)+[A-Za-z0-9._@+~-]+")
_ABS_WIN_PATH_RE = re.compile(r"[A-Za-z]:\\[^\s'\"<>]+")
_T = TypeVar("_T")


def _run_coro_sync(coro: Coroutine[Any, Any, _T]) -> _T:
    """Run an async orchestrator coroutine synchronously even if an event loop is already active."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    result: list[_T] = []
    errors: list[BaseException] = []

    def _runner() -> None:
        """Execute the coroutine inside a dedicated worker thread event loop."""
        try:
            result.append(asyncio.run(coro))
        except BaseException as exc:  # pragma: no cover - defensive error forwarding
            errors.append(exc)

    thread = threading.Thread(target=_runner, daemon=True)
    thread.start()
    thread.join()
    if errors:  # pragma: no cover - defensive error forwarding
        raise errors[0]
    return result[0]


def _redact_server_text(text: str, redact_roots: Iterable[Path] = ()) -> str:
    """Replace server roots and absolute host filesystem paths in public text with placeholders."""
    roots = sorted(
        {str(Path(r).resolve()) for r in redact_roots if r} | {str(r) for r in redact_roots if r},
        key=len,
        reverse=True,
    )
    out = text
    for root in roots:
        out = out.replace(root, "<work>")
    out = _LOCAL_URI_RE.sub("<path>", out)
    out = _QUOTED_ABS_POSIX_PATH_RE.sub(r"\1<path>\1", out)
    out = _ABS_POSIX_PATH_RE.sub("<path>", out)
    out = _ABS_WIN_PATH_RE.sub("<path>", out)
    return out


def _redact_value(value: Any, redact_roots: Iterable[Path] = ()) -> Any:
    """Recursively redact server filesystem roots and absolute host paths from JSON values."""
    if isinstance(value, str):
        return _redact_server_text(value, redact_roots)
    if isinstance(value, Mapping):
        return {k: _redact_value(v, redact_roots) for k, v in value.items()}
    if isinstance(value, list):
        return [_redact_value(v, redact_roots) for v in value]
    return value


def _sanitize_public_metadata(value: Any, *, redact_roots: Iterable[Path] = ()) -> Any:
    """Strip host filesystem paths, PID internals and secret-like keys from public execution metadata."""
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for k, v in value.items():
            kl = str(k).lower()
            words = set(_META_WORD_SPLIT_RE.split(kl))
            if any(tok in kl for tok in _HIDDEN_META_TOKENS) or bool(words & _HIDDEN_META_WORDS):
                continue
            out[str(k)] = _sanitize_public_metadata(v, redact_roots=redact_roots)
        return out
    if isinstance(value, list):
        return [_sanitize_public_metadata(item, redact_roots=redact_roots) for item in value]
    if isinstance(value, str):
        return _redact_server_text(value, redact_roots)
    return value


def _sanitize_optional_str(value: Any, *, redact_roots: Iterable[Path] = ()) -> str | None:
    """Return a path-redacted string or None when the value is absent or not a string."""
    if not isinstance(value, str):
        return None
    return _redact_server_text(value, redact_roots)


def _has_symlink_under(path: Path, anchor: Path) -> bool:
    """Return True if path or any ancestor between path and anchor is a symbolic link."""
    cur = path
    while True:
        if cur.is_symlink():
            return True
        if cur == anchor:
            return False
        parent = cur.parent
        if parent == cur:
            return True
        cur = parent


def _safe_execution_log_path(
    raw_path: str | None,
    roots: Iterable[Path],
    *,
    allow_missing: bool = False,
) -> Path | None:
    """Validate that a log or event_log_path is a non-symlink regular file confined inside roots.

    When `allow_missing` is True, permits a path that does not yet exist if it contains no `..`
    parts, does not point to an existing non-file, and resolves inside one of `roots`.
    """
    if not raw_path or "\x00" in raw_path:
        return None
    spath = Path(raw_path)
    if spath.is_symlink():
        return None
    if allow_missing:
        if ".." in spath.parts:
            return None
        resolved = spath.resolve(strict=False)
        if resolved.exists() and not resolved.is_file():
            return None
    else:
        try:
            resolved = spath.resolve(strict=True)
        except OSError:
            return None
        if not resolved.is_file():
            return None
    for root in roots:
        r_res = Path(root).resolve()
        if not resolved.is_relative_to(r_res):
            continue
        if spath.is_relative_to(r_res) and not _has_symlink_under(spath, r_res):
            return resolved
        if spath.is_relative_to(root) and not _has_symlink_under(spath, Path(root)):
            return resolved
    return None


def _primary_done_run_id(
    handle: ExecutionHandle,
) -> str | None:
    """Return the canonical run_id for a terminal done frame.

    ``judge_pass`` omits a single ``run_id``; multi-attempt ``single_run`` uses
    the latest attempt (``run_ids[-1]``); sweeps and other kinds keep ``run_ids[0]``.
    """
    if handle.kind == "judge_pass" or not handle.run_ids:
        return None
    return handle.run_ids[-1] if handle.kind == "single_run" else handle.run_ids[0]


def execution_to_public_dict(
    handle: ExecutionHandle,  # Persistent ExecutionHandle from provrun ExecutionStore
    *,
    redact_roots: Iterable[Path] = (),  # Optional server-local directory roots scrubbed from outputs
) -> dict[str, Any]:  # JSON-safe execution summary without host paths or internal PIDs
    """Return a JSON-safe summary of one ExecutionHandle omitting host paths and PID internals."""
    raw_meta = handle.metadata if isinstance(handle.metadata, Mapping) else {}
    safe_meta = _sanitize_public_metadata(raw_meta, redact_roots=redact_roots)
    meta_dict = safe_meta if isinstance(safe_meta, dict) else {}
    source = str(raw_meta.get("source") or "cli")
    return {
        "execution_id": handle.execution_id,
        "kind": handle.kind,
        "orchestrator_name": handle.orchestrator_name,
        "topology": handle.topology,
        "status": handle.status,
        "run_id": (handle.run_ids[-1] if handle.kind == "single_run" else handle.run_ids[0])
        if handle.run_ids
        else None,
        "run_ids": list(handle.run_ids),
        "requested_by": handle.requested_by,
        "project_uri": _sanitize_optional_str(raw_meta.get("project_uri"), redact_roots=redact_roots),
        "app_uri": _sanitize_optional_str(raw_meta.get("app_uri"), redact_roots=redact_roots),
        "experiment_uri": _sanitize_optional_str(raw_meta.get("experiment_uri"), redact_roots=redact_roots),
        "parent_run": _sanitize_optional_str(raw_meta.get("parent_run"), redact_roots=redact_roots),
        "session_id": _sanitize_optional_str(raw_meta.get("session_id"), redact_roots=redact_roots),
        "started_at": handle.started_at,
        "finished_at": handle.finished_at,
        "exit_code": handle.exit_code,
        "result": _redact_value(handle.result, redact_roots) if handle.result is not None else None,
        "error": _sanitize_optional_str(handle.error, redact_roots=redact_roots),
        "source": source,
        "metadata": meta_dict,
    }


def _pid_alive(pid: int | None, *, expect_worker: bool = False) -> bool:
    """Return True when pid refers to a live, non-zombie process (delegated to provrun.orchestrator)."""
    if pid is None or not _orch_pid_alive(pid):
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
    artifacts: Iterable[str] | None = None,
) -> None:
    """Ensure a stream JSONL file terminates with a numbered done event without racing concurrent writers."""
    try:
        stream_path.parent.mkdir(parents=True, exist_ok=True)
    except OSError:
        return
    if stream_path.is_symlink():
        return
    flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(stream_path), flags, 0o600)
    except OSError:
        return
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            os.close(fd)
            return
    except OSError:
        os.close(fd)
        return
    with os.fdopen(fd, "r+", encoding="utf-8", errors="replace") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            handle.seek(0)
            count = 0
            has_done = False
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
            if artifacts is not None:
                clean_arts = [str(a) for a in artifacts if isinstance(a, str) and a]
                if clean_arts:
                    done_item["artifacts"] = clean_arts
            handle.seek(0, os.SEEK_END)
            handle.write(json.dumps(done_item) + "\n")
            handle.flush()
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _append_parked_event_if_missing(
    stream_path: Path,
    *,
    status: str,
    execution_id: str,
    wait_id: str | None,
    park_key: str,
) -> None:
    """Append one numbered parked frame safely (`O_NOFOLLOW`, `S_ISREG`, `flock`) if `park_key` is absent."""
    try:
        stream_path.parent.mkdir(parents=True, exist_ok=True)
    except OSError:
        return
    if stream_path.is_symlink():
        return
    flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(stream_path), flags, 0o600)
    except OSError:
        return
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            os.close(fd)
            return
    except OSError:  # pragma: no cover - fstat failure on freshly opened fd
        os.close(fd)
        return
    with os.fdopen(fd, "r+", encoding="utf-8", errors="replace") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            handle.seek(0)
            count = 0
            for line in handle:
                text = line.strip()
                if not text:
                    continue
                count += 1
                try:
                    item = json.loads(text)
                except ValueError:
                    continue
                if isinstance(item, dict) and item.get("park_key") == park_key:
                    return
            park_item: dict[str, Any] = {
                "n": count + 1,
                "type": status,
                "execution_id": execution_id,
                "wait_id": wait_id,
                "park_key": park_key,
            }
            handle.seek(0, os.SEEK_END)
            handle.write(json.dumps(park_item) + "\n")
            handle.flush()
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class JobSupervisor:
    """Thin web execution queue adapter backed directly by provrun ExecutionStore and Orchestrator."""

    def __init__(
        self,
        execution_store: ExecutionStore | None = None,  # Shared provrun ExecutionStore (executions.db)
        *,
        work_dir: Path,  # Server-local folder for worker specs, logs, streams and scratch dirs
        max_concurrent_jobs: int = 2,  # Concurrency cap (PROVUI_MAX_CONCURRENT_JOBS)
        catalog_config: str | None = None,  # Optional provcat YAML path or etcd:// URL
        catalog_cache: Path | None = None,  # Optional provcat cache root
        node_cache: Path | None = None,  # Optional lock-free NodeBlobCache root
        allow_loopback_mcp: bool = False,  # Operator opt-in allowing http://127.0.0.1 MCP upstreams in workers
        evidence_db: Path | None = None,  # Optional provevi SQLite evidence DB path
        runs_root: Path | None = None,  # Folder where worker run folders are written
        repo_root: Path | None = None,  # Repository root containing allowlisted tours/*/run.sh scripts
        cancel_grace_seconds: float = 5.0,  # Seconds between SIGTERM and SIGKILL on cancel
        orchestrator: Orchestrator | None = None,  # Optional provrun Orchestrator driver
        worker_env_allowlist: Iterable[str] = (),  # Extra host env var names explicitly allowlisted for workers
        secrets_manager: Any = None,  # Optional host SecretsManager shared with app.state
        control_plane_url: str | None = None,  # Optional Control Plane HTTP base URL for trusted worker shims
    ) -> None:
        if max_concurrent_jobs < 1:
            raise ProvuiError("max_concurrent_jobs must be at least 1")
        self.work_dir = Path(work_dir).resolve()
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.max_concurrent_jobs = max_concurrent_jobs
        self.catalog_config = catalog_config
        self.catalog_cache = Path(catalog_cache).resolve() if catalog_cache else None
        self.node_cache = Path(node_cache).resolve() if node_cache else None
        self.allow_loopback_mcp = bool(allow_loopback_mcp)
        self.evidence_db = Path(evidence_db).resolve() if evidence_db else None
        self.runs_root = Path(runs_root).resolve() if runs_root else (self.work_dir / "runs")
        self.runs_root.mkdir(parents=True, exist_ok=True)
        self.repo_root = Path(repo_root).resolve() if repo_root else None
        self.cancel_grace_seconds = cancel_grace_seconds
        self.worker_env_allowlist: tuple[str, ...] = tuple(
            k.strip() for k in worker_env_allowlist if isinstance(k, str) and k.strip()
        )
        self.secrets_manager = secrets_manager
        self.control_plane_url = control_plane_url.strip().rstrip("/") if control_plane_url else None
        if execution_store is not None:
            self.execution_store = execution_store
        elif orchestrator is not None and isinstance(getattr(orchestrator, "store", None), ExecutionStore):
            self.execution_store = orchestrator.store  # type: ignore[attr-defined]
        else:
            default_exec_path = (
                default_executions_db(self.evidence_db, environ={})
                if self.evidence_db is not None
                else self.work_dir.parent / "executions.db"
            )
            self.execution_store = SqliteExecutionStore(default_exec_path)
        self.orchestrator: Orchestrator = (
            orchestrator
            if orchestrator is not None
            else LocalProcessOrchestrator(
                self.execution_store,
                work_dir=self.work_dir / "executions",
                control_plane_url=self.control_plane_url,
            )
        )
        self._lock = threading.Lock()
        self._terminal_lock = threading.Lock()
        self._procs: dict[str, subprocess.Popen[bytes]] = {}
        self._proc_epochs: dict[str, int | None] = {}
        self._spawning: set[str] = set()
        self._cancelling: set[str] = set()
        self._shutting_down: set[str] = set()
        self._closing = False

    def get_execution(
        self,
        execution_id: str,  # Execution ID (exec-*)
    ) -> ExecutionHandle | None:  # Matching ExecutionHandle, or None when absent
        """Fetch one ExecutionHandle from the shared ExecutionStore."""
        return self.execution_store.get(execution_id)

    def list_executions(
        self,
        *,
        status: str | None = None,  # Optional ExecutionHandle status filter
        kind: str | None = None,  # Optional ExecutionHandle kind filter
        limit: int = 100,  # Maximum handles returned
    ) -> list[ExecutionHandle]:  # Matching handles ordered most-recent first
        """List all tracked web and CLI executions from the shared ExecutionStore."""
        return self.execution_store.list(status=status, kind=kind, limit=limit)

    def find_by_run_id(
        self,
        run_id: str,  # provevi run ID to locate
        *,
        kinds: Iterable[str] | None = None,  # Optional execution kind filter
    ) -> ExecutionHandle | None:  # Most recent ExecutionHandle linked to run_id, or None
        """Find the most recent execution (web or CLI) linked to run_id."""
        return self.execution_store.find_by_run_id(run_id, kinds=kinds)

    def allowed_log_roots(self) -> tuple[Path, ...]:  # Confined roots permitted for log and event-stream reads
        """Return the confined directory roots allowed for execution event logs and worker logs."""
        roots = [self.work_dir]
        store_dir = self.execution_store.storage_dir()
        if store_dir is not None:
            roots.append(store_dir / "executions")
        roots_fn = getattr(self.orchestrator, "storage_roots", None)
        if callable(roots_fn):
            roots.extend(roots_fn())
        return tuple(dict.fromkeys(r.resolve() for r in roots))

    def redact_roots(self) -> tuple[Path, ...]:  # Server-local paths scrubbed from public responses and logs
        """Return server-local directory roots redacted from public execution responses and log tails."""
        roots = [*self.allowed_log_roots(), self.runs_root]
        store_dir = self.execution_store.storage_dir()
        if store_dir is not None:
            roots.append(store_dir)
        if self.repo_root is not None:
            roots.append(self.repo_root)
        if self.evidence_db is not None:
            roots.append(self.evidence_db.parent)
        if self.node_cache is not None:
            roots.append(self.node_cache)
        return tuple(dict.fromkeys(r.resolve() for r in roots))

    def tail_log(
        self,
        execution_id: str,  # Execution ID whose worker stdout/stderr log should be tailed
        *,
        max_lines: int = 200,  # Maximum trailing log lines returned
        max_bytes: int = 262144,  # Maximum trailing byte window read from disk
    ) -> list[str]:  # Redacted trailing log lines, or empty list when absent or unconfined
        """Read and redact the tail of an execution's confined worker log file."""
        handle = self.execution_store.get(execution_id)
        if handle is None or not handle.log_path:
            return []
        safe_path = _safe_execution_log_path(handle.log_path, self.allowed_log_roots())
        if safe_path is None:
            return []
        size = safe_path.stat().st_size
        with safe_path.open("rb") as fh:
            if size > max_bytes:
                fh.seek(size - max_bytes)
            raw = fh.read(max_bytes)
        text = _redact_server_text(raw.decode("utf-8", errors="replace"), self.redact_roots())
        lines = text.splitlines()
        return lines[-max(1, min(max_lines, 1000)) :]

    def _storage_env_allowlist(self, *, org: str | None = None) -> tuple[str, ...]:
        """Return storage env var names needed by configured catalog drivers without forwarding LLM secrets."""
        if not self.catalog_config:
            return ()
        extra_keys: list[str] = []
        raw: Mapping[str, Any] = {}
        if self.catalog_config.startswith("etcd://"):
            extra_keys.extend(("PROVCAT_ETCD_USERNAME", "PROVCAT_ETCD_PASSWORD", "ETCDCTL_USER", "ETCDCTL_PASSWORD"))
            try:
                from provcat import open_config

                raw = open_config(self.catalog_config).raw()
            except Exception:  # pragma: no cover - defensive etcd inspection guard
                return tuple(dict.fromkeys(extra_keys))
        else:
            cfg_path = Path(self.catalog_config)
            if not cfg_path.is_file():
                return ()
            try:
                from provcat import YamlConfig

                raw = YamlConfig(cfg_path).raw()
            except Exception:  # pragma: no cover - defensive catalog inspection guard
                return ()
        from provcat.stores import DRIVERS
        from provrun.orchestrator import _is_never_forwarded_env_key

        _all_static_driver_keys: frozenset[str] = frozenset(
            k.upper() for drv_cls in DRIVERS.values() for k in drv_cls.worker_env_keys
        )
        _forbidden_dyn_prefixes = (
            "PROVUI_",
            "PROVRUN_",
            "PROVCAT_",
            "PROVEVI_",
            "ETCDCTL_",
            "ETCD_",
            "LITELLM_",
            "MLFLOW_",
            "HUGGINGFACE_",
            "OPENAI_",
            "ANTHROPIC_",
            "GEMINI_",
            "OPENROUTER_",
            "AZURE_OPENAI_",
            "DEEPSEEK_",
            "GROQ_",
            "MISTRAL_",
            "COHERE_",
            "XAI_",
            "TOGETHER_",
            "PERPLEXITY_",
            "FIREWORKS_",
            "BEDROCK_",
            "VERTEX_",
            "DATABASE_",
        )
        _forbidden_dyn_suffixes = (
            "_API_KEY",
            "_API_KEYS",
            "_ACCESS_KEY",
            "_MASTER_KEY",
            "_CREDENTIALS",
            "_SECRET",
            "_SECRET_KEY",
            "_PASSWORD",
            "_PRIVATE_KEY",
        )

        def _dynamic_keys_of(block: Mapping[str, Any]) -> set[str]:
            """Return option-derived env var names declared by store specs in block."""
            found: set[str] = set()
            for store_name, spec in block.items():
                if not isinstance(spec, Mapping):
                    continue
                raw_drv = spec["driver"] if "driver" in spec else store_name
                drv = str(raw_drv).strip().lower()
                cls = DRIVERS.get(drv)
                if cls is not None:
                    static_set = set(cls.worker_env_keys)
                    for key in cls.worker_env_keys_for_options(spec):
                        if key not in static_set:
                            found.add(key)
            return found

        def _allow_dynamic_key(key: str) -> bool:
            """Return True when an option-derived storage env var name is safe to forward."""
            up = key.upper()
            if _is_never_forwarded_env_key(up) or up == "GOOGLE_API_KEY" or up in _all_static_driver_keys:
                return False
            if up.startswith(_forbidden_dyn_prefixes) or up.endswith(_forbidden_dyn_suffixes):
                return False
            return True

        root_dynamic: set[str] = set()
        if isinstance(raw.get("stores"), Mapping):
            root_dynamic = _dynamic_keys_of(raw["stores"])
        other_tenant_dynamic: set[str] = set()
        tenants_map = raw.get("tenants")
        if org:
            if isinstance(raw.get("admin"), Mapping) and isinstance(raw["admin"].get("stores"), Mapping):
                other_tenant_dynamic |= _dynamic_keys_of(raw["admin"]["stores"])
            if isinstance(tenants_map, Mapping):
                for other_org, other_doc in tenants_map.items():
                    if (
                        other_org != org
                        and isinstance(other_doc, Mapping)
                        and isinstance(other_doc.get("stores"), Mapping)
                    ):
                        other_tenant_dynamic |= _dynamic_keys_of(other_doc["stores"])
            other_tenant_dynamic -= root_dynamic

        # Collect (block, allow_dynamic_options) pairs so tenant-less runs never inherit tenant custom keys.
        tagged_blocks: list[tuple[Mapping[str, Any], bool]] = []
        if isinstance(raw.get("stores"), Mapping):
            tagged_blocks.append((raw["stores"], True))
        if org:
            if isinstance(tenants_map, Mapping):
                t_doc = tenants_map.get(org)
                if isinstance(t_doc, Mapping) and isinstance(t_doc.get("stores"), Mapping):
                    tagged_blocks.append((t_doc["stores"], True))
        else:
            if isinstance(raw.get("admin"), Mapping) and isinstance(raw["admin"].get("stores"), Mapping):
                tagged_blocks.append((raw["admin"]["stores"], True))
            if isinstance(tenants_map, Mapping):
                for t_doc in tenants_map.values():
                    if isinstance(t_doc, Mapping) and isinstance(t_doc.get("stores"), Mapping):
                        tagged_blocks.append((t_doc["stores"], False))

        for block, allow_dyn in tagged_blocks:
            for store_name, spec in block.items():
                if not isinstance(spec, Mapping):
                    continue
                raw_drv = spec["driver"] if "driver" in spec else store_name
                drv = str(raw_drv).strip().lower()
                cls = DRIVERS.get(drv)
                if cls is not None:
                    static_set = set(cls.worker_env_keys)
                    extra_keys.extend(cls.worker_env_keys)
                    if allow_dyn:
                        for key in cls.worker_env_keys_for_options(spec):
                            if key not in static_set and _allow_dynamic_key(key) and key not in other_tenant_dynamic:
                                extra_keys.append(key)
        return tuple(dict.fromkeys(extra_keys))

    def _worker_runtime_config(self, handle: ExecutionHandle) -> RuntimeConfig:
        """Build a clean RuntimeConfig for a worker with explicit allowlisted env and leased credential_refs."""
        env_extra = tuple(k.strip() for k in os.environ.get("PROVUI_WORKER_ENV_ALLOWLIST", "").split(",") if k.strip())
        org = (handle.metadata or {}).get("org")
        storage_env = (
            ()
            if handle.kind in {"tour", "mlflow_copy"}
            else self._storage_env_allowlist(org=org if isinstance(org, str) and org.strip() else None)
        )
        allowlist = tuple(dict.fromkeys((*storage_env, *self.worker_env_allowlist, *env_extra)))
        raw_refs = (handle.metadata or {}).get("credential_refs")
        cred_refs = (
            tuple(str(r).strip() for r in raw_refs if isinstance(r, str) and r.strip())
            if isinstance(raw_refs, list)
            else ()
        )
        raw_image = (handle.metadata or {}).get("image")
        raw_net = (handle.metadata or {}).get("network_mode")
        return RuntimeConfig(
            topology="subprocess",
            image=raw_image if isinstance(raw_image, str) and raw_image.strip() else None,
            network_mode=raw_net if isinstance(raw_net, str) and raw_net.strip() else "none",
            env_allowlist=allowlist,
            credential_refs=cred_refs,
        )

    def _release_orchestrator_leases(self, execution_id: str) -> None:
        """Revoke any host SecretLeases tracked for execution_id on the configured Orchestrator."""
        release_fn = getattr(self.orchestrator, "release_leases", None)
        if callable(release_fn):
            release_fn(execution_id)

    def _exec_dir(self, execution_id: str) -> Path:
        """Return and create the server-local working directory for one execution."""
        if not _EXEC_ID_RE.fullmatch(execution_id) or ".." in execution_id:
            raise ProvuiError(f"invalid execution_id: {execution_id!r}")
        folder = self.work_dir / execution_id
        folder.mkdir(parents=True, exist_ok=True)
        return folder

    def expire_overdue_waits(
        self,
        *,
        execution_id: str | None = None,  # Optional execution_id filter
        now_iso: str | None = None,  # Optional UTC ISO comparison timestamp
    ) -> list[tuple[Any, int]]:  # List of (expired WaitRecord, wait_event_seq) pairs
        """Atomically expire overdue active waits via the shared ExecutionStore."""
        expire_fn = getattr(self.execution_store, "expire_overdue_waits", None)
        if not callable(expire_fn):  # pragma: no cover - custom ExecutionStore without waits support
            return []
        return list(expire_fn(now_iso=now_iso, execution_id=execution_id))

    def reconcile(
        self,
        *,
        allow_execution: Callable[[ExecutionHandle], bool] | None = None,  # Optional per-handle RBAC predicate
    ) -> list[ExecutionHandle]:  # Reconciled orphaned ExecutionHandles
        """Expire overdue waits, reconcile orphaned executions through Orchestrator, then dispatch queued work."""
        self.expire_overdue_waits()
        with self._lock:
            active_ids = tuple(set(self._procs.keys()) | self._spawning)
        reconciled = _run_coro_sync(self.orchestrator.reconcile(predicate=allow_execution, skip_ids=active_ids))
        from provrun.docker_orchestrator import LocalDockerOrchestrator

        if self.orchestrator.name != LocalDockerOrchestrator.name:
            docker_rec = _run_coro_sync(
                LocalDockerOrchestrator(self.execution_store).reconcile(
                    predicate=allow_execution,
                    skip_ids=active_ids,
                )
            )
            reconciled.extend(docker_rec)
        for handle in reconciled:
            if handle.event_log_path and (handle.metadata or {}).get("source") == "provui":
                safe = _safe_execution_log_path(handle.event_log_path, self.allowed_log_roots())
                if safe is not None:
                    done_rid = _primary_done_run_id(handle)
                    rec_arts: list[str] | None = None
                    if done_rid and handle.status == "completed" and self.evidence_db is not None:
                        try:
                            from provevi import SqliteStore

                            from .jobs_api import _run_output_artifacts

                            rec_arts = _run_output_artifacts(SqliteStore(self.evidence_db), done_rid) or None
                        except Exception:  # pragma: no cover - defensive reconcile artifact lookup
                            rec_arts = None
                    _append_done_if_missing(
                        safe,
                        status=handle.status,
                        run_id=done_rid,
                        artifacts=rec_arts,
                    )
        self.dispatch()
        return reconciled

    def _enqueue_handle(
        self,
        *,
        kind: str,
        actor: str,
        project_uri: str | None = None,
        app_uri: str | None = None,
        experiment_uri: str | None = None,
        parent_run: str | None = None,
        run_ids: Iterable[str] = (),
        scope: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        spec_payload: Mapping[str, Any] | None = None,
        spec_chmod: int | None = 0o600,
        extra_metadata: Mapping[str, Any] | None = None,
        dispatch_now: bool = True,
    ) -> ExecutionHandle:
        """Persist a queued ExecutionHandle in executions.db, write optional spec.json and dispatch."""
        eid = new_execution_id()
        meta: dict[str, Any] = {
            "source": "provui",
            "queued_for_dispatch": True,
            "project_uri": project_uri,
            "app_uri": app_uri,
            "experiment_uri": experiment_uri,
            "parent_run": parent_run,
            "params": dict(params or {}),
            **dict(extra_metadata or {}),
        }
        if scope:
            for key in ("org", "domain", "env"):
                val = scope.get(key)
                if isinstance(val, str) and val.strip():
                    meta[key] = val.strip()
        with self._lock:
            exec_dir = self._exec_dir(eid)
            log_path = exec_dir / "worker.log"
            stream_path = exec_dir / "stream.jsonl"
            if spec_payload is not None:
                spec_path = exec_dir / "spec.json"
                mode = spec_chmod if spec_chmod is not None else 0o600
                fd, tmp_name = tempfile.mkstemp(prefix=".spec-", dir=str(exec_dir))
                tmp_path = Path(tmp_name)
                try:
                    os.chmod(tmp_path, mode)
                    with os.fdopen(fd, "w", encoding="utf-8") as fh:
                        json.dump(dict(spec_payload), fh, sort_keys=True)
                    os.replace(tmp_path, spec_path)
                    if spec_chmod is not None:
                        os.chmod(spec_path, spec_chmod)
                except BaseException:  # pragma: no cover - atomic spec cleanup guard
                    tmp_path.unlink(missing_ok=True)
                    raise
            handle = ExecutionHandle(
                execution_id=eid,
                kind=kind,
                orchestrator_name=self.orchestrator.name,
                topology="subprocess",
                status="queued",
                run_ids=tuple(str(r) for r in run_ids if str(r).strip()),
                requested_by=actor,
                event_log_path=str(stream_path),
                log_path=str(log_path),
                started_at=_utc_now(),
                metadata=meta,
            )
            self.execution_store.upsert(handle)
        if dispatch_now:
            self.dispatch()
        return self.execution_store.get(eid) or handle

    def enqueue_run(
        self,
        *,
        actor: str,  # Authenticated principal actor recorded on the execution
        run_file_dict: Mapping[str, Any],  # Validated RunFile mapping serialized for the worker
        project_uri: str | None = None,  # Optional cataloged project:// URI
        app_uri: str | None = None,  # Optional cataloged app:// URI
        experiment_uri: str | None = None,  # Optional experiment:// URI
        parent_run: str | None = None,  # Optional parent run ID
        session_id: str | None = None,  # Optional multi-turn session ID grouping related runs
        profile_pin: str | None = None,  # Optional resolved profile:// pin forwarded to start_run
        surface: str | None = None,  # Optional app access surface label forwarded to start_run
        external_facing: bool = False,  # Whether this invocation is exposed to external callers
        mode: str | None = None,  # Optional evidence mode override ("strict" or "lenient")
        runtime: str | None = None,  # Optional normalized execution runtime forwarded to start_run
        image: str | None = None,  # Optional preflighted OCI container image recorded in execution metadata
        network_mode: str = "none",  # Preflighted sandbox/container network policy
        base_policy: Mapping[str, Any] | None = None,  # Optional server TelemetryPolicy ceiling dict
        credential_refs: Iterable[str] = (),  # Optional SecretsManager credential_refs leased to the worker
        resolved_image: Mapping[str, Any] | None = None,  # Optional host-verified ResolvedImageContext dict
        mock_response: str | None = None,  # Optional offline mock response for litellm runs
        live_level: str | None = "bodies",  # Live telemetry visibility level, or None for no live feed
        dispatch_now: bool = True,  # Spawn a worker immediately when capacity allows
    ) -> ExecutionHandle:  # Enqueued or newly started ExecutionHandle
        """Persist a queued single_run execution, write its spec file and dispatch if capacity allows."""
        run_block = run_file_dict.get("run") if isinstance(run_file_dict, Mapping) else {}
        scope = (
            {k: str(run_block[k]) for k in ("org", "domain", "env") if isinstance(run_block.get(k), str)}
            if isinstance(run_block, Mapping)
            else None
        )
        agent_block = run_file_dict.get("agent") if isinstance(run_file_dict, Mapping) else {}
        summary_params: dict[str, Any] = {
            "agent": agent_block.get("name") if isinstance(agent_block, Mapping) else None,
            "backend": agent_block.get("backend") if isinstance(agent_block, Mapping) else None,
            "model": agent_block.get("model") if isinstance(agent_block, Mapping) else None,
            "stream": bool(agent_block.get("stream", False)) if isinstance(agent_block, Mapping) else False,
            "live_level": live_level,
        }
        if profile_pin:
            summary_params["profile_pin"] = profile_pin
        if surface:
            summary_params["surface"] = surface
        if session_id:
            summary_params["session_id"] = session_id
        if mode:
            summary_params["mode"] = mode
        if runtime:
            summary_params["runtime"] = runtime
        clean_refs = [str(r).strip() for r in credential_refs if isinstance(r, str) and r.strip()]
        spec_payload: dict[str, Any] = {
            "run_file": dict(run_file_dict),
            "parent_run": parent_run,
            "mock_response": mock_response,
            "live_level": live_level,
        }
        if session_id:
            spec_payload["session_id"] = session_id
        if profile_pin:
            spec_payload["profile_pin"] = profile_pin
        if surface:
            spec_payload["surface"] = surface
        if external_facing:
            spec_payload["external_facing"] = True
        if mode:
            spec_payload["mode"] = mode
        if runtime:
            spec_payload["runtime"] = runtime
        if base_policy is not None:
            spec_payload["base_policy"] = dict(base_policy)
        if resolved_image is not None:
            spec_payload["resolved_image"] = dict(resolved_image)
        extra_meta: dict[str, Any] = {}
        if clean_refs:
            extra_meta["credential_refs"] = clean_refs
        if session_id:
            extra_meta["session_id"] = session_id
        if runtime:
            extra_meta["runtime"] = runtime
        if image:
            extra_meta["image"] = image
        if network_mode and network_mode != "none":
            extra_meta["network_mode"] = network_mode
        return self._enqueue_handle(
            kind="single_run",
            actor=actor,
            project_uri=project_uri,
            app_uri=app_uri,
            experiment_uri=experiment_uri,
            parent_run=parent_run,
            scope=scope,
            params=summary_params,
            spec_payload=spec_payload,
            extra_metadata=extra_meta or None,
            dispatch_now=dispatch_now,
        )

    def enqueue_tour(
        self,
        *,
        actor: str,  # Authenticated principal actor recorded on the execution
        tour_id: str,  # Allowlisted tour identifier from provui.tours
        online: bool = False,  # Whether to pass --online (only honored when tour supports it)
        app_uri: str | None = None,  # Optional cataloged project:// URI for this walkthrough
        experiment_uri: str | None = None,  # Optional experiment:// URI for this walkthrough
        dispatch_now: bool = True,  # Spawn a worker immediately when capacity allows
    ) -> ExecutionHandle:  # Enqueued or newly started ExecutionHandle
        """Persist a queued tour execution for an allowlisted repository walkthrough script."""
        entry = get_tour(tour_id)
        if entry is None:
            raise ProvuiError(f"unknown tour {tour_id!r}")
        if self.repo_root is None:
            raise ProvuiError("tour execution requires repo_root to be configured")
        script_path = (self.repo_root / entry.script).resolve()
        if not script_path.is_relative_to(self.repo_root) or not script_path.is_file():
            raise ProvuiError(f"tour script not found for {tour_id!r}")
        use_online = bool(online and entry.supports_online)
        return self._enqueue_handle(
            kind="tour",
            actor=actor,
            app_uri=app_uri,
            experiment_uri=experiment_uri,
            params={"tour_id": entry.id, "online": use_online},
            dispatch_now=dispatch_now,
        )

    def enqueue_sweep(
        self,
        *,
        actor: str,  # Authenticated principal actor recorded on the execution
        sweep_dict: Mapping[str, Any],  # Validated SweepSpec mapping serialized for the worker
        app_uri: str | None = None,  # Optional cataloged app:// URI
        project_uri: str | None = None,  # Optional cataloged project:// URI
        experiment_uri: str | None = None,  # Optional experiment:// URI
        mode: str | None = None,  # Optional mode override ("dev" or "strict")
        bundle_scheme: str | None = None,  # Optional bundle_scheme override
        profile_pin: str | None = None,  # Optional resolved profile:// pin forwarded to run_sweep
        surface: str | None = None,  # Optional app access surface label forwarded to run_sweep
        external_facing: bool = False,  # Whether this sweep invocation is exposed to external callers
        runtime: str | None = None,  # Optional normalized execution runtime forwarded to run_sweep
        session_id: str | None = None,  # Optional logical session ID grouping sweep runs
        base_policy: Mapping[str, Any] | None = None,  # Optional server TelemetryPolicy ceiling dict
        credential_refs: Iterable[str] = (),  # Optional SecretsManager credential_refs leased to the worker
        resolved_images: Mapping[str, Mapping[str, Any]] | None = None,  # Optional per-setup ResolvedImageContext map
        skip_existing: bool | None = None,  # Optional gap-fill override
        dispatch_now: bool = True,  # Spawn a worker immediately when capacity allows
    ) -> ExecutionHandle:  # Enqueued or newly started ExecutionHandle
        """Persist a queued dag_sweep execution, write its spec file and dispatch if capacity allows."""
        if self.evidence_db is None:
            raise ProvuiError("sweep execution requires evidence_db to be configured")
        setups = sweep_dict.get("setups") if isinstance(sweep_dict, Mapping) else {}
        questions = sweep_dict.get("questions") if isinstance(sweep_dict, Mapping) else []
        if isinstance(setups, Mapping):
            setup_names = list(setups.keys())
        elif isinstance(setups, (list, tuple)):
            setup_names = [
                str(s.get("name") or f"setup-{idx}") for idx, s in enumerate(setups) if isinstance(s, Mapping)
            ]
        else:
            setup_names = []
        summary_params: dict[str, Any] = {
            "setups": setup_names,
            "question_count": len(questions) if isinstance(questions, list) else 0,
            "skip_existing": skip_existing,
        }
        if profile_pin:
            summary_params["profile_pin"] = profile_pin
        if surface:
            summary_params["surface"] = surface
        if runtime:
            summary_params["runtime"] = runtime
        if session_id:
            summary_params["session_id"] = session_id
        clean_refs = [str(r).strip() for r in credential_refs if isinstance(r, str) and r.strip()]
        spec_payload: dict[str, Any] = {
            "sweep": dict(sweep_dict),
            "app_uri": app_uri,
            "project_uri": project_uri,
            "experiment_uri": experiment_uri,
            "mode": mode,
            "bundle_scheme": bundle_scheme,
            "skip_existing": skip_existing,
        }
        if profile_pin:
            spec_payload["profile_pin"] = profile_pin
        if surface:
            spec_payload["surface"] = surface
        if external_facing:
            spec_payload["external_facing"] = True
        if runtime:
            spec_payload["runtime"] = runtime
        if session_id:
            spec_payload["session_id"] = session_id
        if base_policy is not None:
            spec_payload["base_policy"] = dict(base_policy)
        if resolved_images:
            spec_payload["resolved_images"] = {str(k): dict(v) for k, v in resolved_images.items()}
        run_block = sweep_dict.get("run") if isinstance(sweep_dict, Mapping) else {}
        scope = (
            {k: str(run_block[k]) for k in ("org", "domain", "env") if isinstance(run_block.get(k), str)}
            if isinstance(run_block, Mapping)
            else None
        )
        extra_meta: dict[str, Any] = {}
        if clean_refs:
            extra_meta["credential_refs"] = clean_refs
        if session_id:
            extra_meta["session_id"] = session_id
        if runtime:
            extra_meta["runtime"] = runtime
        return self._enqueue_handle(
            kind="dag_sweep",
            actor=actor,
            project_uri=project_uri,
            app_uri=app_uri,
            experiment_uri=experiment_uri,
            scope=scope,
            params=summary_params,
            spec_payload=spec_payload,
            extra_metadata=extra_meta or None,
            dispatch_now=dispatch_now,
        )

    def enqueue_judge(
        self,
        *,
        actor: str,  # Authenticated principal actor recorded on the execution
        run_ids: list[str],  # Target run IDs to evaluate
        metric_name: str,  # Assessment metric name
        rubric: str = "",  # Judge rubric text
        mode: str = "contains",  # Judge mode ("contains", "regex", "llm", "reference", "agentic", "elo")
        contains: str | None = None,  # Substring needle for mode="contains"
        regex: str | None = None,  # Regex pattern for mode="regex"
        model: str | None = None,  # Optional LLM model name or model:// URI
        backend: str = "litellm",  # LLM judge backend ("litellm" or "pydantic-ai")
        instructions: str | None = None,  # Optional custom judge instructions or prompt:// URI
        mock_response: str | None = None,  # Optional offline mock response for LLM judge
        reference_uri: str | None = None,  # Optional reference answer URI for mode="reference"
        reference_text: str | None = None,  # Optional inline reference text for mode="reference"
        tools: list[str] | None = None,  # Optional tool names for mode="agentic"
        stage_candidate_bundle: bool = False,  # Whether to stage candidate bundle for mode="agentic"
        scale_min: float = 0.0,  # Minimum score scale
        scale_max: float = 1.0,  # Maximum score scale
        experiment_uri: str | None = None,  # Optional experiment:// URI
        project_uri: str | None = None,  # Optional cataloged project:// URI governing judge runs
        app_uri: str | None = None,  # Optional cataloged app:// URI governing judge runs
        profile_pin: str | None = None,  # Optional resolved profile:// pin governing judge runs
        bundle_scheme: str | None = None,  # Optional bundle scheme for judge runs
        evidence_mode: str | None = None,  # Optional evidence mode ("strict" or "lenient") for judge runs
        surface: str | None = None,  # Optional surface label for judge runs
        external_facing: bool = False,  # Whether this judge pass is exposed to external callers
        runtime: str | None = None,  # Optional normalized execution runtime for judge runs
        session_id: str | None = None,  # Optional logical session ID linking judge runs
        telemetry: Mapping[str, Any] | None = None,  # Optional telemetry narrowing block for judge runs
        base_policy: Mapping[str, Any] | None = None,  # Optional server TelemetryPolicy ceiling dict
        scope: Mapping[str, str] | None = None,  # Optional org/domain/env scope metadata for tenant storage isolation
        credential_refs: Iterable[str] = (),  # Optional SecretsManager credential_refs leased to the judge worker
        dispatch_now: bool = True,  # Spawn a worker immediately when capacity allows
    ) -> ExecutionHandle:  # Enqueued or newly started ExecutionHandle
        """Persist a queued judge_pass execution, write its spec file and dispatch if capacity allows."""
        if self.evidence_db is None:
            raise ProvuiError("judge execution requires evidence_db to be configured")
        target_rids = tuple(str(r) for r in run_ids if str(r).strip())
        if not target_rids:
            raise ProvuiError("judge execution requires at least one run_id")
        clean_refs = [str(r).strip() for r in credential_refs if isinstance(r, str) and r.strip()]
        spec_payload: dict[str, Any] = {
            "actor": actor,
            "run_ids": list(target_rids),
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
            "tools": list(tools or []),
            "stage_candidate_bundle": stage_candidate_bundle,
            "scale_min": scale_min,
            "scale_max": scale_max,
        }
        if project_uri:
            spec_payload["project_uri"] = project_uri
        if app_uri:
            spec_payload["app_uri"] = app_uri
        if profile_pin:
            spec_payload["profile_pin"] = profile_pin
        if bundle_scheme:
            spec_payload["bundle_scheme"] = bundle_scheme
        if evidence_mode:
            spec_payload["evidence_mode"] = evidence_mode
        if surface:
            spec_payload["surface"] = surface
        if external_facing:
            spec_payload["external_facing"] = True
        if runtime:
            spec_payload["runtime"] = runtime
        if session_id:
            spec_payload["session_id"] = session_id
        if telemetry is not None:
            spec_payload["telemetry"] = dict(telemetry)
        if base_policy is not None:
            spec_payload["base_policy"] = dict(base_policy)
        summary_params: dict[str, Any] = {
            "mode": mode,
            "metric_name": metric_name,
            "run_count": len(target_rids),
        }
        if profile_pin:
            summary_params["profile_pin"] = profile_pin
        if surface:
            summary_params["surface"] = surface
        if session_id:
            summary_params["session_id"] = session_id
        extra_meta: dict[str, Any] = {"target_run_ids": list(target_rids)}
        if clean_refs:
            extra_meta["credential_refs"] = clean_refs
        if session_id:
            extra_meta["session_id"] = session_id
        if runtime:
            extra_meta["runtime"] = runtime
        return self._enqueue_handle(
            kind="judge_pass",
            actor=actor,
            project_uri=project_uri,
            app_uri=app_uri,
            experiment_uri=experiment_uri,
            run_ids=target_rids,
            scope=scope,
            params=summary_params,
            spec_payload=spec_payload,
            extra_metadata=extra_meta or None,
            dispatch_now=dispatch_now,
        )

    def enqueue_mlflow_copy(
        self,
        *,
        actor: str,  # Authenticated principal actor recorded on the execution
        run_ids: list[str],  # Target run IDs to copy to the approved MLflow tracking store
        tracking_uri: str,  # Server-approved MLflow tracking URI (never echoed in public params)
        level: str = "usage",  # Telemetry visibility level ("names", "usage", "bodies")
        redacted_uri: str | None = None,  # Optional pre-redacted tracking URI summary
        experiment_uri: str | None = None,  # Optional experiment:// URI for audit context
        dispatch_now: bool = True,  # Spawn a worker immediately when capacity allows
    ) -> ExecutionHandle:  # Enqueued or newly started ExecutionHandle
        """Persist a queued mlflow_copy execution for verified batch export."""
        from urllib.parse import urlsplit

        if self.evidence_db is None:
            raise ProvuiError("mlflow copy execution requires evidence_db to be configured")
        targets = [str(r) for r in run_ids if str(r).strip()]
        if not targets:
            raise ProvuiError("mlflow copy requires at least one run_id")
        if redacted_uri is None:
            parts = urlsplit(tracking_uri)
            if parts.scheme == "sqlite":
                redacted_uri = f"sqlite:///{Path(parts.path).name or 'mlflow.db'}"
            elif parts.scheme and parts.hostname:
                port = f":{parts.port}" if parts.port else ""
                redacted_uri = f"{parts.scheme}://{parts.hostname}{port}{parts.path}"
            else:
                redacted_uri = "configured"
        summary_params: dict[str, Any] = {
            "run_count": len(targets),
            "level": level,
            "tracking_uri": redacted_uri or "configured",
        }
        spec_payload = {
            "run_ids": targets,
            "tracking_uri": tracking_uri,
            "level": level,
        }
        return self._enqueue_handle(
            kind="mlflow_copy",
            actor=actor,
            experiment_uri=experiment_uri,
            run_ids=targets,
            params=summary_params,
            spec_payload=spec_payload,
            spec_chmod=0o600,
            dispatch_now=dispatch_now,
        )

    def dispatch(self) -> list[str]:  # Execution IDs launched during this dispatch pass
        """Atomically claim queued executions up to max_concurrent_jobs and spawn workers."""
        started: list[str] = []
        with self._lock:
            if self._closing:
                return started
            while True:
                claimed = self.execution_store.claim_next_queued(
                    orchestrator_name=self.orchestrator.name,
                    max_concurrent=self.max_concurrent_jobs,
                )
                if claimed is None:
                    break
                self._spawning.add(claimed.execution_id)
                try:
                    if self._spawn_locked(claimed):
                        started.append(claimed.execution_id)
                finally:
                    self._spawning.discard(claimed.execution_id)
        return started

    def _build_worker_cmd(
        self,
        handle: ExecutionHandle,
        exec_dir: Path,
        log_path: Path,
        stream_path: Path,
    ) -> list[str]:
        """Construct the isolated python -m provui.worker command line for handle."""
        eid = handle.execution_id
        use_http = bool(self.control_plane_url)
        exec_db = self.execution_store.db_path()
        if exec_db is None and not use_http:
            raise ProvuiError(
                f"execution store {type(self.execution_store).__name__} does not expose a local database path"
            )
        db_args = ["--executions-db", str(exec_db)] if (exec_db is not None and not use_http) else []
        params = (handle.metadata or {}).get("params") if isinstance(handle.metadata, Mapping) else {}
        params = params if isinstance(params, Mapping) else {}
        if handle.kind == "single_run":
            spec_path = exec_dir / "spec.json"
            cmd = [
                sys.executable,
                "-m",
                "provui.worker",
                "run",
                *db_args,
                "--execution-id",
                eid,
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
            if self.node_cache is not None:
                cmd.extend(["--node-cache", str(self.node_cache)])
            if self.allow_loopback_mcp:
                cmd.append("--allow-loopback-mcp")
            return cmd
        if handle.kind == "tour":
            if self.repo_root is None:
                raise ProvuiError("tour execution requires repo_root")
            tour_id = str(params.get("tour_id", ""))
            scratch_dir = exec_dir / "scratch"
            scratch_dir.mkdir(parents=True, exist_ok=True)
            cmd = [
                sys.executable,
                "-m",
                "provui.worker",
                "tour",
                *db_args,
                "--execution-id",
                eid,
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
        if handle.kind in {"dag_sweep", "judge_pass", "mlflow_copy"}:
            sub_map = {"dag_sweep": "sweep", "judge_pass": "judge", "mlflow_copy": "mlflow_copy"}
            spec_path = exec_dir / "spec.json"
            if self.evidence_db is None or not spec_path.is_file():
                raise ProvuiError(f"execution kind {handle.kind!r} requires evidence_db and spec.json")
            cmd = [
                sys.executable,
                "-m",
                "provui.worker",
                sub_map[handle.kind],
                *db_args,
                "--execution-id",
                eid,
                "--spec-file",
                str(spec_path),
                "--stream-file",
                str(stream_path),
                "--runs-root",
                str(self.runs_root),
                "--evidence-db",
                str(self.evidence_db),
            ]
            if handle.kind in {"dag_sweep", "judge_pass"}:
                if self.catalog_config is not None:
                    cmd.extend(["--catalog-config", self.catalog_config])
                if self.catalog_cache is not None:
                    cmd.extend(["--catalog-cache", str(self.catalog_cache)])
                if self.node_cache is not None:
                    cmd.extend(["--node-cache", str(self.node_cache)])
                if self.allow_loopback_mcp:
                    cmd.append("--allow-loopback-mcp")
            return cmd
        raise ProvuiError(f"execution kind {handle.kind!r} has no worker dispatcher")

    def _spawn_locked(self, handle: ExecutionHandle) -> bool:
        """Launch one worker through the configured Orchestrator while holding self._lock."""
        eid = handle.execution_id
        stream_path: Path | None = None
        try:
            exec_dir = self._exec_dir(eid)
            log_path = Path(handle.log_path) if handle.log_path else (exec_dir / "worker.log")
            stream_path = Path(handle.event_log_path) if handle.event_log_path else (exec_dir / "stream.jsonl")
            stream_path.touch(exist_ok=True)
            cmd = self._build_worker_cmd(handle, exec_dir, log_path, stream_path)
            launcher = getattr(self.orchestrator, "launch_claimed", None)
            if not callable(launcher):
                raise ProvuiError(f"orchestrator {type(self.orchestrator).__name__} cannot spawn local workers")
            rc = self._worker_runtime_config(handle)
            launch_kw: dict[str, Any] = {
                "cmd": cmd,
                "runtime_config": rc,
                "log_path": log_path,
                "event_log_path": stream_path,
                "extra_metadata": {"queued_for_dispatch": False},
            }
            if self.control_plane_url:
                launch_kw["control_plane_url"] = self.control_plane_url
            try:
                proc, updated, transitioned = launcher(handle, **launch_kw)
            except NotImplementedError as exc:
                raise ProvuiError(
                    f"orchestrator {type(self.orchestrator).__name__} cannot spawn local workers"
                ) from exc
        except ExecutionFencedError:
            cur_f = self.execution_store.get(eid)
            if (
                cur_f is not None
                and bool((cur_f.metadata or {}).get("cancel_requested"))
                and cur_f.status not in TERMINAL_EXECUTION_STATUSES
            ):
                trans_h, _ = self.execution_store.transition_status(
                    eid,
                    "cancelled",
                    finished_at=_utc_now(),
                    error="cancelled by user",
                    allow_from_parked=True,
                )
                if trans_h is not None and trans_h.status in TERMINAL_EXECUTION_STATUSES and stream_path is not None:
                    safe = _safe_execution_log_path(str(stream_path), self.allowed_log_roots())
                    if safe is not None:
                        _append_done_if_missing(safe, status=trans_h.status)
            return False
        except Exception as exc:
            self._release_orchestrator_leases(eid)
            if stream_path is not None:
                safe = _safe_execution_log_path(str(stream_path), self.allowed_log_roots())
                if safe is not None:
                    _append_done_if_missing(safe, status="failed")
            self.execution_store.transition_status(
                eid,
                "failed",
                finished_at=_utc_now(),
                error=f"failed to spawn worker: {exc}",
            )
            return False

        cancel_requested = bool(updated is not None and (updated.metadata or {}).get("cancel_requested"))
        if not transitioned or updated is None or cancel_requested:
            # Launch lost transition or was cancelled externally between claim and spawn: stop the worker immediately.
            self._terminate_proc(proc)
            if transitioned:
                self._release_orchestrator_leases(eid)
            if updated is not None and (cancel_requested or updated.status in TERMINAL_EXECUTION_STATUSES):
                final_handle = updated
                if updated.status not in TERMINAL_EXECUTION_STATUSES:
                    trans_handle, _ = self.execution_store.transition_status(
                        eid,
                        "cancelled",
                        finished_at=_utc_now(),
                        error="cancelled by user",
                        allow_from_parked=True,
                    )
                    if trans_handle is not None:
                        final_handle = trans_handle
                if final_handle.status in TERMINAL_EXECUTION_STATUSES:
                    safe = _safe_execution_log_path(str(stream_path), self.allowed_log_roots())
                    if safe is not None:
                        _append_done_if_missing(safe, status=final_handle.status)
            return False
        raw_ep = (updated.metadata or {}).get("fencing_epoch") if updated is not None else None
        launched_epoch = raw_ep if isinstance(raw_ep, int) and not isinstance(raw_ep, bool) and raw_ep >= 1 else None
        if launched_epoch is None:
            try:
                cur_lease = self.execution_store.get_lease(eid)
            except NotImplementedError:
                cur_lease = None
            if cur_lease is not None:
                launched_epoch = cur_lease.fencing_epoch
        self._procs[eid] = proc
        self._proc_epochs[eid] = launched_epoch
        watcher = threading.Thread(
            target=self._watch_process,
            args=(eid, proc, stream_path),
            kwargs={"attempt_epoch": launched_epoch},
            daemon=True,
            name=f"provui-exec-{eid}",
        )
        watcher.start()
        return True

    def _watch_process(
        self,
        execution_id: str,
        proc: subprocess.Popen[bytes],
        stream_path: Path,
        *,
        attempt_epoch: Any = _AUTO_EPOCH,
    ) -> None:
        """Wait for a worker subprocess to exit, preserve parked rows, fence stale epochs, and dispatch next."""
        supports_leases = True
        if attempt_epoch is _AUTO_EPOCH:
            try:
                cur_l = self.execution_store.get_lease(execution_id)
            except NotImplementedError:
                cur_l = None
                supports_leases = False
            eff_epoch: int | None = cur_l.fencing_epoch if cur_l is not None else None
        else:
            eff_epoch = attempt_epoch
            if eff_epoch is None:
                try:
                    self.execution_store.get_lease(execution_id)
                except NotImplementedError:
                    supports_leases = False
        exit_code = proc.wait()
        with self._lock:
            cur_proc = self._procs.get(execution_id)
            owns_epoch = _is_current_attempt_epoch(self.execution_store, execution_id, eff_epoch)
            owns_proc = (cur_proc is proc or cur_proc is None) and owns_epoch
            if owns_proc:
                self._release_orchestrator_leases(execution_id)
        try:
            if not owns_proc:
                return
            with self._lock:
                user_cancelled = execution_id in self._cancelling
                is_shutdown = execution_id in self._shutting_down
            cur_h = self.execution_store.get(execution_id)
            if cur_h is not None and (cur_h.metadata or {}).get("cancel_requested"):
                user_cancelled = True
            if not user_cancelled and cur_h is not None and cur_h.status in PARKED_EXECUTION_STATUSES:
                # Worker parked cleanly into waiting_human or paused; leave status parked and emit no done event.
                return
            if user_cancelled:
                final_status = "cancelled"
                err: str | None = "cancelled by user"
            elif is_shutdown:
                final_status = "cancelled"
                err = "server shutting down"
            elif exit_code == 0:
                final_status = "completed"
                err = None
            else:
                final_status = "failed"
                err = f"worker exited with code {exit_code}"
            ep_kw: dict[str, Any] = {}
            if eff_epoch is not None:
                ep_kw["fencing_epoch"] = eff_epoch
            elif supports_leases:
                ep_kw["require_no_lease"] = True
            if user_cancelled:
                ep_kw["allow_from_parked"] = True
            with self._terminal_lock:
                updated, transitioned = self.execution_store.transition_status(
                    execution_id,
                    final_status,
                    finished_at=_utc_now(),
                    exit_code=exit_code,
                    error=err,
                    respect_cancel_requested=True,
                    **ep_kw,
                )
                if (
                    updated is not None
                    and updated.status in TERMINAL_EXECUTION_STATUSES
                    and (transitioned or _is_current_attempt_epoch(self.execution_store, execution_id, eff_epoch))
                ):
                    rid = _primary_done_run_id(updated)
                    _append_done_if_missing(stream_path, status=updated.status, run_id=rid, exit_code=updated.exit_code)
        finally:
            with self._lock:
                if self._procs.get(execution_id) is proc:
                    self._procs.pop(execution_id, None)
                    self._proc_epochs.pop(execution_id, None)
                    self._cancelling.discard(execution_id)
                    self._shutting_down.discard(execution_id)
            self.dispatch()

    def _terminate_proc(self, proc: Any) -> None:
        """Terminate a supervised worker handle whether backed by a local Popen pid or custom handle."""
        pid = getattr(proc, "pid", None)
        if isinstance(pid, int) and pid > 0:
            self._terminate_pid(pid)
        elif hasattr(proc, "terminate"):
            try:
                proc.terminate()
            except Exception:
                pass
        if hasattr(proc, "wait"):
            try:
                proc.wait(timeout=1.0)
            except (subprocess.TimeoutExpired, OSError, TypeError):
                pass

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

    def _cancel_local_proc(
        self, execution_id: str, cur: ExecutionHandle, proc: subprocess.Popen[bytes]
    ) -> ExecutionHandle:
        """Terminate an in-memory supervised worker subprocess and seal executions.db."""
        with self._lock:
            self._cancelling.add(execution_id)
        try:
            self._terminate_proc(proc)
            self._release_orchestrator_leases(execution_id)
            with self._terminal_lock:
                updated, _ = self.execution_store.transition_status(
                    execution_id,
                    "cancelled",
                    finished_at=_utc_now(),
                    error="cancelled by user",
                    allow_from_parked=True,
                )
                done_handle = updated or cur
                done_rid = _primary_done_run_id(done_handle)
                if done_handle.status in TERMINAL_EXECUTION_STATUSES and done_handle.event_log_path:
                    safe = _safe_execution_log_path(done_handle.event_log_path, self.allowed_log_roots())
                    if safe is not None:
                        _append_done_if_missing(safe, status=done_handle.status, run_id=done_rid)
        finally:
            with self._lock:
                self._cancelling.discard(execution_id)
        self.dispatch()
        return updated or cur

    def cancel(
        self,
        execution_id: str,  # Execution ID to cancel synchronously
    ) -> ExecutionHandle | None:  # Updated ExecutionHandle, or None when absent
        """Synchronously cancel a queued or active execution (web worker or CLI handle)."""
        return _run_coro_sync(self.cancel_execution(execution_id))

    async def cancel_execution(
        self,
        execution_id: str,  # Execution ID (exec-*) to cancel
    ) -> ExecutionHandle | None:  # Updated ExecutionHandle, or None when absent
        """Cancel any queued or running web or CLI execution atomically in ExecutionStore."""
        cur = self.execution_store.get(execution_id)
        if cur is None:
            return None
        if cur.status in TERMINAL_EXECUTION_STATUSES:
            return cur
        if cur.status == "queued":
            done_rid = _primary_done_run_id(cur)
            updated, transitioned = self.execution_store.transition_status(
                execution_id,
                "cancelled",
                expected_status="queued",
                finished_at=_utc_now(),
                error="cancelled by user",
            )
            if transitioned:
                self._release_orchestrator_leases(execution_id)
                if cur.event_log_path and (cur.metadata or {}).get("source") == "provui":
                    safe = _safe_execution_log_path(cur.event_log_path, self.allowed_log_roots())
                    if safe is not None:
                        _append_done_if_missing(safe, status="cancelled", run_id=done_rid)
                return updated or cur
            if updated is None or updated.status in TERMINAL_EXECUTION_STATUSES:
                return updated
            cur = updated
        # If dispatch() is mid-spawn for this execution, wait briefly for proc registration.
        for _ in range(40):
            with self._lock:
                in_flight = execution_id in self._spawning
            if not in_flight:
                break
            await asyncio.sleep(0.05)
        with self._lock:
            proc = self._procs.get(execution_id)
        if proc is not None:
            return await asyncio.to_thread(self._cancel_local_proc, execution_id, cur, proc)
        from provrun.docker_orchestrator import LocalDockerOrchestrator

        if (
            cur.orchestrator_name == LocalDockerOrchestrator.name
            and self.orchestrator.name != LocalDockerOrchestrator.name
        ):
            updated = await LocalDockerOrchestrator(self.execution_store).cancel(execution_id)
        else:
            updated = await self.orchestrator.cancel(execution_id)
        if (
            updated.status in TERMINAL_EXECUTION_STATUSES
            and cur.event_log_path
            and (cur.metadata or {}).get("source") == "provui"
        ):
            safe = _safe_execution_log_path(cur.event_log_path, self.allowed_log_roots())
            if safe is not None:
                done_rid = _primary_done_run_id(updated)
                _append_done_if_missing(safe, status=updated.status, run_id=done_rid)
        self.dispatch()
        return updated

    async def resume_execution(
        self,
        execution_id: str,  # Execution ID (exec-*) to resume from parked or crash-recovered state
    ) -> ExecutionHandle:  # Re-queued or freshly dispatched ExecutionHandle
        """Rotate shim token, bump attempt/epoch via Orchestrator.resume(), and dispatch queued work."""
        cur = self.execution_store.get(execution_id)
        if cur is None:
            raise ProvrunError(f"execution {execution_id!r} not found")
        from provrun.docker_orchestrator import LocalDockerOrchestrator
        from provrun.orchestrator import _safe_event_log_path, _utc_now

        if (
            cur.orchestrator_name == LocalDockerOrchestrator.name
            and self.orchestrator.name != LocalDockerOrchestrator.name
        ):
            target_orch: Orchestrator = LocalDockerOrchestrator(
                self.execution_store,
                work_dir=getattr(self.orchestrator, "work_dir", None),
                journal=getattr(self.orchestrator, "journal", None),
                worker_node_id=getattr(self.orchestrator, "worker_node_id", "local"),
            )
        else:
            target_orch = self.orchestrator
        updated = await target_orch.resume(execution_id)
        if updated.event_log_path:
            orch_roots_fn = getattr(target_orch, "storage_roots", None)
            orch_roots = tuple(orch_roots_fn()) if callable(orch_roots_fn) else ()
            if _safe_event_log_path(updated.event_log_path, allowed_roots=orch_roots) is None:
                sup_safe = _safe_execution_log_path(
                    updated.event_log_path, self.allowed_log_roots(), allow_missing=True
                )
                if sup_safe is not None:
                    lease = self.execution_store.get_lease(execution_id)
                    self.execution_store.append_event(
                        sup_safe,
                        {
                            "type": "execution_resumed",
                            "execution_id": execution_id,
                            "attempt_index": lease.attempt_index if lease is not None else 1,
                            "fencing_epoch": lease.fencing_epoch if lease is not None else 1,
                            "ts": _utc_now(),
                        },
                    )
        self.dispatch()
        return self.execution_store.get(execution_id) or updated

    def shutdown(self) -> None:
        """Stop dispatching new executions, terminate active workers, and keep parked and stale-epoch rows."""
        with self._lock:
            self._closing = True
            active = [(eid, proc, self._proc_epochs.get(eid)) for eid, proc in self._procs.items()]
            for eid, _, _ in active:
                self._shutting_down.add(eid)
        for eid, proc, proc_epoch in active:
            self._terminate_proc(proc)
            supports_leases = True
            if proc_epoch is None:
                try:
                    self.execution_store.get_lease(eid)
                except NotImplementedError:
                    supports_leases = False
            if not _is_current_attempt_epoch(self.execution_store, eid, proc_epoch):
                continue
            self._release_orchestrator_leases(eid)
            ep_kw: dict[str, Any] = {}
            if proc_epoch is not None:
                ep_kw["fencing_epoch"] = proc_epoch
            elif supports_leases:
                ep_kw["require_no_lease"] = True
            with self._terminal_lock:
                updated, transitioned = self.execution_store.transition_status(
                    eid,
                    "cancelled",
                    finished_at=_utc_now(),
                    error="server shutting down",
                    **ep_kw,
                )
                if (
                    updated is not None
                    and updated.status in TERMINAL_EXECUTION_STATUSES
                    and updated.event_log_path
                    and (transitioned or _is_current_attempt_epoch(self.execution_store, eid, proc_epoch))
                ):
                    safe = _safe_execution_log_path(updated.event_log_path, self.allowed_log_roots())
                    if safe is not None:
                        done_rid = _primary_done_run_id(updated)
                        _append_done_if_missing(safe, status=updated.status, run_id=done_rid)
