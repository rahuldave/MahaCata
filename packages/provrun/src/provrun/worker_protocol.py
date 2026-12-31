"""Worker wire contract (``provrun-worker-v1``) and live ``TraceImporter``.

Custom workflows, coded agents, and isolated container or sandbox workers share
one language-agnostic wire protocol. The host writes ``/input/_request.json``
before launch, tails ``PROVRUN_EVENTS_OUT`` NDJSON lines into ``provevi`` with
``confidence="parsed"`` through ``TraceImporter``, and validates ``/output``
artifacts after exit.
"""

from __future__ import annotations

import errno
import json
import os
import stat
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .backends.workflow import _loads_strict_json, _normalize_workflow_output, _safe_rel_path
from .errors import EXIT_CODE_PAUSED, ProvrunError, RunSettingError

if TYPE_CHECKING:  # pragma: no cover - static typing only
    from .context import RunContext
    from .durability_store import WaitRecord
    from .orchestrator import ExecutionStore

__all__ = [
    "EXIT_CODE_PAUSED",
    "MAX_WORKER_EVENTS",
    "MAX_WORKER_LINE_BYTES",
    "TraceImporter",
    "WORKER_PAUSE_EVENT_KINDS",
    "WORKER_PROTOCOL",
    "WorkerRequest",
    "collect_worker_output",
    "verify_host_pause_exit",
    "write_worker_request",
    "write_worker_resume_files",
]

WORKER_PROTOCOL = "provrun-worker-v1"
WORKER_PAUSE_EVENT_KINDS: tuple[str, ...] = ("checkpoint", "paused")
MAX_WORKER_LINE_BYTES = 2 * 1024 * 1024
MAX_WORKER_EVENTS = 10_000


@dataclass(frozen=True)
class WorkerRequest:
    """JSON payload written to ``/input/_request.json`` for isolated workers."""

    run_id: str  # Active provevi run ID
    prompt: str  # User prompt or JSON-serialized request payload
    execution_id: str | None = None  # Optional orchestration execution ID
    instructions: str = ""  # Optional system or workflow instructions
    inputs: tuple[dict[str, str], ...] = ()  # Staged input descriptors (name, agent_path, uri, sha256)
    output_schema: Mapping[str, Any] | None = None  # Optional JSON Schema enforced on /output/response.json
    session_id: str | None = None  # Optional multi-turn session identifier
    parent_run: str | None = None  # Optional parent run ID
    settings: Mapping[str, Any] = field(default_factory=dict)  # Non-secret agent/workflow settings
    metadata: Mapping[str, Any] = field(default_factory=dict)  # Non-secret run metadata
    schema: str = WORKER_PROTOCOL  # Wire protocol identifier

    def to_dict(self) -> dict[str, Any]:  # Strict JSON-serializable dictionary
        """Serialize this WorkerRequest to a JSON-compatible dictionary."""
        return {
            "schema": self.schema,
            "run_id": self.run_id,
            "execution_id": self.execution_id,
            "prompt": self.prompt,
            "instructions": self.instructions,
            "inputs": [dict(i) for i in self.inputs],
            "output_schema": dict(self.output_schema) if self.output_schema is not None else None,
            "session_id": self.session_id,
            "parent_run": self.parent_run,
            "settings": dict(self.settings),
            "metadata": dict(self.metadata),
        }


def write_worker_request(
    input_dir: Path,  # Staged read-only /input directory on the host
    request: WorkerRequest,  # Request payload to serialize as _request.json
) -> Path:  # Path to the read-only _request.json file inside input_dir
    """Write ``_request.json`` read-only inside ``input_dir`` and restore ``0o555`` permissions."""
    input_dir.mkdir(parents=True, exist_ok=True)
    req_path = input_dir / "_request.json"
    orig_mode = input_dir.stat().st_mode & 0o777
    made_writable = False
    if not (orig_mode & 0o200):
        input_dir.chmod(0o755)
        made_writable = True
    try:
        if req_path.exists():
            req_path.chmod(0o644)
        payload = json.dumps(request.to_dict(), indent=2, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
        req_path.write_text(payload, encoding="utf-8")
        req_path.chmod(0o444)
    finally:
        if made_writable or orig_mode == 0o555:
            input_dir.chmod(0o555)
    return req_path


def _write_readonly_input_json(input_dir: Path, filename: str, data: Mapping[str, Any]) -> Path:
    """Write a read-only ``0o444`` strict-JSON file inside ``input_dir`` without following symlinks."""
    if not isinstance(data, Mapping):
        raise RunSettingError(f"/input/{filename} payload must be a JSON object")
    try:
        raw_bytes = (
            json.dumps(dict(data), indent=2, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise RunSettingError(f"/input/{filename} must contain finite UTF-8 JSON: {exc}") from exc
    if input_dir.is_symlink():
        raise ProvrunError(f"/input directory must not be a symlink: {input_dir}")
    input_dir.mkdir(parents=True, exist_ok=True)
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    target = input_dir / filename
    dir_fd = os.open(str(input_dir), dir_flags)
    orig_mode: int | None = None
    made_writable = False
    try:
        orig_mode = stat.S_IMODE(os.fstat(dir_fd).st_mode)
        if not (orig_mode & 0o200):
            os.fchmod(dir_fd, orig_mode | 0o200)
            made_writable = True
        try:
            st = os.lstat(filename, dir_fd=dir_fd)
        except FileNotFoundError:
            st = None
        if st is not None:
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
                raise ProvrunError(f"/input/{filename} must be a regular file, not a symlink or special file")
            if st.st_nlink > 1:
                raise ProvrunError(f"/input/{filename} must not be a hardlink")
            os.unlink(filename, dir_fd=dir_fd)
        file_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(filename, file_flags, 0o444, dir_fd=dir_fd)
        try:
            view = memoryview(raw_bytes)
            written = 0
            while written < len(view):
                n = os.write(fd, view[written:])
                written += n
            os.fsync(fd)
            if os.name == "posix":
                os.fchmod(fd, 0o444)
        finally:
            os.close(fd)
    finally:
        try:
            if made_writable and orig_mode is not None:
                os.fchmod(dir_fd, orig_mode)
        finally:
            os.close(dir_fd)
    return target


def write_worker_resume_files(
    input_dir: Path,  # Staged read-only /input directory on the host
    *,
    checkpoint: Mapping[str, Any] | None = None,  # Optional object for /input/_checkpoint.json
    wait_response: Mapping[str, Any] | None = None,  # Optional object for /input/_wait_response.json
) -> dict[str, Path]:  # Mapping of written file names ("_checkpoint.json", "_wait_response.json") to paths
    """Stage read-only ``/input/_checkpoint.json`` and ``/input/_wait_response.json`` for resumed workers."""
    written: dict[str, Path] = {}
    if checkpoint is not None:
        written["_checkpoint.json"] = _write_readonly_input_json(input_dir, "_checkpoint.json", checkpoint)
    if wait_response is not None:
        written["_wait_response.json"] = _write_readonly_input_json(input_dir, "_wait_response.json", wait_response)
    return written


def verify_host_pause_exit(
    execution_store: ExecutionStore | None,  # Host ExecutionStore queried for an authoritative active wait
    *,
    execution_id: str | None,  # Owning execution ID for the worker or Code Mode session
    attempt_id: str | None = None,  # Optional active attempt ID that must match the active wait row
    fencing_epoch: int | None = None,  # Optional active fencing epoch that must match the active wait row
) -> WaitRecord | None:  # Verified active WaitRecord, or None when exit 75 is unverified
    """Confirm that an active host ``provrun_waits`` row authorizes a worker's exit-75 pause."""
    if execution_store is None or not isinstance(execution_id, str) or not execution_id.strip():
        return None
    active_waits = execution_store.list_waits(execution_id=execution_id.strip(), status="active")
    for wait in active_waits:
        if wait.execution_id != execution_id.strip():
            continue
        if wait.status != "active":
            continue
        if attempt_id is not None and wait.attempt_id != attempt_id:
            continue
        if fencing_epoch is not None and wait.fencing_epoch != fencing_epoch:
            continue
        return wait
    return None


class TraceImporter:
    """Incrementally imports ``provrun-worker-v1`` NDJSON outbox events into ``EvidenceRecorder``."""

    def __init__(
        self,
        ctx: RunContext,  # Active RunContext receiving imported events with confidence='parsed'
        events_path: Path,  # Path to the worker's append-only PROVRUN_EVENTS_OUT NDJSON file
        *,
        on_event: Callable[[dict[str, Any]], None] | None = None,  # Optional live callback for each valid event
    ) -> None:
        self.ctx = ctx
        self.events_path = events_path
        self.on_event = on_event
        self._byte_offset: int = 0
        self._last_seq: int = 0
        self.imported_count: int = 0
        self.usage: dict[str, int] = {}
        self.last_checkpoint: dict[str, Any] | None = None
        self.last_pause: dict[str, Any] | None = None

    def _authorize_tool(self, tool_name: str) -> None:
        """Authorize a worker-reported tool name against the run's broker and ProfilePolicy."""
        grant = self.ctx.broker.authorize_tool(self.ctx, tool_name)
        self.ctx.broker.record(self.ctx, grant, purpose="worker_step")

    def _ingest_line(self, raw_line: bytes) -> dict[str, Any]:
        """Validate one worker NDJSON line and write its parsed evidence event."""
        if len(raw_line) > MAX_WORKER_LINE_BYTES:
            raise ProvrunError(f"worker event line exceeds {MAX_WORKER_LINE_BYTES} bytes")
        if self.imported_count >= MAX_WORKER_EVENTS:
            raise ProvrunError(f"worker exceeded maximum event limit ({MAX_WORKER_EVENTS})")
        try:
            item = _loads_strict_json(raw_line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise ProvrunError(f"invalid JSON in worker event outbox: {exc}") from exc
        if not isinstance(item, dict):
            raise ProvrunError("worker event outbox line must be a JSON object")
        if item.get("schema") != WORKER_PROTOCOL:
            raise ProvrunError(f"worker event schema must be {WORKER_PROTOCOL!r}, got {item.get('schema')!r}")
        seq = item.get("seq")
        if isinstance(seq, bool) or not isinstance(seq, int) or seq <= self._last_seq:
            raise ProvrunError(f"worker event seq must be strictly increasing int > {self._last_seq}, got {seq!r}")
        kind = item.get("kind")
        if not isinstance(kind, str) or not kind.strip():
            raise ProvrunError(f"worker event kind must be a non-empty string, got {kind!r}")
        clean_kind = kind.strip()
        ts = item.get("ts")
        self._last_seq = seq
        self.imported_count += 1

        raw_usage = item.get("usage")
        if isinstance(raw_usage, Mapping):
            for k, v in raw_usage.items():
                if isinstance(k, str) and not isinstance(v, bool) and isinstance(v, int):
                    if v < 0:
                        raise ProvrunError(f"worker event usage.{k} must be non-negative, got {v!r}")
                    self.usage[k] = self.usage.get(k, 0) + v

        tool = item.get("tool")
        if clean_kind == "step_completed" and isinstance(tool, str) and tool.strip():
            clean_tool = tool.strip()
            self._authorize_tool(clean_tool)
            data: dict[str, Any] = {"tool": clean_tool, "worker_seq": seq}
            if isinstance(ts, str) and ts:
                data["worker_ts"] = ts
            payload: dict[str, Any] = {
                "args": item.get("args", {}),
                "result": item.get("result"),
            }
            if item.get("error") is not None:
                payload["error"] = item["error"]
            self.ctx.recorder.emit(
                "tool_called",
                "TraceImporter",
                data=data,
                payload=payload,
                confidence="parsed",
            )
        elif clean_kind in WORKER_PAUSE_EVENT_KINDS:
            raw_data = item.get("data")
            if raw_data is not None and not isinstance(raw_data, Mapping):
                raise ProvrunError(f"worker event {clean_kind!r} field 'data' must be a JSON object")
            meta_cp: dict[str, Any] = {"worker_kind": clean_kind, "worker_seq": seq}
            if isinstance(ts, str) and ts:
                meta_cp["worker_ts"] = ts
            if clean_kind == "checkpoint":
                self.last_checkpoint = dict(item)
            else:
                self.last_pause = dict(item)
            self.ctx.recorder.emit(
                "trace_imported",
                "TraceImporter",
                data=meta_cp,
                payload=item,
                confidence="parsed",
            )
        else:
            meta: dict[str, Any] = {"worker_kind": clean_kind, "worker_seq": seq}
            if isinstance(ts, str) and ts:
                meta["worker_ts"] = ts
            self.ctx.recorder.emit(
                "trace_imported",
                "TraceImporter",
                data=meta,
                payload=item,
                confidence="parsed",
            )

        if self.on_event is not None:
            self.on_event(item)
        return item

    def poll(
        self,
        *,
        final: bool = False,  # When True, fail if a trailing partial line remains after worker exit
    ) -> list[dict[str, Any]]:  # Newly imported event dictionaries from this poll
        """Read complete new NDJSON lines from ``events_path`` and import them into evidence."""
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        try:
            fd = os.open(self.events_path, flags)
        except FileNotFoundError:
            return []
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise ProvrunError("worker event outbox must not be a symlink") from exc
            raise ProvrunError(f"cannot open worker event outbox: {exc}") from exc
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise ProvrunError("worker event outbox must be a regular file")
        except BaseException:
            os.close(fd)
            raise
        imported: list[dict[str, Any]] = []
        with os.fdopen(fd, "rb") as fh:
            fh.seek(self._byte_offset)
            while True:
                line = fh.readline(MAX_WORKER_LINE_BYTES + 1)
                if not line:
                    break
                if len(line) > MAX_WORKER_LINE_BYTES:
                    raise ProvrunError(f"worker event line exceeds {MAX_WORKER_LINE_BYTES} bytes")
                if not line.endswith(b"\n"):
                    if final and line.strip():
                        raise ProvrunError("worker event outbox ended with an incomplete JSON line")
                    break
                self._byte_offset = fh.tell()
                stripped = line.strip()
                if not stripped:
                    continue
                imported.append(self._ingest_line(stripped))
        return imported


def collect_worker_output(
    output_dir: Path,  # Writable /output directory produced by the worker
    *,
    output_schema: Mapping[str, Any] | None = None,  # Optional JSON Schema validated against response.json
) -> tuple[str, Any]:  # (response_text, parsed_json_or_None)
    """Read, ``O_NOFOLLOW``-check, and schema-validate worker artifacts in ``output_dir``."""
    import stat

    from .outputs import _read_fd_bytes, open_regular_file_nofollow, write_regular_file_nofollow

    try:
        root_st = os.lstat(output_dir)
    except OSError as exc:
        raise ProvrunError(f"/output directory is not accessible: {exc}") from exc
    if stat.S_ISLNK(root_st.st_mode) or not stat.S_ISDIR(root_st.st_mode):
        raise ProvrunError(f"/output must be a plain directory, not a symlink or special file: {output_dir}")
    root_resolved = output_dir.resolve()

    def _fail_walk_error(err: OSError) -> None:
        """Raise ProvrunError when an ``/output`` subdirectory cannot be walked."""
        raise ProvrunError(f"unreadable directory in /output: {err.filename or output_dir}: {err}") from err

    # Reject symlinks, hardlinks, special files, unreadable dirs, and path escapes anywhere under output_dir.
    for dirpath, dirnames, filenames in os.walk(output_dir, followlinks=False, onerror=_fail_walk_error):
        cur = Path(dirpath)
        for name in dirnames:
            entry = cur / name
            st = os.lstat(entry)
            if stat.S_ISLNK(st.st_mode):
                raise ProvrunError(f"worker created disallowed symlink in /output: {name!r}")
            if not stat.S_ISDIR(st.st_mode):
                raise ProvrunError(f"worker created disallowed special file in /output: {name!r}")
            if not entry.resolve().is_relative_to(root_resolved):
                raise ProvrunError(f"worker path escapes /output: {name!r}")
        for name in filenames:
            entry = cur / name
            st = os.lstat(entry)
            if stat.S_ISLNK(st.st_mode):
                raise ProvrunError(f"worker created disallowed symlink in /output: {name!r}")
            if not stat.S_ISREG(st.st_mode):
                raise ProvrunError(f"worker created disallowed special file in /output: {name!r}")
            if st.st_nlink != 1:
                raise ProvrunError(f"worker created disallowed hardlink in /output: {name!r}")
            if not entry.resolve().is_relative_to(root_resolved):
                raise ProvrunError(f"worker path escapes /output: {name!r}")

    resp_json_path = _safe_rel_path(output_dir, "response.json", label="output")
    resp_txt_path = _safe_rel_path(output_dir, "response.txt", label="output")

    def _read_optional_output(path: Path) -> bytes | None:
        """Read an optional regular file from ``/output`` without following symlinks."""
        try:
            os.lstat(path)
        except FileNotFoundError:
            return None
        try:
            fd, _ = open_regular_file_nofollow(path, root_resolved, label="output")
        except ValueError as exc:
            raise ProvrunError(str(exc)) from exc
        try:
            return _read_fd_bytes(fd)
        finally:
            os.close(fd)

    raw_json_bytes = _read_optional_output(resp_json_path)
    raw_txt_bytes = _read_optional_output(resp_txt_path)
    has_json = raw_json_bytes is not None
    has_txt = raw_txt_bytes is not None
    if not has_json and not has_txt:
        raise ProvrunError("worker exited without writing /output/response.json or /output/response.txt")

    parsed_json: Any = None
    if raw_json_bytes is not None:
        try:
            raw_json = raw_json_bytes.decode("utf-8")
            parsed_json = _loads_strict_json(raw_json)
        except (UnicodeDecodeError, ValueError) as exc:
            raise ProvrunError(f"invalid strict JSON in /output/response.json: {exc}") from exc
        json.dumps(parsed_json, allow_nan=False)

    try:
        text_val = raw_txt_bytes.decode("utf-8") if raw_txt_bytes is not None else ""
    except UnicodeDecodeError as exc:
        raise ProvrunError(f"invalid UTF-8 in /output/response.txt: {exc}") from exc
    if output_schema is not None:
        import jsonschema

        candidate = parsed_json if has_json else _loads_strict_json(text_val)
        jsonschema.validate(instance=candidate, schema=output_schema)
        json.dumps(candidate, allow_nan=False)
        parsed_json = candidate
        if not has_json:
            derived_json = (
                json.dumps(parsed_json, indent=2, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
            ).encode("utf-8")
            try:
                write_regular_file_nofollow(resp_json_path, derived_json, root=root_resolved, label="output")
            except (OSError, ValueError) as exc:
                raise ProvrunError(f"cannot write /output/response.json safely: {exc}") from exc
            has_json = True

    if not has_txt and has_json:
        if isinstance(parsed_json, (dict, list, str)):
            text_val = _normalize_workflow_output(parsed_json).text
        else:
            text_val = json.dumps(parsed_json, ensure_ascii=False, allow_nan=False)
        try:
            write_regular_file_nofollow(resp_txt_path, text_val.encode("utf-8"), root=root_resolved, label="output")
        except (OSError, ValueError) as exc:
            raise ProvrunError(f"cannot write /output/response.txt safely: {exc}") from exc

    return text_val, parsed_json
