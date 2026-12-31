"""ContextVar-scoped durable effect interpreter for workflow steps and human waits.

The ``EffectInterpreter`` routes keyed workflow steps through ``provrun_effects`` and
explicit ``human_ask()`` calls through ``provrun_waits``. It supports three execution
modes:

- ``live`` runs and records new effects.
- ``recovery`` replays finished effects and runs unfinished ones.
- ``historical_replay`` replays recorded results only and raises ``RunSettingError`` on
  any unrecorded external effect or new human wait.

The interpreter stores cached effect results as ``0o600``
``effect://<effect_key>.<response_sha256>.json`` blobs in a host-only ``0o700``
folder. Before replay, it opens each blob with ``O_NOFOLLOW`` and checks
``response_sha256``. This module does not import ``pydantic`` at load time, so
importing ``provrun`` loads no third-party telemetry plugins before ``provrun.telemetry``
enforces policy.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import re
import stat
import threading
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from provevi.events import canonical as _canonical
from provevi.events import sha256_bytes

from .durability_store import (
    EFFECT_SEMANTICS,
    EffectRecord,
    WaitRecord,
    flush_journal_outbox,
)
from .errors import ExecutionFencedError, ProvrunError, RunPausedSignal, RunSettingError, UnsafeEffectAmbiguousError

if TYPE_CHECKING:  # pragma: no cover - static typing only
    from provevi.profiles import ProfilePolicy

    from .context import RunContext
    from .journal import JournalBackend
    from .orchestrator import ExecutionStore

__all__ = [
    "EFFECT_MODES",
    "MAX_EFFECT_DEPTH",
    "MAX_EFFECT_KEY_LEN",
    "MAX_EFFECT_RESULT_BYTES",
    "MAX_WAIT_CONTEXT_BYTES",
    "MAX_WAIT_PROMPT_BYTES",
    "WORKFLOW_WAIT_KINDS",
    "EffectInterpreter",
    "EffectRequest",
    "compute_effect_key",
    "compute_request_sha256",
    "current_effect_interpreter",
    "use_effect_interpreter",
]

#: Allowed execution modes for ``EffectInterpreter``.
EFFECT_MODES: tuple[str, ...] = ("live", "recovery", "historical_replay")
#: Allowed ``kind`` values for explicit ``WorkflowContext.human_ask()`` waits.
WORKFLOW_WAIT_KINDS: tuple[str, ...] = ("approval", "clarification", "artifact_review", "form")
#: Maximum character length accepted for a caller-supplied workflow step effect key.
MAX_EFFECT_KEY_LEN: int = 256
#: Maximum UTF-8 byte size accepted for a cached workflow effect result blob (10 MiB).
MAX_EFFECT_RESULT_BYTES: int = 10 * 1024 * 1024
#: Maximum JSON nesting depth accepted for workflow effect arguments and results.
MAX_EFFECT_DEPTH: int = 32
#: Maximum bit length accepted for integers inside workflow effect arguments, results, and wait contexts.
_MAX_INT_BITS: int = 1024
#: Maximum UTF-8 byte size accepted for a ``human_ask`` prompt string (32 KiB).
MAX_WAIT_PROMPT_BYTES: int = 32 * 1024
#: Maximum UTF-8 byte size accepted for a ``human_ask`` context mapping (256 KiB).
MAX_WAIT_CONTEXT_BYTES: int = 256 * 1024
#: Default wait deadline in seconds when neither caller nor profile sets one (24 hours).
_DEFAULT_DEADLINE_SECONDS: int = 86400
#: Maximum wait deadline in seconds accepted in ``human_ask`` (10 years).
_MAX_DEADLINE_SECONDS: int = 315_360_000

_EXEC_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_WAIT_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}\Z")

_LOG = logging.getLogger(__name__)
_CURRENT_INTERPRETER: ContextVar[EffectInterpreter | None] = ContextVar("provrun_effect_interpreter", default=None)


def _reject_nonfinite(constant: str) -> Any:
    """Reject non-standard JSON constants (NaN, Infinity) during strict JSON parsing."""
    raise ValueError(f"non-standard JSON constant {constant!r} is not allowed")


def _loads_strict_json(text: str, *, label: str) -> Any:
    """Parse strict RFC 8259 JSON text and wrap parse failures as ``RunSettingError``."""
    try:
        return json.loads(text, parse_constant=_reject_nonfinite)
    except (ValueError, RecursionError) as exc:
        raise RunSettingError(f"invalid JSON in {label}: {exc}") from exc


def _validate_strict_json(value: Any, *, max_depth: int, label: str, depth: int = 0) -> Any:
    """Validate finite UTF-8 JSON values within ``max_depth`` and ``_MAX_INT_BITS`` and return a fresh copy."""
    if depth > max_depth:
        raise RunSettingError(f"{label} exceeds maximum nesting depth {max_depth}")
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise RunSettingError(f"{label} strings must be valid UTF-8: {exc}") from exc
        return value
    if isinstance(value, int):
        if value.bit_length() > _MAX_INT_BITS:
            raise RunSettingError(f"{label} integer exceeds maximum magnitude ({_MAX_INT_BITS} bits)")
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise RunSettingError(f"{label} must contain only finite JSON numbers")
        return value
    if isinstance(value, list):
        return [_validate_strict_json(item, max_depth=max_depth, label=label, depth=depth + 1) for item in value]
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise RunSettingError(f"{label} mapping keys must be strings, got {type(k).__name__}")
            try:
                k.encode("utf-8")
            except UnicodeEncodeError as exc:
                raise RunSettingError(f"{label} mapping keys must be valid UTF-8: {exc}") from exc
            out[k] = _validate_strict_json(v, max_depth=max_depth, label=label, depth=depth + 1)
        return out
    raise RunSettingError(f"{label} contains non-JSON value of type {type(value).__name__}")


def _encode_canonical_utf8(value: Any, *, label: str) -> bytes:
    """Encode a validated JSON value as canonical UTF-8 bytes."""
    try:
        return _canonical(value).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:  # pragma: no cover - guarded by _validate_strict_json
        raise RunSettingError(f"{label} cannot be encoded as canonical UTF-8 JSON: {exc}") from exc


def _utc_after_seconds(seconds: int) -> str:
    """Return a fixed-width UTC ISO-8601 timestamp ``seconds`` from now."""
    dt = datetime.now(timezone.utc) + timedelta(seconds=seconds)
    return (
        f"{dt.year:04d}-{dt.month:02d}-{dt.day:02d}T{dt.hour:02d}:{dt.minute:02d}:{dt.second:02d}.{dt.microsecond:06d}Z"
    )


def compute_effect_key(
    execution_id: str,  # Owning execution ID (must not contain ':')
    key: str,  # Caller-supplied deterministic step key within the execution
) -> str:  # 64-character lowercase SHA-256 hex digest
    """Compute the injective ``provrun_effects.effect_key`` for ``(execution_id, key)``."""
    if not isinstance(execution_id, str) or not _EXEC_ID_RE.fullmatch(execution_id):
        raise RunSettingError(f"invalid execution_id {execution_id!r} for effect key")
    if not isinstance(key, str) or not key.strip():
        raise RunSettingError("effect key must be a non-empty string")
    clean = key.strip()
    if len(clean) > MAX_EFFECT_KEY_LEN:
        raise RunSettingError(f"effect key length {len(clean)} exceeds limit {MAX_EFFECT_KEY_LEN}")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in clean):
        raise RunSettingError("effect key must not contain control or NUL characters")
    try:
        raw = f"{execution_id}:{clean}".encode("utf-8")
    except UnicodeEncodeError as exc:
        raise RunSettingError(f"effect key must be valid UTF-8: {exc}") from exc
    return sha256_bytes(raw)


def compute_request_sha256(
    args: Mapping[str, Any],  # JSON-serializable step arguments mapping
) -> str:  # 64-character lowercase SHA-256 hex digest
    """Validate finite JSON step arguments and return their canonical SHA-256 hex digest."""
    if not isinstance(args, Mapping):
        raise RunSettingError(f"effect args must be a mapping, got {type(args).__name__}")
    clean = _validate_strict_json(args, max_depth=MAX_EFFECT_DEPTH, label="effect args")
    return sha256_bytes(_encode_canonical_utf8(clean, label="effect args"))


@dataclass(frozen=True)
class EffectRequest:
    """Typed description of one durable keyed workflow step effect."""

    tool_name: str  # Logical tool or workflow step name
    key: str  # Caller-supplied deterministic effect key within the execution
    args: Mapping[str, Any]  # Finite JSON argument mapping hashed into request_sha256
    semantics: str = "idempotent_with_key"  # Delivery semantics from EFFECT_SEMANTICS
    server_uri: str = "workflow://local"  # Logical namespace stored on provrun_effects.server_uri


def current_effect_interpreter() -> EffectInterpreter | None:  # Active EffectInterpreter or None
    """Return the active ``ContextVar``-scoped ``EffectInterpreter``, or ``None``."""
    return _CURRENT_INTERPRETER.get()


@contextlib.contextmanager
def use_effect_interpreter(
    interpreter: EffectInterpreter | None,  # EffectInterpreter to bind for the duration of the block
) -> Iterator[EffectInterpreter | None]:  # Yields the bound interpreter
    """Bind ``interpreter`` as the active ``ContextVar``-scoped ``EffectInterpreter``."""
    token = _CURRENT_INTERPRETER.set(interpreter)
    try:
        yield interpreter
    finally:
        _CURRENT_INTERPRETER.reset(token)


class EffectInterpreter:
    """Durable interpreter for keyed workflow steps and explicit ``human_ask()`` waits.

    It enforces epoch-fenced ``provrun_effects`` deduplication and fails closed on
    ``unsafe_to_retry`` ambiguities or mismatched step metadata and argument digests.
    On replay, it checks cached blobs with ``O_NOFOLLOW`` and keeps
    ``historical_replay`` read-only.
    """

    def __init__(
        self,
        *,
        execution_id: str,  # Owning execution ID in provrun_executions
        attempt_id: str,  # Current attempt identifier (for example "attempt-1")
        fencing_epoch: int,  # Active worker lease fencing epoch
        store: ExecutionStore,  # ExecutionStore providing provrun_effects and provrun_waits CRUD
        blob_root: str | Path,  # Host-only 0o700 directory for cached effect response blobs
        mode: str = "live",  # Execution mode: "live", "recovery", or "historical_replay"
        run_id: str = "",  # Optional default provevi run_id used when ctx is omitted in human_ask
        requested_by_principal_id: str = "system:workflow",  # Submitting principal ID for opened waits
        requested_by_actor: str = "workflow",  # Submitting actor label for opened waits
        profile_policy: ProfilePolicy | None = None,  # Optional compiled ProfilePolicy enforcing HITL floors
        journal: JournalBackend | None = None,  # Optional JournalBackend for flushing wait outbox rows
    ) -> None:
        if not isinstance(execution_id, str) or not _EXEC_ID_RE.fullmatch(execution_id):
            raise RunSettingError(f"invalid execution_id {execution_id!r}")
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise RunSettingError("attempt_id must be a non-empty string")
        if isinstance(fencing_epoch, bool) or not isinstance(fencing_epoch, int) or fencing_epoch < 1:
            raise RunSettingError(f"fencing_epoch must be a positive integer, got {fencing_epoch!r}")
        if mode not in EFFECT_MODES:
            raise RunSettingError(f"effect interpreter mode must be one of {EFFECT_MODES}, got {mode!r}")
        if not isinstance(requested_by_principal_id, str) or not requested_by_principal_id.strip():
            raise RunSettingError("requested_by_principal_id must be a non-empty string")
        if not isinstance(requested_by_actor, str) or not requested_by_actor.strip():
            raise RunSettingError("requested_by_actor must be a non-empty string")
        self.execution_id = execution_id
        self.attempt_id = attempt_id.strip()
        self.fencing_epoch = fencing_epoch
        self.store = store
        self.blob_root = Path(blob_root)
        self.mode = mode
        self.run_id = run_id.strip() if isinstance(run_id, str) else ""
        self.requested_by_principal_id = requested_by_principal_id.strip()
        self.requested_by_actor = requested_by_actor.strip()
        self.profile_policy = profile_policy
        self.journal = journal
        self._seq_lock = threading.Lock()
        self._step_seq = 0
        self._auto_wait_seq = 0

    def _next_step_seq(self) -> int:
        """Return the next monotonic step sequence number for wait recording."""
        with self._seq_lock:
            self._step_seq += 1
            return self._step_seq

    def _next_wait_seq(self) -> int:
        """Return the next deterministic auto-generated wait sequence number."""
        with self._seq_lock:
            self._auto_wait_seq += 1
            return self._auto_wait_seq

    def _open_blob_dir_fd(self, *, create: bool) -> int:
        """Open ``self.blob_root`` with ``O_DIRECTORY | O_NOFOLLOW``, enforcing owner-only ``0o700`` permissions."""
        if self.blob_root.is_symlink():
            raise RunSettingError(f"effect blob_root {self.blob_root} must not be a symlink")
        created = False
        if create and not self.blob_root.exists():
            try:
                self.blob_root.parent.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                raise RunSettingError(f"cannot create effect blob_root {self.blob_root}: {exc}") from exc
            try:
                os.mkdir(self.blob_root, 0o700)
                created = True
            except FileExistsError:  # pragma: no cover - benign race with concurrent creator
                pass
            except OSError as exc:  # pragma: no cover - parent validated above; defensive OS error guard
                raise RunSettingError(f"cannot create effect blob_root {self.blob_root}: {exc}") from exc
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
        try:
            dir_fd = os.open(str(self.blob_root), flags)
        except OSError as exc:
            raise RunSettingError(f"cannot open effect blob_root {self.blob_root}: {exc}") from exc
        try:
            st = os.fstat(dir_fd)
            if not stat.S_ISDIR(st.st_mode):  # pragma: no cover - guarded by O_DIRECTORY on POSIX
                raise RunSettingError(f"effect blob_root {self.blob_root} is not a directory")
            if os.name == "posix":
                if created:
                    os.fchmod(dir_fd, 0o700)
                    st = os.fstat(dir_fd)
                if st.st_uid != os.getuid():  # pragma: no cover - requires multi-user test host
                    raise RunSettingError(f"effect blob_root {self.blob_root} must be owned by current user")
                if stat.S_IMODE(st.st_mode) & 0o077:
                    raise RunSettingError(
                        f"effect blob_root {self.blob_root} must be owner-only (0o700), "
                        f"got mode {oct(stat.S_IMODE(st.st_mode))}"
                    )
        except BaseException:
            os.close(dir_fd)
            raise
        return dir_fd

    def _write_effect_blob(self, effect_key: str, clean_res: Any) -> tuple[str, str]:
        """Atomically write a validated result with ``O_NOFOLLOW`` and return ``(response_uri, response_sha256)``."""
        raw_bytes = _encode_canonical_utf8(clean_res, label="effect result")
        if len(raw_bytes) > MAX_EFFECT_RESULT_BYTES:
            raise RunSettingError(f"effect result size {len(raw_bytes)} bytes exceeds limit {MAX_EFFECT_RESULT_BYTES}")
        digest = sha256_bytes(raw_bytes)
        filename = f"{effect_key}.{digest}.json"
        tmp_name = f".eff-{effect_key[:12]}-{uuid.uuid4().hex[:8]}.tmp"
        dir_fd = self._open_blob_dir_fd(create=True)
        try:
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
            tmp_fd = os.open(tmp_name, flags, 0o600, dir_fd=dir_fd)
            try:
                view = memoryview(raw_bytes)
                written = 0
                while written < len(raw_bytes):
                    n = os.write(tmp_fd, view[written:])
                    written += n
                os.fsync(tmp_fd)
            except BaseException:  # pragma: no cover - disk write failure cleanup
                os.close(tmp_fd)
                with contextlib.suppress(OSError):
                    os.unlink(tmp_name, dir_fd=dir_fd)
                raise
            os.close(tmp_fd)
            os.replace(tmp_name, filename, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
        return f"effect://{filename}", digest

    def _read_effect_blob(self, effect_key: str, response_uri: str | None, expected_sha256: str | None) -> Any:
        """Read a cached effect blob with ``O_NOFOLLOW``, verify its SHA-256 digest, and return strict JSON."""
        if not isinstance(expected_sha256, str) or not _HEX64_RE.fullmatch(expected_sha256):
            raise RunSettingError(f"effect {effect_key!r} is missing a valid response_sha256 digest")
        filename = f"{effect_key}.{expected_sha256}.json"
        expected_uri = f"effect://{filename}"
        if response_uri != expected_uri:
            raise RunSettingError(
                f"effect {effect_key!r} has unexpected response_uri {response_uri!r}; expected {expected_uri!r}"
            )
        dir_fd = self._open_blob_dir_fd(create=False)
        try:
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
            try:
                leaf_fd = os.open(filename, flags, dir_fd=dir_fd)
            except OSError as exc:
                raise RunSettingError(f"cannot open cached effect blob {filename!r}: {exc}") from exc
            try:
                st = os.fstat(leaf_fd)
                if not stat.S_ISREG(st.st_mode):
                    raise RunSettingError(f"cached effect blob {filename!r} must be a regular file")
                if st.st_nlink > 1:
                    raise RunSettingError(f"cached effect blob {filename!r} must not be a hardlink")
                if st.st_size > MAX_EFFECT_RESULT_BYTES:
                    raise RunSettingError(
                        f"cached effect blob {filename!r} size {st.st_size} exceeds limit {MAX_EFFECT_RESULT_BYTES}"
                    )
                chunks: list[bytes] = []
                total = 0
                while True:
                    chunk = os.read(leaf_fd, 65536)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > MAX_EFFECT_RESULT_BYTES:  # pragma: no cover - defensive guard if file grows after fstat
                        raise RunSettingError(
                            f"cached effect blob {filename!r} exceeds limit {MAX_EFFECT_RESULT_BYTES}"
                        )
                    chunks.append(chunk)
                raw_bytes = b"".join(chunks)
            finally:
                os.close(leaf_fd)
        finally:
            os.close(dir_fd)

        actual_sha = sha256_bytes(raw_bytes)
        if actual_sha != expected_sha256:
            raise ProvrunError(
                f"cached effect blob {filename!r} digest mismatch: expected {expected_sha256}, got {actual_sha}"
            )
        try:
            text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise RunSettingError(f"cached effect blob {filename!r} is not valid UTF-8: {exc}") from exc
        parsed = _loads_strict_json(text, label=f"effect blob {filename}")
        return _validate_strict_json(parsed, max_depth=MAX_EFFECT_DEPTH, label=f"effect blob {filename}")

    def _emit_unsafe_ambiguous(
        self,
        ctx: RunContext | None,
        *,
        effect_key: str,
        tool_name: str,
        semantics: str,
        status: str,
    ) -> None:
        """Emit an ``unsafe_effect_ambiguous`` evidence event when ``ctx`` is available."""
        if ctx is None:
            return
        ctx.recorder.emit(
            "unsafe_effect_ambiguous",
            "EffectInterpreter",
            data={
                "effect_key": effect_key,
                "tool": tool_name,
                "semantics": semantics,
                "status": status,
                "fencing_epoch": self.fencing_epoch,
            },
        )

    def _preflight_step(
        self,
        tool_name: str,
        args: Mapping[str, Any],
        *,
        key: str,
        semantics: str,
        server_uri: str,
        ctx: RunContext | None,
    ) -> tuple[str, str, bool, Any]:
        """Validate step inputs, inspect ``provrun_effects``, and return ``(effect_key, req_sha, hit, value)``."""
        if not isinstance(tool_name, str) or not tool_name.strip():
            raise RunSettingError("workflow step name must be a non-empty string")
        clean_tool = tool_name.strip()
        if semantics not in EFFECT_SEMANTICS:
            raise RunSettingError(f"invalid effect semantics {semantics!r}; expected one of {EFFECT_SEMANTICS}")
        if not isinstance(server_uri, str) or not server_uri.strip():
            raise RunSettingError("server_uri must be a non-empty string")
        clean_server = server_uri.strip()
        effect_key = compute_effect_key(self.execution_id, key)
        request_sha256 = compute_request_sha256(args)

        if self.mode == "historical_replay":
            existing = self.store.get_effect(effect_key)
            claimed = False
        else:
            if self.blob_root.is_symlink() or self.blob_root.exists():
                os.close(self._open_blob_dir_fd(create=False))
            else:
                peek = self.store.get_effect(effect_key)
                if peek is None or (
                    peek.execution_id == self.execution_id
                    and (peek.status == "planned" or (peek.status == "failed" and peek.semantics != "unsafe_to_retry"))
                ):
                    os.close(self._open_blob_dir_fd(create=True))
            start_rec = EffectRecord(
                effect_key=effect_key,
                execution_id=self.execution_id,
                attempt_id=self.attempt_id,
                fencing_epoch=self.fencing_epoch,
                server_uri=clean_server,
                tool_name=clean_tool,
                semantics=semantics,
                status="started",
                request_sha256=request_sha256,
            )
            existing, claimed = self.store.claim_effect_start(start_rec)

        if claimed:
            return effect_key, request_sha256, False, None

        if existing is not None:
            if existing.execution_id != self.execution_id:
                raise ExecutionFencedError(
                    f"effect key {effect_key!r} belongs to execution {existing.execution_id!r}, "
                    f"not {self.execution_id!r}"
                )
            if existing.status == "ambiguous" or (
                existing.status in ("started", "failed") and existing.semantics == "unsafe_to_retry"
            ):
                self._emit_unsafe_ambiguous(
                    ctx,
                    effect_key=effect_key,
                    tool_name=clean_tool,
                    semantics=existing.semantics,
                    status=existing.status,
                )
                raise UnsafeEffectAmbiguousError(
                    f"effect {key!r} ({clean_tool}) has status {existing.status!r} with semantics "
                    f"{existing.semantics!r} and cannot be retried automatically",
                    effect_key=effect_key,
                    tool_name=clean_tool,
                    status=existing.status,
                )
            if existing.semantics != semantics:
                if existing.semantics == "unsafe_to_retry":
                    raise RunSettingError(
                        f"effect key {key!r} cannot downgrade semantics from 'unsafe_to_retry' to {semantics!r}"
                    )
                raise RunSettingError(
                    f"effect key {key!r} was recorded with semantics {existing.semantics!r}, not {semantics!r}"
                )
            if existing.server_uri != clean_server:
                raise RunSettingError(
                    f"effect key {key!r} was recorded for server_uri {existing.server_uri!r}, not {clean_server!r}"
                )
            if existing.tool_name != clean_tool or existing.request_sha256 != request_sha256:
                raise RunSettingError(f"effect key {key!r} is already recorded for a different tool or argument digest")
            if existing.status == "completed":
                cached = self._read_effect_blob(effect_key, existing.response_uri, existing.response_sha256)
                return effect_key, request_sha256, True, cached
            if self.mode == "historical_replay":
                raise RunSettingError(f"historical_replay forbids executing unrecorded effect {key!r} ({clean_tool})")
            if existing.status == "started":
                raise ExecutionFencedError(
                    f"effect {key!r} ({clean_tool}) is already in flight (status='started') and cannot double-execute"
                )
            raise ExecutionFencedError(
                f"effect {key!r} ({clean_tool}) cannot be claimed from status {existing.status!r} "
                f"(grant or attempt conflict)"
            )

        raise RunSettingError(f"historical_replay forbids executing unrecorded effect {key!r} ({clean_tool})")

    def _finish_step_failure(
        self,
        *,
        effect_key: str,
        tool_name: str,
        semantics: str,
        server_uri: str,
        request_sha256: str,
        ctx: RunContext | None,
    ) -> None:
        """Transition a failed in-flight effect to ``ambiguous`` (for ``unsafe_to_retry``) or ``failed``."""
        new_status = "ambiguous" if semantics == "unsafe_to_retry" else "failed"
        try:
            self.store.upsert_effect(
                EffectRecord(
                    effect_key=effect_key,
                    execution_id=self.execution_id,
                    attempt_id=self.attempt_id,
                    fencing_epoch=self.fencing_epoch,
                    server_uri=server_uri.strip(),
                    tool_name=tool_name.strip(),
                    semantics=semantics,
                    status=new_status,
                    request_sha256=request_sha256,
                )
            )
        except ExecutionFencedError:
            pass
        if new_status == "ambiguous":
            self._emit_unsafe_ambiguous(
                ctx,
                effect_key=effect_key,
                tool_name=tool_name.strip(),
                semantics=semantics,
                status=new_status,
            )

    def _commit_step_success(
        self,
        *,
        effect_key: str,
        tool_name: str,
        semantics: str,
        server_uri: str,
        request_sha256: str,
        result: Any,
        ctx: RunContext | None,
    ) -> Any:
        """Validate, write the result blob, commit ``status='completed'``, and return the cloned result."""
        try:
            clean_res = _validate_strict_json(result, max_depth=MAX_EFFECT_DEPTH, label="effect result")
            response_uri, response_sha256 = self._write_effect_blob(effect_key, clean_res)
        except BaseException:
            self._finish_step_failure(
                effect_key=effect_key,
                tool_name=tool_name,
                semantics=semantics,
                server_uri=server_uri,
                request_sha256=request_sha256,
                ctx=ctx,
            )
            raise
        self.store.upsert_effect(
            EffectRecord(
                effect_key=effect_key,
                execution_id=self.execution_id,
                attempt_id=self.attempt_id,
                fencing_epoch=self.fencing_epoch,
                server_uri=server_uri.strip(),
                tool_name=tool_name.strip(),
                semantics=semantics,
                status="completed",
                request_sha256=request_sha256,
                response_sha256=response_sha256,
                response_uri=response_uri,
            )
        )
        return clean_res

    def run_step(
        self,
        tool_name: str,  # Logical step or tool name
        args: Mapping[str, Any],  # Finite JSON step input arguments
        fn: Callable[[], Any],  # Synchronous zero-arg callable producing a JSON-serializable result
        *,
        key: str,  # Stable caller-supplied effect key within this execution
        semantics: str = "idempotent_with_key",  # Effect delivery semantics from EFFECT_SEMANTICS
        server_uri: str = "workflow://local",  # Logical server URI stored on provrun_effects
        ctx: RunContext | None = None,  # Optional RunContext for emitting unsafe_effect_ambiguous
    ) -> tuple[Any, bool]:  # (result, replayed)
        """Execute or replay one synchronous keyed workflow step."""
        effect_key, request_sha256, hit, cached = self._preflight_step(
            tool_name, args, key=key, semantics=semantics, server_uri=server_uri, ctx=ctx
        )
        if hit:
            return cached, True
        try:
            result = fn()
        except BaseException:
            self._finish_step_failure(
                effect_key=effect_key,
                tool_name=tool_name,
                semantics=semantics,
                server_uri=server_uri,
                request_sha256=request_sha256,
                ctx=ctx,
            )
            raise
        clean_res = self._commit_step_success(
            effect_key=effect_key,
            tool_name=tool_name,
            semantics=semantics,
            server_uri=server_uri,
            request_sha256=request_sha256,
            result=result,
            ctx=ctx,
        )
        return clean_res, False

    async def run_async_step(
        self,
        tool_name: str,  # Logical step or tool name
        args: Mapping[str, Any],  # Finite JSON step input arguments
        coro_fn: Callable[[], Awaitable[Any]],  # Async zero-arg callable producing a JSON-serializable result
        *,
        key: str,  # Stable caller-supplied effect key within this execution
        semantics: str = "idempotent_with_key",  # Effect delivery semantics from EFFECT_SEMANTICS
        server_uri: str = "workflow://local",  # Logical server URI stored on provrun_effects
        ctx: RunContext | None = None,  # Optional RunContext for emitting unsafe_effect_ambiguous
    ) -> tuple[Any, bool]:  # (result, replayed)
        """Execute or replay one asynchronous keyed workflow step."""
        effect_key, request_sha256, hit, cached = self._preflight_step(
            tool_name, args, key=key, semantics=semantics, server_uri=server_uri, ctx=ctx
        )
        if hit:
            return cached, True
        try:
            result = await coro_fn()
        except BaseException:
            self._finish_step_failure(
                effect_key=effect_key,
                tool_name=tool_name,
                semantics=semantics,
                server_uri=server_uri,
                request_sha256=request_sha256,
                ctx=ctx,
            )
            raise
        clean_res = self._commit_step_success(
            effect_key=effect_key,
            tool_name=tool_name,
            semantics=semantics,
            server_uri=server_uri,
            request_sha256=request_sha256,
            result=result,
            ctx=ctx,
        )
        return clean_res, False

    def human_ask(
        self,
        prompt: str,  # Prompt text shown to the human reviewer
        *,
        schema: Any = None,  # Pydantic BaseModel subclass or Draft 2020-12 JSON Schema mapping
        ui_doc: str | None = None,  # Optional constrained Markdown ui_doc layout
        kind: str = "form",  # Wait kind: "approval", "clarification", "artifact_review", or "form"
        wait_key: str | None = None,  # Optional deterministic key (stored host-prefixed as "workflow:<key>")
        context: Mapping[str, Any] | None = None,  # Optional structured JSON context for <Table> rendering
        deadline_seconds: int | None = None,  # Optional positive wait deadline in seconds
        required_roles: Sequence[str] | None = None,  # Optional reviewer roles authorized to resolve this wait
        forbid_self_approval: bool | None = None,  # Optional override (cannot weaken profile_policy floor)
        ctx: RunContext | None = None,  # Optional RunContext for run_id and HITL evidence events
        profile_policy: ProfilePolicy | None = None,  # Optional per-call policy combined monotonically
    ) -> Any:  # Validated JSON human response value on replay; raises RunPausedSignal when newly opened
        """Replay a resolved human wait or open a durable ``provrun_waits`` row and pause the run.

        Applies ``human_in_loop`` policy floors (``default_deadline_seconds`` and
        ``forbid_self_approval=True``) even when ``human_in_loop.enabled`` is ``False``.
        On replay, it checks ``kind``, the schema digest, ``prompt_text``,
        ``required_roles``, and ``forbid_self_approval``.
        """
        # Lazy imports keep pydantic/logfire out of module load until human_ask() actually runs.
        from .hitl import ApprovalResponse, QuestionResponse, validate_wait_response, validate_wait_schema
        from .ui_doc import compile_ui_doc, serialize_ui_doc_ast

        if not isinstance(prompt, str) or not prompt.strip():
            raise RunSettingError("human_ask prompt must be a non-empty string")
        if "\x00" in prompt:
            raise RunSettingError("human_ask prompt must not contain NUL bytes")
        try:
            prompt_bytes = prompt.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise RunSettingError(f"human_ask prompt must be valid UTF-8: {exc}") from exc
        if len(prompt_bytes) > MAX_WAIT_PROMPT_BYTES:
            raise RunSettingError(
                f"human_ask prompt size {len(prompt_bytes)} bytes exceeds limit {MAX_WAIT_PROMPT_BYTES}"
            )

        if kind not in WORKFLOW_WAIT_KINDS:
            raise RunSettingError(f"human_ask kind must be one of {WORKFLOW_WAIT_KINDS}, got {kind!r}")

        eff_schema = schema
        if eff_schema is None:
            if kind == "approval":
                eff_schema = ApprovalResponse
            elif kind == "clarification":
                eff_schema = QuestionResponse
            else:
                raise RunSettingError(f"human_ask(kind={kind!r}) requires an explicit schema")

        schema_dict, schema_sha256 = validate_wait_schema(eff_schema)
        schema_json = _canonical(schema_dict)

        ui_doc_ast = compile_ui_doc(ui_doc, schema=schema_dict)
        ui_doc_ast_json = serialize_ui_doc_ast(ui_doc_ast)

        if context is None:
            context_json = "{}"
        else:
            if not isinstance(context, Mapping):
                raise RunSettingError(f"human_ask context must be a mapping, got {type(context).__name__}")
            clean_ctx = _validate_strict_json(context, max_depth=16, label="human_ask context")
            ctx_bytes = _encode_canonical_utf8(clean_ctx, label="human_ask context")
            if len(ctx_bytes) > MAX_WAIT_CONTEXT_BYTES:
                raise RunSettingError(
                    f"human_ask context size {len(ctx_bytes)} bytes exceeds limit {MAX_WAIT_CONTEXT_BYTES}"
                )
            context_json = ctx_bytes.decode("utf-8")

        if wait_key is not None and (not isinstance(wait_key, str) or not _WAIT_KEY_RE.fullmatch(wait_key.strip())):
            raise RunSettingError(f"invalid wait_key {wait_key!r}; expected [A-Za-z0-9][A-Za-z0-9._-]{{0,127}}")

        hil_policies = [
            pol.human_in_loop
            for pol in (self.profile_policy, profile_policy)
            if pol is not None and getattr(pol, "human_in_loop", None) is not None
        ]
        policy_deadline_ceiling = min(h.effective_deadline_seconds() for h in hil_policies) if hil_policies else None
        policy_fsa = any(h.effective_forbid_self_approval() for h in hil_policies)

        if deadline_seconds is not None:
            if (
                isinstance(deadline_seconds, bool)
                or not isinstance(deadline_seconds, int)
                or deadline_seconds < 1
                or deadline_seconds > _MAX_DEADLINE_SECONDS
            ):
                raise RunSettingError(
                    f"human_ask deadline_seconds must be a positive integer <= {_MAX_DEADLINE_SECONDS}"
                )
            if policy_deadline_ceiling is not None and deadline_seconds > policy_deadline_ceiling:
                raise RunSettingError(
                    f"human_ask deadline_seconds ({deadline_seconds}) exceeds profile human_in_loop ceiling "
                    f"({policy_deadline_ceiling})"
                )
            eff_deadline = deadline_seconds
        elif policy_deadline_ceiling is not None:
            eff_deadline = policy_deadline_ceiling
        else:
            eff_deadline = _DEFAULT_DEADLINE_SECONDS

        if forbid_self_approval is not None and not isinstance(forbid_self_approval, bool):
            raise RunSettingError(
                f"human_ask forbid_self_approval must be a bool, got {type(forbid_self_approval).__name__}"
            )
        if policy_fsa and forbid_self_approval is False:
            raise RunSettingError("human_ask cannot weaken profile human_in_loop.forbid_self_approval=True")
        eff_fsa = policy_fsa if forbid_self_approval is None else forbid_self_approval

        clean_roles: list[str] = []
        if required_roles is not None:
            if isinstance(required_roles, (str, bytes)) or not isinstance(required_roles, Sequence):
                raise RunSettingError("human_ask required_roles must be a sequence of non-empty strings")
            for role in required_roles:
                if not isinstance(role, str) or not role.strip() or len(role.strip()) > 128:
                    raise RunSettingError(f"human_ask required_roles entries must be non-empty strings, got {role!r}")
                if any(ord(ch) < 32 or ord(ch) == 127 for ch in role):
                    raise RunSettingError("human_ask required_roles entries must not contain control characters")
                try:
                    role.encode("utf-8")
                except UnicodeEncodeError as exc:
                    raise RunSettingError(f"human_ask required_roles entries must be valid UTF-8: {exc}") from exc
                r_clean = role.strip()
                if r_clean not in clean_roles:
                    clean_roles.append(r_clean)

        if wait_key is None:
            full_wait_key = f"workflow:auto:{self._next_wait_seq()}"
        else:
            full_wait_key = f"workflow:{wait_key.strip()}"

        existing = self.store.get_wait_by_key(self.execution_id, full_wait_key)
        if existing is not None:
            if existing.kind != kind:
                raise RunSettingError(
                    f"wait_key {full_wait_key!r} was previously opened with kind {existing.kind!r}, not {kind!r}"
                )
            existing_schema_sha = sha256_bytes(
                _encode_canonical_utf8(
                    _loads_strict_json(existing.response_schema_json, label="stored wait response_schema_json"),
                    label="stored wait response_schema_json",
                )
            )
            if existing_schema_sha != schema_sha256:
                raise RunSettingError(
                    f"wait_key {full_wait_key!r} was previously opened with a different response schema"
                )
            if existing.prompt_text != prompt.strip():
                raise RunSettingError(f"wait_key {full_wait_key!r} was previously opened with a different prompt")
            existing_roles = _loads_strict_json(existing.required_roles_json, label="stored wait required_roles_json")
            if not isinstance(existing_roles, list) or set(existing_roles) != set(clean_roles):
                raise RunSettingError(f"wait_key {full_wait_key!r} was previously opened with different required_roles")
            if existing.status == "active":
                if eff_fsa and not existing.forbid_self_approval:
                    raise RunSettingError(
                        f"wait_key {full_wait_key!r} is active with forbid_self_approval=False, "
                        "violating forbid_self_approval=True"
                    )
                if self.mode == "historical_replay":
                    raise RunSettingError(
                        f"historical_replay cannot resume unresolved active wait {existing.wait_id!r}"
                    )
                raise RunPausedSignal(
                    f"execution paused on active wait {existing.wait_id}",
                    wait_id=existing.wait_id,
                    reason="waiting_human",
                    pause_data={
                        "wait_id": existing.wait_id,
                        "wait_key": full_wait_key,
                        "kind": existing.kind,
                        "reason": "waiting_human",
                    },
                )
            if existing.status in ("timed_out", "cancelled"):
                raise ExecutionFencedError(f"wait {existing.wait_id!r} ended with status {existing.status!r}")
            if eff_fsa and (
                existing.resolved_by_principal_id
                in (existing.requested_by_principal_id, self.requested_by_principal_id)
                or (
                    existing.resolved_by_actor is not None
                    and existing.resolved_by_actor in (existing.requested_by_actor, self.requested_by_actor)
                )
            ):
                raise ExecutionFencedError(
                    f"wait {existing.wait_id!r} was self-approved and cannot replay under forbid_self_approval=True"
                )
            if not existing.response_json:
                raise ExecutionFencedError(
                    f"wait {existing.wait_id!r} ended with status {existing.status!r} and no response payload"
                )
            parsed_resp = _loads_strict_json(existing.response_json, label="wait response_json")
            validated_resp, resp_sha256 = validate_wait_response(eff_schema, parsed_resp)
            if existing.kind == "approval":
                if existing.status not in ("approved", "rejected"):
                    raise ExecutionFencedError(
                        f"approval wait {existing.wait_id!r} ended with invalid status {existing.status!r}; "
                        "expected 'approved' or 'rejected'"
                    )
                if (
                    isinstance(validated_resp, Mapping)
                    and isinstance(validated_resp.get("approved"), bool)
                    and validated_resp["approved"] is not (existing.status == "approved")
                ):
                    raise ExecutionFencedError(
                        f"approval wait {existing.wait_id!r} status {existing.status!r} contradicts "
                        f"response approved={validated_resp['approved']!r}"
                    )
            if ctx is not None:
                ev_data: dict[str, Any] = {
                    "wait_id": existing.wait_id,
                    "kind": existing.kind,
                    "decision": existing.decision or existing.status,
                    "response_schema_sha256": schema_sha256,
                    "response_sha256": resp_sha256,
                    "fencing_epoch": self.fencing_epoch,
                }
                if existing.grant_id:
                    ev_data["grant_id"] = existing.grant_id
                ctx.recorder.emit(
                    "human_wait_resolved",
                    "EffectInterpreter",
                    data=ev_data,
                    payload={"response_json": validated_resp},
                )
                if existing.kind == "approval":
                    appr_ev = "human_approval_granted" if existing.status == "approved" else "human_approval_denied"
                    ctx.recorder.emit(appr_ev, "EffectInterpreter", data=ev_data)
            return validated_resp

        if self.mode == "historical_replay":
            raise RunSettingError(f"historical_replay forbids opening new human wait {full_wait_key!r}")

        eff_run_id = ctx.run_id if ctx is not None else self.run_id
        if not eff_run_id:
            raise RunSettingError(
                "human_ask requires a non-empty run_id via RunContext or EffectInterpreter(run_id=...)"
            )

        wait_id = f"wait-{uuid.uuid4().hex[:16]}"
        wait_rec = WaitRecord(
            wait_id=wait_id,
            execution_id=self.execution_id,
            attempt_id=self.attempt_id,
            fencing_epoch=self.fencing_epoch,
            run_id=eff_run_id,
            step_seq=self._next_step_seq(),
            wait_key=full_wait_key,
            kind=kind,
            prompt_text=prompt,
            context_json=context_json,
            response_schema_json=schema_json,
            ui_doc_text=ui_doc,
            ui_doc_ast_json=ui_doc_ast_json,
            required_roles_json=json.dumps(clean_roles, separators=(",", ":")),
            quorum_policy="first",
            forbid_self_approval=eff_fsa,
            requested_by_principal_id=self.requested_by_principal_id,
            requested_by_actor=self.requested_by_actor,
            status="active",
            deadline_at=_utc_after_seconds(eff_deadline),
        )
        persisted, _seq = self.store.open_wait(wait_rec, event_payload={"source": "workflow"})
        if self.journal is not None:
            try:
                flush_journal_outbox(self.store, self.journal, self.execution_id)
            except Exception as exc:  # noqa: BLE001 - outbox row is durably committed; log and retry later
                _LOG.warning("post-commit journal outbox flush failed for %s: %s", self.execution_id, exc)

        if ctx is not None:
            open_data: dict[str, Any] = {
                "wait_id": persisted.wait_id,
                "kind": persisted.kind,
                "response_schema_sha256": schema_sha256,
                "fencing_epoch": self.fencing_epoch,
            }
            open_payload: dict[str, Any] = {
                "wait_key": full_wait_key,
                "prompt_text": prompt,
                "ui_doc": ui_doc,
                "context_json": context_json,
            }
            ctx.recorder.emit("human_wait_opened", "EffectInterpreter", data=open_data, payload=open_payload)
            if persisted.kind == "approval":
                ctx.recorder.emit("human_approval_requested", "EffectInterpreter", data=open_data, payload=open_payload)

        raise RunPausedSignal(
            f"execution paused awaiting human response on wait {persisted.wait_id}",
            wait_id=persisted.wait_id,
            reason="waiting_human",
            pause_data={
                "wait_id": persisted.wait_id,
                "wait_key": full_wait_key,
                "kind": persisted.kind,
                "reason": "waiting_human",
            },
        )
