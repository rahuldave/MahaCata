"""Define an append-only execution journal decoupled from relational `ExecutionStore` tables.

`JournalBackend` stores epoch-scoped per-execution orchestration milestones
(checkpoints, effect transitions, opened or resolved waits, consumed steering, and
recovery markers) as immutable append-only batches. Small transactional
coordination tables live in `ExecutionStore`. Sealed audit evidence lives in
`provevi`.

`LocalFileJournalBackend` writes immutable NDJSON batch files at
`<work_dir>/<execution_id>/journal/epoch-<fencing_epoch>/batch-<first_seq>.ndjson`.
It opens directories with `O_DIRECTORY | O_NOFOLLOW` and creates new directories
with mode `0o700`. For each batch, it writes a temp file with
`O_CREAT | O_EXCL | O_NOFOLLOW` (mode `0o600`) and links it into place with
`os.link()`. If the platform lacks `dir_fd` support for `os.link()`, it writes
the batch file directly with `O_CREAT | O_EXCL | O_NOFOLLOW`. It calls
`os.fsync()` on batch files, idempotency receipts, and epoch directories.
"""

from __future__ import annotations

import contextlib
import copy
import errno
import fcntl
import hashlib
import json
import os
import re
import stat
import uuid
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .errors import ExecutionFencedError, ProvrunError, RunSettingError

__all__ = [
    "JournalBackend",
    "JournalRecord",
    "LocalFileJournalBackend",
]

_EXEC_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_EPOCH_DIR_RE = re.compile(r"^epoch-([1-9][0-9]*)\Z")
_BATCH_FILE_RE = re.compile(r"^batch-([1-9][0-9]*)\.ndjson\Z")
_MAX_JOURNAL_INT = (1 << 63) - 1
_MAX_BATCH_BYTES = 16 * 1024 * 1024


def _validate_execution_id(execution_id: str) -> str:
    """Validate `execution_id` format and forbid parent-directory traversal."""
    if (
        not isinstance(execution_id, str)
        or not _EXEC_ID_RE.fullmatch(execution_id)
        or ".." in execution_id
        or "/" in execution_id
        or "\\" in execution_id
    ):
        raise RunSettingError(f"invalid execution_id {execution_id!r}")
    return execution_id


def _validate_positive_int(value: Any, *, field_name: str) -> int:
    """Validate that `value` is a positive 64-bit integer and not a `bool`."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1 or value > _MAX_JOURNAL_INT:
        raise RunSettingError(f"{field_name} must be an integer in [1, {_MAX_JOURNAL_INT}], got {value!r}")
    return value


def _validate_non_negative_int(value: Any, *, field_name: str) -> int:
    """Validate that `value` is a non-negative 64-bit integer and not a `bool`."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value > _MAX_JOURNAL_INT:
        raise RunSettingError(f"{field_name} must be an integer in [0, {_MAX_JOURNAL_INT}], got {value!r}")
    return value


def _fsync_fd(fd: int) -> None:
    """Call `os.fsync(fd)` and ignore `EINVAL` or `EROFS` on filesystems without `fsync` support."""
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.EROFS):
            raise


def _write_all(fd: int, data: bytes) -> None:
    """Write all bytes of `data` to `fd`, looping on short writes."""
    view = memoryview(data)
    written = 0
    while written < len(data):
        n = os.write(fd, view[written:])
        if n <= 0:  # pragma: no cover - kernel short-write EOF guard
            raise OSError("short write to journal file")
        written += n


def _open_dir_step(parent_fd: int | None, name: str, *, create: bool, mode: int = 0o700) -> int:
    """Open one directory segment without following symlinks, and create it when `create` is `True`."""
    if not name or name in (".", "..") or "/" in name or "\\" in name or "\x00" in name:
        raise RunSettingError(f"invalid directory segment {name!r}")
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    if create:
        try:
            if parent_fd is None:  # pragma: no cover - root opened via _open_root_dir
                os.mkdir(name, mode)
            else:
                os.mkdir(name, mode, dir_fd=parent_fd)
                _fsync_fd(parent_fd)
        except FileExistsError:
            pass
    try:
        fd = os.open(name, dir_flags) if parent_fd is None else os.open(name, dir_flags, dir_fd=parent_fd)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            is_link = False
            with contextlib.suppress(OSError):
                lst = os.lstat(name) if parent_fd is None else os.lstat(name, dir_fd=parent_fd)
                is_link = stat.S_ISLNK(lst.st_mode)
            if is_link or exc.errno == errno.ELOOP:
                raise ProvrunError(f"refusing symlink journal directory segment {name!r}") from None
            raise ProvrunError(f"journal path segment {name!r} is not a directory") from None
        raise
    try:
        st = os.fstat(fd)
        if not stat.S_ISDIR(st.st_mode):  # pragma: no cover - O_DIRECTORY already verifies dir
            raise ProvrunError(f"journal path segment {name!r} is not a directory")
    except BaseException:  # pragma: no cover - fstat failure guard
        os.close(fd)
        raise
    return fd


def _open_root_dir(root: Path, *, create: bool) -> int | None:
    """Open the journal root directory without following a symlink at the leaf."""
    if root.is_symlink():
        raise ProvrunError(f"refusing symlink journal work_dir {root}")
    if create:
        try:
            root.mkdir(parents=True, exist_ok=True)
        except FileExistsError:
            raise ProvrunError(f"journal work_dir {root} is not a directory") from None
    if not root.exists():
        return None
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(root), dir_flags)
    except FileNotFoundError:  # pragma: no cover - TOCTOU race guard
        return None
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            if root.is_symlink() or exc.errno == errno.ELOOP:  # pragma: no cover - TOCTOU symlink race
                raise ProvrunError(f"refusing symlink journal work_dir {root}") from None
            raise ProvrunError(f"journal work_dir {root} is not a directory") from None
        raise  # pragma: no cover - unexpected OS error
    try:
        st = os.fstat(fd)
        if not stat.S_ISDIR(st.st_mode):  # pragma: no cover - O_DIRECTORY already verifies dir
            raise ProvrunError(f"journal work_dir {root} is not a directory")
    except BaseException:  # pragma: no cover - fstat failure guard
        os.close(fd)
        raise
    return fd


def _read_file_nofollow(dir_fd: int, filename: str, *, max_bytes: int = _MAX_BATCH_BYTES) -> bytes:
    """Read a regular file relative to `dir_fd` without following symlinks, up to `max_bytes`."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(filename, flags, dir_fd=dir_fd)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise ProvrunError(f"refusing symlink journal file {filename!r}") from None
        raise
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ProvrunError(f"journal file {filename!r} is not a regular file")
        if st.st_size > max_bytes:
            raise ProvrunError(f"journal file {filename!r} exceeds maximum size ({max_bytes} bytes)")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:  # pragma: no cover - growing file mid-read guard
                raise ProvrunError(f"journal file {filename!r} exceeds maximum size ({max_bytes} bytes)")
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def _reject_json_constant(token: str) -> Any:
    """Reject `NaN` and `Infinity` constants when decoding journal JSON."""
    raise ValueError(f"non-finite JSON constant {token!r} is not allowed")


@dataclass(frozen=True)
class JournalRecord:
    """Store one append-only orchestration milestone inside an execution epoch."""

    execution_id: str  # Owning execution ID
    fencing_epoch: int  # Lease fencing epoch that wrote this record
    seq: int  # 1-based monotonic sequence number within this `fencing_epoch`
    attempt_id: str  # Attempt identifier inside `execution_id`
    event_type: str  # Milestone event type, for example `checkpoint`, `effect`, `wait_opened`, or `recovery`
    payload: dict[str, Any] = field(default_factory=dict)  # Finite JSON milestone payload
    domain_refs: tuple[str, ...] = ()  # Linked catalog or domain URIs, for example `run://` or `code+pkg://`
    idempotency_key: str | None = None  # Optional caller-supplied idempotency token
    created_at: str = ""  # Optional ISO-8601 UTC timestamp

    def __post_init__(self) -> None:
        _validate_execution_id(self.execution_id)
        _validate_positive_int(self.fencing_epoch, field_name="fencing_epoch")
        _validate_positive_int(self.seq, field_name="seq")
        if not isinstance(self.attempt_id, str) or not self.attempt_id.strip():
            raise RunSettingError("attempt_id must be a non-empty string")
        if not isinstance(self.event_type, str) or not self.event_type.strip():
            raise RunSettingError("event_type must be a non-empty string")
        if not isinstance(self.payload, Mapping):
            raise RunSettingError("payload must be a mapping")
        if isinstance(self.domain_refs, (str, bytes, bytearray, memoryview)) or not isinstance(
            self.domain_refs, Sequence
        ):
            raise RunSettingError("domain_refs must be a sequence of strings")
        for ref in self.domain_refs:
            if not isinstance(ref, str):
                raise RunSettingError("domain_refs must be a sequence of strings")
        refs_tuple = tuple(self.domain_refs)
        if self.idempotency_key is not None and (
            not isinstance(self.idempotency_key, str) or not self.idempotency_key.strip()
        ):
            raise RunSettingError("idempotency_key must be a non-empty string or None")
        if not isinstance(self.created_at, str):
            raise RunSettingError("created_at must be a string")
        object.__setattr__(self, "payload", copy.deepcopy(dict(self.payload)))
        object.__setattr__(self, "domain_refs", refs_tuple)

    def to_dict(self) -> dict[str, Any]:  # Canonical JSON-serializable dictionary
        """Serialize this `JournalRecord` into a JSON-compatible dictionary."""
        return {
            "execution_id": self.execution_id,
            "fencing_epoch": self.fencing_epoch,
            "seq": self.seq,
            "attempt_id": self.attempt_id,
            "event_type": self.event_type,
            "payload": copy.deepcopy(self.payload),
            "domain_refs": list(self.domain_refs),
            "idempotency_key": self.idempotency_key,
            "created_at": self.created_at,
        }

    @classmethod
    def from_dict(
        cls,
        doc: Mapping[str, Any],  # Deserialized JSON mapping for one journal record
    ) -> JournalRecord:  # Validated `JournalRecord` instance
        """Parse and validate a `JournalRecord` from a deserialized JSON dictionary.

        Raises `ProvrunError` for invalid field types, and `RunSettingError` for invalid field values.
        """
        if not isinstance(doc, Mapping):
            raise ProvrunError("journal record must be a JSON object")
        raw_refs = doc.get("domain_refs", ())
        if isinstance(raw_refs, (str, bytes)) or not isinstance(raw_refs, Sequence):
            raise ProvrunError("journal record domain_refs must be a list of strings")
        for ref in raw_refs:
            if not isinstance(ref, str):
                raise ProvrunError("journal record domain_refs entries must be strings")
        raw_payload = doc.get("payload")
        if raw_payload is None:
            payload_dict: dict[str, Any] = {}
        elif isinstance(raw_payload, Mapping):
            payload_dict = dict(raw_payload)
        else:
            raise ProvrunError("journal record payload must be a JSON object")
        for req_field in ("execution_id", "attempt_id", "event_type"):
            val = doc.get(req_field)
            if not isinstance(val, str):
                raise ProvrunError(f"journal record {req_field} must be a string")
        raw_created = doc.get("created_at", "")
        if not isinstance(raw_created, str):
            raise ProvrunError("journal record created_at must be a string")
        return cls(
            execution_id=doc["execution_id"],
            fencing_epoch=doc.get("fencing_epoch"),  # type: ignore[arg-type] - validated in __post_init__
            seq=doc.get("seq"),  # type: ignore[arg-type] - validated in __post_init__
            attempt_id=doc["attempt_id"],
            event_type=doc["event_type"],
            payload=payload_dict,
            domain_refs=tuple(raw_refs),
            idempotency_key=doc.get("idempotency_key"),
            created_at=raw_created,
        )


class JournalBackend(ABC):
    """Define an append-only per-execution log decoupled from `ExecutionStore` SQL queries."""

    @abstractmethod
    def append_batch(
        self,
        execution_id: str,  # Execution ID owning this epoch journal
        fencing_epoch: int,  # Positive lease fencing epoch writing the batch
        records: Sequence[JournalRecord],  # Ordered contiguous records inside `fencing_epoch`
        *,
        expected_seq: int | None = None,  # Optional committed highest `seq` precondition
        idempotency_key: str | None = None,  # Optional idempotency token for safe retry after crash
    ) -> int:  # Highest sequence number committed by this batch (including on idempotent replay)
        """Append contiguous records under `fencing_epoch` and return this batch's highest `seq`.

        Invalid arguments, non-contiguous records, or oversized batches raise `RunSettingError`.
        Sequence mismatches, conflicts with an earlier batch, or reused idempotency keys with
        different content raise `ExecutionFencedError`. Unsafe paths or corrupt data raise
        `ProvrunError`.
        """

    @abstractmethod
    def read_since(
        self,
        execution_id: str,  # Execution ID whose journal records should be read
        *,
        after_seq: int = 0,  # Return only records with `seq > after_seq`
        fencing_epoch: int | None = None,  # Optional single epoch filter; `None` reads all epochs in order
    ) -> list[JournalRecord]:  # Committed records ordered by `(fencing_epoch, seq)`
        """Read committed records after `after_seq` in sequence order.

        When `fencing_epoch` is `None`, `after_seq` filters each epoch independently because `seq` is
        1-based within each `fencing_epoch`.
        """


class LocalFileJournalBackend(JournalBackend):
    """Implement `JournalBackend` on local disk with immutable NDJSON batches, `fsync`, and `O_NOFOLLOW`."""

    def __init__(
        self,
        work_dir: str | Path,  # Root directory holding per-execution journal folders
    ) -> None:
        raw_path = Path(work_dir).expanduser()
        # Resolve parent symlinks (e.g. /var -> /private/var on macOS) without resolving a leaf symlink.
        self.work_dir = (raw_path.parent.resolve() / raw_path.name) if raw_path.name else raw_path.resolve()

    def _open_epoch_dir(self, execution_id: str, fencing_epoch: int, *, create: bool) -> int | None:
        """Open `<work_dir>/<execution_id>/journal/epoch-<fencing_epoch>` without following symlinks."""
        root_fd = _open_root_dir(self.work_dir, create=create)
        if root_fd is None:
            return None
        cur_fd = root_fd
        try:
            for seg in (execution_id, "journal", f"epoch-{fencing_epoch}"):
                try:
                    next_fd = _open_dir_step(cur_fd, seg, create=create)
                except FileNotFoundError:
                    if not create:
                        return None
                    raise  # pragma: no cover - create=True creates dir before open
                os.close(cur_fd)
                cur_fd = next_fd
            result_fd = cur_fd
            cur_fd = -1
            return result_fd
        finally:
            if cur_fd >= 0:
                os.close(cur_fd)

    def _open_journal_dir(self, execution_id: str) -> int | None:
        """Open `<work_dir>/<execution_id>/journal` without following symlinks, or return `None` if absent."""
        root_fd = _open_root_dir(self.work_dir, create=False)
        if root_fd is None:
            return None
        cur_fd = root_fd
        try:
            for seg in (execution_id, "journal"):
                try:
                    next_fd = _open_dir_step(cur_fd, seg, create=False)
                except FileNotFoundError:
                    return None
                os.close(cur_fd)
                cur_fd = next_fd
            result_fd = cur_fd
            cur_fd = -1
            return result_fd
        finally:
            if cur_fd >= 0:
                os.close(cur_fd)

    @staticmethod
    def _parse_batch_bytes(raw: bytes) -> list[JournalRecord]:
        """Parse one committed NDJSON batch file into `JournalRecord` objects."""
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ProvrunError(f"corrupt UTF-8 in journal batch: {exc}") from None
        records: list[JournalRecord] = []
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            try:
                doc = json.loads(stripped, parse_constant=_reject_json_constant)
            except ValueError as exc:
                raise ProvrunError(f"corrupt JSON in journal batch: {exc}") from None
            records.append(JournalRecord.from_dict(doc))
        return records

    @staticmethod
    def _read_epoch_records(
        epoch_fd: int,
        *,
        expected_execution_id: str,
        expected_fencing_epoch: int,
    ) -> list[JournalRecord]:
        """Read all committed `batch-*.ndjson` records inside an open epoch directory `fd`."""
        batches: list[tuple[int, str]] = []
        for name in os.listdir(epoch_fd):
            match = _BATCH_FILE_RE.fullmatch(name)
            if match is not None:
                batches.append((int(match.group(1)), name))
        batches.sort(key=lambda item: item[0])
        records: list[JournalRecord] = []
        for batch_file_seq, fname in batches:
            raw = _read_file_nofollow(epoch_fd, fname)
            batch_recs = LocalFileJournalBackend._parse_batch_bytes(raw)
            if not batch_recs:
                raise ProvrunError(f"empty journal batch file {fname}")
            if batch_recs[0].seq != batch_file_seq:
                raise ProvrunError(
                    f"journal batch {fname} starts at seq {batch_recs[0].seq}, expected {batch_file_seq}"
                )
            batch_prev = batch_file_seq - 1
            for rec in batch_recs:
                if rec.execution_id != expected_execution_id or rec.fencing_epoch != expected_fencing_epoch:
                    raise ProvrunError(
                        f"journal record ({rec.execution_id!r}, epoch={rec.fencing_epoch}) "
                        f"does not match ({expected_execution_id!r}, epoch={expected_fencing_epoch})"
                    )
                if rec.seq != batch_prev + 1:
                    raise ProvrunError(
                        f"non-contiguous or out-of-order journal seq {rec.seq} in batch {fname} "
                        f"(expected {batch_prev + 1})"
                    )
                batch_prev = rec.seq
            records.extend(batch_recs)
        prev_seq = 0
        for rec in records:
            if rec.seq != prev_seq + 1:
                raise ProvrunError(
                    f"duplicate or non-contiguous journal seq {rec.seq} in epoch (expected {prev_seq + 1})"
                )
            prev_seq = rec.seq
        return records

    @staticmethod
    def _write_receipt(epoch_fd: int, idem_name: str, *, content_sha256: str, highest_seq: int, first_seq: int) -> None:
        """Atomically write and `fsync` an idempotency receipt JSON file inside `epoch_fd`."""
        body = json.dumps(
            {
                "content_sha256": content_sha256,
                "first_seq": first_seq,
                "highest_seq": highest_seq,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        tmp_name = f".tmp-idem-{uuid.uuid4().hex}.json"
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(tmp_name, flags, 0o600, dir_fd=epoch_fd)
        try:
            _write_all(fd, body)
            _fsync_fd(fd)
        except BaseException:  # pragma: no cover - crash-cleanup guard on write/fsync failure
            os.close(fd)
            with contextlib.suppress(OSError):
                os.unlink(tmp_name, dir_fd=epoch_fd)
            raise
        os.close(fd)
        try:
            os.replace(tmp_name, idem_name, src_dir_fd=epoch_fd, dst_dir_fd=epoch_fd)
            _fsync_fd(epoch_fd)
        except BaseException:  # pragma: no cover - crash-cleanup guard on replace failure
            with contextlib.suppress(OSError):
                os.unlink(tmp_name, dir_fd=epoch_fd)
            raise

    @staticmethod
    def _commit_batch_file(epoch_fd: int, batch_name: str, payload_bytes: bytes) -> None:
        """Create `batch_name` atomically with `0o600`, `fsync`, and `O_EXCL` semantics without overwriting."""
        tmp_name = f".tmp-batch-{uuid.uuid4().hex}.ndjson"
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(tmp_name, flags, 0o600, dir_fd=epoch_fd)
        try:
            _write_all(fd, payload_bytes)
            _fsync_fd(fd)
        except BaseException:  # pragma: no cover - crash-cleanup guard on write/fsync failure
            os.close(fd)
            with contextlib.suppress(OSError):
                os.unlink(tmp_name, dir_fd=epoch_fd)
            raise
        os.close(fd)
        try:
            try:
                os.link(tmp_name, batch_name, src_dir_fd=epoch_fd, dst_dir_fd=epoch_fd)
            except NotImplementedError:
                # Fallback when platform lacks dir_fd support on os.link: use O_CREAT | O_EXCL | O_NOFOLLOW directly.
                direct_fd = os.open(batch_name, flags, 0o600, dir_fd=epoch_fd)
                try:
                    _write_all(direct_fd, payload_bytes)
                    _fsync_fd(direct_fd)
                except BaseException:
                    os.close(direct_fd)
                    with contextlib.suppress(OSError):
                        os.unlink(batch_name, dir_fd=epoch_fd)
                    raise
                os.close(direct_fd)
        finally:
            with contextlib.suppress(OSError):
                os.unlink(tmp_name, dir_fd=epoch_fd)
        _fsync_fd(epoch_fd)

    def append_batch(
        self,
        execution_id: str,  # Execution ID owning this epoch journal
        fencing_epoch: int,  # Positive lease fencing epoch writing the batch
        records: Sequence[JournalRecord],  # Ordered contiguous records inside `fencing_epoch`
        *,
        expected_seq: int | None = None,  # Optional committed highest `seq` precondition
        idempotency_key: str | None = None,  # Optional idempotency token for safe retry after crash
    ) -> int:  # Highest sequence number committed by this batch (including on idempotent replay)
        """Append an immutable epoch-scoped NDJSON batch with `fsync` and crash-before-receipt idempotency."""
        _validate_execution_id(execution_id)
        _validate_positive_int(fencing_epoch, field_name="fencing_epoch")
        if expected_seq is not None:
            _validate_non_negative_int(expected_seq, field_name="expected_seq")
        if idempotency_key is not None and (not isinstance(idempotency_key, str) or not idempotency_key.strip()):
            raise RunSettingError("idempotency_key must be a non-empty string or None")
        if not records:
            raise RunSettingError("journal append_batch requires at least one JournalRecord")
        if not isinstance(records[0], JournalRecord):
            raise RunSettingError("each item in records must be a JournalRecord")

        first_seq = records[0].seq
        if expected_seq is not None and first_seq != expected_seq + 1:
            raise RunSettingError(f"first record seq ({first_seq}) must equal expected_seq + 1 ({expected_seq + 1})")
        lines: list[str] = []
        prev_seq = first_seq - 1
        for rec in records:
            if not isinstance(rec, JournalRecord):
                raise RunSettingError("each item in records must be a JournalRecord")
            if rec.execution_id != execution_id:
                raise RunSettingError(
                    f"record execution_id {rec.execution_id!r} does not match batch execution_id {execution_id!r}"
                )
            if rec.fencing_epoch != fencing_epoch:
                raise RunSettingError(
                    f"record fencing_epoch {rec.fencing_epoch} does not match batch fencing_epoch {fencing_epoch}"
                )
            if rec.seq != prev_seq + 1:
                raise RunSettingError(
                    f"journal batch seq values must be contiguous: expected {prev_seq + 1}, got {rec.seq}"
                )
            prev_seq = rec.seq
            try:
                lines.append(json.dumps(rec.to_dict(), sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n")
            except (TypeError, ValueError) as exc:
                raise RunSettingError(f"journal record must be finite JSON: {exc}") from None

        payload_bytes = "".join(lines).encode("utf-8")
        if len(payload_bytes) > _MAX_BATCH_BYTES:
            raise RunSettingError(f"journal batch exceeds maximum size ({_MAX_BATCH_BYTES} bytes)")
        content_sha256 = hashlib.sha256(payload_bytes).hexdigest()
        last_seq = records[-1].seq
        batch_name = f"batch-{first_seq}.ndjson"
        idem_name = (
            f".idem-{hashlib.sha256(idempotency_key.encode('utf-8')).hexdigest()}.json"
            if idempotency_key is not None
            else None
        )

        epoch_fd = self._open_epoch_dir(execution_id, fencing_epoch, create=True)
        assert epoch_fd is not None
        locked = False
        try:
            fcntl.flock(epoch_fd, fcntl.LOCK_EX)
            locked = True
            if idem_name is not None:
                try:
                    existing_receipt = json.loads(
                        _read_file_nofollow(epoch_fd, idem_name).decode("utf-8"),
                        parse_constant=_reject_json_constant,
                    )
                except FileNotFoundError:
                    existing_receipt = None
                except (UnicodeDecodeError, ValueError) as exc:
                    raise ProvrunError(f"corrupt idempotency receipt {idem_name}: {exc}") from None
                if existing_receipt is not None:
                    if not isinstance(existing_receipt, Mapping):
                        raise ProvrunError(f"corrupt idempotency receipt {idem_name}: expected JSON object")
                    if existing_receipt.get("content_sha256") == content_sha256:
                        receipt_first = existing_receipt.get("first_seq")
                        if (
                            isinstance(receipt_first, bool)
                            or not isinstance(receipt_first, int)
                            or receipt_first != first_seq
                        ):
                            raise ProvrunError(
                                f"corrupt idempotency receipt {idem_name}: invalid first_seq {receipt_first!r}"
                            )
                        highest_seq = existing_receipt.get("highest_seq")
                        if isinstance(highest_seq, bool) or not isinstance(highest_seq, int) or highest_seq != last_seq:
                            raise ProvrunError(
                                f"corrupt idempotency receipt {idem_name}: invalid highest_seq {highest_seq!r}"
                            )
                        return highest_seq
                    raise ExecutionFencedError(
                        f"journal idempotency_key {idempotency_key!r} already committed with different content"
                    )

            # Crash-before-receipt idempotency: if batch-<first_seq>.ndjson already exists with identical content,
            # complete the missing receipt and return last_seq cleanly.
            try:
                existing_batch = _read_file_nofollow(epoch_fd, batch_name)
            except FileNotFoundError:
                existing_batch = None
            if existing_batch is not None:
                existing_sha = hashlib.sha256(existing_batch).hexdigest()
                if idempotency_key is not None and existing_sha == content_sha256:
                    assert idem_name is not None
                    self._write_receipt(
                        epoch_fd,
                        idem_name,
                        content_sha256=content_sha256,
                        highest_seq=last_seq,
                        first_seq=first_seq,
                    )
                    return last_seq
                raise ExecutionFencedError(
                    f"journal batch {batch_name} already exists in epoch {fencing_epoch} for {execution_id!r}"
                )

            existing_records = self._read_epoch_records(
                epoch_fd,
                expected_execution_id=execution_id,
                expected_fencing_epoch=fencing_epoch,
            )
            current_highest = existing_records[-1].seq if existing_records else 0
            if expected_seq is not None and current_highest != expected_seq:
                raise ExecutionFencedError(
                    f"journal expected_seq={expected_seq} does not match committed seq={current_highest} "
                    f"in epoch {fencing_epoch} for {execution_id!r}"
                )
            if first_seq <= current_highest:
                raise ExecutionFencedError(
                    f"journal first_seq={first_seq} overlaps committed seq={current_highest} "
                    f"in epoch {fencing_epoch} for {execution_id!r}"
                )
            if first_seq != current_highest + 1:
                raise ExecutionFencedError(
                    f"journal first_seq={first_seq} leaves a gap after committed seq={current_highest} "
                    f"in epoch {fencing_epoch} for {execution_id!r}"
                )

            try:
                self._commit_batch_file(epoch_fd, batch_name, payload_bytes)
            except FileExistsError:
                # Concurrent writer created batch-<first_seq>.ndjson; check idempotent replay vs conflict.
                raced_bytes = _read_file_nofollow(epoch_fd, batch_name)
                if idempotency_key is not None and hashlib.sha256(raced_bytes).hexdigest() == content_sha256:
                    assert idem_name is not None
                    self._write_receipt(
                        epoch_fd,
                        idem_name,
                        content_sha256=content_sha256,
                        highest_seq=last_seq,
                        first_seq=first_seq,
                    )
                    return last_seq
                raise ExecutionFencedError(
                    f"concurrent write conflict on {batch_name} in epoch {fencing_epoch} for {execution_id!r}"
                ) from None

            if idem_name is not None:
                self._write_receipt(
                    epoch_fd,
                    idem_name,
                    content_sha256=content_sha256,
                    highest_seq=last_seq,
                    first_seq=first_seq,
                )
            return last_seq
        finally:
            if locked:
                with contextlib.suppress(OSError):
                    fcntl.flock(epoch_fd, fcntl.LOCK_UN)
            os.close(epoch_fd)

    def read_since(
        self,
        execution_id: str,  # Execution ID whose journal records should be read
        *,
        after_seq: int = 0,  # Return only records with `seq > after_seq`
        fencing_epoch: int | None = None,  # Optional single epoch filter; `None` reads all epochs in order
    ) -> list[JournalRecord]:  # Committed records ordered by `(fencing_epoch, seq)`
        """Read committed journal records after `after_seq` across one or all epochs."""
        _validate_execution_id(execution_id)
        _validate_non_negative_int(after_seq, field_name="after_seq")
        if fencing_epoch is not None:
            _validate_positive_int(fencing_epoch, field_name="fencing_epoch")
            epoch_fd = self._open_epoch_dir(execution_id, fencing_epoch, create=False)
            if epoch_fd is None:
                return []
            try:
                return [
                    r
                    for r in self._read_epoch_records(
                        epoch_fd,
                        expected_execution_id=execution_id,
                        expected_fencing_epoch=fencing_epoch,
                    )
                    if r.seq > after_seq
                ]
            finally:
                os.close(epoch_fd)

        journal_fd = self._open_journal_dir(execution_id)
        if journal_fd is None:
            return []
        try:
            epochs: list[tuple[int, str]] = []
            for name in os.listdir(journal_fd):
                match = _EPOCH_DIR_RE.fullmatch(name)
                if match is not None:
                    epochs.append((int(match.group(1)), name))
            epochs.sort(key=lambda item: item[0])
            out: list[JournalRecord] = []
            for ep_num, ename in epochs:
                epoch_fd = _open_dir_step(journal_fd, ename, create=False)
                try:
                    out.extend(
                        r
                        for r in self._read_epoch_records(
                            epoch_fd,
                            expected_execution_id=execution_id,
                            expected_fencing_epoch=ep_num,
                        )
                        if r.seq > after_seq
                    )
                finally:
                    os.close(epoch_fd)
            return out
        finally:
            os.close(journal_fd)
