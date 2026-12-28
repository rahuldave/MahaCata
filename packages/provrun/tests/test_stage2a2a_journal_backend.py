"""Stage 2 PR 2A-2a tests: JournalBackend, JournalRecord, and LocalFileJournalBackend."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import threading
from pathlib import Path
from typing import Any

import pytest

from provrun import ExecutionFencedError, JournalRecord, LocalFileJournalBackend, new_execution_id
from provrun.errors import ProvrunError, RunSettingError
from provrun.journal import _MAX_BATCH_BYTES, _fsync_fd, _open_dir_step, _read_file_nofollow

from .conformance_journal import (  # noqa: F401 - collect journal conformance suite in pytest
    TestLocalFileJournalBackendConformance,
)


def test_journal_record_validation_defensive_copy_and_strict_from_dict() -> None:
    """JournalRecord validates every field, isolates mutable payload copies, and rejects corrupt JSON types."""
    with pytest.raises(RunSettingError, match=r"fencing_epoch must be an integer in \[1,"):
        JournalRecord(execution_id="exec-1", fencing_epoch=0, seq=1, attempt_id="a", event_type="e")
    with pytest.raises(RunSettingError, match=r"fencing_epoch must be an integer in \[1,"):
        JournalRecord(
            execution_id="exec-1",
            fencing_epoch=True,  # type: ignore[arg-type] - bool must not pass positive int check
            seq=1,
            attempt_id="a",
            event_type="e",
        )
    with pytest.raises(RunSettingError, match=r"seq must be an integer in \[1,"):
        JournalRecord(execution_id="exec-1", fencing_epoch=1, seq=0, attempt_id="a", event_type="e")
    with pytest.raises(RunSettingError, match=r"seq must be an integer in \[1,"):
        JournalRecord(
            execution_id="exec-1",
            fencing_epoch=1,
            seq=True,  # type: ignore[arg-type] - bool must not pass positive int check
            attempt_id="a",
            event_type="e",
        )
    with pytest.raises(RunSettingError, match="attempt_id must be a non-empty string"):
        JournalRecord(execution_id="exec-1", fencing_epoch=1, seq=1, attempt_id=" ", event_type="e")
    with pytest.raises(RunSettingError, match="event_type must be a non-empty string"):
        JournalRecord(execution_id="exec-1", fencing_epoch=1, seq=1, attempt_id="a", event_type=" ")
    with pytest.raises(RunSettingError, match="payload must be a mapping"):
        JournalRecord(
            execution_id="exec-1",
            fencing_epoch=1,
            seq=1,
            attempt_id="a",
            event_type="e",
            payload="x",  # type: ignore[arg-type] - reject non-mapping payload
        )
    with pytest.raises(RunSettingError, match="domain_refs must be a sequence"):
        JournalRecord(
            execution_id="exec-1",
            fencing_epoch=1,
            seq=1,
            attempt_id="a",
            event_type="e",
            domain_refs="u",  # type: ignore[arg-type] - reject string as domain_refs sequence
        )
    with pytest.raises(RunSettingError, match="domain_refs must be a sequence of strings"):
        JournalRecord(
            execution_id="exec-1",
            fencing_epoch=1,
            seq=1,
            attempt_id="a",
            event_type="e",
            domain_refs=bytearray(b"ab"),  # type: ignore[arg-type] - reject bytearray as domain_refs
        )
    with pytest.raises(RunSettingError, match="domain_refs must be a sequence of strings"):
        JournalRecord(
            execution_id="exec-1",
            fencing_epoch=1,
            seq=1,
            attempt_id="a",
            event_type="e",
            domain_refs=[123, None],  # type: ignore[arg-type] - reject non-string domain_refs items
        )
    with pytest.raises(RunSettingError, match="idempotency_key must be a non-empty string"):
        JournalRecord(
            execution_id="exec-1", fencing_epoch=1, seq=1, attempt_id="a", event_type="e", idempotency_key=" "
        )
    with pytest.raises(RunSettingError, match="created_at must be a string"):
        JournalRecord(
            execution_id="exec-1",
            fencing_epoch=1,
            seq=1,
            attempt_id="a",
            event_type="e",
            created_at=123,  # type: ignore[arg-type] - reject non-string created_at
        )

    # Deep defensive copy on payload isolation in both __post_init__ and to_dict() + full round-trip check
    src_payload: dict[str, Any] = {"step": 1, "nested": {"k": [1, 2]}}
    rec = JournalRecord(
        execution_id="exec-1",
        fencing_epoch=1,
        seq=1,
        attempt_id="att-1",
        event_type="checkpoint",
        payload=src_payload,
        domain_refs=("run://a/b/c/d/e/r1",),
        idempotency_key="ik-1",
        created_at="2026-12-28T00:00:00Z",
    )
    src_payload["nested"]["k"].append(999)
    assert rec.payload == {"step": 1, "nested": {"k": [1, 2]}}
    d = rec.to_dict()
    d["payload"]["nested"]["k"].append(888)
    assert rec.payload == {"step": 1, "nested": {"k": [1, 2]}}
    assert JournalRecord.from_dict(rec.to_dict()) == rec

    # Strict from_dict validation
    with pytest.raises(ProvrunError, match="must be a JSON object"):
        JournalRecord.from_dict("not-a-dict")  # type: ignore[arg-type] - reject non-mapping JSON root
    base_doc: dict[str, Any] = {
        "execution_id": "exec-j-1",
        "fencing_epoch": 1,
        "seq": 1,
        "attempt_id": "att-1",
        "event_type": "checkpoint",
        "payload": None,
        "domain_refs": [],
        "idempotency_key": "k-1",
        "created_at": "2026-12-28T00:00:00Z",
    }
    rec_none = JournalRecord.from_dict(base_doc)
    assert rec_none.payload == {}
    with pytest.raises(ProvrunError, match="payload must be a JSON object"):
        JournalRecord.from_dict({**base_doc, "payload": [1, 2, 3]})
    with pytest.raises(ProvrunError, match="domain_refs must be a list of strings"):
        JournalRecord.from_dict({**base_doc, "domain_refs": "bad"})
    with pytest.raises(ProvrunError, match="domain_refs entries must be strings"):
        JournalRecord.from_dict({**base_doc, "domain_refs": [123]})
    for field_name in ("execution_id", "attempt_id", "event_type", "created_at"):
        with pytest.raises(ProvrunError, match=f"{field_name} must be a string"):
            JournalRecord.from_dict({**base_doc, field_name: 42})
    for int_field in ("fencing_epoch", "seq"):
        omitted = {k: v for k, v in base_doc.items() if k != int_field}
        with pytest.raises(RunSettingError, match=rf"{int_field} must be an integer in \[1,"):
            JournalRecord.from_dict(omitted)
        for bad_val in (0, True, "1"):
            with pytest.raises(RunSettingError, match=rf"{int_field} must be an integer in \[1,"):
                JournalRecord.from_dict({**base_doc, int_field: bad_val})


def test_local_file_journal_backend_corruption_security_and_race_branches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """LocalFileJournalBackend rejects symlinks/FIFOs/corrupt files/gaps/tampering and handles os.link races."""
    with pytest.raises(RunSettingError, match="invalid directory segment"):
        _open_dir_step(None, "..", create=False)

    # Read from nonexistent root / execution / epoch returns []
    missing_journal = LocalFileJournalBackend(tmp_path / "does-not-exist")
    assert missing_journal.read_since("exec-none") == []
    assert missing_journal.read_since("exec-none", fencing_epoch=1) == []
    with pytest.raises(RunSettingError, match=r"after_seq must be an integer in \[0,"):
        missing_journal.read_since("exec-none", after_seq=-1)
    with pytest.raises(RunSettingError, match=r"after_seq must be an integer in \[0,"):
        missing_journal.read_since("exec-none", after_seq=True)
    with pytest.raises(RunSettingError, match=r"fencing_epoch must be an integer in \[1,"):
        missing_journal.read_since("exec-none", fencing_epoch=0)
    with pytest.raises(RunSettingError, match=r"fencing_epoch must be an integer in \[1,"):
        missing_journal.read_since("exec-none", fencing_epoch=True)

    # Regular file, live symlink, and dangling symlink work_dir all raise ProvrunError on read and write
    root_file = tmp_path / "root_file"
    root_file.write_text("x", encoding="utf-8")
    r_stub = JournalRecord(execution_id="exec-1", fencing_epoch=1, seq=1, attempt_id="a", event_type="e")
    with pytest.raises(ProvrunError, match="not a directory"):
        LocalFileJournalBackend(root_file).read_since("exec-1")
    with pytest.raises(ProvrunError, match="not a directory"):
        LocalFileJournalBackend(root_file).append_batch("exec-1", 1, [r_stub])

    root_target = tmp_path / "real_target"
    root_target.mkdir()
    root_link = tmp_path / "root_link"
    os.symlink(root_target, root_link)
    with pytest.raises(ProvrunError, match="symlink"):
        LocalFileJournalBackend(root_link).read_since("exec-1")

    dangling_link = tmp_path / "dangling_link"
    os.symlink(tmp_path / "missing_target", dangling_link)
    with pytest.raises(ProvrunError, match="symlink"):
        LocalFileJournalBackend(dangling_link).append_batch("exec-1", 1, [r_stub])

    work_dir = tmp_path / "jwork"
    journal = LocalFileJournalBackend(work_dir)
    eid = new_execution_id()
    r1 = JournalRecord(execution_id=eid, fencing_epoch=1, seq=1, attempt_id="att-1", event_type="checkpoint_saved")
    r2 = JournalRecord(execution_id=eid, fencing_epoch=1, seq=2, attempt_id="att-1", event_type="checkpoint_saved")
    assert journal.read_since(eid) == []

    # append_batch input validation errors
    with pytest.raises(RunSettingError, match="idempotency_key must be a non-empty string"):
        journal.append_batch(eid, 1, [r1], idempotency_key=" ")
    with pytest.raises(RunSettingError, match=r"expected_seq must be an integer in \[0,"):
        journal.append_batch(eid, 1, [r1], expected_seq=-1)
    with pytest.raises(RunSettingError, match=r"expected_seq must be an integer in \[0,"):
        journal.append_batch(eid, 1, [r1], expected_seq=True)
    with pytest.raises(RunSettingError, match="at least one JournalRecord"):
        journal.append_batch(eid, 1, [])
    with pytest.raises(RunSettingError, match="must be a JournalRecord"):
        journal.append_batch(eid, 1, ["bad"])  # type: ignore[list-item] - reject non-JournalRecord first item
    with pytest.raises(RunSettingError, match="must be a JournalRecord"):
        journal.append_batch(eid, 1, [r1, "bad"])  # type: ignore[list-item] - reject non-JournalRecord later item
    with pytest.raises(RunSettingError, match="does not match"):
        journal.append_batch(
            eid, 1, [JournalRecord(execution_id="exec-other", fencing_epoch=1, seq=1, attempt_id="a", event_type="e")]
        )
    with pytest.raises(RunSettingError, match="does not match"):
        journal.append_batch(
            eid, 1, [JournalRecord(execution_id=eid, fencing_epoch=2, seq=1, attempt_id="a", event_type="e")]
        )
    with pytest.raises(RunSettingError, match="must be contiguous"):
        journal.append_batch(
            eid, 1, [r1, JournalRecord(execution_id=eid, fencing_epoch=1, seq=3, attempt_id="a", event_type="e")]
        )
    with pytest.raises(RunSettingError, match="finite JSON"):
        journal.append_batch(
            eid,
            1,
            [
                JournalRecord(
                    execution_id=eid,
                    fencing_epoch=1,
                    seq=1,
                    attempt_id="a",
                    event_type="e",
                    payload={"v": float("nan")},
                )
            ],
        )
    with pytest.raises(RunSettingError, match="maximum size"):
        journal.append_batch(
            eid,
            1,
            [
                JournalRecord(
                    execution_id=eid,
                    fencing_epoch=1,
                    seq=1,
                    attempt_id="a",
                    event_type="e",
                    payload={"big": "x" * (_MAX_BATCH_BYTES + 16)},
                )
            ],
        )

    assert journal.append_batch(eid, 1, [r1, r2], expected_seq=0) == 2
    assert journal.read_since("exec-missing-after-root-exists") == []
    assert journal.read_since(eid, fencing_epoch=99) == []

    # Stale expected_seq, overlapping first_seq, and sequence gap when expected_seq is None
    with pytest.raises(ExecutionFencedError, match="expected_seq"):
        journal.append_batch(
            eid,
            1,
            [JournalRecord(execution_id=eid, fencing_epoch=1, seq=4, attempt_id="a", event_type="e")],
            expected_seq=3,
        )
    with pytest.raises(ExecutionFencedError, match="overlaps"):
        journal.append_batch(eid, 1, [r2])
    with pytest.raises(ExecutionFencedError, match="leaves a gap"):
        journal.append_batch(
            eid,
            1,
            [JournalRecord(execution_id=eid, fencing_epoch=1, seq=5, attempt_id="a", event_type="e")],
        )

    # Simulated concurrent os.link FileExistsError race: matching idempotent replay vs conflicting payload
    r3 = JournalRecord(execution_id=eid, fencing_epoch=1, seq=3, attempt_id="att-1", event_type="checkpoint_saved")
    r3_bytes = (json.dumps(r3.to_dict(), sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
    epoch_dir = work_dir / eid / "journal" / "epoch-1"
    real_link = os.link

    def _race_link_match(src: Any, dst: Any, **kw: Any) -> None:
        (epoch_dir / str(dst)).write_bytes(r3_bytes)
        raise FileExistsError

    monkeypatch.setattr(os, "link", _race_link_match)
    assert journal.append_batch(eid, 1, [r3], expected_seq=2, idempotency_key="race-ok") == 3
    race_idem = epoch_dir / f".idem-{hashlib.sha256(b'race-ok').hexdigest()}.json"
    assert race_idem.is_file() and (race_idem.stat().st_mode & 0o777) == 0o600
    assert [r.seq for r in journal.read_since(eid, fencing_epoch=1)] == [1, 2, 3]

    r4 = JournalRecord(execution_id=eid, fencing_epoch=1, seq=4, attempt_id="att-1", event_type="checkpoint_saved")
    r4_other = JournalRecord(execution_id=eid, fencing_epoch=1, seq=4, attempt_id="att-1", event_type="different")
    r4_other_bytes = (
        json.dumps(r4_other.to_dict(), sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
    ).encode("utf-8")

    def _race_link_conflict(src: Any, dst: Any, **kw: Any) -> None:
        (epoch_dir / str(dst)).write_bytes(r4_other_bytes)
        raise FileExistsError

    monkeypatch.setattr(os, "link", _race_link_conflict)
    with pytest.raises(ExecutionFencedError, match="concurrent write conflict"):
        journal.append_batch(eid, 1, [r4], expected_seq=3, idempotency_key="race-bad")
    monkeypatch.setattr(os, "link", real_link)
    (epoch_dir / "batch-4.ndjson").unlink()

    # Numeric batch ordering (batch-2 vs batch-10) and stray non-epoch entry ignored
    for s in range(4, 11):
        rs = JournalRecord(execution_id=eid, fencing_epoch=1, seq=s, attempt_id="att-1", event_type="checkpoint_saved")
        assert journal.append_batch(eid, 1, [rs], expected_seq=s - 1) == s
    (work_dir / eid / "journal" / "stray.txt").write_text("ignore me", encoding="utf-8")
    assert [r.seq for r in journal.read_since(eid)] == list(range(1, 11))

    # Corrupt receipt cases: invalid JSON, non-object, missing/bool/mismatched highest_seq and first_seq
    bad_idem = epoch_dir / f".idem-{hashlib.sha256(b'corrupt-key').hexdigest()}.json"
    bad_idem.write_text("{bad", encoding="utf-8")
    r11 = JournalRecord(execution_id=eid, fencing_epoch=1, seq=11, attempt_id="a", event_type="e")
    with pytest.raises(ProvrunError, match="corrupt idempotency receipt"):
        journal.append_batch(eid, 1, [r11], idempotency_key="corrupt-key")
    bad_idem.write_text('["not-a-dict"]\n', encoding="utf-8")
    with pytest.raises(ProvrunError, match="expected JSON object"):
        journal.append_batch(eid, 1, [r11], idempotency_key="corrupt-key")
    bad_idem.unlink()

    assert journal.append_batch(eid, 1, [r11], expected_seq=10, idempotency_key="ik-bounds") == 11
    bounds_idem = epoch_dir / f".idem-{hashlib.sha256(b'ik-bounds').hexdigest()}.json"
    orig_receipt = json.loads(bounds_idem.read_text(encoding="utf-8"))
    for bad_doc, err_pat in (
        ({"content_sha256": orig_receipt["content_sha256"], "first_seq": 11}, "invalid highest_seq"),
        (
            {"content_sha256": orig_receipt["content_sha256"], "first_seq": 11, "highest_seq": True},
            "invalid highest_seq",
        ),
        (
            {"content_sha256": orig_receipt["content_sha256"], "first_seq": 11, "highest_seq": 999},
            "invalid highest_seq",
        ),
        ({"content_sha256": orig_receipt["content_sha256"], "first_seq": 9, "highest_seq": 11}, "invalid first_seq"),
    ):
        bounds_idem.write_text(json.dumps(bad_doc), encoding="utf-8")
        with pytest.raises(ProvrunError, match=err_pat):
            journal.append_batch(eid, 1, [r11], expected_seq=10, idempotency_key="ik-bounds")
    bounds_idem.write_text(json.dumps(orig_receipt), encoding="utf-8")

    # Blank line ignored in valid contiguous batch (assert seq 12 is returned with full record equality)
    r12 = JournalRecord(
        execution_id=eid,
        fencing_epoch=1,
        seq=12,
        attempt_id="att-1",
        event_type="checkpoint_saved",
        payload={"ok": True},
    )
    r12_line = json.dumps(r12.to_dict(), sort_keys=True, separators=(",", ":"), allow_nan=False)
    (epoch_dir / "batch-12.ndjson").write_text("\n" + r12_line + "\n", encoding="utf-8")
    recs_with_12 = journal.read_since(eid, fencing_epoch=1)
    assert recs_with_12[-1] == r12
    (epoch_dir / "batch-12.ndjson").unlink()

    # Empty 0-byte batch, filename/seq mismatch, within-batch gap, and cross-batch duplicate fail closed
    (epoch_dir / "batch-12.ndjson").write_bytes(b"")
    with pytest.raises(ProvrunError, match="empty journal batch file"):
        journal.read_since(eid, fencing_epoch=1)
    (epoch_dir / "batch-12.ndjson").unlink()

    (epoch_dir / "batch-99.ndjson").write_text(json.dumps(r12.to_dict()) + "\n", encoding="utf-8")
    with pytest.raises(ProvrunError, match="starts at seq 12, expected 99"):
        journal.read_since(eid, fencing_epoch=1)
    (epoch_dir / "batch-99.ndjson").unlink()

    r14 = JournalRecord(execution_id=eid, fencing_epoch=1, seq=14, attempt_id="att-1", event_type="e")
    (epoch_dir / "batch-12.ndjson").write_text(
        json.dumps(r12.to_dict()) + "\n" + json.dumps(r14.to_dict()) + "\n", encoding="utf-8"
    )
    with pytest.raises(ProvrunError, match="non-contiguous or out-of-order journal seq"):
        journal.read_since(eid, fencing_epoch=1)
    (epoch_dir / "batch-12.ndjson").unlink()

    # Cross-batch gap (batch-13 without batch-12) and cross-batch duplicate (batch-2 overlapping batch-1's [1, 2])
    r13 = JournalRecord(execution_id=eid, fencing_epoch=1, seq=13, attempt_id="att-1", event_type="e")
    (epoch_dir / "batch-13.ndjson").write_text(json.dumps(r13.to_dict()) + "\n", encoding="utf-8")
    with pytest.raises(ProvrunError, match="duplicate or non-contiguous journal seq 13"):
        journal.read_since(eid, fencing_epoch=1)
    (epoch_dir / "batch-13.ndjson").unlink()

    (epoch_dir / "batch-2.ndjson").write_text(json.dumps(r2.to_dict()) + "\n", encoding="utf-8")
    with pytest.raises(ProvrunError, match="duplicate or non-contiguous journal seq 2"):
        journal.read_since(eid, fencing_epoch=1)
    (epoch_dir / "batch-2.ndjson").unlink()

    # _commit_batch_file os.link NotImplementedError fallback: succeeds with 0o600, and unlinks partial on write failure
    def _no_dirfd_link(src: Any, dst: Any, **kw: Any) -> None:
        raise NotImplementedError("dir_fd unsupported")

    monkeypatch.setattr(os, "link", _no_dirfd_link)
    assert journal.append_batch(eid, 1, [r12], expected_seq=11, idempotency_key="fb-ok") == 12
    fb_batch = epoch_dir / "batch-12.ndjson"
    assert fb_batch.is_file() and (fb_batch.stat().st_mode & 0o777) == 0o600
    assert journal.read_since(eid, fencing_epoch=1)[-1] == r12

    real_write = os.write
    write_calls = {"n": 0}

    def _fail_second_write(fd: int, data: Any) -> int:
        write_calls["n"] += 1
        if write_calls["n"] == 2:
            raise OSError(errno.EIO, "simulated fallback write error")
        return real_write(fd, data)

    monkeypatch.setattr(os, "write", _fail_second_write)
    with pytest.raises(OSError, match="simulated fallback write error"):
        journal.append_batch(eid, 1, [r13], expected_seq=12)
    assert not (epoch_dir / "batch-13.ndjson").exists()
    monkeypatch.setattr(os, "write", real_write)
    monkeypatch.setattr(os, "link", real_link)

    # _fsync_fd suppresses EINVAL/EROFS and re-raises EIO
    for ignorable in (errno.EINVAL, errno.EROFS):
        monkeypatch.setattr(os, "fsync", lambda _fd, err=ignorable: (_ for _ in ()).throw(OSError(err, "unsupported")))
        _fsync_fd(0)
    monkeypatch.setattr(os, "fsync", lambda _fd: (_ for _ in ()).throw(OSError(errno.EIO, "disk io error")))
    with pytest.raises(OSError, match="disk io error"):
        _fsync_fd(0)
    monkeypatch.undo()

    # Single-field tampering rejected separately: wrong execution_id (same epoch) and wrong epoch (same execution_id)
    eid_other = new_execution_id()
    wrong_exec_dir = work_dir / eid_other / "journal" / "epoch-1"
    wrong_exec_dir.mkdir(parents=True)
    (wrong_exec_dir / "batch-1.ndjson").write_bytes((epoch_dir / "batch-1.ndjson").read_bytes())
    with pytest.raises(ProvrunError, match="does not match"):
        journal.read_since(eid_other, fencing_epoch=1)
    with pytest.raises(ProvrunError, match="does not match"):
        journal.read_since(eid_other)

    wrong_epoch_dir = work_dir / eid / "journal" / "epoch-2"
    wrong_epoch_dir.mkdir(parents=True)
    (wrong_epoch_dir / "batch-1.ndjson").write_bytes((epoch_dir / "batch-1.ndjson").read_bytes())
    with pytest.raises(ProvrunError, match="does not match"):
        journal.read_since(eid, fencing_epoch=2)
    with pytest.raises(ProvrunError, match="does not match"):
        journal.read_since(eid)
    (wrong_epoch_dir / "batch-1.ndjson").unlink()
    wrong_epoch_dir.rmdir()

    # Corrupt UTF-8, NaN JSON, directory-as-file, FIFO (non-blocking), symlink file, oversized read, non-dir segment
    (epoch_dir / "batch-98.ndjson").write_bytes(b"\xff\xfe")
    with pytest.raises(ProvrunError, match="corrupt UTF-8"):
        journal.read_since(eid, fencing_epoch=1)
    (epoch_dir / "batch-98.ndjson").unlink()

    (epoch_dir / "batch-97.ndjson").write_text('{"x": NaN}\n', encoding="utf-8")
    with pytest.raises(ProvrunError, match="corrupt JSON"):
        journal.read_since(eid, fencing_epoch=1)
    (epoch_dir / "batch-97.ndjson").unlink()

    (epoch_dir / "batch-96.ndjson").mkdir()
    with pytest.raises(ProvrunError, match="not a regular file"):
        journal.read_since(eid, fencing_epoch=1)
    (epoch_dir / "batch-96.ndjson").rmdir()

    fifo_path = epoch_dir / "batch-94.ndjson"
    os.mkfifo(fifo_path)
    try:
        with pytest.raises(ProvrunError, match="not a regular file"):
            journal.read_since(eid, fencing_epoch=1)
    finally:
        fifo_path.unlink()

    link_target = tmp_path / "outside_batch.ndjson"
    link_target.write_bytes(r3_bytes)
    os.symlink(link_target, epoch_dir / "batch-95.ndjson")
    with pytest.raises(ProvrunError, match="symlink"):
        journal.read_since(eid, fencing_epoch=1)
    (epoch_dir / "batch-95.ndjson").unlink()

    ep_fd = os.open(str(epoch_dir), os.O_RDONLY)
    try:
        with pytest.raises(ProvrunError, match="exceeds maximum size"):
            _read_file_nofollow(ep_fd, "batch-1.ndjson", max_bytes=8)
    finally:
        os.close(ep_fd)

    bad_eid = new_execution_id()
    (work_dir / bad_eid).write_text("not-a-dir", encoding="utf-8")
    with pytest.raises(ProvrunError, match="not a directory"):
        journal.read_since(bad_eid)


def test_local_file_journal_backend_flock_mutual_exclusion(tmp_path: Path) -> None:
    """append_batch() serializes concurrent writers via LOCK_EX and keeps receipts consistent."""
    work_dir = tmp_path / "jflock"
    journal = LocalFileJournalBackend(work_dir)
    eid = new_execution_id()
    r1 = JournalRecord(execution_id=eid, fencing_epoch=1, seq=1, attempt_id="att-1", event_type="checkpoint_saved")
    assert journal.append_batch(eid, 1, [r1], expected_seq=0) == 1

    # 1. Holding LOCK_EX on the epoch directory blocks a concurrent append_batch() until released.
    epoch_dir = work_dir / eid / "journal" / "epoch-1"
    hold_fd = os.open(str(epoch_dir), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    started = threading.Event()
    finished = threading.Event()
    worker_result: dict[str, Any] = {}
    r2 = JournalRecord(execution_id=eid, fencing_epoch=1, seq=2, attempt_id="att-1", event_type="checkpoint_saved")

    def _blocked_writer() -> None:
        started.set()
        try:
            worker_result["seq"] = journal.append_batch(eid, 1, [r2], expected_seq=1)
        except BaseException as exc:
            worker_result["error"] = exc
        finally:
            finished.set()

    try:
        fcntl.flock(hold_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        t = threading.Thread(target=_blocked_writer)
        t.start()
        assert started.wait(timeout=2.0)
        assert not finished.wait(timeout=0.15), "append_batch() bypassed epoch LOCK_EX"
    finally:
        fcntl.flock(hold_fd, fcntl.LOCK_UN)
        os.close(hold_fd)

    t.join(timeout=5.0)
    assert finished.is_set()
    assert "error" not in worker_result
    assert worker_result["seq"] == 2
    assert journal.read_since(eid, fencing_epoch=1) == [r1, r2]

    # 2. Two threads racing distinct batches with the same idempotency_key serialize to one winner + one fenced error.
    barrier = threading.Barrier(2)
    r3_a = JournalRecord(
        execution_id=eid, fencing_epoch=1, seq=3, attempt_id="att-1", event_type="checkpoint_saved", payload={"w": "a"}
    )
    r3_b = JournalRecord(
        execution_id=eid, fencing_epoch=1, seq=3, attempt_id="att-1", event_type="checkpoint_saved", payload={"w": "b"}
    )
    outcomes: list[tuple[str, Any]] = []
    outcomes_lock = threading.Lock()

    def _race_writer(rec: JournalRecord, label: str) -> None:
        barrier.wait(timeout=2.0)
        try:
            res = journal.append_batch(eid, 1, [rec], expected_seq=2, idempotency_key="shared-race-key")
            with outcomes_lock:
                outcomes.append((label, res))
        except ExecutionFencedError as exc:
            with outcomes_lock:
                outcomes.append((label, exc))

    t_a = threading.Thread(target=_race_writer, args=(r3_a, "a"))
    t_b = threading.Thread(target=_race_writer, args=(r3_b, "b"))
    t_a.start()
    t_b.start()
    t_a.join(timeout=5.0)
    t_b.join(timeout=5.0)

    wins = [(lbl, val) for lbl, val in outcomes if val == 3]
    fenced = [(lbl, val) for lbl, val in outcomes if isinstance(val, ExecutionFencedError)]
    assert len(wins) == 1
    assert len(fenced) == 1
    winner_rec = r3_a if wins[0][0] == "a" else r3_b
    assert journal.read_since(eid, fencing_epoch=1) == [r1, r2, winner_rec]
    idem_path = epoch_dir / f".idem-{hashlib.sha256(b'shared-race-key').hexdigest()}.json"
    receipt = json.loads(idem_path.read_text(encoding="utf-8"))
    winner_bytes = (
        json.dumps(winner_rec.to_dict(), sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
    ).encode("utf-8")
    assert receipt["content_sha256"] == hashlib.sha256(winner_bytes).hexdigest()
    assert receipt["first_seq"] == 3
    assert receipt["highest_seq"] == 3
