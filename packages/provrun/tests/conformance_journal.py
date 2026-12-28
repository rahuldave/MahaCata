"""Shared conformance test suite for Stage 2 JournalBackend implementations."""

from __future__ import annotations

import hashlib
import os
import stat
from abc import ABC, abstractmethod
from pathlib import Path

import pytest

from provrun.errors import ExecutionFencedError, ProvrunError, RunSettingError
from provrun.journal import JournalBackend, JournalRecord, LocalFileJournalBackend
from provrun.orchestrator import new_execution_id


class JournalBackendConformance(ABC):
    """Reusable conformance suite verifying Stage 2 JournalBackend invariants."""

    @abstractmethod
    def make_journal(self, tmp_path: Path) -> JournalBackend:
        """Create a fresh JournalBackend isolated inside tmp_path."""

    def test_append_read_expected_seq_and_idempotency(self, tmp_path: Path) -> None:
        """Verify batch append ordering, earlier-batch replay, conflict detection, and multi-epoch reads."""
        journal = self.make_journal(tmp_path)
        eid = new_execution_id()

        r1 = JournalRecord(
            execution_id=eid,
            fencing_epoch=1,
            seq=1,
            attempt_id="att-1",
            event_type="checkpoint_saved",
            payload={"step_seq": 1},
            domain_refs=("run://acme/ops/dev/default/default/run-1",),
            created_at="2026-12-24T00:00:00.000000Z",
        )
        r2 = JournalRecord(
            execution_id=eid,
            fencing_epoch=1,
            seq=2,
            attempt_id="att-1",
            event_type="wait_opened",
            payload={"wait_id": "wait-1"},
            created_at="2026-12-24T00:00:01.000000Z",
        )

        high = journal.append_batch(eid, 1, [r1, r2], expected_seq=0, idempotency_key="batch-a")
        assert high == 2

        # Exact replay with same idempotency_key succeeds.
        assert journal.append_batch(eid, 1, [r1, r2], expected_seq=0, idempotency_key="batch-a") == 2

        # Same idempotency_key with different content fails closed.
        r2_diff = JournalRecord(**{**r2.__dict__, "payload": {"wait_id": "wait-DIFF"}})
        with pytest.raises(ExecutionFencedError, match="different content"):
            journal.append_batch(eid, 1, [r1, r2_diff], expected_seq=0, idempotency_key="batch-a")

        # Stale expected_seq fails closed; valid next batch succeeds.
        r3 = JournalRecord(
            execution_id=eid,
            fencing_epoch=1,
            seq=3,
            attempt_id="att-1",
            event_type="effect_started",
            payload={"effect_key": "k1"},
            created_at="2026-12-24T00:00:02.000000Z",
        )
        with pytest.raises(RunSettingError, match="expected_seq"):
            journal.append_batch(eid, 1, [r3], expected_seq=1)
        assert journal.append_batch(eid, 1, [r3], expected_seq=2, idempotency_key="batch-b") == 3

        # Replaying an earlier batch idempotency_key after a newer batch landed returns that batch's last_seq.
        assert journal.append_batch(eid, 1, [r1, r2], expected_seq=0, idempotency_key="batch-a") == 2

        # Multi-epoch read ordering (including numeric ordering epoch-2 vs epoch-10).
        e2_r1 = JournalRecord(
            execution_id=eid,
            fencing_epoch=2,
            seq=1,
            attempt_id="att-2",
            event_type="attempt_recovered",
            payload={"from": 1},
            created_at="2026-12-24T00:00:03.000000Z",
        )
        e10_r1 = JournalRecord(
            execution_id=eid,
            fencing_epoch=10,
            seq=1,
            attempt_id="att-10",
            event_type="attempt_recovered",
            payload={"from": 9},
            created_at="2026-12-24T00:00:04.000000Z",
        )
        assert journal.append_batch(eid, 2, [e2_r1], expected_seq=0) == 1
        assert journal.append_batch(eid, 10, [e10_r1], expected_seq=0) == 1

        epoch1_after_1 = journal.read_since(eid, after_seq=1, fencing_epoch=1)
        assert epoch1_after_1 == [r2, r3]
        all_recs = journal.read_since(eid, after_seq=0)
        assert all_recs == [r1, r2, r3, e2_r1, e10_r1]
        all_after_1 = journal.read_since(eid, after_seq=1)
        assert all_after_1 == [r2, r3]


class TestLocalFileJournalBackendConformance(JournalBackendConformance):
    """Run the shared JournalBackend conformance suite plus local fsync/O_NOFOLLOW/crash tests."""

    def make_journal(self, tmp_path: Path) -> JournalBackend:
        """Create a fresh LocalFileJournalBackend under tmp_path."""
        return LocalFileJournalBackend(tmp_path / "executions")

    def test_crash_before_receipt_idempotency_and_fsync(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify fsync calls, 0o700/0o600 permissions, and crash-before-receipt idempotency matching."""
        work_dir = tmp_path / "executions"
        journal = LocalFileJournalBackend(work_dir)
        eid = new_execution_id()
        warmup = JournalRecord(
            execution_id=eid,
            fencing_epoch=1,
            seq=1,
            attempt_id="att-1",
            event_type="checkpoint_saved",
            payload={"step": 0},
            created_at="2026-12-24T00:00:00.000000Z",
        )
        assert journal.append_batch(eid, 1, [warmup], expected_seq=0, idempotency_key="idem-warmup") == 1
        rec = JournalRecord(
            execution_id=eid,
            fencing_epoch=1,
            seq=2,
            attempt_id="att-1",
            event_type="checkpoint_saved",
            payload={"step": 1},
            created_at="2026-12-24T00:00:01.000000Z",
        )
        fsync_kinds: list[str] = []
        real_fsync = os.fsync

        def _track_fsync(fd: int) -> None:
            """Record fsync target kind (reg vs dir) and forward to os.fsync."""
            st = os.fstat(fd)
            if stat.S_ISDIR(st.st_mode):
                fsync_kinds.append("dir")
            elif stat.S_ISREG(st.st_mode):
                fsync_kinds.append("reg")
            else:
                fsync_kinds.append("other")
            real_fsync(fd)

        monkeypatch.setattr(os, "fsync", _track_fsync)
        assert journal.append_batch(eid, 1, [rec], expected_seq=1, idempotency_key="idem-crash") == 2
        # Exact durability order: batch file -> epoch dir -> receipt file -> epoch dir.
        assert fsync_kinds == ["reg", "dir", "reg", "dir"]

        epoch_dir = work_dir / eid / "journal" / "epoch-1"
        idem_file = epoch_dir / f".idem-{hashlib.sha256(b'idem-crash').hexdigest()}.json"
        batch_file = epoch_dir / "batch-2.ndjson"
        assert (epoch_dir.stat().st_mode & 0o777) == 0o700
        assert batch_file.is_file() and (batch_file.stat().st_mode & 0o777) == 0o600
        assert idem_file.is_file() and (idem_file.stat().st_mode & 0o777) == 0o600

        # Simulate crash AFTER batch-2.ndjson fsync and BEFORE .idem-*.json write.
        idem_file.unlink()
        assert journal.append_batch(eid, 1, [rec], expected_seq=1, idempotency_key="idem-crash") == 2
        assert idem_file.is_file() and (idem_file.stat().st_mode & 0o777) == 0o600

        # Retrying with modified content after receipt loss must still fail closed.
        idem_file.unlink()
        rec_diff = JournalRecord(**{**rec.__dict__, "payload": {"step": 999}})
        with pytest.raises(ExecutionFencedError, match="already exists"):
            journal.append_batch(eid, 1, [rec_diff], expected_seq=1, idempotency_key="idem-crash")

    def test_rejects_traversal_and_symlinks_with_o_nofollow(self, tmp_path: Path) -> None:
        """Verify traversal IDs and symlinked journal directories are rejected."""
        work_dir = tmp_path / "executions"
        journal = LocalFileJournalBackend(work_dir)
        with pytest.raises(RunSettingError, match="invalid execution_id"):
            journal.read_since("exec..escape")

        eid = new_execution_id()
        outside = tmp_path / "outside"
        outside.mkdir()
        (work_dir / eid).mkdir(parents=True)
        os.symlink(outside, work_dir / eid / "journal")

        rec = JournalRecord(
            execution_id=eid,
            fencing_epoch=1,
            seq=1,
            attempt_id="att-1",
            event_type="checkpoint_saved",
            created_at="2026-12-24T00:00:00.000000Z",
        )
        with pytest.raises(ProvrunError, match="symlink"):
            journal.append_batch(eid, 1, [rec], expected_seq=0)
        with pytest.raises(ProvrunError, match="symlink"):
            journal.read_since(eid)
