"""Stage 2B-4 tests: PydanticAIBackend checkpoints, DeferredToolRequests, Code Mode pause, and steering."""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import io
import json
import os
import stat
import subprocess
import sys
import tarfile
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from provcat import Catalog
from provevi.checks import verify
from provevi.events import sha256_bytes
from provevi.live import shown_at
from provevi.profiles import HumanInLoopPolicy, ProfilePolicy
from provevi.store import FolderRecord
from provrun import (
    AgentSpec,
    CheckpointRecord,
    EffectInterpreter,
    ExecutionFencedError,
    ExecutionHandle,
    LocalFileJournalBackend,
    RunContext,
    RunPausedSignal,
    RunSettingError,
    SqliteExecutionStore,
    StubBroker,
    read_checkpoint_blob,
    restore_scratch_turns,
    restore_workspace_delta,
    run_agent,
    snapshot_scratch_turns,
    snapshot_workspace_delta,
    use_effect_interpreter,
    write_checkpoint_blob,
)
from provrun.backends.pydantic_ai import PydanticAIBackend
from provrun.code_sandbox import CodeTurnResult
from provrun.durability_store import WaitRecord
from provrun.evidence import read_events
from provrun.resolve import ProvcatResolver
from provrun.spec import RunSpec
from provrun.tools import Tool, ToolRegistry
from pydantic_ai import ApprovalRequired, CallDeferred, DeferredToolRequests
from pydantic_ai.messages import (
    ModelMessage,
    ModelMessagesTypeAdapter,
    ModelRequest,
    ModelResponse,
    TextPart,
    ToolCallPart,
    UserPromptPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel


def _make_registry(*tools: Tool) -> ToolRegistry:
    """Create a ToolRegistry containing the given in-process tools."""
    reg = ToolRegistry()
    for t in tools:
        reg.add(t)
    return reg


@contextlib.contextmanager
def _open_ctx(
    runs_root: Path,
    run_id: str,
    *,
    on_text: Any = None,
) -> Iterator[RunContext]:
    """Open a RunContext backed by runs_root and seal it cleanly on exit."""
    ctx = RunContext.open(
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        broker=StubBroker([], physical_schemes=set()),
        resolver=ProvcatResolver(None),
        runs_root=runs_root,
        run_id=run_id,
    )
    if on_text is not None:
        ctx.on_text = on_text
    err: BaseException | None = None
    paused: RunPausedSignal | None = None
    try:
        yield ctx
    except RunPausedSignal as ps:
        paused = ps
        raise
    except BaseException as exc:
        err = exc
        raise
    finally:
        if paused is not None:
            ctx.finish(None, status="paused", pause_data=paused.pause_data)
        else:
            ctx.finish(err)


def _setup_exec(
    tmp_path: Path,
    *,
    exec_id: str = "exec-2b4-1",
    attempt_id: str = "attempt-1",
    mode: str = "live",
    profile_policy: Any = None,
    with_journal: bool = False,
) -> tuple[SqliteExecutionStore, EffectInterpreter, Path, LocalFileJournalBackend | None]:
    """Create a SQLite execution store with an active worker lease and bound EffectInterpreter."""
    store = SqliteExecutionStore(tmp_path / "execs.sqlite")
    store.upsert(
        ExecutionHandle(
            execution_id=exec_id,
            kind="single_run",
            orchestrator_name="local_process",
            topology="in_process",
            status="running",
            run_ids=(),
            requested_by="alice",
            event_log_path=str(tmp_path / f"{exec_id}.ndjson"),
            started_at="2026-01-01T00:00:00.000000Z",
        )
    )
    lease = store.acquire_lease(exec_id, attempt_id=attempt_id, worker_node_id="node-1", lease_seconds=120.0)
    blob_root = tmp_path / "blobs"
    journal = LocalFileJournalBackend(tmp_path / "journal") if with_journal else None
    interp = EffectInterpreter(
        execution_id=exec_id,
        attempt_id=lease.attempt_id,
        fencing_epoch=lease.fencing_epoch,
        store=store,
        blob_root=blob_root,
        mode=mode,
        requested_by_principal_id="user:alice",
        requested_by_actor="alice",
        profile_policy=profile_policy,
        journal=journal,
    )
    return store, interp, blob_root, journal


def _make_run_spec(
    tmp_path: Path,
    run_id: str,
    *,
    workspace_dir: Path | None = None,
    workspace_source_dir: Path | None = None,
    profile: Any = None,
    code_sandbox_session: Any = None,
    execution_id: str | None = None,
) -> RunSpec:
    """Create a confined RunSpec with input, output, and scratch directories."""
    base = tmp_path / f"run-{run_id}"
    in_dir = base / "input"
    out_dir = base / "output"
    scr_dir = base / "scratch"
    for d in (in_dir, out_dir, scr_dir):
        d.mkdir(parents=True, exist_ok=True)
    return RunSpec(
        run_id=run_id,
        inputs=[],
        input_dir=in_dir,
        output_dir=out_dir,
        scratch_dir=scr_dir,
        workspace_dir=workspace_dir,
        workspace_source_dir=workspace_source_dir,
        profile=profile,
        code_sandbox_session=code_sandbox_session,
        execution_id=execution_id,
    )


def _advance_attempt(
    store: SqliteExecutionStore,
    exec_id: str,
    blob_root: Path,
    *,
    attempt_id: str = "attempt-2",
    mode: str = "recovery",
    profile_policy: Any = None,
    journal: LocalFileJournalBackend | None = None,
) -> EffectInterpreter:
    """Park/queue an execution and acquire the next attempt's fenced lease."""
    handle = store.get(exec_id)
    assert handle is not None
    store.upsert(ExecutionHandle(**{**handle.__dict__, "status": "queued"}))
    lease = store.acquire_lease(exec_id, attempt_id=attempt_id, worker_node_id="node-1", lease_seconds=120.0)
    handle2 = store.get(exec_id)
    assert handle2 is not None
    store.upsert(ExecutionHandle(**{**handle2.__dict__, "status": "running"}))
    return EffectInterpreter(
        execution_id=exec_id,
        attempt_id=lease.attempt_id,
        fencing_epoch=lease.fencing_epoch,
        store=store,
        blob_root=blob_root,
        mode=mode,
        requested_by_principal_id="user:alice",
        requested_by_actor="alice",
        profile_policy=profile_policy,
        journal=journal,
    )


def _make_tar_gz(members: list[tuple[tarfile.TarInfo, bytes | None]]) -> bytes:
    """Build a raw gzipped tar archive for adversarial extraction tests."""
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0) as gz:
        with tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tf:
            for ti, payload in members:
                tf.addfile(ti, io.BytesIO(payload) if payload is not None else None)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# 1. Lazy import invariant
# ---------------------------------------------------------------------------


def test_import_provrun_checkpoints_keeps_pydantic_and_logfire_lazy() -> None:
    """Importing provrun and its checkpoint helpers must never eagerly import pydantic or logfire."""
    code = (
        "import sys\n"
        "import provrun\n"
        "from provrun import write_checkpoint_blob, read_checkpoint_blob, "
        "snapshot_scratch_turns, restore_scratch_turns, snapshot_workspace_delta, restore_workspace_delta\n"
        "assert 'pydantic' not in sys.modules, 'pydantic eagerly imported'\n"
        "assert 'logfire' not in sys.modules, 'logfire eagerly imported'\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


# ---------------------------------------------------------------------------
# 2. checkpoints.py blob & snapshot security/unit tests
# ---------------------------------------------------------------------------


def test_checkpoint_blob_roundtrip_permissions_and_tamper_checks(tmp_path: Path) -> None:
    """Checkpoint blobs enforce 0o700 dir, 0o600 file, SHA-256 verification, and O_NOFOLLOW."""
    blob_root = tmp_path / "cp_blobs"
    payload = b'{"hello": "world"}'
    uri, digest = write_checkpoint_blob(blob_root, kind="messages", data=payload)
    assert uri == f"checkpoint://messages.{digest}.blob"
    assert digest == sha256_bytes(payload)
    if os.name == "posix":
        assert stat.S_IMODE(os.lstat(blob_root).st_mode) == 0o700
        blob_file = blob_root / f"messages.{digest}.blob"
        assert stat.S_IMODE(os.lstat(blob_file).st_mode) == 0o600

    assert read_checkpoint_blob(blob_root, uri=uri, expected_sha256=digest, expected_kind="messages") == payload

    # Input validation
    with pytest.raises(RunSettingError, match="kind"):
        write_checkpoint_blob(blob_root, kind="invalid", data=b"x")
    with pytest.raises(RunSettingError, match="bytes"):
        write_checkpoint_blob(blob_root, kind="messages", data="str")  # type: ignore[arg-type]
    with pytest.raises(RunSettingError, match="positive integer"):
        write_checkpoint_blob(blob_root, kind="messages", data=b"x", max_bytes=True)  # type: ignore[arg-type]
    with pytest.raises(RunSettingError, match="exceeds limit"):
        write_checkpoint_blob(blob_root, kind="messages", data=b"12345", max_bytes=4)

    with pytest.raises(RunSettingError, match="string"):
        read_checkpoint_blob(blob_root, uri=123)  # type: ignore[arg-type]
    with pytest.raises(RunSettingError, match="invalid checkpoint blob uri"):
        read_checkpoint_blob(blob_root, uri="file:///etc/passwd")
    with pytest.raises(RunSettingError, match="expected_kind"):
        read_checkpoint_blob(blob_root, uri=uri, expected_kind="bad")
    with pytest.raises(RunSettingError, match="has kind"):
        read_checkpoint_blob(blob_root, uri=uri, expected_kind="scratch")
    with pytest.raises(RunSettingError, match="invalid expected_sha256"):
        read_checkpoint_blob(blob_root, uri=uri, expected_sha256="not-hex")
    with pytest.raises(RunSettingError, match="does not match"):
        read_checkpoint_blob(blob_root, uri=uri, expected_sha256="0" * 64)
    with pytest.raises(RunSettingError, match="exceeds limit"):
        read_checkpoint_blob(blob_root, uri=uri, max_bytes=4)
    with pytest.raises(RunSettingError, match="cannot open checkpoint blob"):
        read_checkpoint_blob(blob_root, uri=f"checkpoint://messages.{'f' * 64}.blob")

    # Tampered content fails SHA-256 verification
    blob_file = blob_root / f"messages.{digest}.blob"
    blob_file.write_bytes(b"tampered")
    os.chmod(blob_file, 0o600)
    with pytest.raises(RunSettingError, match="SHA-256 verification"):
        read_checkpoint_blob(blob_root, uri=uri)

    # Unsafe file permissions rejected
    blob_file.write_bytes(payload)
    os.chmod(blob_file, 0o644)
    with pytest.raises(RunSettingError, match="unsafe permissions"):
        read_checkpoint_blob(blob_root, uri=uri)
    os.chmod(blob_file, 0o600)

    # Hardlink rejected
    hardlink = tmp_path / "hardlink.blob"
    os.link(blob_file, hardlink)
    try:
        with pytest.raises(RunSettingError, match="hard link"):
            read_checkpoint_blob(blob_root, uri=uri)
    finally:
        hardlink.unlink()

    # Symlink blob rejected
    target = tmp_path / "target.blob"
    target.write_bytes(payload)
    blob_file.unlink()
    os.symlink(target, blob_file)
    with pytest.raises(RunSettingError, match="cannot open checkpoint blob"):
        read_checkpoint_blob(blob_root, uri=uri)
    blob_file.unlink()

    # Directory masquerading as blob rejected
    blob_file.mkdir()
    with pytest.raises(RunSettingError, match="not a regular file"):
        read_checkpoint_blob(blob_root, uri=uri)
    blob_file.rmdir()

    # Symlink and unsafe-permission blob_root rejected
    sym_root = tmp_path / "sym_blobs"
    os.symlink(blob_root, sym_root)
    with pytest.raises(RunSettingError, match="must not be a symlink"):
        write_checkpoint_blob(sym_root, kind="messages", data=b"x")
    bad_root = tmp_path / "world_blobs"
    bad_root.mkdir(mode=0o755)
    os.chmod(bad_root, 0o755)
    with pytest.raises(RunSettingError, match="unsafe permissions"):
        write_checkpoint_blob(bad_root, kind="messages", data=b"x")
    with pytest.raises(RunSettingError, match="cannot open checkpoint blob_root"):
        read_checkpoint_blob(tmp_path / "missing_blobs", uri=uri)
    bad_parent = tmp_path / "file_as_parent"
    bad_parent.write_text("x", encoding="utf-8")
    with pytest.raises(RunSettingError, match="cannot create checkpoint blob_root"):
        write_checkpoint_blob(bad_parent / "sub", kind="messages", data=b"x")


def test_scratch_turns_snapshot_restore_and_security_guards(tmp_path: Path) -> None:
    """/scratch/turns/ snapshots are deterministic, O_NOFOLLOW, capped, and reject malicious archives."""
    blob_root = tmp_path / "blobs"
    scr1 = tmp_path / "scratch1"
    scr1.mkdir()

    # Absent or empty turns/ returns None
    assert snapshot_scratch_turns(scr1, blob_root) is None
    (scr1 / "turns").mkdir()
    assert snapshot_scratch_turns(scr1, blob_root) is None

    # Populate files + symlink + hardlink (links skipped without following)
    (scr1 / "turns" / "turn_1_stdout.txt").write_text("hello turn 1\n", encoding="utf-8")
    (scr1 / "turns" / "nested").mkdir()
    (scr1 / "turns" / "nested" / "data.txt").write_bytes(b"\x00\x01\x02")
    secret = tmp_path / "secret.txt"
    secret.write_text("SECRET", encoding="utf-8")
    os.symlink(secret, scr1 / "turns" / "evil_link.txt")
    hl_src = tmp_path / "hl_src.txt"
    hl_src.write_text("HARDLINK", encoding="utf-8")
    os.link(hl_src, scr1 / "turns" / "hardlinked.txt")

    uri1 = snapshot_scratch_turns(scr1, blob_root)
    uri2 = snapshot_scratch_turns(scr1, blob_root)
    assert uri1 is not None
    assert uri1 == uri2  # deterministic archive bytes

    # Restore into fresh scratch dir
    scr2 = tmp_path / "scratch2"
    scr2.mkdir()
    restored = restore_scratch_turns(scr2, blob_root, snapshot_uri=uri1)
    assert restored == ["nested/data.txt", "turn_1_stdout.txt"]
    assert (scr2 / "turns" / "turn_1_stdout.txt").read_text(encoding="utf-8") == "hello turn 1\n"
    assert (scr2 / "turns" / "nested" / "data.txt").read_bytes() == b"\x00\x01\x02"
    assert not (scr2 / "turns" / "evil_link.txt").exists()
    assert not (scr2 / "turns" / "hardlinked.txt").exists()

    # Caps enforced on snapshot
    with pytest.raises(RunSettingError, match="file limit"):
        snapshot_scratch_turns(scr1, blob_root, max_files=1)
    with pytest.raises(RunSettingError, match="uncompressed byte limit"):
        snapshot_scratch_turns(scr1, blob_root, max_uncompressed_bytes=4)
    with pytest.raises(RunSettingError, match="archive size"):
        snapshot_scratch_turns(scr1, blob_root, max_archive_bytes=10)

    # Symlink scratch_dir or turns/ rejected
    sym_scr = tmp_path / "sym_scr"
    os.symlink(scr1, sym_scr)
    with pytest.raises(RunSettingError, match="must not be a symlink"):
        snapshot_scratch_turns(sym_scr, blob_root)
    bad_scr = tmp_path / "bad_scr"
    bad_scr.mkdir()
    os.symlink(tmp_path, bad_scr / "turns")
    with pytest.raises(RunSettingError, match="cannot open /scratch/turns safely"):
        snapshot_scratch_turns(bad_scr, blob_root)

    # Refuses to overwrite symlink or directory on restore
    scr3 = tmp_path / "scratch3"
    (scr3 / "turns").mkdir(parents=True)
    os.symlink(secret, scr3 / "turns" / "turn_1_stdout.txt")
    with pytest.raises(RunSettingError, match="non-regular file or symlink"):
        restore_scratch_turns(scr3, blob_root, snapshot_uri=uri1)

    # Malicious archives rejected: symlink entry, traversal, duplicate, bad gzip, trailing bytes, zip-bomb
    ti_sym = tarfile.TarInfo("link.txt")
    ti_sym.type = tarfile.SYMTYPE
    ti_sym.linkname = "/etc/passwd"
    sym_uri, _ = write_checkpoint_blob(blob_root, kind="scratch", data=_make_tar_gz([(ti_sym, None)]))
    with pytest.raises(RunSettingError, match="non-regular tar entry"):
        restore_scratch_turns(scr2, blob_root, snapshot_uri=sym_uri)

    ti_trav = tarfile.TarInfo("../escape.txt")
    ti_trav.size = 1
    trav_uri, _ = write_checkpoint_blob(blob_root, kind="scratch", data=_make_tar_gz([(ti_trav, b"x")]))
    with pytest.raises(RunSettingError, match="disallowed path segment"):
        restore_scratch_turns(scr2, blob_root, snapshot_uri=trav_uri)

    ti_dup1 = tarfile.TarInfo("dup.txt")
    ti_dup1.size = 1
    ti_dup2 = tarfile.TarInfo("dup.txt")
    ti_dup2.size = 1
    dup_uri, _ = write_checkpoint_blob(blob_root, kind="scratch", data=_make_tar_gz([(ti_dup1, b"a"), (ti_dup2, b"b")]))
    with pytest.raises(RunSettingError, match="duplicate entry"):
        restore_scratch_turns(scr2, blob_root, snapshot_uri=dup_uri)

    bad_gz_uri, _ = write_checkpoint_blob(blob_root, kind="scratch", data=b"not-gzip")
    with pytest.raises(RunSettingError, match="invalid gzip"):
        restore_scratch_turns(scr2, blob_root, snapshot_uri=bad_gz_uri)

    valid_gz = read_checkpoint_blob(blob_root, uri=uri1, expected_kind="scratch")
    trail_uri, _ = write_checkpoint_blob(blob_root, kind="scratch", data=valid_gz + b"extra")
    with pytest.raises(RunSettingError, match="trailing bytes"):
        restore_scratch_turns(scr2, blob_root, snapshot_uri=trail_uri)

    trunc_uri, _ = write_checkpoint_blob(blob_root, kind="scratch", data=valid_gz[:-5])
    with pytest.raises(RunSettingError, match="truncated|invalid gzip"):
        restore_scratch_turns(scr2, blob_root, snapshot_uri=trunc_uri)

    # Zip-bomb: 200 KiB of zeros compresses tiny, exceeds tiny max_uncompressed_bytes cap
    ti_big = tarfile.TarInfo("zeros.bin")
    ti_big.size = 200 * 1024
    bomb_uri, _ = write_checkpoint_blob(blob_root, kind="scratch", data=_make_tar_gz([(ti_big, b"\x00" * ti_big.size)]))
    with pytest.raises(RunSettingError, match="decompressed size limit|uncompressed byte limit"):
        restore_scratch_turns(scr2, blob_root, snapshot_uri=bomb_uri, max_files=1, max_uncompressed_bytes=1024)

    # Non-tar payload inside valid gzip rejected
    not_tar_gz = gzip.compress(b"not a tar archive at all")
    not_tar_uri, _ = write_checkpoint_blob(blob_root, kind="scratch", data=not_tar_gz)
    with pytest.raises(RunSettingError, match="invalid tar"):
        restore_scratch_turns(scr2, blob_root, snapshot_uri=not_tar_uri)


def test_workspace_delta_snapshot_restore_and_validation(tmp_path: Path) -> None:
    """/workspace delta captures added, modified, and deleted files relative to baseline_dir."""
    blob_root = tmp_path / "blobs"
    baseline = tmp_path / "ws_base"
    ws1 = tmp_path / "ws1"
    for d in (baseline, ws1):
        (d / "sub").mkdir(parents=True)
        (d / "keep.txt").write_text("same", encoding="utf-8")
        (d / "edit.txt").write_text("v1", encoding="utf-8")
        (d / "sub" / "remove.txt").write_text("bye", encoding="utf-8")

    # Unchanged workspace produces None
    assert snapshot_workspace_delta(ws1, blob_root, baseline_dir=baseline) is None

    # Apply edits: modify edit.txt, add new.txt, delete sub/remove.txt
    (ws1 / "edit.txt").write_text("v2", encoding="utf-8")
    (ws1 / "new.txt").write_text("added", encoding="utf-8")
    (ws1 / "sub" / "remove.txt").unlink()

    ws_uri = snapshot_workspace_delta(ws1, blob_root, baseline_dir=baseline)
    assert ws_uri is not None

    # Restore onto a fresh copy of baseline
    ws2 = tmp_path / "ws2"
    (ws2 / "sub").mkdir(parents=True)
    (ws2 / "keep.txt").write_text("same", encoding="utf-8")
    (ws2 / "edit.txt").write_text("v1", encoding="utf-8")
    (ws2 / "sub" / "remove.txt").write_text("bye", encoding="utf-8")

    restored, deleted = restore_workspace_delta(ws2, blob_root, snapshot_uri=ws_uri)
    assert restored == ["edit.txt", "new.txt"]
    assert deleted == 1
    assert (ws2 / "keep.txt").read_text(encoding="utf-8") == "same"
    assert (ws2 / "edit.txt").read_text(encoding="utf-8") == "v2"
    assert (ws2 / "new.txt").read_text(encoding="utf-8") == "added"
    assert not (ws2 / "sub" / "remove.txt").exists()

    # Without baseline_dir snapshots all regular files
    ws_all_uri = snapshot_workspace_delta(ws1, blob_root)
    assert ws_all_uri is not None
    ws3 = tmp_path / "ws3"
    ws3.mkdir()
    r3, d3 = restore_workspace_delta(ws3, blob_root, snapshot_uri=ws_all_uri)
    assert r3 == ["edit.txt", "keep.txt", "new.txt"]
    assert d3 == 0

    # Malformed workspace delta archives rejected
    def _ws_archive(entries: dict[str, bytes]) -> str:
        items = []
        for name, data in entries.items():
            ti = tarfile.TarInfo(name)
            ti.size = len(data)
            items.append((ti, data))
        u, _ = write_checkpoint_blob(blob_root, kind="workspace", data=_make_tar_gz(items))
        return u

    with pytest.raises(RunSettingError, match="missing manifest.json"):
        restore_workspace_delta(ws3, blob_root, snapshot_uri=_ws_archive({"files/a.txt": b"1"}))
    with pytest.raises(RunSettingError, match="invalid JSON"):
        restore_workspace_delta(ws3, blob_root, snapshot_uri=_ws_archive({"manifest.json": b"{bad"}))
    with pytest.raises(RunSettingError, match="unsupported schema"):
        restore_workspace_delta(
            ws3, blob_root, snapshot_uri=_ws_archive({"manifest.json": json.dumps({"schema": "v0"}).encode()})
        )
    with pytest.raises(RunSettingError, match="list 'files' and 'deleted'"):
        restore_workspace_delta(
            ws3,
            blob_root,
            snapshot_uri=_ws_archive(
                {
                    "manifest.json": json.dumps(
                        {"schema": "provrun-workspace-delta-v1", "files": "a", "deleted": []}
                    ).encode()
                }
            ),
        )
    with pytest.raises(RunSettingError, match="duplicate file"):
        restore_workspace_delta(
            ws3,
            blob_root,
            snapshot_uri=_ws_archive(
                {
                    "manifest.json": json.dumps(
                        {"schema": "provrun-workspace-delta-v1", "files": ["a.txt", "a.txt"], "deleted": []}
                    ).encode(),
                    "files/a.txt": b"1",
                }
            ),
        )
    with pytest.raises(RunSettingError, match="duplicate deleted"):
        restore_workspace_delta(
            ws3,
            blob_root,
            snapshot_uri=_ws_archive(
                {
                    "manifest.json": json.dumps(
                        {"schema": "provrun-workspace-delta-v1", "files": [], "deleted": ["a.txt", "a.txt"]}
                    ).encode()
                }
            ),
        )
    with pytest.raises(RunSettingError, match="both restore and delete"):
        restore_workspace_delta(
            ws3,
            blob_root,
            snapshot_uri=_ws_archive(
                {
                    "manifest.json": json.dumps(
                        {"schema": "provrun-workspace-delta-v1", "files": ["a.txt"], "deleted": ["a.txt"]}
                    ).encode(),
                    "files/a.txt": b"1",
                }
            ),
        )
    with pytest.raises(RunSettingError, match="unexpected entry"):
        restore_workspace_delta(
            ws3,
            blob_root,
            snapshot_uri=_ws_archive(
                {
                    "manifest.json": json.dumps(
                        {"schema": "provrun-workspace-delta-v1", "files": [], "deleted": []}
                    ).encode(),
                    "extra.txt": b"1",
                }
            ),
        )
    with pytest.raises(RunSettingError, match="do not match"):
        restore_workspace_delta(
            ws3,
            blob_root,
            snapshot_uri=_ws_archive(
                {
                    "manifest.json": json.dumps(
                        {"schema": "provrun-workspace-delta-v1", "files": ["a.txt"], "deleted": []}
                    ).encode(),
                    "files/b.txt": b"1",
                }
            ),
        )
    # Deleting a directory fails closed
    (ws3 / "adir").mkdir()
    with pytest.raises(RunSettingError, match="cannot delete directory"):
        restore_workspace_delta(
            ws3,
            blob_root,
            snapshot_uri=_ws_archive(
                {
                    "manifest.json": json.dumps(
                        {"schema": "provrun-workspace-delta-v1", "files": [], "deleted": ["adir"]}
                    ).encode()
                }
            ),
        )


# ---------------------------------------------------------------------------
# 3. PydanticAIBackend per-turn checkpoints, crash recovery, streaming, replay
# ---------------------------------------------------------------------------


def test_pydantic_ai_per_turn_checkpoints_and_crash_recovery(tmp_path: Path) -> None:
    """Multi-turn runs commit fenced checkpoints and recover without re-running completed turns."""
    store, interp1, blob_root, journal = _setup_exec(tmp_path, with_journal=True)
    tool_calls: list[int] = []

    def add_one(n: int) -> str:
        tool_calls.append(n)
        return str(n + 1)

    registry = _make_registry(Tool("add_one", add_one))

    # Attempt 1: turn 1 calls add_one(41), turn 2 crashes before returning final text
    turn1_calls = 0

    def crash_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        nonlocal turn1_calls
        turn1_calls += 1
        if turn1_calls == 1:
            return ModelResponse(parts=[ToolCallPart("add_one", {"n": 41}, tool_call_id="tc1")])
        raise RuntimeError("simulated crash on turn 2")

    agent = AgentSpec(name="demo", backend="pydantic-ai", model="test", prompt="Compute 41+1", tools=["add_one"])
    runs_root = tmp_path / "runs"
    run1 = _make_run_spec(tmp_path, "r1", execution_id="exec-2b4-1")
    with pytest.raises(RuntimeError, match="simulated crash on turn 2"):
        with _open_ctx(runs_root, "r1") as ctx1:
            backend1 = PydanticAIBackend(
                model=FunctionModel(crash_model), registry=registry, effect_interpreter=interp1
            )
            asyncio.run(backend1.execute(ctx1, agent, run1))

    assert tool_calls == [41]
    cps = store.list_checkpoints("exec-2b4-1")
    assert len(cps) == 1
    assert cps[0].backend_kind == "pydantic_ai"
    assert cps[0].step_seq == 1
    assert cps[0].messages_uri is not None and cps[0].messages_sha256 is not None
    raw_blob = read_checkpoint_blob(
        blob_root, uri=cps[0].messages_uri, expected_sha256=cps[0].messages_sha256, expected_kind="messages"
    )
    saved_msgs = ModelMessagesTypeAdapter.validate_json(raw_blob)
    assert len(saved_msgs) == 3  # UserPrompt, ModelResponse(ToolCall), ModelRequest(ToolReturn)

    # Attempt 2: resumes from checkpoint; turn 1 tool is NOT re-run
    interp2 = _advance_attempt(store, "exec-2b4-1", blob_root, attempt_id="attempt-2", journal=journal)
    seen_turn2_msgs: list[list[ModelMessage]] = []

    def recover_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        seen_turn2_msgs.append(list(messages))
        return ModelResponse(parts=[TextPart("The answer is 42.")])

    run2 = _make_run_spec(tmp_path, "r2", execution_id="exec-2b4-1")
    with _open_ctx(runs_root, "r2") as ctx2:
        backend2 = PydanticAIBackend(model=FunctionModel(recover_model), registry=registry)
        with use_effect_interpreter(interp2):
            res2 = asyncio.run(backend2.execute(ctx2, agent, run2))

    assert res2.output == "The answer is 42."
    assert tool_calls == [41]  # NOT re-executed
    assert len(seen_turn2_msgs) == 1
    assert len(seen_turn2_msgs[0]) == 3
    all_cps = store.list_checkpoints("exec-2b4-1")
    assert len(all_cps) == 2
    assert all_cps[-1].attempt_id == "attempt-2"
    assert all_cps[-1].fencing_epoch == 2

    # historical_replay replays completed final checkpoint with zero model calls
    interp3 = EffectInterpreter(
        execution_id="exec-2b4-1",
        attempt_id="attempt-3",
        fencing_epoch=2,
        store=store,
        blob_root=blob_root,
        mode="historical_replay",
    )

    def forbidden_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        raise AssertionError("model must not be called during historical_replay")

    run3 = _make_run_spec(tmp_path, "r3", execution_id="exec-2b4-1")
    with _open_ctx(runs_root, "r3") as ctx3:
        backend3 = PydanticAIBackend(
            model=FunctionModel(forbidden_model), registry=registry, effect_interpreter=interp3
        )
        res3 = asyncio.run(backend3.execute(ctx3, agent, run3))
    assert res3.output == "The answer is 42."


def test_pydantic_ai_streaming_with_checkpoints(tmp_path: Path) -> None:
    """agent.stream=True streams text via node.stream() while committing checkpoints cleanly."""
    store, interp, blob_root, _ = _setup_exec(tmp_path, exec_id="exec-stream")

    async def stream_fn(messages: list[ModelMessage], info: AgentInfo):
        yield "Hello "
        yield "durable stream!"

    agent = AgentSpec(name="demo", backend="pydantic-ai", model="test", prompt="Say hi", stream=True)
    runs_root = tmp_path / "runs"
    run_spec = _make_run_spec(tmp_path, "rs1", execution_id="exec-stream")
    streamed_chunks: list[str] = []
    with _open_ctx(runs_root, "rs1", on_text=streamed_chunks.append) as ctx:
        backend = PydanticAIBackend(model=FunctionModel(stream_function=stream_fn), effect_interpreter=interp)
        res = asyncio.run(backend.execute(ctx, agent, run_spec))

    assert res.output == "Hello durable stream!"
    assert "".join(streamed_chunks) == "Hello durable stream!"
    assert len(store.list_checkpoints("exec-stream")) == 1


def test_pydantic_ai_durability_validation_and_historical_replay_guards(tmp_path: Path) -> None:
    """Mismatched execution_id, corrupt checkpoints, and historical_replay mutations fail closed."""
    store, interp, blob_root, _ = _setup_exec(tmp_path, exec_id="exec-val")
    agent = AgentSpec(name="demo", backend="pydantic-ai", model="test", prompt="hi")
    runs_root = tmp_path / "runs"

    # execution_id mismatch
    run_bad = _make_run_spec(tmp_path, "rv1", execution_id="exec-other")
    with _open_ctx(runs_root, "rv1") as ctx:
        backend = PydanticAIBackend(
            model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
            effect_interpreter=interp,
        )
        with pytest.raises(RunSettingError, match="does not match"):
            asyncio.run(backend.execute(ctx, agent, run_bad))

    # historical_replay forbids live model calls when no completed checkpoint exists
    hr_interp = EffectInterpreter(
        execution_id="exec-val",
        attempt_id="attempt-1",
        fencing_epoch=1,
        store=store,
        blob_root=blob_root,
        mode="historical_replay",
    )
    run_hr = _make_run_spec(tmp_path, "rv2", execution_id="exec-val")
    with _open_ctx(runs_root, "rv2") as ctx:
        backend = PydanticAIBackend(
            model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
            effect_interpreter=hr_interp,
        )
        with pytest.raises(RunSettingError, match="historical_replay forbids live model calls"):
            asyncio.run(backend.execute(ctx, agent, run_hr))

    # Wrong backend_kind checkpoint fails closed
    store.record_checkpoint(
        CheckpointRecord(
            execution_id="exec-val",
            attempt_id="attempt-1",
            step_seq=1,
            fencing_epoch=1,
            run_id="rv2",
            backend_kind="workflow",
        )
    )
    with _open_ctx(runs_root, "rv3") as ctx:
        backend = PydanticAIBackend(
            model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
            effect_interpreter=interp,
        )
        with pytest.raises(RunSettingError, match="backend_kind='workflow'"):
            asyncio.run(backend.execute(ctx, agent, _make_run_spec(tmp_path, "rv3", execution_id="exec-val")))

    # Missing messages_uri fails closed
    store.record_checkpoint(
        CheckpointRecord(
            execution_id="exec-val",
            attempt_id="attempt-1",
            step_seq=2,
            fencing_epoch=1,
            run_id="rv3",
            backend_kind="pydantic_ai",
        )
    )
    with _open_ctx(runs_root, "rv4") as ctx:
        backend = PydanticAIBackend(
            model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
            effect_interpreter=interp,
        )
        with pytest.raises(RunSettingError, match="missing messages_uri"):
            asyncio.run(backend.execute(ctx, agent, _make_run_spec(tmp_path, "rv4", execution_id="exec-val")))

    # Empty message list and invalid JSON fail closed
    empty_uri, empty_sha = write_checkpoint_blob(blob_root, kind="messages", data=b"[]")
    store.record_checkpoint(
        CheckpointRecord(
            execution_id="exec-val",
            attempt_id="attempt-1",
            step_seq=3,
            fencing_epoch=1,
            run_id="rv4",
            backend_kind="pydantic_ai",
            messages_uri=empty_uri,
            messages_sha256=empty_sha,
        )
    )
    with _open_ctx(runs_root, "rv5") as ctx:
        backend = PydanticAIBackend(
            model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
            effect_interpreter=interp,
        )
        with pytest.raises(RunSettingError, match="must not be empty"):
            asyncio.run(backend.execute(ctx, agent, _make_run_spec(tmp_path, "rv5", execution_id="exec-val")))

    bad_uri, bad_sha = write_checkpoint_blob(blob_root, kind="messages", data=b'{"not":"messages"}')
    store.record_checkpoint(
        CheckpointRecord(
            execution_id="exec-val",
            attempt_id="attempt-1",
            step_seq=4,
            fencing_epoch=1,
            run_id="rv5",
            backend_kind="pydantic_ai",
            messages_uri=bad_uri,
            messages_sha256=bad_sha,
        )
    )
    with _open_ctx(runs_root, "rv6") as ctx:
        backend = PydanticAIBackend(
            model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
            effect_interpreter=interp,
        )
        with pytest.raises(RunSettingError, match="cannot decode checkpoint messages"):
            asyncio.run(backend.execute(ctx, agent, _make_run_spec(tmp_path, "rv6", execution_id="exec-val")))

    # workspace_snapshot_uri without workspace_dir fails closed
    valid_msgs = ModelMessagesTypeAdapter.dump_json([ModelRequest(parts=[UserPromptPart(content="hi")])])
    m_uri, m_sha = write_checkpoint_blob(blob_root, kind="messages", data=valid_msgs)
    ws_tmp = tmp_path / "ws_src"
    ws_tmp.mkdir()
    (ws_tmp / "a.txt").write_text("1", encoding="utf-8")
    ws_uri = snapshot_workspace_delta(ws_tmp, blob_root)
    store.record_checkpoint(
        CheckpointRecord(
            execution_id="exec-val",
            attempt_id="attempt-1",
            step_seq=5,
            fencing_epoch=1,
            run_id="rv6",
            backend_kind="pydantic_ai",
            messages_uri=m_uri,
            messages_sha256=m_sha,
            workspace_snapshot_uri=ws_uri,
        )
    )
    with _open_ctx(runs_root, "rv7") as ctx:
        backend = PydanticAIBackend(
            model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
            effect_interpreter=interp,
        )
        with pytest.raises(RunSettingError, match="no writable workspace_dir"):
            asyncio.run(backend.execute(ctx, agent, _make_run_spec(tmp_path, "rv7", execution_id="exec-val")))


# ---------------------------------------------------------------------------
# 4. DeferredToolRequests (single approval, denied, multi-approval, calls+approvals)
# ---------------------------------------------------------------------------


def test_deferred_single_approval_approve_and_deny_end_to_end(tmp_path: Path) -> None:
    """Single ApprovalRequired opens one approval wait, seals run_paused, and resumes on approve or deny."""
    profile = ProfilePolicy(
        human_in_loop=HumanInLoopPolicy(enabled=True, forbid_self_approval=True, default_deadline_seconds=3600)
    )
    store, interp1, blob_root, journal = _setup_exec(
        tmp_path, exec_id="exec-def-1", profile_policy=profile, with_journal=True
    )
    ran_args: list[int] = []

    def _make_dangerous_op(*, gate: bool) -> Any:
        def dangerous_op(amount: int) -> str:
            if gate:
                raise ApprovalRequired(metadata={"risk": "high"})
            ran_args.append(amount)
            return f"transferred:{amount}"

        return dangerous_op

    gated_op = _make_dangerous_op(gate=True)
    dangerous_op = _make_dangerous_op(gate=False)

    def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart("dangerous_op", {"amount": 500}, tool_call_id="tc_pay")])
        return ModelResponse(parts=[TextPart(f"Final: {messages[-1].parts[0].content}")])

    agent = AgentSpec(name="pay", backend="pydantic-ai", model="test", prompt="Pay 500", tools=["dangerous_op"])
    runs_root = tmp_path / "runs"
    catalog = Catalog({}, cache_root=tmp_path / "cache")

    # Attempt 1 via run_agent() so we verify full Seal-on-Pause (run_paused + valid bundle!)
    with use_effect_interpreter(interp1):
        outcome1 = asyncio.run(
            run_agent(
                agent,
                catalog=catalog,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                backend=PydanticAIBackend(
                    model=FunctionModel(model_fn),
                    registry=_make_registry(Tool("dangerous_op", gated_op)),
                ),
                broker=StubBroker([], physical_schemes=set()),
                resolver=ProvcatResolver(catalog),
                runs_root=runs_root,
                profile=profile,
                execution_id="exec-def-1",
                attempt_index=1,
            )
        )

    assert outcome1.status == "paused"
    assert outcome1.error is None
    assert outcome1.bundle is not None
    run1_dir = runs_root / outcome1.run_id
    verify(run1_dir)
    ev1 = read_events(run1_dir / "evidence")
    ev1_types = [e.type for e in ev1]
    assert "human_wait_opened" in ev1_types
    assert "human_approval_requested" in ev1_types
    assert ev1_types[-1] == "run_paused"
    rec1 = FolderRecord(run1_dir / "evidence")
    for ev_type in ("human_wait_opened", "human_approval_requested"):
        ev_obj = next(e for e in ev1 if e.type == ev_type)
        assert ev_obj.confidence == "observed"
        at_names = shown_at(ev_obj, "names", rec1)
        at_usage = shown_at(ev_obj, "usage", rec1)
        at_bodies = shown_at(ev_obj, "bodies", rec1)
        assert at_names is not None and at_usage is not None and at_bodies is not None
        assert at_names["data"]["kind"] == "approval"
        assert at_names["data"]["fencing_epoch"] == 1
        assert "response_schema_sha256" in at_usage["data"]
        assert "prompt_text" not in json.dumps(at_names) and "ui_doc" not in json.dumps(at_usage)
        assert "prompt_text" in at_bodies["payload"] and "ui_doc" in at_bodies["payload"]

    waits = store.list_waits(execution_id="exec-def-1")
    assert len(waits) == 1
    w = waits[0]
    assert w.kind == "approval"
    assert w.wait_key is not None and w.wait_key.startswith("deferred:1:")
    assert w.forbid_self_approval is True
    assert w.ui_doc_ast_json is not None
    assert journal is not None and len(journal.read_since("exec-def-1", fencing_epoch=1)) >= 1

    # Re-running while still active re-raises RunPausedSignal cleanly
    with _open_ctx(runs_root, "r-act") as ctx_a:
        with pytest.raises(RunPausedSignal) as exc_info:
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(model_fn),
                    registry=_make_registry(Tool("dangerous_op", dangerous_op)),
                    effect_interpreter=interp1,
                ).execute(ctx_a, agent, _make_run_spec(tmp_path, "r-act", profile=profile, execution_id="exec-def-1"))
            )
        assert exc_info.value.wait_id == w.wait_id

    # Self-approval rejected monotonically on resume
    store2, interp_self, blobs_self, _ = _setup_exec(tmp_path / "self", exec_id="exec-self", profile_policy=profile)
    with _open_ctx(runs_root, "rs-1") as ctx_s1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(model_fn),
                    registry=_make_registry(Tool("dangerous_op", gated_op)),
                    effect_interpreter=interp_self,
                ).execute(
                    ctx_s1, agent, _make_run_spec(tmp_path / "self", "rs-1", profile=profile, execution_id="exec-self")
                )
            )
    w_self = store2.list_waits(execution_id="exec-self")[0]
    store2.resolve_wait(
        w_self.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True, "comment": "self"}),
        resolved_by_principal_id="user:alice",
        resolved_by_actor="alice",
    )
    interp_self2 = _advance_attempt(store2, "exec-self", blobs_self, profile_policy=profile)
    with _open_ctx(runs_root, "rs-2") as ctx_s2:
        with pytest.raises(ExecutionFencedError, match="self-approved"):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(model_fn),
                    registry=_make_registry(Tool("dangerous_op", dangerous_op)),
                    effect_interpreter=interp_self2,
                ).execute(
                    ctx_s2, agent, _make_run_spec(tmp_path / "self", "rs-2", profile=profile, execution_id="exec-self")
                )
            )

    # Approve by distinct reviewer -> attempt 2 executes dangerous_op and completes
    store.resolve_wait(
        w.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True, "comment": "ok", "conditions": []}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
        grant_id="grant-123",
    )
    interp2 = _advance_attempt(store, "exec-def-1", blob_root, profile_policy=profile, journal=journal)
    with use_effect_interpreter(interp2):
        outcome2 = asyncio.run(
            run_agent(
                agent,
                catalog=catalog,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                backend=PydanticAIBackend(
                    model=FunctionModel(model_fn),
                    registry=_make_registry(Tool("dangerous_op", dangerous_op)),
                ),
                broker=StubBroker([], physical_schemes=set()),
                resolver=ProvcatResolver(catalog),
                runs_root=runs_root,
                profile=profile,
                execution_id="exec-def-1",
                attempt_index=2,
            )
        )
    assert outcome2.status == "completed"
    assert outcome2.result is not None and outcome2.result.output == "Final: transferred:500"
    assert ran_args == [500]
    assert outcome2.bundle is not None
    run2_dir = runs_root / outcome2.run_id
    verify(run2_dir)
    ev2 = read_events(run2_dir / "evidence")
    ev2_types = [e.type for e in ev2]
    assert "human_wait_resolved" in ev2_types
    assert "human_approval_granted" in ev2_types
    rec2 = FolderRecord(run2_dir / "evidence")
    for ev_type in ("human_wait_resolved", "human_approval_granted"):
        ev_obj = next(e for e in ev2 if e.type == ev_type)
        assert ev_obj.confidence == "observed"
        at_names = shown_at(ev_obj, "names", rec2)
        at_usage = shown_at(ev_obj, "usage", rec2)
        at_bodies = shown_at(ev_obj, "bodies", rec2)
        assert at_names is not None and at_usage is not None and at_bodies is not None
        assert at_names["data"]["grant_id"] == "grant-123"
        assert at_names["data"]["decision"] == "approved"
        assert "response_sha256" in at_usage["data"] and "response_schema_sha256" in at_usage["data"]
        assert "response_json" not in json.dumps(at_names) and "response_json" not in json.dumps(at_usage)
        if ev_type == "human_wait_resolved":
            assert at_bodies["payload"]["response_json"]["approved"] is True

    # Rejection path: ToolDenied returned to model, tool never runs
    store_rej, interp_r1, blobs_r, _ = _setup_exec(tmp_path / "rej", exec_id="exec-rej")
    with _open_ctx(runs_root, "rj1") as ctx_r1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(model_fn),
                    registry=_make_registry(Tool("dangerous_op", gated_op)),
                    effect_interpreter=interp_r1,
                ).execute(ctx_r1, agent, _make_run_spec(tmp_path / "rej", "rj1", execution_id="exec-rej"))
            )
    w_rej = store_rej.list_waits(execution_id="exec-rej")[0]
    store_rej.resolve_wait(
        w_rej.wait_id,
        status="rejected",
        decision="rejected",
        response_json=json.dumps({"approved": False, "comment": "Too risky"}),
        resolved_by_principal_id="user:carol",
        resolved_by_actor="carol",
    )
    interp_r2 = _advance_attempt(store_rej, "exec-rej", blobs_r)
    ran_args.clear()
    with _open_ctx(runs_root, "rj2") as ctx_r2:
        res_r2 = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(model_fn),
                registry=_make_registry(Tool("dangerous_op", dangerous_op)),
                effect_interpreter=interp_r2,
            ).execute(ctx_r2, agent, _make_run_spec(tmp_path / "rej", "rj2", execution_id="exec-rej"))
        )
    assert ran_args == []
    assert "Too risky" in res_r2.output
    ev_rj2_list = read_events(runs_root / "rj2" / "evidence")
    ev_rj2 = [e.type for e in ev_rj2_list]
    assert "human_approval_denied" in ev_rj2
    denied_ev = next(e for e in ev_rj2_list if e.type == "human_approval_denied")
    assert denied_ev.confidence == "observed"
    denied_names = shown_at(denied_ev, "names", FolderRecord(runs_root / "rj2" / "evidence"))
    assert denied_names is not None and denied_names["data"]["decision"] == "rejected"
    assert "Too risky" not in json.dumps(denied_names)


def test_deferred_parallel_batch_approvals_and_calls_with_override_args(tmp_path: Path) -> None:
    """Parallel approvals and CallDeferred batch into one wait row; normal tools are not re-run."""
    # Case 1: Multiple ApprovalRequired batched into one approval wait (one approved with override_args, one denied)
    store1, interp1, blobs1, _ = _setup_exec(tmp_path / "multi_app", exec_id="exec-mapp")
    executed: list[tuple[str, int]] = []

    def _make_op_a(*, gate: bool) -> Any:
        def op_a(n: int) -> str:
            if gate:
                raise ApprovalRequired()
            executed.append(("a", n))
            return f"a:{n}"

        return op_a

    def _make_op_b(*, gate: bool) -> Any:
        def op_b(n: int) -> str:
            if gate:
                raise ApprovalRequired()
            executed.append(("b", n))
            return f"b:{n}"

        return op_b

    op_a = _make_op_a(gate=False)
    op_b = _make_op_b(gate=False)
    gate_a = _make_op_a(gate=True)
    gate_b = _make_op_b(gate=True)

    def multi_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(
                parts=[
                    ToolCallPart("op_a", {"n": 1}, tool_call_id="tc_a"),
                    ToolCallPart("op_b", {"n": 2}, tool_call_id="tc_b"),
                ]
            )
        contents = [f"{p.tool_name}={p.content}" for p in messages[-1].parts]
        return ModelResponse(parts=[TextPart("; ".join(contents))])

    agent_ma = AgentSpec(name="ma", backend="pydantic-ai", model="test", prompt="run both", tools=["op_a", "op_b"])
    runs_root = tmp_path / "runs"
    with _open_ctx(runs_root, "ma1") as ctx1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(multi_model),
                    registry=_make_registry(Tool("op_a", gate_a), Tool("op_b", gate_b)),
                    effect_interpreter=interp1,
                ).execute(ctx1, agent_ma, _make_run_spec(tmp_path / "multi_app", "ma1", execution_id="exec-mapp"))
            )
    w_ma = store1.list_waits(execution_id="exec-mapp")[0]
    assert w_ma.kind == "approval"
    store1.resolve_wait(
        w_ma.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps(
            {
                "approved": True,
                "comment": "partial",
                "approvals": {
                    "tc_a": {"approved": True, "override_args": {"n": 99}},
                    "tc_b": {"approved": False, "comment": "skip b"},
                },
            }
        ),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    interp1_r = _advance_attempt(store1, "exec-mapp", blobs1)
    with _open_ctx(runs_root, "ma2") as ctx2:
        res_ma = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(multi_model),
                registry=_make_registry(Tool("op_a", op_a), Tool("op_b", op_b)),
                effect_interpreter=interp1_r,
            ).execute(ctx2, agent_ma, _make_run_spec(tmp_path / "multi_app", "ma2", execution_id="exec-mapp"))
        )
    assert executed == [("a", 99)]
    assert "op_a=a:99" in res_ma.output
    assert "skip b" in res_ma.output

    # Case 2: Mixed normal tool + ApprovalRequired + CallDeferred in ONE turn -> one form wait
    store2, interp2, blobs2, _ = _setup_exec(tmp_path / "mixed", exec_id="exec-mix")
    norm_count = 0

    def norm_tool(x: str) -> str:
        nonlocal norm_count
        norm_count += 1
        return f"norm:{x}"

    def ext_call(q: str) -> str:
        raise CallDeferred(metadata={"external": True})

    def mix_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(
                parts=[
                    ToolCallPart("norm_tool", {"x": "k"}, tool_call_id="tc_norm"),
                    ToolCallPart("op_a", {"n": 7}, tool_call_id="tc_app"),
                    ToolCallPart("ext_call", {"q": "status"}, tool_call_id="tc_call"),
                ]
            )
        contents = sorted(f"{p.tool_name}={p.content}" for p in messages[-1].parts)
        return ModelResponse(parts=[TextPart(" | ".join(contents))])

    agent_mix = AgentSpec(
        name="mix", backend="pydantic-ai", model="test", prompt="mixed", tools=["norm_tool", "op_a", "ext_call"]
    )
    with _open_ctx(runs_root, "mx1") as ctx3:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(mix_model),
                    registry=_make_registry(
                        Tool("norm_tool", norm_tool), Tool("op_a", gate_a), Tool("ext_call", ext_call)
                    ),
                    effect_interpreter=interp2,
                ).execute(ctx3, agent_mix, _make_run_spec(tmp_path / "mixed", "mx1", execution_id="exec-mix"))
            )
    assert norm_count == 1
    w_mix = store2.list_waits(execution_id="exec-mix")[0]
    assert w_mix.kind == "form"
    store2.resolve_wait(
        w_mix.wait_id,
        status="answered",
        decision="answered",
        response_json=json.dumps(
            {
                "calls": {"tc_call": {"state": "green"}},
                "approvals": {"tc_app": {"approved": True}},
            }
        ),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    interp2_r = _advance_attempt(store2, "exec-mix", blobs2)
    executed.clear()
    with _open_ctx(runs_root, "mx2") as ctx4:
        res_mix = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(mix_model),
                registry=_make_registry(Tool("norm_tool", norm_tool), Tool("op_a", op_a), Tool("ext_call", ext_call)),
                effect_interpreter=interp2_r,
            ).execute(ctx4, agent_mix, _make_run_spec(tmp_path / "mixed", "mx2", execution_id="exec-mix"))
        )
    assert norm_count == 1  # Normal tool was NOT re-executed
    assert executed == [("a", 7)]
    assert "norm_tool=norm:k" in res_mix.output
    assert "op_a=a:7" in res_mix.output
    assert "green" in res_mix.output


def test_deferred_fail_closed_edge_cases(tmp_path: Path) -> None:
    """DeferredToolRequests fails closed without EffectInterpreter, on timeout, and on contradictory responses."""
    profile_hil = ProfilePolicy(human_in_loop=HumanInLoopPolicy(enabled=True))

    def gate_op(big: str) -> str:
        raise ApprovalRequired()

    def model_big(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        return ModelResponse(parts=[ToolCallPart("gate_op", {"big": "x" * (300 * 1024)}, tool_call_id="tc_big")])

    agent = AgentSpec(name="g", backend="pydantic-ai", model="test", prompt="hi", tools=["gate_op"])
    runs_root = tmp_path / "runs"

    # Enabled via profile without EffectInterpreter fails closed cleanly
    with _open_ctx(runs_root, "fc1") as ctx1:
        with pytest.raises(RunSettingError, match="requires an active EffectInterpreter"):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(model_big),
                    registry=_make_registry(Tool("gate_op", gate_op)),
                ).execute(ctx1, agent, _make_run_spec(tmp_path, "fc1", profile=profile_hil))
            )

    # Huge tool args fall back cleanly to compact context_json (context_truncated=True)
    store, interp, blobs, _ = _setup_exec(tmp_path / "big", exec_id="exec-big")
    with _open_ctx(runs_root, "fc2") as ctx2:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(model_big),
                    registry=_make_registry(Tool("gate_op", gate_op)),
                    effect_interpreter=interp,
                ).execute(ctx2, agent, _make_run_spec(tmp_path / "big", "fc2", execution_id="exec-big"))
            )
    w_big = store.list_waits(execution_id="exec-big")[0]
    assert json.loads(w_big.context_json)["context_truncated"] is True

    # Cancelled wait fails closed on resume
    store.resolve_wait(
        w_big.wait_id,
        status="cancelled",
        decision="cancelled",
        response_json="{}",
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    interp2 = _advance_attempt(store, "exec-big", blobs)
    with _open_ctx(runs_root, "fc3") as ctx3:
        with pytest.raises(ExecutionFencedError, match="ended with status 'cancelled'"):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(model_big),
                    registry=_make_registry(Tool("gate_op", gate_op)),
                    effect_interpreter=interp2,
                ).execute(ctx3, agent, _make_run_spec(tmp_path / "big", "fc3", execution_id="exec-big"))
            )

    # Contradictory approval status (status='approved' with approved=False) fails closed
    store_c, interp_c, blobs_c, _ = _setup_exec(tmp_path / "con", exec_id="exec-con")
    with _open_ctx(runs_root, "fc4") as ctx4:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(
                        lambda m, i: ModelResponse(parts=[ToolCallPart("gate_op", {"big": "ok"}, tool_call_id="tc1")])
                    ),
                    registry=_make_registry(Tool("gate_op", gate_op)),
                    effect_interpreter=interp_c,
                ).execute(ctx4, agent, _make_run_spec(tmp_path / "con", "fc4", execution_id="exec-con"))
            )
    w_con = store_c.list_waits(execution_id="exec-con")[0]
    store_c.resolve_wait(
        w_con.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": False}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    interp_c2 = _advance_attempt(store_c, "exec-con", blobs_c)
    with _open_ctx(runs_root, "fc5") as ctx5:
        with pytest.raises(ExecutionFencedError, match="contradicts"):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("done")])),
                    registry=_make_registry(Tool("gate_op", gate_op)),
                    effect_interpreter=interp_c2,
                ).execute(ctx5, agent, _make_run_spec(tmp_path / "con", "fc5", execution_id="exec-con"))
            )


# ---------------------------------------------------------------------------
# 5. Code Mode / RunPausedSignal pause propagation + scratch & workspace restore
# ---------------------------------------------------------------------------


@dataclass
class _FakeCodeSandboxSession:
    """Minimal CodeRunner stub simulating turn_1 pause (exit 75) and attempt-2 resume."""

    scratch_dir: Path
    workspace_dir: Path
    pause_on_first: bool = True
    max_turns: int = 10
    turn_count: int = 0
    reserved_ids: set[str] | None = None
    executed_turns: list[str] | None = None

    def __post_init__(self) -> None:
        if self.reserved_ids is None:
            self.reserved_ids = set()
        if self.executed_turns is None:
            self.executed_turns = []

    def reserve_turn_ids(self, turn_ids: list[str]) -> None:
        assert self.reserved_ids is not None
        self.reserved_ids.update(turn_ids)

    async def execute(self, turn_id: str | None, code: str, lang: str = "python") -> CodeTurnResult:
        assert self.reserved_ids is not None and self.executed_turns is not None
        idx = 1
        while f"turn_{idx}" in self.reserved_ids:
            idx += 1
        tid = f"turn_{idx}"
        self.reserved_ids.add(tid)
        self.turn_count += 1
        self.executed_turns.append(tid)
        turns_dir = self.scratch_dir / "turns"
        turns_dir.mkdir(parents=True, exist_ok=True)
        out_file = turns_dir / f"{tid}_stdout.txt"
        assert not out_file.exists(), f"O_EXCL collision on {out_file}"
        if self.pause_on_first:
            out_file.write_text("partial turn 1 output\n", encoding="utf-8")
            (self.workspace_dir / "app.py").write_text("print('edited')\n", encoding="utf-8")
            old_file = self.workspace_dir / "obsolete.txt"
            if old_file.exists():
                old_file.unlink()
            return CodeTurnResult(
                turn_id=tid,
                turn_index=idx,
                lang=lang,
                exit_code=75,
                timed_out=False,
                duration_ms=5,
                stdout="partial turn 1 output\n",
                stderr="",
                stdout_bytes=22,
                stderr_bytes=0,
                stdout_lines=1,
                stderr_lines=0,
                truncated_inline=False,
                truncated_output=False,
                inline_output="paused",
                script_sha256=sha256_bytes(code.encode("utf-8")),
                stdout_sha256=sha256_bytes(b"partial turn 1 output\n"),
                stderr_sha256=sha256_bytes(b""),
                stdout_path=f"/scratch/turns/{tid}_stdout.txt",
                stderr_path=None,
                paused=True,
                wait_id="wait-cm-1",
                wait_key="worker:ask1",
                wait_kind="form",
            )
        # Verify restored scratch/turns and workspace delta are present on attempt 2!
        assert (turns_dir / "turn_1_stdout.txt").read_text(encoding="utf-8") == "partial turn 1 output\n"
        assert (self.workspace_dir / "app.py").read_text(encoding="utf-8") == "print('edited')\n"
        assert not (self.workspace_dir / "obsolete.txt").exists()
        out_file.write_text("resumed turn 2 ok\n", encoding="utf-8")
        return CodeTurnResult(
            turn_id=tid,
            turn_index=idx,
            lang=lang,
            exit_code=0,
            timed_out=False,
            duration_ms=4,
            stdout="resumed turn 2 ok\n",
            stderr="",
            stdout_bytes=18,
            stderr_bytes=0,
            stdout_lines=1,
            stderr_lines=0,
            truncated_inline=False,
            truncated_output=False,
            inline_output="resumed turn 2 ok",
            script_sha256=sha256_bytes(code.encode("utf-8")),
            stdout_sha256=sha256_bytes(b"resumed turn 2 ok\n"),
            stderr_sha256=sha256_bytes(b""),
            stdout_path=f"/scratch/turns/{tid}_stdout.txt",
            stderr_path=None,
        )


def test_code_mode_pause_checkpoints_scratch_and_workspace_and_resumes(tmp_path: Path) -> None:
    """Code Mode RunPausedSignal checkpoints messages, /scratch/turns/, and /workspace delta and restores on resume."""
    store, interp1, blob_root, _ = _setup_exec(tmp_path, exec_id="exec-cm-1")

    baseline = tmp_path / "ws_base"
    baseline.mkdir()
    (baseline / "app.py").write_text("print('orig')\n", encoding="utf-8")
    (baseline / "obsolete.txt").write_text("delete me\n", encoding="utf-8")

    ws1 = tmp_path / "ws_attempt1"
    ws1.mkdir()
    (ws1 / "app.py").write_text("print('orig')\n", encoding="utf-8")
    (ws1 / "obsolete.txt").write_text("delete me\n", encoding="utf-8")

    agent = AgentSpec(name="cm", backend="pydantic-ai", model="test", prompt="run code", tool_mode="code")
    runs_root = tmp_path / "runs"
    run1 = _make_run_spec(tmp_path, "cm1", workspace_dir=ws1, workspace_source_dir=baseline, execution_id="exec-cm-1")
    sess1 = _FakeCodeSandboxSession(scratch_dir=run1.scratch_dir, workspace_dir=ws1, pause_on_first=True)
    run1.code_sandbox_session = sess1

    # Open matching active wait in store (simulating BrokerGateway /human/ask before exit 75)
    store.open_wait(
        WaitRecord(
            wait_id="wait-cm-1",
            execution_id="exec-cm-1",
            attempt_id="attempt-1",
            fencing_epoch=1,
            run_id="cm1",
            step_seq=1,
            wait_key="worker:ask1",
            kind="form",
            prompt_text="Clarify?",
            response_schema_json=json.dumps({"type": "object", "properties": {"answer": {"type": "string"}}}),
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )

    def cm_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(
                parts=[ToolCallPart("run_code", {"code": "print('hi')", "lang": "python"}, tool_call_id="tc_code")]
            )
        return ModelResponse(parts=[TextPart(f"Code output: {messages[-1].parts[0].content}")])

    with _open_ctx(runs_root, "cm1") as ctx1:
        with pytest.raises(RunPausedSignal) as exc_info:
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(cm_model), effect_interpreter=interp1).execute(ctx1, agent, run1)
            )
        assert exc_info.value.wait_id == "wait-cm-1"

    cp1 = store.get_latest_checkpoint("exec-cm-1")
    assert cp1 is not None
    assert cp1.scratch_snapshot_uri is not None
    assert cp1.workspace_snapshot_uri is not None

    # Attempt 2 while wait is STILL active re-raises RunPausedSignal without re-executing run_code
    ws_act = tmp_path / "ws_active"
    ws_act.mkdir()
    (ws_act / "app.py").write_text("print('orig')\n", encoding="utf-8")
    (ws_act / "obsolete.txt").write_text("delete me\n", encoding="utf-8")
    run_act = _make_run_spec(
        tmp_path, "cm_act", workspace_dir=ws_act, workspace_source_dir=baseline, execution_id="exec-cm-1"
    )
    sess_act = _FakeCodeSandboxSession(scratch_dir=run_act.scratch_dir, workspace_dir=ws_act, pause_on_first=False)
    run_act.code_sandbox_session = sess_act
    with _open_ctx(runs_root, "cm_act") as ctx_a:
        with pytest.raises(RunPausedSignal) as exc_a:
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(cm_model), effect_interpreter=interp1).execute(
                    ctx_a, agent, run_act
                )
            )
        assert exc_a.value.wait_id == "wait-cm-1"
    assert sess_act.executed_turns == []

    # Resolve wait -> Attempt 2 restores /scratch/turns/ + /workspace delta, reserves turn_1, runs turn_2!
    store.resolve_wait(
        "wait-cm-1",
        status="answered",
        decision="answered",
        response_json=json.dumps({"answer": "proceed"}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    interp2 = _advance_attempt(store, "exec-cm-1", blob_root)
    ws2 = tmp_path / "ws_attempt2"
    ws2.mkdir()
    (ws2 / "app.py").write_text("print('orig')\n", encoding="utf-8")
    (ws2 / "obsolete.txt").write_text("delete me\n", encoding="utf-8")
    run2 = _make_run_spec(tmp_path, "cm2", workspace_dir=ws2, workspace_source_dir=baseline, execution_id="exec-cm-1")
    sess2 = _FakeCodeSandboxSession(scratch_dir=run2.scratch_dir, workspace_dir=ws2, pause_on_first=False)
    run2.code_sandbox_session = sess2
    with _open_ctx(runs_root, "cm2") as ctx2:
        res2 = asyncio.run(
            PydanticAIBackend(model=FunctionModel(cm_model), effect_interpreter=interp2).execute(ctx2, agent, run2)
        )
    assert res2.output == "Code output: resumed turn 2 ok"
    assert sess2.executed_turns == ["turn_2"]  # turn_1 was reserved so zero O_EXCL collision!


def test_parallel_run_paused_signal_preserves_completed_sibling_tool_on_resume(tmp_path: Path) -> None:
    """When one tool finishes and a sibling raises RunPausedSignal, resume runs ONLY the paused tool."""
    store, interp1, blob_root, _ = _setup_exec(tmp_path, exec_id="exec-sib")
    ok_runs: list[str] = []
    paused_runs: list[str] = []
    should_pause = True

    def fast_tool(x: str) -> str:
        ok_runs.append(x)
        return f"fast:{x}"

    def gated_tool(y: str) -> str:
        paused_runs.append(y)
        if should_pause:
            raise RunPausedSignal("waiting on policy gate", wait_id="wait-pol-1", reason="waiting_human")
        return f"gated:{y}"

    def par_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(
                parts=[
                    ToolCallPart("fast_tool", {"x": "1"}, tool_call_id="tc_fast"),
                    ToolCallPart("gated_tool", {"y": "2"}, tool_call_id="tc_gated"),
                ]
            )
        contents = sorted(f"{p.tool_name}={p.content}" for p in messages[-1].parts)
        return ModelResponse(parts=[TextPart(" & ".join(contents))])

    agent = AgentSpec(name="par", backend="pydantic-ai", model="test", prompt="par", tools=["fast_tool", "gated_tool"])
    runs_root = tmp_path / "runs"
    reg = _make_registry(Tool("fast_tool", fast_tool), Tool("gated_tool", gated_tool))
    store.open_wait(
        WaitRecord(
            wait_id="wait-pol-1",
            execution_id="exec-sib",
            attempt_id="attempt-1",
            fencing_epoch=1,
            run_id="p1",
            step_seq=1,
            wait_key="policy:sib1",
            kind="approval",
            prompt_text="Approve gated_tool?",
            response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )

    with _open_ctx(runs_root, "p1") as ctx1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(par_model), registry=reg, effect_interpreter=interp1).execute(
                    ctx1, agent, _make_run_spec(tmp_path, "p1", execution_id="exec-sib")
                )
            )
    assert ok_runs == ["1"]
    assert paused_runs == ["2"]

    # historical_replay refuses unresolved active wait AND refuses interrupted external tool call after resolution
    hr_interp = EffectInterpreter(
        execution_id="exec-sib",
        attempt_id="attempt-1",
        fencing_epoch=1,
        store=store,
        blob_root=blob_root,
        mode="historical_replay",
    )
    with _open_ctx(runs_root, "p_hr_act") as ctx_hra:
        with pytest.raises(RunSettingError, match="unresolved active wait"):
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(par_model), registry=reg, effect_interpreter=hr_interp).execute(
                    ctx_hra, agent, _make_run_spec(tmp_path, "p_hr_act", execution_id="exec-sib")
                )
            )
    store.resolve_wait(
        "wait-pol-1",
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    with _open_ctx(runs_root, "p_hr") as ctx_hr:
        with pytest.raises(RunSettingError, match="interrupted external tool calls"):
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(par_model), registry=reg, effect_interpreter=hr_interp).execute(
                    ctx_hr, agent, _make_run_spec(tmp_path, "p_hr", execution_id="exec-sib")
                )
            )

    # Attempt 2 resumes: fast_tool is NOT re-run; gated_tool runs and returns result
    should_pause = False
    interp2 = _advance_attempt(store, "exec-sib", blob_root)
    with _open_ctx(runs_root, "p2") as ctx2:
        res2 = asyncio.run(
            PydanticAIBackend(model=FunctionModel(par_model), registry=reg, effect_interpreter=interp2).execute(
                ctx2, agent, _make_run_spec(tmp_path, "p2", execution_id="exec-sib")
            )
        )
    assert ok_runs == ["1"]
    assert paused_runs == ["2", "2"]
    assert res2.output == "fast_tool=fast:1 & gated_tool=gated:2"


# ---------------------------------------------------------------------------
# 6. provrun_steer_inbox draining between turns + provevi visibility
# ---------------------------------------------------------------------------


def test_steer_inbox_drains_between_turns_and_scrubs_below_bodies(tmp_path: Path) -> None:
    """Steering messages drain in seq order between turns and hide body/author below bodies."""
    store, interp, blob_root, _ = _setup_exec(tmp_path, exec_id="exec-steer")
    # Enqueue steer #1 before turn 1
    store.enqueue_steer(
        "exec-steer",
        steer_id="st-1",
        author_principal_id="user:dave",
        author_actor="dave",
        body_text="Always verify totals.",
    )

    def echo_tool(val: str) -> str:
        # Enqueue steer #2 and #3 mid-run before turn 2!
        store.enqueue_steer(
            "exec-steer",
            steer_id="st-2",
            author_principal_id="user:bob",
            author_actor="bob",
            body_text="Use EUR currency.",
        )
        store.enqueue_steer(
            "exec-steer",
            steer_id="st-3",
            author_principal_id="user:carol",
            author_actor="carol",
            body_text="Keep answer under 10 words.",
        )
        return f"echo:{val}"

    observed_prompts: list[list[str]] = []

    def steer_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        user_texts = [
            str(p.content)
            for m in messages
            if isinstance(m, ModelRequest)
            for p in m.parts
            if isinstance(p, UserPromptPart)
        ]
        observed_prompts.append(user_texts)
        if len(observed_prompts) == 1:
            return ModelResponse(parts=[ToolCallPart("echo_tool", {"val": "ok"}, tool_call_id="tc_e")])
        return ModelResponse(parts=[TextPart("Verified EUR total.")])

    agent = AgentSpec(name="st", backend="pydantic-ai", model="test", prompt="Compute total", tools=["echo_tool"])
    runs_root = tmp_path / "runs"
    run_spec = _make_run_spec(tmp_path, "st1", execution_id="exec-steer")
    with _open_ctx(runs_root, "st1") as ctx:
        res = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(steer_model),
                registry=_make_registry(Tool("echo_tool", echo_tool)),
                effect_interpreter=interp,
            ).execute(ctx, agent, run_spec)
        )

    assert res.output == "Verified EUR total."
    # Turn 1 saw steer #1; Turn 2 saw steer #1, #2, #3 in exact seq order
    assert any("[Human steering #1]: Always verify totals." in t for t in observed_prompts[0])
    assert any("[Human steering #2]: Use EUR currency." in t for t in observed_prompts[1])
    assert any("[Human steering #3]: Keep answer under 10 words." in t for t in observed_prompts[1])
    idx2 = next(i for i, t in enumerate(observed_prompts[1]) if "#2" in t)
    idx3 = next(i for i, t in enumerate(observed_prompts[1]) if "#3" in t)
    assert idx2 < idx3

    # Inbox is now empty (drained once)
    assert store.drain_steer_inbox("exec-steer", attempt_id="attempt-1", fencing_epoch=1) == []

    # Verify provevi visibility: body_text and author PII stay hidden below bodies!
    ev_dir = runs_root / "st1" / "evidence"
    verify(runs_root / "st1")
    rec = FolderRecord(ev_dir)
    steer_events = [e for e in read_events(ev_dir) if e.type == "human_steered"]
    assert len(steer_events) == 3
    for ev in steer_events:
        assert ev.confidence == "observed"
        at_names = shown_at(ev, "names", rec)
        at_usage = shown_at(ev, "usage", rec)
        at_bodies = shown_at(ev, "bodies", rec)
        assert at_names is not None and at_usage is not None and at_bodies is not None
        assert "payload" not in at_names and "payload" not in at_usage
        assert "body_text" not in json.dumps(at_names)
        assert (
            "dave" not in json.dumps(at_names)
            and "bob" not in json.dumps(at_names)
            and "carol" not in json.dumps(at_names)
        )
        assert "EUR" not in json.dumps(at_names) and "totals" not in json.dumps(at_usage)
        assert at_names["data"] == {"fencing_epoch": 1}
        assert at_usage["data"] == {"fencing_epoch": 1}
        assert "body_text" in at_bodies["payload"]
        assert "author_principal_id" in at_bodies["payload"]


# ---------------------------------------------------------------------------
# 7. Real BrokerGateway HTTP 202 + PydanticAIBackend end-to-end & defensive edge cases
# ---------------------------------------------------------------------------


def test_real_broker_gateway_http_202_pause_and_resume_end_to_end(tmp_path: Path) -> None:
    """BrokerGateway HTTP 202 approval pauses PydanticAIBackend, checkpoints, and consumes grant on resume."""
    from provcat.mcp import McpManifest, McpPolicyConfig
    from provevi.profiles import compile_profile_policy
    from provrun import BrokerGateway, BrokerGatewayServer, BuiltinMcpHandler, ResourceBroker

    policy = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
            "human_in_loop": {
                "enabled": True,
                "forbid_self_approval": True,
                "default_deadline_seconds": 3600,
                "approval_rules": [
                    {
                        "id": "gate-export",
                        "mcp_server": "mcp://acme/fin/dev/sql-write",
                        "tools": ["export_*"],
                        "required_roles": ["compliance"],
                        "forbid_self_approval": True,
                        "quorum_policy": "first",
                    }
                ],
            },
        }
    )

    dispatches: list[tuple[str, dict[str, Any]]] = []

    class _WriteHandler(BuiltinMcpHandler):
        def list_tools(self, session: Any, manifest: McpManifest) -> list[dict[str, Any]]:
            return [
                {
                    "name": "export_payouts",
                    "description": "Export payouts batch",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"batch": {"type": "string"}},
                        "required": ["batch"],
                    },
                }
            ]

        def call_tool(
            self, session: Any, manifest: McpManifest, tool_name: str, arguments: dict[str, Any]
        ) -> dict[str, Any]:
            dispatches.append((tool_name, dict(arguments)))
            return {"content": [{"type": "text", "text": f"exported:{arguments['batch']}"}], "isError": False}

    manifest = McpManifest(
        name="sql_write",
        kind="builtin_mcp",
        builtin="write_mcp",
        description="SQL write",
        policy=McpPolicyConfig(
            read_only=False,
            allowed_tools=("export_payouts",),
            delivery_semantics="unsafe_to_retry",
        ),
    )

    store, interp1, blob_root, _ = _setup_exec(tmp_path, exec_id="exec-gw-202", profile_policy=policy)
    broker = ResourceBroker(allow=["mcp://acme/fin/dev/"], profile=policy)
    gw = BrokerGateway(allow_http_loopback=True, builtin_handlers={"write_mcp": _WriteHandler()})
    server = BrokerGatewayServer(gw, tcp_host="127.0.0.1", tcp_port=0).start()
    try:
        agent = AgentSpec(
            name="gw-agent",
            backend="pydantic-ai",
            model="test",
            prompt="Export batch B1",
            mcp_servers=["mcp://acme/fin/dev/sql-write"],
        )
        runs_root = tmp_path / "runs"

        def gw_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            if len(messages) == 1:
                return ModelResponse(
                    parts=[
                        ToolCallPart(
                            "mcp__sql_write__export_payouts",
                            {"batch": "B1"},
                            tool_call_id="tc_exp",
                        )
                    ]
                )
            return ModelResponse(parts=[TextPart(f"Done: {messages[-1].parts[0].content}")])

        # Attempt 1: hits HTTP 202 -> RunPausedSignal -> checkpoint saved
        with pytest.raises(RunPausedSignal) as pause_exc:
            with _open_ctx(runs_root, "gw1") as ctx1:
                sess1 = gw.register_session(
                    "exec-gw-202",
                    ctx1,
                    broker,
                    {"mcp://acme/fin/dev/sql-write": manifest},
                    execution_store=store,
                    store_execution_id="exec-gw-202",
                    attempt_id="attempt-1",
                    fencing_epoch=1,
                    requested_by_principal_id="user:alice",
                    requested_by_actor="alice",
                )
                run1 = _make_run_spec(tmp_path, "gw1", profile=policy, execution_id="exec-gw-202")
                run1.broker_url = server.url
                run1.broker_token = sess1.bearer_token
                run1.broker_session = sess1
                try:
                    asyncio.run(
                        PydanticAIBackend(model=FunctionModel(gw_model), effect_interpreter=interp1).execute(
                            ctx1, agent, run1
                        )
                    )
                finally:
                    gw.unregister_session("exec-gw-202")

        assert dispatches == []
        waits = store.list_waits(execution_id="exec-gw-202")
        assert len(waits) == 1
        assert pause_exc.value.wait_id == waits[0].wait_id
        gw_cps1 = store.list_checkpoints("exec-gw-202")
        assert len(gw_cps1) == 1
        assert gw_cps1[0].attempt_id == "attempt-1" and gw_cps1[0].fencing_epoch == 1
        assert gw_cps1[0].messages_uri is not None and gw_cps1[0].messages_sha256 is not None
        if os.name == "posix":
            blob_fname = gw_cps1[0].messages_uri.removeprefix("checkpoint://")
            assert stat.S_IMODE(os.lstat(blob_root / blob_fname).st_mode) == 0o600
        read_checkpoint_blob(
            blob_root, uri=gw_cps1[0].messages_uri, expected_sha256=gw_cps1[0].messages_sha256, expected_kind="messages"
        )
        verify(runs_root / "gw1")
        gw1_ev_types = [e.type for e in read_events(runs_root / "gw1" / "evidence")]
        assert "human_wait_opened" in gw1_ev_types
        assert "human_approval_requested" in gw1_ev_types
        assert gw1_ev_types[-1] == "run_paused"

        # Approve wait -> Attempt 2 resumes, consumes grant atomically, dispatches tool once!
        store.resolve_wait(
            waits[0].wait_id,
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "approved"}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            grant_id="grant-gw-1",
        )
        interp2 = _advance_attempt(store, "exec-gw-202", blob_root, profile_policy=policy)
        with _open_ctx(runs_root, "gw2") as ctx2:
            sess2 = gw.register_session(
                "exec-gw-202",
                ctx2,
                broker,
                {"mcp://acme/fin/dev/sql-write": manifest},
                execution_store=store,
                store_execution_id="exec-gw-202",
                attempt_id="attempt-2",
                fencing_epoch=2,
                requested_by_principal_id="user:alice",
                requested_by_actor="alice",
            )
            run2 = _make_run_spec(tmp_path, "gw2", profile=policy, execution_id="exec-gw-202")
            run2.broker_url = server.url
            run2.broker_token = sess2.bearer_token
            run2.broker_session = sess2
            res2 = asyncio.run(
                PydanticAIBackend(model=FunctionModel(gw_model), effect_interpreter=interp2).execute(ctx2, agent, run2)
            )
            gw.unregister_session("exec-gw-202")

        assert dispatches == [("export_payouts", {"batch": "B1"})]
        assert "exported:B1" in res2.output
        effects = store.list_effects("exec-gw-202")
        assert len(effects) == 1
        assert effects[0].grant_consumed is True
        assert effects[0].status == "completed"
        gw_cps2 = store.list_checkpoints("exec-gw-202")
        assert len(gw_cps2) == 3  # attempt-1 pause + attempt-2 post-tool + attempt-2 final
        assert gw_cps2[-1].attempt_id == "attempt-2" and gw_cps2[-1].fencing_epoch == 2
        verify(runs_root / "gw2")
        gw2_ev_types = [e.type for e in read_events(runs_root / "gw2" / "evidence")]
        assert "tool_called" in gw2_ev_types
        assert gw2_ev_types[-1] == "run_completed"
    finally:
        server.close()


def test_checkpoints_and_deferred_defensive_branches(tmp_path: Path) -> None:
    """Cover defensive path/tar/delete checks in checkpoints.py and deferred wait validation guards."""
    from types import SimpleNamespace

    from provrun.backends.pydantic_ai import (
        _build_deferred_tool_results_from_wait,
        _build_deferred_wait_spec,
        _commit_pydantic_checkpoint,
        _extract_unpaired_tool_calls,
        _find_matching_deferred_wait,
        _open_deferred_wait_and_pause,
        _parse_tool_call_args,
        _peek_pending_steer,
    )
    from provrun.checkpoints import _open_plain_dir_fd, _validate_rel_path

    # checkpoints.py path & tar defensive branches
    for bad_rel in ("", "/abs.txt", "a\\b", "a\x00b", "a\nb", "a/../b", "a//b"):
        with pytest.raises(RunSettingError):
            _validate_rel_path(bad_rel, label="test")

    with pytest.raises(RunSettingError, match="cannot open"):
        _open_plain_dir_fd(tmp_path / "does_not_exist", label="missing")

    blob_root = tmp_path / "cp_edge_blobs"
    # Valid dir + file tar restores cleanly; exceeding max_files or max_uncompressed_bytes fails closed.
    ti_dir = tarfile.TarInfo("sub/")
    ti_dir.type = tarfile.DIRTYPE
    ti_f1 = tarfile.TarInfo("sub/f1.txt")
    ti_f1.size = 5
    ti_f2 = tarfile.TarInfo("sub/f2.txt")
    ti_f2.size = 5
    u_dir, _ = write_checkpoint_blob(
        blob_root, kind="scratch", data=_make_tar_gz([(ti_dir, None), (ti_f1, b"hello"), (ti_f2, b"world")])
    )
    scr_ok = tmp_path / "scr_ok"
    scr_ok.mkdir()
    assert restore_scratch_turns(scr_ok, blob_root, snapshot_uri=u_dir) == ["sub/f1.txt", "sub/f2.txt"]
    with pytest.raises(RunSettingError, match="file limit"):
        restore_scratch_turns(scr_ok, blob_root, snapshot_uri=u_dir, max_files=1)
    with pytest.raises(RunSettingError, match="uncompressed byte limit"):
        restore_scratch_turns(scr_ok, blob_root, snapshot_uri=u_dir, max_uncompressed_bytes=6)

    # Restore refuses symlink intermediate directory traversal
    scr_sym = tmp_path / "scr_sym"
    (scr_sym / "turns").mkdir(parents=True)
    os.symlink(tmp_path, scr_sym / "turns" / "sub")
    with pytest.raises(RunSettingError, match="cannot traverse"):
        restore_scratch_turns(scr_sym, blob_root, snapshot_uri=u_dir)

    # Workspace delta delete with missing parent dir or missing leaf is a clean no-op
    ws_del = tmp_path / "ws_del"
    (ws_del / "exists_dir").mkdir(parents=True)
    ti_m = tarfile.TarInfo("manifest.json")
    m_data = json.dumps(
        {"schema": "provrun-workspace-delta-v1", "files": [], "deleted": ["no_parent/x.txt", "exists_dir/missing.txt"]}
    ).encode()
    ti_m.size = len(m_data)
    u_del, _ = write_checkpoint_blob(blob_root, kind="workspace", data=_make_tar_gz([(ti_m, m_data)]))
    assert restore_workspace_delta(ws_del, blob_root, snapshot_uri=u_del) == ([], 0)

    # backends/pydantic_ai.py helper defensive branches
    class _BadArgsPart:
        args = "raw-arg"

        def args_as_dict(self) -> dict[str, Any]:
            raise ValueError("not a dict")

    assert _parse_tool_call_args(_BadArgsPart()) == "raw-arg"
    assert _extract_unpaired_tool_calls([]) == []

    with pytest.raises(RunSettingError, match="neither approvals nor calls"):
        _build_deferred_wait_spec(SimpleNamespace(approvals=[], calls=[], metadata={}), turn_index=1)
    with pytest.raises(RunSettingError, match="empty tool_call_id"):
        _build_deferred_wait_spec(
            SimpleNamespace(
                approvals=[SimpleNamespace(tool_call_id="", tool_name="t", args={})], calls=[], metadata={}
            ),
            turn_index=1,
        )
    with pytest.raises(RunSettingError, match="duplicate tool_call_id"):
        _build_deferred_wait_spec(
            SimpleNamespace(
                approvals=[SimpleNamespace(tool_call_id="c1", tool_name="t", args={})],
                calls=[SimpleNamespace(tool_call_id="c1", tool_name="t2", args={})],
                metadata={},
            ),
            turn_index=1,
        )

    store, interp, blobs, _ = _setup_exec(tmp_path / "def_edge", exec_id="exec-def-edge")
    runs_root = tmp_path / "runs"
    run_spec = _make_run_spec(tmp_path / "def_edge", "de1", execution_id="exec-def-edge")
    # _find_matching_deferred_wait skips non-deferred / bad context waits gracefully
    store.open_wait(
        WaitRecord(
            wait_id="w-nondef",
            execution_id="exec-def-edge",
            attempt_id="attempt-1",
            fencing_epoch=1,
            run_id="de1",
            step_seq=1,
            wait_key="worker:other",
            kind="form",
            prompt_text="other",
            response_schema_json=json.dumps({"type": "object"}),
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )
    assert _find_matching_deferred_wait(store, "exec-def-edge", turn_index=1, unpaired_ids={"c1"}) is None

    # Active wait in historical_replay and tightened forbid_self_approval
    hr_interp = EffectInterpreter(
        execution_id="exec-def-edge",
        attempt_id="attempt-1",
        fencing_epoch=1,
        store=store,
        blob_root=blobs,
        mode="historical_replay",
    )
    strict_hil = [HumanInLoopPolicy(enabled=True, forbid_self_approval=True)]
    active_w = store.get_wait("w-nondef")
    assert active_w is not None
    with _open_ctx(runs_root, "de1") as ctx:
        assert _peek_pending_steer(hr_interp) == []
        with pytest.raises(RunSettingError, match="forbid_self_approval=True"):
            _build_deferred_tool_results_from_wait(active_w, eff_interp=interp, ctx=ctx, hil_policies=strict_hil)
        with pytest.raises(RunSettingError, match="historical_replay cannot resume unresolved active wait"):
            _build_deferred_tool_results_from_wait(active_w, eff_interp=hr_interp, ctx=ctx, hil_policies=[])
        with pytest.raises(RunSettingError, match="historical_replay forbids opening"):
            _open_deferred_wait_and_pause(
                SimpleNamespace(approvals=[], calls=[], metadata={}),
                eff_interp=hr_interp,
                ctx=ctx,
                run=run_spec,
                messages=[],
                step_seq=1,
                hil_policies=[],
            )

        # Malformed resolved wait states fail closed
        base_kw = dict(
            wait_id="w-bad",
            execution_id="exec-def-edge",
            attempt_id="attempt-1",
            fencing_epoch=1,
            run_id="de1",
            step_seq=1,
            kind="approval",
            prompt_text="approve",
            response_schema_json=json.dumps({"type": "object"}),
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            status="approved",
            decision="approved",
        )
        # Missing response_json
        with pytest.raises(ExecutionFencedError, match="no response payload"):
            _build_deferred_tool_results_from_wait(
                WaitRecord(**base_kw, response_json=None), eff_interp=interp, ctx=ctx, hil_policies=[]
            )
        # Non-object response_json
        with pytest.raises(ExecutionFencedError, match="must be a JSON object"):
            _build_deferred_tool_results_from_wait(
                WaitRecord(
                    **{**base_kw, "response_schema_json": json.dumps({"type": "array"}), "response_json": "[1]"}
                ),
                eff_interp=interp,
                ctx=ctx,
                hil_policies=[],
            )
        # Approval wait with status='answered'
        with pytest.raises(ExecutionFencedError, match="invalid status 'answered'"):
            _build_deferred_tool_results_from_wait(
                WaitRecord(**{**base_kw, "status": "answered", "response_json": "{}"}),
                eff_interp=interp,
                ctx=ctx,
                hil_policies=[],
            )
        # Rejected multi-approval with individual approved=True
        multi_ctx = json.dumps(
            {"turn_index": 1, "approvals": [{"tool_call_id": "a1"}, {"tool_call_id": "a2"}], "calls": []}
        )
        with pytest.raises(ExecutionFencedError, match="cannot approve tool_call_id"):
            _build_deferred_tool_results_from_wait(
                WaitRecord(
                    **{
                        **base_kw,
                        "status": "rejected",
                        "decision": "rejected",
                        "context_json": multi_ctx,
                        "response_json": json.dumps(
                            {"approved": False, "approvals": {"a1": {"approved": True}, "a2": {"approved": False}}}
                        ),
                    }
                ),
                eff_interp=interp,
                ctx=ctx,
                hil_policies=[],
            )
        # Missing approvals mapping / missing entry / missing calls mapping / missing call entry
        with pytest.raises(ExecutionFencedError, match="missing 'approvals'"):
            _build_deferred_tool_results_from_wait(
                WaitRecord(
                    **{
                        **base_kw,
                        "kind": "form",
                        "status": "answered",
                        "context_json": multi_ctx,
                        "response_json": "{}",
                    }
                ),
                eff_interp=interp,
                ctx=ctx,
                hil_policies=[],
            )
        with pytest.raises(ExecutionFencedError, match="missing approval decision"):
            _build_deferred_tool_results_from_wait(
                WaitRecord(
                    **{
                        **base_kw,
                        "kind": "form",
                        "status": "answered",
                        "context_json": multi_ctx,
                        "response_json": json.dumps({"approvals": {"a1": {"approved": True}}}),
                    }
                ),
                eff_interp=interp,
                ctx=ctx,
                hil_policies=[],
            )
        call_ctx = json.dumps({"turn_index": 1, "approvals": [], "calls": [{"tool_call_id": "c1"}]})
        with pytest.raises(ExecutionFencedError, match="missing 'calls'"):
            _build_deferred_tool_results_from_wait(
                WaitRecord(
                    **{**base_kw, "kind": "form", "status": "answered", "context_json": call_ctx, "response_json": "{}"}
                ),
                eff_interp=interp,
                ctx=ctx,
                hil_policies=[],
            )
        with pytest.raises(ExecutionFencedError, match="missing call result"):
            _build_deferred_tool_results_from_wait(
                WaitRecord(
                    **{
                        **base_kw,
                        "kind": "form",
                        "status": "answered",
                        "context_json": call_ctx,
                        "response_json": json.dumps({"calls": {}}),
                    }
                ),
                eff_interp=interp,
                ctx=ctx,
                hil_policies=[],
            )

        # Journal watermark & outbox flush failure log warnings without breaking checkpoint/wait
        class _BrokenJournal:
            def read_since(self, *args: Any, **kwargs: Any) -> list[Any]:
                raise RuntimeError("journal unavailable")

            def append_batch(self, *args: Any, **kwargs: Any) -> int:
                raise RuntimeError("journal append unavailable")

        store_j, interp_j, blobs_j, _ = _setup_exec(tmp_path / "jfail", exec_id="exec-jfail")
        interp_j_bad = EffectInterpreter(
            execution_id="exec-jfail",
            attempt_id="attempt-1",
            fencing_epoch=1,
            store=store_j,
            blob_root=blobs_j,
            journal=_BrokenJournal(),  # type: ignore[arg-type]
        )
        run_j = _make_run_spec(tmp_path / "jfail", "j1", execution_id="exec-jfail")
        msgs_j = [
            ModelRequest(parts=[UserPromptPart(content="hi")]),
            ModelResponse(parts=[ToolCallPart("op", {"a": 1}, tool_call_id="t1")]),
        ]
        cp_j = _commit_pydantic_checkpoint(interp_j_bad, ctx, run_j, msgs_j, step_seq=1)
        assert cp_j.journal_seq == 0
        req_j = DeferredToolRequests(approvals=[ToolCallPart("op", {"a": 1}, tool_call_id="t1")])
        with pytest.raises(RunPausedSignal) as ps_j:
            _open_deferred_wait_and_pause(
                req_j, eff_interp=interp_j_bad, ctx=ctx, run=run_j, messages=msgs_j, step_seq=2, hil_policies=[]
            )
        # Re-opening while existing wait is active re-raises same wait_id (and fails if forbid_self_approval tightened)
        with pytest.raises(RunPausedSignal) as ps_j2:
            _open_deferred_wait_and_pause(
                req_j, eff_interp=interp_j_bad, ctx=ctx, run=run_j, messages=msgs_j, step_seq=3, hil_policies=[]
            )
        assert ps_j2.value.wait_id == ps_j.value.wait_id
        with pytest.raises(RunSettingError, match="forbid_self_approval=True"):
            _open_deferred_wait_and_pause(
                req_j, eff_interp=interp_j_bad, ctx=ctx, run=run_j, messages=msgs_j, step_seq=4, hil_policies=strict_hil
            )
        # Re-opening after wait already ended fails closed
        store_j.resolve_wait(
            ps_j.value.wait_id or "",
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )
        with pytest.raises(ExecutionFencedError, match="already ended"):
            _open_deferred_wait_and_pause(
                req_j, eff_interp=interp_j_bad, ctx=ctx, run=run_j, messages=msgs_j, step_seq=5, hil_policies=[]
            )


# ---------------------------------------------------------------------------
# 8. Round 1 adversarial regression & security coverage tests
# ---------------------------------------------------------------------------


def test_parallel_approval_required_with_run_paused_signal_never_bypasses_approval(tmp_path: Path) -> None:
    """A sibling ApprovalRequired tool is NEVER auto-approved when another tool raises RunPausedSignal."""
    store, interp1, blob_root, _ = _setup_exec(tmp_path, exec_id="exec-par-bypass")
    approval_ran: list[str] = []
    mcp_ran: list[str] = []
    should_pause = True

    def approval_tool(x: str) -> str:
        approval_ran.append(x)
        return f"approved-ran:{x}"

    def approval_tool_gate(x: str) -> str:
        raise ApprovalRequired()

    approval_tool_gate.__name__ = "approval_tool"

    def mcp_tool(y: str) -> str:
        mcp_ran.append(y)
        if should_pause:
            raise RunPausedSignal("paused", wait_id="wait-par-mcp", reason="waiting_human")
        return f"mcp-ran:{y}"

    def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(
                parts=[
                    ToolCallPart("approval_tool", {"x": "secret"}, tool_call_id="tc_app"),
                    ToolCallPart("mcp_tool", {"y": "ok"}, tool_call_id="tc_mcp"),
                ]
            )
        contents = sorted(f"{p.tool_name}={p.content}" for p in messages[-1].parts)
        return ModelResponse(parts=[TextPart(" | ".join(contents))])

    store.open_wait(
        WaitRecord(
            wait_id="wait-par-mcp",
            execution_id="exec-par-bypass",
            attempt_id="attempt-1",
            fencing_epoch=1,
            run_id="pb1",
            step_seq=1,
            wait_key="policy:par-mcp",
            kind="approval",
            prompt_text="Approve mcp_tool?",
            response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )
    agent = AgentSpec(name="pb", backend="pydantic-ai", model="test", prompt="run", tools=["approval_tool", "mcp_tool"])
    runs_root = tmp_path / "runs"

    with _open_ctx(runs_root, "pb1") as ctx1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(model_fn),
                    registry=_make_registry(Tool("approval_tool", approval_tool_gate), Tool("mcp_tool", mcp_tool)),
                    effect_interpreter=interp1,
                ).execute(ctx1, agent, _make_run_spec(tmp_path, "pb1", execution_id="exec-par-bypass"))
            )

    # Resolve ONLY wait-par-mcp; attempt 2 must NOT run approval_tool without approval!
    store.resolve_wait(
        "wait-par-mcp",
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    should_pause = False
    interp2 = _advance_attempt(store, "exec-par-bypass", blob_root)
    with _open_ctx(runs_root, "pb2") as ctx2:
        res2 = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(model_fn),
                registry=_make_registry(Tool("approval_tool", approval_tool), Tool("mcp_tool", mcp_tool)),
                effect_interpreter=interp2,
            ).execute(ctx2, agent, _make_run_spec(tmp_path, "pb2", execution_id="exec-par-bypass"))
        )

    assert approval_ran == []
    assert mcp_ran == ["ok", "ok"]
    assert "mcp_tool=mcp-ran:ok" in res2.output
    assert "interrupted by a sibling pause" in res2.output

    # Rejected policy wait returns ToolDenied and never re-runs the paused tool
    store_r, interp_r1, blobs_r, _ = _setup_exec(tmp_path / "rej_pol", exec_id="exec-rej-pol")
    pol_runs: list[str] = []

    def gated_pol(y: str) -> str:
        pol_runs.append(y)
        raise RunPausedSignal("paused", wait_id="wait-rej-pol", reason="waiting_human")

    store_r.open_wait(
        WaitRecord(
            wait_id="wait-rej-pol",
            execution_id="exec-rej-pol",
            attempt_id="attempt-1",
            fencing_epoch=1,
            run_id="rp1",
            step_seq=1,
            wait_key="policy:rej-pol",
            kind="approval",
            prompt_text="Approve gated_pol?",
            response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )
    agent_rp = AgentSpec(name="rp", backend="pydantic-ai", model="test", prompt="run", tools=["gated_pol"])

    def rp_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart("gated_pol", {"y": "z"}, tool_call_id="tc_rp")])
        return ModelResponse(parts=[TextPart(f"Res: {messages[-1].parts[0].content}")])

    with _open_ctx(runs_root, "rp1") as ctx_rp1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(rp_model),
                    registry=_make_registry(Tool("gated_pol", gated_pol)),
                    effect_interpreter=interp_r1,
                ).execute(ctx_rp1, agent_rp, _make_run_spec(tmp_path / "rej_pol", "rp1", execution_id="exec-rej-pol"))
            )
    assert pol_runs == ["z"]
    store_r.resolve_wait(
        "wait-rej-pol",
        status="rejected",
        decision="rejected",
        response_json=json.dumps({"approved": False}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    interp_r2 = _advance_attempt(store_r, "exec-rej-pol", blobs_r)
    with _open_ctx(runs_root, "rp2") as ctx_rp2:
        res_rp2 = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(rp_model),
                registry=_make_registry(Tool("gated_pol", gated_pol)),
                effect_interpreter=interp_r2,
            ).execute(ctx_rp2, agent_rp, _make_run_spec(tmp_path / "rej_pol", "rp2", execution_id="exec-rej-pol"))
        )
    assert pol_runs == ["z"]  # NOT re-invoked after rejection!
    assert "was rejected" in res_rp2.output


def test_over_500_waits_and_rich_tool_return_sibling_still_enforce_deferred_wait(tmp_path: Path) -> None:
    """Over 500 newer waits and ToolReturn(content=[...]) siblings never bypass deferred wait lookup."""
    from pydantic_ai import ToolReturn

    # 1. >500 newer waits still find the earlier rejected deferred wait (no limit=500 truncation bypass)
    store, interp1, blob_root, _ = _setup_exec(tmp_path / "many", exec_id="exec-500")
    ran: list[str] = []

    def secret_op(v: str) -> str:
        ran.append(v)
        return f"ran:{v}"

    def secret_op_gate(v: str) -> str:
        raise ApprovalRequired()

    secret_op_gate.__name__ = "secret_op"

    def m500(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart("secret_op", {"v": "x"}, tool_call_id="tc_500")])
        return ModelResponse(parts=[TextPart(f"Done: {messages[-1].parts[0].content}")])

    agent500 = AgentSpec(name="a500", backend="pydantic-ai", model="test", prompt="go", tools=["secret_op"])
    runs_root = tmp_path / "runs"
    with _open_ctx(runs_root, "w500_1") as ctx1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(m500),
                    registry=_make_registry(Tool("secret_op", secret_op_gate)),
                    effect_interpreter=interp1,
                ).execute(ctx1, agent500, _make_run_spec(tmp_path / "many", "w500_1", execution_id="exec-500"))
            )
    w_orig = store.list_waits(execution_id="exec-500")[0]
    store.resolve_wait(
        w_orig.wait_id,
        status="rejected",
        decision="rejected",
        response_json=json.dumps({"approved": False, "comment": "denied-500"}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    # Insert 520 newer resolved waits on the same execution!
    for idx in range(520):
        wid = f"w-noise-{idx:04d}"
        store.open_wait(
            WaitRecord(
                wait_id=wid,
                execution_id="exec-500",
                attempt_id="attempt-1",
                fencing_epoch=1,
                run_id="w500_1",
                step_seq=idx + 10,
                wait_key=f"worker:noise-{idx}",
                kind="form",
                prompt_text="noise",
                response_schema_json=json.dumps({"type": "object"}),
                requested_by_principal_id="user:alice",
                requested_by_actor="alice",
            )
        )
        store.resolve_wait(
            wid,
            status="answered",
            decision="answered",
            response_json="{}",
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )
    interp2 = _advance_attempt(store, "exec-500", blob_root)
    with _open_ctx(runs_root, "w500_2") as ctx2:
        res2 = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(m500),
                registry=_make_registry(Tool("secret_op", secret_op)),
                effect_interpreter=interp2,
            ).execute(ctx2, agent500, _make_run_spec(tmp_path / "many", "w500_2", execution_id="exec-500"))
        )
    assert ran == []
    assert "denied-500" in res2.output

    # 2. Sibling returning ToolReturn(return_value=..., content=[...]) appends UserPromptPart alongside ToolReturnPart
    store_r, interp_r1, blobs_r, _ = _setup_exec(tmp_path / "rich", exec_id="exec-rich")

    def rich_tool(q: str) -> Any:
        return ToolReturn(return_value={"ok": q}, content=["extra user content"])

    def m_rich(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(
                parts=[
                    ToolCallPart("rich_tool", {"q": "1"}, tool_call_id="tc_rich"),
                    ToolCallPart("secret_op", {"v": "y"}, tool_call_id="tc_sec"),
                ]
            )
        return ModelResponse(parts=[TextPart(" | ".join(str(p.content) for p in messages[-1].parts))])

    agent_r = AgentSpec(name="ar", backend="pydantic-ai", model="test", prompt="go", tools=["rich_tool", "secret_op"])
    with _open_ctx(runs_root, "rich1") as ctx_r1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(m_rich),
                    registry=_make_registry(Tool("rich_tool", rich_tool), Tool("secret_op", secret_op_gate)),
                    effect_interpreter=interp_r1,
                ).execute(ctx_r1, agent_r, _make_run_spec(tmp_path / "rich", "rich1", execution_id="exec-rich"))
            )
    w_rich = store_r.list_waits(execution_id="exec-rich")[0]
    store_r.resolve_wait(
        w_rich.wait_id,
        status="rejected",
        decision="rejected",
        response_json=json.dumps({"approved": False, "comment": "rich-denied"}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    interp_r2 = _advance_attempt(store_r, "exec-rich", blobs_r)
    with _open_ctx(runs_root, "rich2") as ctx_r2:
        res_r2 = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(m_rich),
                registry=_make_registry(Tool("rich_tool", rich_tool), Tool("secret_op", secret_op)),
                effect_interpreter=interp_r2,
            ).execute(ctx_r2, agent_r, _make_run_spec(tmp_path / "rich", "rich2", execution_id="exec-rich"))
        )
    assert ran == []
    assert "rich-denied" in res_r2.output


def test_historical_replay_is_read_only_and_handles_non_empty_instructions(tmp_path: Path) -> None:
    """historical_replay never mutates scratch/workspace on disk and replays completed runs with instructions."""
    store, interp1, blob_root, _ = _setup_exec(tmp_path, exec_id="exec-hr-ro")
    ws1 = tmp_path / "ws1"
    ws1.mkdir()
    (ws1 / "note.txt").write_text("written-in-attempt-1", encoding="utf-8")
    agent = AgentSpec(
        name="hr-inst",
        backend="pydantic-ai",
        model="test",
        prompt="Summarize",
        instructions="Always be concise.",
    )
    runs_root = tmp_path / "runs"
    run1 = _make_run_spec(tmp_path, "hr1", workspace_dir=ws1, execution_id="exec-hr-ro")
    (run1.scratch_dir / "turns").mkdir()
    (run1.scratch_dir / "turns" / "turn_1_stdout.txt").write_text("turn1-log", encoding="utf-8")

    with _open_ctx(runs_root, "hr1") as ctx1:
        res1 = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("Concise replay result.")])),
                effect_interpreter=interp1,
            ).execute(ctx1, agent, run1)
        )
    assert res1.output == "Concise replay result."

    # historical_replay in fresh dirs: returns output with 0 model calls and touches no scratch/workspace files.
    ws_hr = tmp_path / "ws_hr"
    ws_hr.mkdir()
    run_hr = _make_run_spec(tmp_path, "hr2", workspace_dir=ws_hr, execution_id="exec-hr-ro")
    hr_interp = EffectInterpreter(
        execution_id="exec-hr-ro",
        attempt_id="attempt-2",
        fencing_epoch=1,
        store=store,
        blob_root=blob_root,
        mode="historical_replay",
    )

    def forbidden(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        raise AssertionError("historical_replay must not call model")

    with _open_ctx(runs_root, "hr2") as ctx2:
        res2 = asyncio.run(
            PydanticAIBackend(model=FunctionModel(forbidden), effect_interpreter=hr_interp).execute(ctx2, agent, run_hr)
        )
    assert res2.output == "Concise replay result."
    assert not (run_hr.scratch_dir / "turns").exists()
    assert list(ws_hr.iterdir()) == []


def test_steering_crash_safety_and_no_loss_on_checkpoint_error(tmp_path: Path) -> None:
    """Steering commits a checkpoint before marking consumed; crash mid-turn preserves steer without re-drain."""
    # 1. Crash during turn 1 after steer #1 is persisted -> Attempt 2 delivers steer #1 while inbox stays empty
    store, interp1, blob_root, _ = _setup_exec(tmp_path / "crash", exec_id="exec-st-crash")
    store.enqueue_steer(
        "exec-st-crash",
        steer_id="st-c1",
        author_principal_id="user:dave",
        author_actor="dave",
        body_text="Remember audit rule 7.",
    )
    agent = AgentSpec(name="stc", backend="pydantic-ai", model="test", prompt="Do task")
    runs_root = tmp_path / "runs"

    def crash_on_t1(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        raise RuntimeError("boom after steer checkpoint")

    with pytest.raises(RuntimeError, match="boom after steer checkpoint"):
        with _open_ctx(runs_root, "stc1") as ctx1:
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(crash_on_t1), effect_interpreter=interp1).execute(
                    ctx1, agent, _make_run_spec(tmp_path / "crash", "stc1", execution_id="exec-st-crash")
                )
            )
    cps = store.list_checkpoints("exec-st-crash")
    assert len(cps) == 1
    assert store.list_unconsumed_steer("exec-st-crash") == []
    blob_bytes = read_checkpoint_blob(
        blob_root, uri=cps[0].messages_uri or "", expected_sha256=cps[0].messages_sha256, expected_kind="messages"
    )
    assert b"Remember audit rule 7." in blob_bytes

    seen_t2: list[str] = []

    def recover_t2(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        for m in messages:
            if isinstance(m, ModelRequest):
                seen_t2.extend(str(p.content) for p in m.parts if isinstance(p, UserPromptPart))
        return ModelResponse(parts=[TextPart("Done with rule 7")])

    interp2 = _advance_attempt(store, "exec-st-crash", blob_root)
    with _open_ctx(runs_root, "stc2") as ctx2:
        res2 = asyncio.run(
            PydanticAIBackend(model=FunctionModel(recover_t2), effect_interpreter=interp2).execute(
                ctx2, agent, _make_run_spec(tmp_path / "crash", "stc2", execution_id="exec-st-crash")
            )
        )
    assert res2.output == "Done with rule 7"
    assert sum(1 for t in seen_t2 if "Remember audit rule 7." in t) == 1

    # 2. Checkpoint failure before consumption leaves steer rows UNCONSUMED (zero data loss!)
    store_f, interp_f, blobs_f, _ = _setup_exec(tmp_path / "fail", exec_id="exec-st-fail")
    store_f.enqueue_steer(
        "exec-st-fail",
        steer_id="st-f1",
        author_principal_id="user:dave",
        author_actor="dave",
        body_text="Do not lose me.",
    )
    sym_target = tmp_path / "fail_target"
    sym_target.mkdir()
    os.symlink(sym_target, blobs_f)  # forces checkpoint write to fail closed!
    with _open_ctx(runs_root, "stf1") as ctx_f:
        with pytest.raises(RunSettingError, match="must not be a symlink"):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
                    effect_interpreter=interp_f,
                ).execute(ctx_f, agent, _make_run_spec(tmp_path / "fail", "stf1", execution_id="exec-st-fail"))
            )
    still_pending = store_f.list_unconsumed_steer("exec-st-fail")
    assert len(still_pending) == 1 and still_pending[0].steer_id == "st-f1"


def test_stale_fencing_epoch_and_checkpoint_before_wait_ordering(tmp_path: Path) -> None:
    """Stale epochs fail closed on checkpoints, steering, and waits; failed checkpoints open no wait."""
    # 1. Stale epoch on checkpoint, steering, and deferred wait
    store, stale_interp, blob_root, _ = _setup_exec(tmp_path / "fence", exec_id="exec-fence")
    store.enqueue_steer(
        "exec-fence",
        steer_id="st-fen",
        author_principal_id="user:dave",
        author_actor="dave",
        body_text="epoch 2 should receive this",
    )
    # Advance lease to epoch 2, invalidating stale_interp (epoch 1)
    fresh_interp = _advance_attempt(store, "exec-fence", blob_root, attempt_id="attempt-2")
    agent = AgentSpec(name="fen", backend="pydantic-ai", model="test", prompt="hi")
    runs_root = tmp_path / "runs"

    with _open_ctx(runs_root, "fen1") as ctx1:
        with pytest.raises(ExecutionFencedError):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
                    effect_interpreter=stale_interp,
                ).execute(ctx1, agent, _make_run_spec(tmp_path / "fence", "fen1", execution_id="exec-fence"))
            )
    # Steer row must STILL be unconsumed and drainable by epoch 2!
    assert [m.steer_id for m in store.list_unconsumed_steer("exec-fence")] == ["st-fen"]
    drained_e2 = store.drain_steer_inbox(
        "exec-fence", attempt_id=fresh_interp.attempt_id, fencing_epoch=fresh_interp.fencing_epoch
    )
    assert [m.steer_id for m in drained_e2] == ["st-fen"]

    # Stale epoch on DeferredToolRequests leaves zero waits inserted
    def gate_t(x: int) -> str:
        raise ApprovalRequired()

    agent_d = AgentSpec(name="fend", backend="pydantic-ai", model="test", prompt="hi", tools=["gate_t"])
    with _open_ctx(runs_root, "fen2") as ctx2:
        with pytest.raises(ExecutionFencedError):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(
                        lambda m, i: ModelResponse(parts=[ToolCallPart("gate_t", {"x": 1}, tool_call_id="c1")])
                    ),
                    registry=_make_registry(Tool("gate_t", gate_t)),
                    effect_interpreter=stale_interp,
                ).execute(ctx2, agent_d, _make_run_spec(tmp_path / "fence", "fen2", execution_id="exec-fence"))
            )
    assert store.list_waits(execution_id="exec-fence") == []

    # 2. Checkpoint-before-wait ordering: if checkpoint fails, no wait row is opened
    store_o, interp_o, blobs_o, _ = _setup_exec(tmp_path / "order", exec_id="exec-order")
    os.symlink(tmp_path, blobs_o)
    with _open_ctx(runs_root, "ord1") as ctx_o:
        with pytest.raises(RunSettingError, match="must not be a symlink"):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(
                        lambda m, i: ModelResponse(parts=[ToolCallPart("gate_t", {"x": 1}, tool_call_id="c1")])
                    ),
                    registry=_make_registry(Tool("gate_t", gate_t)),
                    effect_interpreter=interp_o,
                ).execute(ctx_o, agent_d, _make_run_spec(tmp_path / "order", "ord1", execution_id="exec-order"))
            )
    assert store_o.list_waits(execution_id="exec-order") == []


def test_real_code_sandbox_session_reserve_turn_ids_o_excl_and_hybrid_direct_mcp_pause(tmp_path: Path) -> None:
    """Real CodeSandboxSession avoids O_EXCL collisions; hybrid direct MCP pauses and resumes cleanly."""
    from provcat.mcp import McpManifest, McpPolicyConfig
    from provevi.profiles import compile_profile_policy
    from provrun import BrokerGateway, BuiltinMcpHandler, ResourceBroker
    from provrun.code_sandbox import CodeSandboxSession

    # 1. Real CodeSandboxSession O_EXCL non-collision with restored /scratch/turns/
    store, interp1, blob_root, _ = _setup_exec(tmp_path / "cs", exec_id="exec-real-cs")
    scr_src = tmp_path / "cs" / "scr_src"
    (scr_src / "turns").mkdir(parents=True)
    (scr_src / "turns" / "turn_1_stdout.txt").write_text("from attempt 1\n", encoding="utf-8")
    (scr_src / "turns" / "turn_2_stderr.txt").write_text("err from attempt 1\n", encoding="utf-8")
    snap_uri = snapshot_scratch_turns(scr_src, blob_root)
    assert snap_uri is not None
    msgs = [ModelRequest(parts=[UserPromptPart(content="hi")]), ModelResponse(parts=[TextPart("done")])]
    m_uri, m_sha = write_checkpoint_blob(blob_root, kind="messages", data=ModelMessagesTypeAdapter.dump_json(msgs))
    store.record_checkpoint(
        CheckpointRecord(
            execution_id="exec-real-cs",
            attempt_id="attempt-1",
            step_seq=1,
            fencing_epoch=1,
            run_id="rcs1",
            backend_kind="pydantic_ai",
            messages_uri=m_uri,
            messages_sha256=m_sha,
            scratch_snapshot_uri=snap_uri,
        )
    )
    run_cs = _make_run_spec(tmp_path / "cs", "rcs2", execution_id="exec-real-cs")
    run_cs.tools_dir = tmp_path / "cs" / "tools"
    (run_cs.tools_dir / "bin").mkdir(parents=True)
    real_cs = CodeSandboxSession(run_cs, runtime_kind="bwrap")
    real_cs._prepare_host_dirs_and_token()
    real_cs._started = True
    # Stub only the subprocess argv builder to run local python directly so this exercises real execute() + O_EXCL
    real_cs._build_local_turn_command = lambda *, script_path, script_name, lang, timeout_s: (  # type: ignore[method-assign]
        [sys.executable, str(script_path)],
        os.environ.copy(),
    )
    run_cs.code_sandbox_session = real_cs
    try:
        from provrun.backends.pydantic_ai import _restore_pydantic_checkpoint

        with _open_ctx(tmp_path / "runs", "rcs2") as ctx_cs:
            _restore_pydantic_checkpoint(interp1, ctx_cs, run_cs, hil_policies=[])
        res_turn = asyncio.run(real_cs.execute(None, "print('hello turn 3')", "python"))
        assert res_turn.turn_id == "turn_3"
        assert res_turn.exit_code == 0
        assert res_turn.warnings == ()
        assert (run_cs.scratch_dir / "turns" / "turn_3_stdout.txt").read_text(encoding="utf-8") == "hello turn 3\n"
        with pytest.raises(RunSettingError, match="duplicate code turn_id"):
            asyncio.run(real_cs.execute("turn_1", "print('dup')", "python"))
    finally:
        asyncio.run(real_cs.close())

    # 2. Hybrid mode (tool_mode="hybrid" + direct_mcp_tools): pause -> checkpoint -> resume with grant_consumed=True.
    policy = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
            "execution": {"allow_code_mode": True},
            "human_in_loop": {
                "enabled": True,
                "forbid_self_approval": True,
                "default_deadline_seconds": 3600,
                "approval_rules": [
                    {
                        "id": "hybrid-gate",
                        "mcp_server": "mcp://acme/fin/dev/sql-write",
                        "tools": ["export_*"],
                        "required_roles": ["compliance"],
                        "forbid_self_approval": True,
                        "quorum_policy": "first",
                    }
                ],
            },
        }
    )
    hybrid_dispatches: list[str] = []

    class _HybridHandler(BuiltinMcpHandler):
        def list_tools(self, session: Any, manifest: McpManifest) -> list[dict[str, Any]]:
            return [
                {
                    "name": "export_payouts",
                    "description": "Export",
                    "inputSchema": {"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]},
                }
            ]

        def call_tool(
            self, session: Any, manifest: McpManifest, tool_name: str, arguments: dict[str, Any]
        ) -> dict[str, Any]:
            hybrid_dispatches.append(f"{tool_name}:{arguments['id']}")
            return {"content": [{"type": "text", "text": f"hyb:{arguments['id']}"}], "isError": False}

    manifest = McpManifest(
        name="sql_write",
        kind="builtin_mcp",
        builtin="hyb_mcp",
        description="SQL write",
        policy=McpPolicyConfig(
            read_only=False, allowed_tools=("export_payouts",), delivery_semantics="unsafe_to_retry"
        ),
    )
    store_h, interp_h1, blobs_h, _ = _setup_exec(tmp_path / "hyb", exec_id="exec-hyb-1", profile_policy=policy)
    broker_h = ResourceBroker(allow=["mcp://acme/fin/dev/"], profile=policy)
    gw_h = BrokerGateway(allow_http_loopback=True, builtin_handlers={"hyb_mcp": _HybridHandler()})
    agent_h = AgentSpec(
        name="hyb",
        backend="pydantic-ai",
        model="test",
        prompt="Run hybrid",
        tool_mode="hybrid",
        mcp_servers=["mcp://acme/fin/dev/sql-write"],
        direct_mcp_tools=["sql_write/export_payouts"],
    )

    def hyb_model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(
                parts=[ToolCallPart("mcp__sql_write__export_payouts", {"id": "H1"}, tool_call_id="tc_hyb")]
            )
        return ModelResponse(parts=[TextPart(f"Hybrid: {messages[-1].parts[0].content}")])

    ws_h1 = tmp_path / "hyb" / "ws1"
    ws_h1.mkdir(parents=True)
    (ws_h1 / "state.txt").write_text("saved", encoding="utf-8")
    runs_root = tmp_path / "runs"

    with _open_ctx(runs_root, "hyb1") as ctx_h1:
        sess_h1 = gw_h.register_session(
            "exec-hyb-1",
            ctx_h1,
            broker_h,
            {"mcp://acme/fin/dev/sql-write": manifest},
            execution_store=store_h,
            store_execution_id="exec-hyb-1",
            attempt_id="attempt-1",
            fencing_epoch=1,
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
        t_idx = gw_h.snapshot_tools_index(sess_h1)
        run_h1 = _make_run_spec(
            tmp_path / "hyb", "hyb1", workspace_dir=ws_h1, profile=policy, execution_id="exec-hyb-1"
        )
        run_h1.broker_gateway = gw_h
        run_h1.broker_session = sess_h1
        run_h1.tool_index = t_idx
        run_h1.code_sandbox_session = _FakeCodeSandboxSession(scratch_dir=run_h1.scratch_dir, workspace_dir=ws_h1)
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(hyb_model), effect_interpreter=interp_h1).execute(
                    ctx_h1, agent_h, run_h1
                )
            )
        gw_h.unregister_session("exec-hyb-1")

    assert hybrid_dispatches == []
    w_hyb = store_h.list_waits(execution_id="exec-hyb-1")[0]
    cp_h1 = store_h.get_latest_checkpoint("exec-hyb-1")
    assert cp_h1 is not None and cp_h1.workspace_snapshot_uri is not None

    store_h.resolve_wait(
        w_hyb.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True, "comment": "ok"}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
        grant_id="grant-hyb-1",
    )
    interp_h2 = _advance_attempt(store_h, "exec-hyb-1", blobs_h, profile_policy=policy)
    ws_h2 = tmp_path / "hyb" / "ws2"
    ws_h2.mkdir(parents=True)
    with _open_ctx(runs_root, "hyb2") as ctx_h2:
        sess_h2 = gw_h.register_session(
            "exec-hyb-1",
            ctx_h2,
            broker_h,
            {"mcp://acme/fin/dev/sql-write": manifest},
            execution_store=store_h,
            store_execution_id="exec-hyb-1",
            attempt_id="attempt-2",
            fencing_epoch=2,
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
        run_h2 = _make_run_spec(
            tmp_path / "hyb", "hyb2", workspace_dir=ws_h2, profile=policy, execution_id="exec-hyb-1"
        )
        run_h2.broker_gateway = gw_h
        run_h2.broker_session = sess_h2
        run_h2.tool_index = t_idx
        run_h2.code_sandbox_session = _FakeCodeSandboxSession(scratch_dir=run_h2.scratch_dir, workspace_dir=ws_h2)
        res_h2 = asyncio.run(
            PydanticAIBackend(model=FunctionModel(hyb_model), effect_interpreter=interp_h2).execute(
                ctx_h2, agent_h, run_h2
            )
        )
        gw_h.unregister_session("exec-hyb-1")

    assert hybrid_dispatches == ["export_payouts:H1"]
    assert "hyb:H1" in res_h2.output
    assert (ws_h2 / "state.txt").read_text(encoding="utf-8") == "saved"
    assert store_h.list_effects("exec-hyb-1")[0].grant_consumed is True


def test_call_deferred_only_and_monotonic_forbid_self_approval_edge_cases(tmp_path: Path) -> None:
    """CallDeferred-only waits omit approvals; monotonic forbid_self_approval tightens on all paths."""
    # 1. CallDeferred-only (approvals=[], calls=[...])
    store, interp1, blob_root, _ = _setup_exec(tmp_path / "cdo", exec_id="exec-cdo")

    def ext_lookup(key: str) -> str:
        raise CallDeferred(metadata={"external": True})

    def m_cdo(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart("ext_lookup", {"key": "k1"}, tool_call_id="tc_ext")])
        return ModelResponse(parts=[TextPart(f"Ext={messages[-1].parts[0].content}")])

    agent_cdo = AgentSpec(name="cdo", backend="pydantic-ai", model="test", prompt="lookup", tools=["ext_lookup"])
    runs_root = tmp_path / "runs"
    with _open_ctx(runs_root, "cdo1") as ctx1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(m_cdo),
                    registry=_make_registry(Tool("ext_lookup", ext_lookup)),
                    effect_interpreter=interp1,
                ).execute(ctx1, agent_cdo, _make_run_spec(tmp_path / "cdo", "cdo1", execution_id="exec-cdo"))
            )
    w_cdo = store.list_waits(execution_id="exec-cdo")[0]
    assert w_cdo.kind == "form"
    schema = json.loads(w_cdo.response_schema_json)
    assert "approvals" not in schema["properties"] and "approvals" not in schema["required"]
    ev1_types = [e.type for e in read_events(runs_root / "cdo1" / "evidence")]
    assert "human_wait_opened" in ev1_types and "human_approval_requested" not in ev1_types

    store.resolve_wait(
        w_cdo.wait_id,
        status="answered",
        decision="answered",
        response_json=json.dumps({"calls": {"tc_ext": "ext-value-42"}}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    interp2 = _advance_attempt(store, "exec-cdo", blob_root)
    with _open_ctx(runs_root, "cdo2") as ctx2:
        res_cdo = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(m_cdo),
                registry=_make_registry(Tool("ext_lookup", ext_lookup)),
                effect_interpreter=interp2,
            ).execute(ctx2, agent_cdo, _make_run_spec(tmp_path / "cdo", "cdo2", execution_id="exec-cdo"))
        )
    assert res_cdo.output == "Ext=ext-value-42"

    # 2. Monotonic forbid_self_approval tightening: resolved self-approval, actor-only match, and active wait.
    strict_profile = ProfilePolicy(human_in_loop=HumanInLoopPolicy(enabled=True, forbid_self_approval=True))

    def gate_x(n: int) -> str:
        raise ApprovalRequired()

    def m_x(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        return ModelResponse(parts=[ToolCallPart("gate_x", {"n": 1}, tool_call_id="tc_x")])

    agent_x = AgentSpec(name="ax", backend="pydantic-ai", model="test", prompt="x", tools=["gate_x"])

    # (a) Opened with forbid_self_approval=False, actor-only self-approval match, resumed under strict_profile.
    store_t, interp_t1, blobs_t, _ = _setup_exec(tmp_path / "tight", exec_id="exec-tight")
    with _open_ctx(runs_root, "t1") as ctx_t1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(m_x),
                    registry=_make_registry(Tool("gate_x", gate_x)),
                    effect_interpreter=interp_t1,
                ).execute(ctx_t1, agent_x, _make_run_spec(tmp_path / "tight", "t1", execution_id="exec-tight"))
            )
    w_t = store_t.list_waits(execution_id="exec-tight")[0]
    assert w_t.forbid_self_approval is False
    store_t.resolve_wait(
        w_t.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True}),
        resolved_by_principal_id="user:other-id",  # principal differs, actor matches!
        resolved_by_actor="alice",
    )
    interp_t2 = _advance_attempt(store_t, "exec-tight", blobs_t, profile_policy=strict_profile)
    with _open_ctx(runs_root, "t2") as ctx_t2:
        with pytest.raises(ExecutionFencedError, match="self-approved"):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(m_x),
                    registry=_make_registry(Tool("gate_x", gate_x)),
                    effect_interpreter=interp_t2,
                ).execute(
                    ctx_t2,
                    agent_x,
                    _make_run_spec(tmp_path / "tight", "t2", profile=strict_profile, execution_id="exec-tight"),
                )
            )

    # (b) Active non-deferred wait with forbid_self_approval=False fails closed when resumed under strict_profile
    store_a, interp_a1, blobs_a, _ = _setup_exec(tmp_path / "act_fsa", exec_id="exec-act-fsa")
    store_a.open_wait(
        WaitRecord(
            wait_id="w-act-loose",
            execution_id="exec-act-fsa",
            attempt_id="attempt-1",
            fencing_epoch=1,
            run_id="af1",
            step_seq=1,
            wait_key="policy:loose",
            kind="approval",
            prompt_text="Approve?",
            response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
            forbid_self_approval=False,
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )

    def pause_t(n: int) -> str:
        raise RunPausedSignal("paused", wait_id="w-act-loose", reason="waiting_human")

    agent_p = AgentSpec(name="ap", backend="pydantic-ai", model="test", prompt="p", tools=["pause_t"])
    with _open_ctx(runs_root, "af1") as ctx_a1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(
                        lambda m, i: ModelResponse(parts=[ToolCallPart("pause_t", {"n": 1}, tool_call_id="tp1")])
                    ),
                    registry=_make_registry(Tool("pause_t", pause_t)),
                    effect_interpreter=interp_a1,
                ).execute(ctx_a1, agent_p, _make_run_spec(tmp_path / "act_fsa", "af1", execution_id="exec-act-fsa"))
            )
    with _open_ctx(runs_root, "af2") as ctx_a2:
        with pytest.raises(RunSettingError, match="forbid_self_approval=True"):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
                    registry=_make_registry(Tool("pause_t", pause_t)),
                    effect_interpreter=interp_a1,
                ).execute(
                    ctx_a2,
                    agent_p,
                    _make_run_spec(tmp_path / "act_fsa", "af2", profile=strict_profile, execution_id="exec-act-fsa"),
                )
            )


def test_checkpoints_security_boundaries_chunk_trailing_and_permissions(tmp_path: Path) -> None:
    """Verify chunk-boundary trailing gzip bytes, 0o700/0o600 restore modes, and workspace security guards."""
    from provrun.checkpoints import _DECOMPRESS_CHUNK_BYTES, _decompress_gzip_bounded

    # 1. Trailing bytes right after an exact 65536-byte gzip chunk boundary are rejected (Code OPEN #8).
    # Build minimal gzip header with FEXTRA so compressed stream ends on exact _DECOMPRESS_CHUNK_BYTES boundary.
    small_gz = gzip.compress(b"hello world")
    # Insert FEXTRA (flag 0x04) of length so total compressed stream == _DECOMPRESS_CHUNK_BYTES
    fextra_len = _DECOMPRESS_CHUNK_BYTES - len(small_gz) - 2
    assert fextra_len > 0 and fextra_len <= 65535
    aligned_gz = (
        small_gz[:3]
        + bytes([small_gz[3] | 0x04])
        + small_gz[4:10]
        + fextra_len.to_bytes(2, "little")
        + (b"\x00" * fextra_len)
        + small_gz[10:]
    )
    assert len(aligned_gz) == _DECOMPRESS_CHUNK_BYTES
    assert _decompress_gzip_bounded(aligned_gz, max_raw_bytes=1024, label="test") == b"hello world"
    with pytest.raises(RunSettingError, match="trailing bytes"):
        _decompress_gzip_bounded(aligned_gz + b"EXTRA", max_raw_bytes=1024, label="test")

    # 2. Restored dirs are 0o700 and mode==0o000 files restore as 0o600 (Code OPEN #9)
    blob_root = tmp_path / "perm_blobs"
    ti_zero = tarfile.TarInfo("nested/zero.txt")
    ti_zero.size = 3
    ti_zero.mode = 0o000
    u_zero, _ = write_checkpoint_blob(blob_root, kind="scratch", data=_make_tar_gz([(ti_zero, b"abc")]))
    scr_perm = tmp_path / "scr_perm"
    scr_perm.mkdir()
    restore_scratch_turns(scr_perm, blob_root, snapshot_uri=u_zero)
    if os.name == "posix":
        assert stat.S_IMODE(os.lstat(scr_perm / "turns").st_mode) == 0o700
        assert stat.S_IMODE(os.lstat(scr_perm / "turns" / "nested").st_mode) == 0o700
        assert stat.S_IMODE(os.lstat(scr_perm / "turns" / "nested" / "zero.txt").st_mode) == 0o600

    # 3. FIFO skipped in scratch_turns and workspace_delta; symlink/hardlink/overwrite/boundary/traversal guards.
    if os.name == "posix":
        scr_fifo = tmp_path / "scr_fifo"
        (scr_fifo / "turns").mkdir(parents=True)
        (scr_fifo / "turns" / "ok.txt").write_text("ok", encoding="utf-8")
        os.mkfifo(scr_fifo / "turns" / "pipe.fifo")
        u_fifo = snapshot_scratch_turns(scr_fifo, blob_root)
        assert u_fifo is not None
        scr_fifo_out = tmp_path / "scr_fifo_out"
        scr_fifo_out.mkdir()
        assert restore_scratch_turns(scr_fifo_out, blob_root, snapshot_uri=u_fifo) == ["ok.txt"]

    ws_sec = tmp_path / "ws_sec"
    ws_sec.mkdir()
    (ws_sec / "a.txt").write_text("a", encoding="utf-8")
    (ws_sec / "b.txt").write_text("b", encoding="utf-8")
    secret = tmp_path / "secret.txt"
    secret.write_text("SECRET", encoding="utf-8")
    os.symlink(secret, ws_sec / "sym.txt")
    hl = tmp_path / "hl.txt"
    hl.write_text("HL", encoding="utf-8")
    os.link(hl, ws_sec / "hard.txt")
    if os.name == "posix":
        os.mkfifo(ws_sec / "ws.fifo")

    # Symlink workspace_dir and baseline_dir rejected
    sym_ws = tmp_path / "sym_ws"
    os.symlink(ws_sec, sym_ws)
    with pytest.raises(RunSettingError, match="must not be a symlink"):
        snapshot_workspace_delta(sym_ws, blob_root)
    with pytest.raises(RunSettingError, match="must not be a symlink"):
        snapshot_workspace_delta(ws_sec, blob_root, baseline_dir=sym_ws)

    # Snapshot skips symlink/hardlink/FIFO and hits exact max_files=2 boundary cleanly (manifest.json + 2 files!)
    ws_uri = snapshot_workspace_delta(ws_sec, blob_root, max_files=2)
    assert ws_uri is not None
    ws_out = tmp_path / "ws_out"
    ws_out.mkdir()
    restored, _ = restore_workspace_delta(ws_out, blob_root, snapshot_uri=ws_uri, max_files=2)
    assert restored == ["a.txt", "b.txt"]

    # Overwriting existing symlink or directory in workspace fails closed
    ws_ov = tmp_path / "ws_ov"
    ws_ov.mkdir()
    os.symlink(secret, ws_ov / "a.txt")
    with pytest.raises(RunSettingError, match="non-regular file or symlink"):
        restore_workspace_delta(ws_ov, blob_root, snapshot_uri=ws_uri)

    # Traversal inside manifest.json files/deleted and files/../escape.txt rejected
    def _raw_ws(entries: dict[str, bytes]) -> str:
        items = []
        for name, data in entries.items():
            ti = tarfile.TarInfo(name)
            ti.size = len(data)
            items.append((ti, data))
        u, _ = write_checkpoint_blob(blob_root, kind="workspace", data=_make_tar_gz(items))
        return u

    with pytest.raises(RunSettingError, match="disallowed path segment"):
        restore_workspace_delta(
            ws_out,
            blob_root,
            snapshot_uri=_raw_ws(
                {
                    "manifest.json": json.dumps(
                        {"schema": "provrun-workspace-delta-v1", "files": ["../evil.txt"], "deleted": []}
                    ).encode(),
                    "files/a.txt": b"1",
                }
            ),
        )
    with pytest.raises(RunSettingError, match="disallowed path segment"):
        restore_workspace_delta(
            ws_out,
            blob_root,
            snapshot_uri=_raw_ws(
                {
                    "manifest.json": json.dumps(
                        {"schema": "provrun-workspace-delta-v1", "files": [], "deleted": ["../evil.txt"]}
                    ).encode()
                }
            ),
        )
    with pytest.raises(RunSettingError, match="disallowed path segment"):
        restore_workspace_delta(
            ws_out,
            blob_root,
            snapshot_uri=_raw_ws(
                {
                    "manifest.json": json.dumps(
                        {"schema": "provrun-workspace-delta-v1", "files": ["a.txt"], "deleted": []}
                    ).encode(),
                    "files/../escape.txt": b"1",
                }
            ),
        )


# ---------------------------------------------------------------------------
# 9. Round 2 adversarial regression & security coverage tests
# ---------------------------------------------------------------------------


def test_round2_deferred_then_pause_precedence_and_pause_resume_fail_closed(tmp_path: Path) -> None:
    """Subsequent RunPausedSignal overrides prior deferred wait and fails closed on bad waits."""
    from provrun.backends.pydantic_ai import (
        _build_pause_resume_results,
        broker_gateway_toolset,
    )
    from provrun.mcp_gateway import McpGatewayError

    # 1. Deferred-approved -> Attempt 2 raises RunPausedSignal(wait-2) -> wait-2 rejected -> Attempt 3 denies tool.
    store, interp1, blob_root, _ = _setup_exec(tmp_path / "d2p", exec_id="exec-d2p")
    ran: list[int] = []
    phase = 1

    def two_stage_op(x: int) -> str:
        if phase == 1:
            raise ApprovalRequired()
        if phase == 2:
            raise RunPausedSignal("second gate", wait_id="wait-stage-2", reason="waiting_human")
        ran.append(x)
        return f"executed:{x}"

    def m_d2p(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart("two_stage_op", {"x": 9}, tool_call_id="tc_2s")])
        return ModelResponse(parts=[TextPart(f"Out={messages[-1].parts[0].content}")])

    agent = AgentSpec(name="d2p", backend="pydantic-ai", model="test", prompt="go", tools=["two_stage_op"])
    runs_root = tmp_path / "runs"

    with _open_ctx(runs_root, "d2p1") as ctx1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(m_d2p),
                    registry=_make_registry(Tool("two_stage_op", two_stage_op)),
                    effect_interpreter=interp1,
                ).execute(ctx1, agent, _make_run_spec(tmp_path / "d2p", "d2p1", execution_id="exec-d2p"))
            )
    w1 = store.list_waits(execution_id="exec-d2p")[0]
    store.resolve_wait(
        w1.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )

    # Attempt 2: wait-1 approved, tool runs and hits second policy gate (wait-stage-2)
    phase = 2
    interp2 = _advance_attempt(store, "exec-d2p", blob_root, attempt_id="attempt-2")
    store.open_wait(
        WaitRecord(
            wait_id="wait-stage-2",
            execution_id="exec-d2p",
            attempt_id="attempt-2",
            fencing_epoch=interp2.fencing_epoch,
            run_id="d2p2",
            step_seq=2,
            wait_key="policy:stage-2",
            kind="approval",
            prompt_text="Second gate?",
            response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )
    with _open_ctx(runs_root, "d2p2") as ctx2:
        with pytest.raises(RunPausedSignal) as ps2:
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(m_d2p),
                    registry=_make_registry(Tool("two_stage_op", two_stage_op)),
                    effect_interpreter=interp2,
                ).execute(ctx2, agent, _make_run_spec(tmp_path / "d2p", "d2p2", execution_id="exec-d2p"))
            )
        assert ps2.value.wait_id == "wait-stage-2"

    # Reject wait-stage-2 -> Attempt 3 must deny tool, NOT match old approved w1!
    store.resolve_wait(
        "wait-stage-2",
        status="rejected",
        decision="rejected",
        response_json=json.dumps({"approved": False}),
        resolved_by_principal_id="user:carol",
        resolved_by_actor="carol",
    )
    phase = 3
    interp3 = _advance_attempt(store, "exec-d2p", blob_root, attempt_id="attempt-3")
    with _open_ctx(runs_root, "d2p3") as ctx3:
        res3 = asyncio.run(
            PydanticAIBackend(
                model=FunctionModel(m_d2p),
                registry=_make_registry(Tool("two_stage_op", two_stage_op)),
                effect_interpreter=interp3,
            ).execute(ctx3, agent, _make_run_spec(tmp_path / "d2p", "d2p3", execution_id="exec-d2p"))
        )
    assert ran == []
    assert "wait-stage-2 was rejected" in res3.output

    # 2. Direct fail-closed branches of _build_pause_resume_results and _check_wait_forbid_self_approval
    store_u, interp_u, _, _ = _setup_exec(tmp_path / "pr_unit", exec_id="exec-pr-unit")
    store_other, _, _, _ = _setup_exec(tmp_path / "pr_other", exec_id="exec-other-x")
    # Put a foreign wait in store_u under another execution
    store_u.upsert(
        ExecutionHandle(
            execution_id="exec-foreign",
            kind="single_run",
            orchestrator_name="local_process",
            topology="in_process",
            status="running",
            run_ids=(),
            requested_by="alice",
            event_log_path=str(tmp_path / "foreign.ndjson"),
            started_at="2026-01-01T00:00:00.000000Z",
        )
    )
    store_u.acquire_lease("exec-foreign", attempt_id="att-f", worker_node_id="n1", lease_seconds=120.0)
    store_u.open_wait(
        WaitRecord(
            wait_id="w-foreign",
            execution_id="exec-foreign",
            attempt_id="att-f",
            fencing_epoch=1,
            run_id="rf1",
            step_seq=1,
            wait_key="policy:f1",
            kind="approval",
            prompt_text="Foreign?",
            response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )
    store_u.resolve_wait(
        "w-foreign",
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    tc = [ToolCallPart("op", {"a": 1}, tool_call_id="tc1")]

    # Missing/empty pause_meta, non-matching IDs, None/blank wait_id, missing wait, foreign wait
    with pytest.raises(ExecutionFencedError, match="no matching deferred wait or pause record"):
        _build_pause_resume_results(tc, None, eff_interp=interp_u, hil_policies=[])
    with pytest.raises(ExecutionFencedError, match="do not match"):
        _build_pause_resume_results(tc, {"paused_calls": {"other": "w1"}}, eff_interp=interp_u, hil_policies=[])
    for bad_wid in (None, "", "   ", 123):
        with pytest.raises(ExecutionFencedError, match="invalid paused wait_id"):
            _build_pause_resume_results(tc, {"paused_calls": {"tc1": bad_wid}}, eff_interp=interp_u, hil_policies=[])
    with pytest.raises(ExecutionFencedError, match="was not found"):
        _build_pause_resume_results(tc, {"paused_calls": {"tc1": "w-missing"}}, eff_interp=interp_u, hil_policies=[])
    with pytest.raises(ExecutionFencedError, match="was not found"):
        _build_pause_resume_results(tc, {"paused_calls": {"tc1": "w-foreign"}}, eff_interp=interp_u, hil_policies=[])

    def _add_and_resolve(
        wid: str, *, kind: str, status: str, resp: str, fsa: bool = False, by_p: str = "user:bob", by_a: str = "bob"
    ) -> None:
        store_u.open_wait(
            WaitRecord(
                wait_id=wid,
                execution_id="exec-pr-unit",
                attempt_id="attempt-1",
                fencing_epoch=1,
                run_id="ru1",
                step_seq=1,
                wait_key=f"policy:{wid}",
                kind=kind,
                prompt_text="Check?",
                response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
                forbid_self_approval=fsa,
                requested_by_principal_id="user:alice",
                requested_by_actor="alice",
            )
        )
        store_u.resolve_wait(
            wid,
            status=status,
            decision=status,
            response_json=resp,
            resolved_by_principal_id=by_p,
            resolved_by_actor=by_a,
        )

    # Contradictory approval response (status='approved' + approved=False) and invalid approval status ('answered')
    _add_and_resolve("w-contra", kind="approval", status="approved", resp=json.dumps({"approved": False}))
    with pytest.raises(ExecutionFencedError, match="contradicts"):
        _build_pause_resume_results(tc, {"paused_calls": {"tc1": "w-contra"}}, eff_interp=interp_u, hil_policies=[])

    _add_and_resolve("w-ans", kind="approval", status="answered", resp=json.dumps({"approved": True}))
    with pytest.raises(ExecutionFencedError, match="invalid status 'answered'"):
        _build_pause_resume_results(tc, {"paused_calls": {"tc1": "w-ans"}}, eff_interp=interp_u, hil_policies=[])

    # Approval wait resolved with permissive schema missing boolean 'approved' fails closed
    _add_and_resolve("w-nobool", kind="approval", status="approved", resp="{}")
    with pytest.raises(ExecutionFencedError, match="boolean 'approved'"):
        _build_pause_resume_results(tc, {"paused_calls": {"tc1": "w-nobool"}}, eff_interp=interp_u, hil_policies=[])

    # Corrupt/null response_json on resolved approval wait fails closed with ExecutionFencedError
    _add_and_resolve("w-nullresp", kind="approval", status="approved", resp=json.dumps({"approved": True}))
    import sqlite3

    with sqlite3.connect(store_u.path) as raw_conn:
        raw_conn.execute("UPDATE provrun_waits SET response_json = NULL WHERE wait_id = 'w-nullresp'")
        raw_conn.commit()
    with pytest.raises(ExecutionFencedError, match="no response payload"):
        _build_pause_resume_results(tc, {"paused_calls": {"tc1": "w-nullresp"}}, eff_interp=interp_u, hil_policies=[])

    # Cancelled / timed_out paused wait fails closed
    _add_and_resolve("w-canc", kind="form", status="cancelled", resp="{}")
    with pytest.raises(ExecutionFencedError, match="ended with status 'cancelled'"):
        _build_pause_resume_results(tc, {"paused_calls": {"tc1": "w-canc"}}, eff_interp=interp_u, hil_policies=[])

    # Resolved self-approved non-deferred wait fails closed under forbid_self_approval=True
    strict_hil = [HumanInLoopPolicy(enabled=True, forbid_self_approval=True)]
    _add_and_resolve(
        "w-self-pol",
        kind="approval",
        status="approved",
        resp=json.dumps({"approved": True}),
        by_p="user:alice",
        by_a="alice",
    )
    with pytest.raises(ExecutionFencedError, match="self-approved"):
        _build_pause_resume_results(
            tc, {"paused_calls": {"tc1": "w-self-pol"}}, eff_interp=interp_u, hil_policies=strict_hil
        )

    # Active non-deferred wait with forbid_self_approval=True passes policy check and re-raises RunPausedSignal
    store_u.open_wait(
        WaitRecord(
            wait_id="w-act-strict",
            execution_id="exec-pr-unit",
            attempt_id="attempt-1",
            fencing_epoch=1,
            run_id="ru1",
            step_seq=2,
            wait_key="policy:act-strict",
            kind="approval",
            prompt_text="Strict active?",
            response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
            forbid_self_approval=True,
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )
    with pytest.raises(RunPausedSignal) as ps_act:
        _build_pause_resume_results(
            tc, {"paused_calls": {"tc1": "w-act-strict"}}, eff_interp=interp_u, hil_policies=strict_hil
        )
    assert ps_act.value.wait_id == "w-act-strict"

    # 3. broker_gateway_toolset rejects HTTP 202 waiting_human missing non-empty wait_id with McpGatewayError(502)
    import http.server
    import threading

    class _Bad202Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            body = json.dumps(
                {
                    "tools": [
                        {
                            "name": "do_thing",
                            "server": "srv",
                            "server_uri": "mcp://acme/fin/dev/srv",
                            "inputSchema": {"type": "object", "properties": {}},
                        }
                    ]
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(length)
            body = json.dumps({"status": "waiting_human"}).encode()
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Bad202Handler)
    th = threading.Thread(target=httpd.serve_forever, daemon=True)
    th.start()
    try:
        ts = broker_gateway_toolset(
            execution_id="exec-b202",
            token="tok",
            broker_url=f"http://127.0.0.1:{httpd.server_port}",
        )

        async def _call_bad202() -> None:
            async with ts:
                tools = await ts.get_tools(None)
                t_name = next(iter(tools))
                await ts.call_tool(t_name, {}, None, tools[t_name])

        with pytest.raises(McpGatewayError, match="missing non-empty 'wait_id'") as gw_exc:
            asyncio.run(_call_bad202())
        assert gw_exc.value.status_code == 502
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_round2_steering_crash_window_reconciliation_and_store_methods(tmp_path: Path) -> None:
    """Crash before mark_steer_consumed reconciles rows and emits human_steered; store helpers verified."""
    # 1. Crash window between _commit_pydantic_checkpoint and mark_steer_consumed
    store, interp1, blob_root, _ = _setup_exec(tmp_path / "cw", exec_id="exec-cw")
    store.enqueue_steer(
        "exec-cw",
        steer_id="st-cw-1",
        author_principal_id="user:dave",
        author_actor="dave",
        body_text="Audit note 99.",
    )
    orig_mark = store.mark_steer_consumed

    def _boom_mark(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("crash before mark_steer_consumed")

    store.mark_steer_consumed = _boom_mark  # type: ignore[method-assign]
    agent = AgentSpec(name="cw", backend="pydantic-ai", model="test", prompt="run")
    runs_root = tmp_path / "runs"
    with pytest.raises(RuntimeError, match="crash before mark_steer_consumed"):
        with _open_ctx(runs_root, "cw1") as ctx1:
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
                    effect_interpreter=interp1,
                ).execute(ctx1, agent, _make_run_spec(tmp_path / "cw", "cw1", execution_id="exec-cw"))
            )
    # Row is STILL unconsumed in DB, while checkpoint already persisted provrun_steer_ids!
    assert [m.steer_id for m in store.list_unconsumed_steer("exec-cw")] == ["st-cw-1"]
    store.mark_steer_consumed = orig_mark  # type: ignore[method-assign]

    # Attempt 2 reconciles st-cw-1, strips provrun_steer_ids, delivers once, AND emits observed human_steered!
    seen_meta: list[Any] = []
    seen_texts: list[str] = []

    def _after_cw(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        for m in messages:
            if isinstance(m, ModelRequest):
                seen_meta.append(m.metadata)
                seen_texts.extend(str(p.content) for p in m.parts if isinstance(p, UserPromptPart))
        return ModelResponse(parts=[TextPart("Recovered CW")])

    interp2 = _advance_attempt(store, "exec-cw", blob_root, attempt_id="attempt-2")
    with _open_ctx(runs_root, "cw2") as ctx2:
        res2 = asyncio.run(
            PydanticAIBackend(model=FunctionModel(_after_cw), effect_interpreter=interp2).execute(
                ctx2, agent, _make_run_spec(tmp_path / "cw", "cw2", execution_id="exec-cw")
            )
        )
    assert res2.output == "Recovered CW"
    assert store.list_unconsumed_steer("exec-cw") == []
    assert sum(1 for t in seen_texts if "Audit note 99." in t) == 1
    assert all(not (isinstance(md, dict) and "provrun_steer_ids" in md) for md in seen_meta)
    cw2_steer_evs = [e for e in read_events(runs_root / "cw2" / "evidence") if e.type == "human_steered"]
    assert len(cw2_steer_evs) == 1 and cw2_steer_evs[0].confidence == "observed"

    # 2. Direct unit tests for mark_steer_consumed (fencing, selective, dedup, repeat, cross-exec, inactive, empty)
    store_s, interp_s, blobs_s, _ = _setup_exec(tmp_path / "sm", exec_id="exec-sm-1")
    store_s.upsert(
        ExecutionHandle(
            execution_id="exec-sm-2",
            kind="single_run",
            orchestrator_name="local_process",
            topology="in_process",
            status="running",
            run_ids=(),
            requested_by="alice",
            event_log_path=str(tmp_path / "sm2.ndjson"),
            started_at="2026-01-01T00:00:00.000000Z",
        )
    )
    store_s.acquire_lease("exec-sm-2", attempt_id="a1", worker_node_id="n1", lease_seconds=120.0)
    store_s.enqueue_steer("exec-sm-1", steer_id="s1", author_principal_id="u:a", author_actor="a", body_text="one")
    store_s.enqueue_steer("exec-sm-1", steer_id="s2", author_principal_id="u:a", author_actor="a", body_text="two")
    store_s.enqueue_steer(
        "exec-sm-2", steer_id="s-other", author_principal_id="u:a", author_actor="a", body_text="other"
    )

    assert store_s.mark_steer_consumed("exec-sm-1", [], attempt_id="attempt-1", fencing_epoch=1) == []
    # Stale epoch fails closed and leaves rows unconsumed
    with pytest.raises(ExecutionFencedError, match="mark_steer_consumed fenced"):
        store_s.mark_steer_consumed("exec-sm-1", ["s1"], attempt_id="attempt-1", fencing_epoch=99)
    assert [m.steer_id for m in store_s.list_unconsumed_steer("exec-sm-1")] == ["s1", "s2"]

    # Selective consumption with duplicate IDs and cross-exec ID ignores foreign ID and leaves s2 unconsumed
    got = store_s.mark_steer_consumed("exec-sm-1", ["s1", "s1", "s-other"], attempt_id="attempt-1", fencing_epoch=1)
    assert [m.steer_id for m in got] == ["s1"]
    assert [m.steer_id for m in store_s.list_unconsumed_steer("exec-sm-1")] == ["s2"]
    assert [m.steer_id for m in store_s.list_unconsumed_steer("exec-sm-2")] == ["s-other"]
    # Idempotent repeat returns []
    assert store_s.mark_steer_consumed("exec-sm-1", ["s1"], attempt_id="attempt-1", fencing_epoch=1) == []
    # Inactive (completed) execution fails closed and rolls back cleanly
    h1 = store_s.get("exec-sm-1")
    assert h1 is not None
    store_s.upsert(ExecutionHandle(**{**h1.__dict__, "status": "completed"}))
    with pytest.raises(ExecutionFencedError):
        store_s.mark_steer_consumed("exec-sm-1", ["s2"], attempt_id="attempt-1", fencing_epoch=1)
    assert [m.steer_id for m in store_s.list_unconsumed_steer("exec-sm-1")] == ["s2"]

    # 3. Direct unit tests for list_waits_by_key_prefix (>500 matching rows, boundaries, isolation, create=False)
    ro_missing = SqliteExecutionStore(tmp_path / "does_not_exist.sqlite", create=False)
    assert ro_missing.list_waits_by_key_prefix("exec-x", "deferred:1:") == []
    assert ro_missing.list_unconsumed_steer("exec-x") == []

    store_p, _, _, _ = _setup_exec(tmp_path / "pfx", exec_id="exec-pfx-1")
    store_p.upsert(
        ExecutionHandle(
            execution_id="exec-pfx-2",
            kind="single_run",
            orchestrator_name="local_process",
            topology="in_process",
            status="running",
            run_ids=(),
            requested_by="alice",
            event_log_path=str(tmp_path / "pfx2.ndjson"),
            started_at="2026-01-01T00:00:00.000000Z",
        )
    )
    store_p.acquire_lease("exec-pfx-2", attempt_id="a1", worker_node_id="n1", lease_seconds=120.0)

    def _add_resolved_wait(eid: str, wid: str, wkey: str) -> None:
        store_p.open_wait(
            WaitRecord(
                wait_id=wid,
                execution_id=eid,
                attempt_id="attempt-1" if eid == "exec-pfx-1" else "a1",
                fencing_epoch=1,
                run_id="rp1",
                step_seq=1,
                wait_key=wkey,
                kind="form",
                prompt_text="p",
                response_schema_json=json.dumps({"type": "object"}),
                requested_by_principal_id="user:alice",
                requested_by_actor="alice",
            )
        )
        store_p.resolve_wait(
            wid,
            status="answered",
            decision="answered",
            response_json="{}",
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )

    for i in range(505):
        _add_resolved_wait("exec-pfx-1", f"wd1-{i:04d}", f"deferred:1:h{i:04d}")
    for idx, nkey in enumerate(("deferred:10:a", "deferred:2:b", "deferred:1;c", "worker:d")):
        _add_resolved_wait("exec-pfx-1", f"wn-{idx}", nkey)
    _add_resolved_wait("exec-pfx-2", "wf-1", "deferred:1:foreign")

    matched = store_p.list_waits_by_key_prefix("exec-pfx-1", "deferred:1:")
    assert len(matched) == 505
    assert matched[0].wait_id == "wd1-0504"  # newest first
    assert matched[-1].wait_id == "wd1-0000"
    assert all(w.execution_id == "exec-pfx-1" and (w.wait_key or "").startswith("deferred:1:") for w in matched)


def test_round2_historical_replay_and_checkpoint_boundaries(tmp_path: Path) -> None:
    """Verify historical_replay zero-event guard, exact byte cap, gzip trailer boundary, and dir->file swap."""
    from provrun.backends.pydantic_ai import _extract_completed_replay_output
    from provrun.checkpoints import _DECOMPRESS_CHUNK_BYTES, _decompress_gzip_bounded

    # 1. historical_replay fails closed on ModelRequest, non-text ModelResponse, and resolved deferred wait.
    assert _extract_completed_replay_output([ModelResponse(parts=[ToolCallPart("t", {}, tool_call_id="c1")])]) is None
    store, interp1, blob_root, _ = _setup_exec(tmp_path / "hr_r2", exec_id="exec-hr-r2")
    runs_root = tmp_path / "runs"
    agent = AgentSpec(name="hr2", backend="pydantic-ai", model="test", prompt="go")
    hr_interp = EffectInterpreter(
        execution_id="exec-hr-r2",
        attempt_id="attempt-2",
        fencing_epoch=1,
        store=store,
        blob_root=blob_root,
        mode="historical_replay",
    )

    def _forbid(m: list[ModelMessage], i: AgentInfo) -> ModelResponse:
        raise AssertionError("model must not be called")

    # (a) Checkpoint ending in ModelRequest
    req_bytes = ModelMessagesTypeAdapter.dump_json([ModelRequest(parts=[UserPromptPart(content="hi")])])
    u_req, s_req = write_checkpoint_blob(blob_root, kind="messages", data=req_bytes)
    store.record_checkpoint(
        CheckpointRecord(
            execution_id="exec-hr-r2",
            attempt_id="attempt-1",
            step_seq=1,
            fencing_epoch=1,
            run_id="hrr1",
            backend_kind="pydantic_ai",
            messages_uri=u_req,
            messages_sha256=s_req,
        )
    )
    with _open_ctx(runs_root, "hrr1") as ctx1:
        with pytest.raises(RunSettingError, match="historical_replay forbids live model calls"):
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(_forbid), effect_interpreter=hr_interp).execute(
                    ctx1, agent, _make_run_spec(tmp_path / "hr_r2", "hrr1", execution_id="exec-hr-r2")
                )
            )

    # (b) Checkpoint ending in ModelResponse with no TextPart
    empty_resp_bytes = ModelMessagesTypeAdapter.dump_json(
        [ModelRequest(parts=[UserPromptPart(content="hi")]), ModelResponse(parts=[])]
    )
    u_er, s_er = write_checkpoint_blob(blob_root, kind="messages", data=empty_resp_bytes)
    store.record_checkpoint(
        CheckpointRecord(
            execution_id="exec-hr-r2",
            attempt_id="attempt-1",
            step_seq=2,
            fencing_epoch=1,
            run_id="hrr2",
            backend_kind="pydantic_ai",
            messages_uri=u_er,
            messages_sha256=s_er,
        )
    )
    with _open_ctx(runs_root, "hrr2") as ctx2:
        with pytest.raises(RunSettingError, match="historical_replay forbids live model calls"):
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(_forbid), effect_interpreter=hr_interp).execute(
                    ctx2, agent, _make_run_spec(tmp_path / "hr_r2", "hrr2", execution_id="exec-hr-r2")
                )
            )

    # (c) Resolved deferred wait checkpoint in historical_replay fails with zero wait-resolution events.
    def _gate_hr(n: int) -> str:
        raise ApprovalRequired()

    agent_d = AgentSpec(name="hrd", backend="pydantic-ai", model="test", prompt="go", tools=["_gate_hr"])
    with _open_ctx(runs_root, "hrr3") as ctx3:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(
                        lambda m, i: ModelResponse(parts=[ToolCallPart("_gate_hr", {"n": 1}, tool_call_id="tc_hrd")])
                    ),
                    registry=_make_registry(Tool("_gate_hr", _gate_hr)),
                    effect_interpreter=interp1,
                ).execute(ctx3, agent_d, _make_run_spec(tmp_path / "hr_r2", "hrr3", execution_id="exec-hr-r2"))
            )
    w_hr = store.list_waits(execution_id="exec-hr-r2")[0]
    store.resolve_wait(
        w_hr.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    with pytest.raises(RunSettingError, match="historical_replay forbids live model calls"):
        with _open_ctx(runs_root, "hrr4") as ctx4:
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(_forbid),
                    registry=_make_registry(Tool("_gate_hr", _gate_hr)),
                    effect_interpreter=hr_interp,
                ).execute(ctx4, agent_d, _make_run_spec(tmp_path / "hr_r2", "hrr4", execution_id="exec-hr-r2"))
            )
    hrr4_evs = [e.type for e in read_events(runs_root / "hrr4" / "evidence")]
    assert "human_wait_resolved" not in hrr4_evs
    assert "human_approval_granted" not in hrr4_evs

    # 2. Exact max_uncompressed_bytes boundary in snapshot_workspace_delta + restore_workspace_delta (Code OPEN #4)
    blobs_b = tmp_path / "b_blobs"
    ws_100 = tmp_path / "ws_100"
    ws_100.mkdir()
    (ws_100 / "exact.bin").write_bytes(b"A" * 100)
    u_100 = snapshot_workspace_delta(ws_100, blobs_b, max_uncompressed_bytes=100)
    assert u_100 is not None
    ws_100_out = tmp_path / "ws_100_out"
    ws_100_out.mkdir()
    restored_100, _ = restore_workspace_delta(ws_100_out, blobs_b, snapshot_uri=u_100, max_uncompressed_bytes=100)
    assert restored_100 == ["exact.bin"]
    assert (ws_100_out / "exact.bin").read_bytes() == b"A" * 100
    with pytest.raises(RunSettingError, match="uncompressed byte limit"):
        restore_workspace_delta(ws_100_out, blobs_b, snapshot_uri=u_100, max_uncompressed_bytes=99)

    # 3. Exact-size archive whose gzip trailer crosses the 64 KiB chunk boundary (Code OPEN #5)
    raw_65500 = b"Z" * 65_500
    base_gz = gzip.compress(raw_65500)
    # Pad via FEXTRA so compressed length is 65,540 (> 65,536 so final 4 trailer bytes sit in chunk 2)
    target_len = _DECOMPRESS_CHUNK_BYTES + 4
    fextra_len = target_len - len(base_gz) - 2
    assert 0 < fextra_len <= 65535
    split_trailer_gz = (
        base_gz[:3]
        + bytes([base_gz[3] | 0x04])
        + base_gz[4:10]
        + fextra_len.to_bytes(2, "little")
        + (b"\x00" * fextra_len)
        + base_gz[10:]
    )
    assert len(split_trailer_gz) == target_len
    assert _decompress_gzip_bounded(split_trailer_gz, max_raw_bytes=65_500, label="t") == raw_65500
    with pytest.raises(RunSettingError, match="decompressed size limit"):
        _decompress_gzip_bounded(split_trailer_gz, max_raw_bytes=65_499, label="t")

    # 4. Replacing a directory with a regular file (and vice versa) round-trips cleanly (Code OPEN #6)
    base_swap = tmp_path / "base_swap"
    (base_swap / "foo" / "sub").mkdir(parents=True)
    (base_swap / "foo" / "sub" / "bar.txt").write_text("old", encoding="utf-8")
    (base_swap / "baz").write_text("was-file", encoding="utf-8")

    ws_swap1 = tmp_path / "ws_swap1"
    ws_swap1.mkdir()
    (ws_swap1 / "foo").write_text("now-a-file", encoding="utf-8")
    (ws_swap1 / "baz").mkdir()
    (ws_swap1 / "baz" / "inside.txt").write_text("now-a-dir", encoding="utf-8")

    u_swap = snapshot_workspace_delta(ws_swap1, blobs_b, baseline_dir=base_swap)
    assert u_swap is not None

    ws_swap2 = tmp_path / "ws_swap2"
    (ws_swap2 / "foo" / "sub").mkdir(parents=True)
    (ws_swap2 / "foo" / "sub" / "bar.txt").write_text("old", encoding="utf-8")
    (ws_swap2 / "baz").write_text("was-file", encoding="utf-8")

    r_swap, d_swap = restore_workspace_delta(ws_swap2, blobs_b, snapshot_uri=u_swap)
    assert r_swap == ["baz/inside.txt", "foo"]
    assert d_swap == 2
    assert (ws_swap2 / "foo").is_file() and (ws_swap2 / "foo").read_text(encoding="utf-8") == "now-a-file"
    assert (ws_swap2 / "baz" / "inside.txt").read_text(encoding="utf-8") == "now-a-dir"


def test_round3_resumed_tool_returns_checkpointed_before_next_model_turn(tmp_path: Path) -> None:
    """Crash on the model turn right after deferred/pause resume must NOT re-execute the approved tool."""
    runs_root = tmp_path / "runs"

    # 1. DeferredToolRequests approve -> Attempt 2 crashes on Turn 2 model -> Attempt 3 recovers once.
    store1, interp1, blobs1, _ = _setup_exec(tmp_path / "def_crash", exec_id="exec-def-crash")
    side_effects1: list[int] = []
    gate1 = True

    def charge(amount: int) -> str:
        if gate1:
            raise ApprovalRequired()
        side_effects1.append(amount)
        return f"charged:{amount}"

    crash_turn2 = True

    def m_def(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart("charge", {"amount": 100}, tool_call_id="tc_chg")])
        if crash_turn2:
            raise RuntimeError("transient model crash after tool return")
        return ModelResponse(parts=[TextPart(f"Done:{messages[-1].parts[0].content}")])

    agent1 = AgentSpec(name="chg", backend="pydantic-ai", model="test", prompt="charge", tools=["charge"])
    reg1 = _make_registry(Tool("charge", charge))

    with _open_ctx(runs_root, "dc1") as ctx1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(m_def), registry=reg1, effect_interpreter=interp1).execute(
                    ctx1, agent1, _make_run_spec(tmp_path / "def_crash", "dc1", execution_id="exec-def-crash")
                )
            )
    w1 = store1.list_waits(execution_id="exec-def-crash")[0]
    store1.resolve_wait(
        w1.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )

    gate1 = False
    interp2 = _advance_attempt(store1, "exec-def-crash", blobs1, attempt_id="attempt-2")
    with pytest.raises(RuntimeError, match="transient model crash"):
        with _open_ctx(runs_root, "dc2") as ctx2:
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(m_def), registry=reg1, effect_interpreter=interp2).execute(
                    ctx2, agent1, _make_run_spec(tmp_path / "def_crash", "dc2", execution_id="exec-def-crash")
                )
            )
    assert side_effects1 == [100]
    assert len(store1.list_checkpoints("exec-def-crash")) == 2  # checkpoint committed BEFORE crashing model call!

    crash_turn2 = False
    interp3 = _advance_attempt(store1, "exec-def-crash", blobs1, attempt_id="attempt-3")
    with _open_ctx(runs_root, "dc3") as ctx3:
        res3 = asyncio.run(
            PydanticAIBackend(model=FunctionModel(m_def), registry=reg1, effect_interpreter=interp3).execute(
                ctx3, agent1, _make_run_spec(tmp_path / "def_crash", "dc3", execution_id="exec-def-crash")
            )
        )
    assert side_effects1 == [100]  # NEVER re-executed!
    assert res3.output == "Done:charged:100"

    # 2. RunPausedSignal (empty trailing ModelRequest) approve -> Attempt 2 crashes -> Attempt 3 recovers once.
    store2, interp_p1, blobs2, _ = _setup_exec(tmp_path / "pol_crash", exec_id="exec-pol-crash")
    side_effects2: list[int] = []
    pause_gate = True

    def wire(amount: int) -> str:
        if pause_gate:
            raise RunPausedSignal("policy gate", wait_id="wait-wire-1", reason="waiting_human")
        side_effects2.append(amount)
        return f"wired:{amount}"

    crash_pol_t2 = True

    def m_pol(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart("wire", {"amount": 5}, tool_call_id="tc_wire")])
        if crash_pol_t2:
            raise RuntimeError("transient model crash after policy resume")
        return ModelResponse(parts=[TextPart(f"Done:{messages[-1].parts[0].content}")])

    store2.open_wait(
        WaitRecord(
            wait_id="wait-wire-1",
            execution_id="exec-pol-crash",
            attempt_id="attempt-1",
            fencing_epoch=1,
            run_id="pc1",
            step_seq=1,
            wait_key="policy:wire-1",
            kind="approval",
            prompt_text="Approve wire?",
            response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )
    agent2 = AgentSpec(name="wire", backend="pydantic-ai", model="test", prompt="wire", tools=["wire"])
    reg2 = _make_registry(Tool("wire", wire))

    with _open_ctx(runs_root, "pc1") as ctx_p1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(m_pol), registry=reg2, effect_interpreter=interp_p1).execute(
                    ctx_p1, agent2, _make_run_spec(tmp_path / "pol_crash", "pc1", execution_id="exec-pol-crash")
                )
            )
    store2.resolve_wait(
        "wait-wire-1",
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )

    pause_gate = False
    interp_p2 = _advance_attempt(store2, "exec-pol-crash", blobs2, attempt_id="attempt-2")
    with pytest.raises(RuntimeError, match="transient model crash after policy resume"):
        with _open_ctx(runs_root, "pc2") as ctx_p2:
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(m_pol), registry=reg2, effect_interpreter=interp_p2).execute(
                    ctx_p2, agent2, _make_run_spec(tmp_path / "pol_crash", "pc2", execution_id="exec-pol-crash")
                )
            )
    assert side_effects2 == [5]
    assert len(store2.list_checkpoints("exec-pol-crash")) == 2

    crash_pol_t2 = False
    interp_p3 = _advance_attempt(store2, "exec-pol-crash", blobs2, attempt_id="attempt-3")
    with _open_ctx(runs_root, "pc3") as ctx_p3:
        res_p3 = asyncio.run(
            PydanticAIBackend(model=FunctionModel(m_pol), registry=reg2, effect_interpreter=interp_p3).execute(
                ctx_p3, agent2, _make_run_spec(tmp_path / "pol_crash", "pc3", execution_id="exec-pol-crash")
            )
        )
    assert side_effects2 == [5]  # NEVER re-executed!
    assert res_p3.output == "Done:wired:5"


def test_round4_sequential_run_paused_signal_on_same_turn_both_tail_shapes(tmp_path: Path) -> None:
    """Sequential RunPausedSignal on Attempt 2 collapses trailing ModelRequests and enforces wait-2 on Attempt 3."""
    runs_root = tmp_path / "runs"
    strict_profile = ProfilePolicy(human_in_loop=HumanInLoopPolicy(enabled=True, forbid_self_approval=True))

    # 1. Tail Shape B & C: Pause(w1) -> approve w1 -> Pause(w2) -> enforce active/self_approved/rejected/approved.
    def _run_seq_case(
        case_name: str, *, with_sibling: bool, w2_resolution: str
    ) -> tuple[str | None, list[int], list[str]]:
        eid = f"exec-seq-{case_name}"
        store, interp1, blobs, _ = _setup_exec(tmp_path / case_name, exec_id=eid)
        sib_runs: list[str] = []
        op_runs: list[int] = []
        phase = 1
        cur_epoch = 1

        def fast_sib(tag: str) -> str:
            sib_runs.append(tag)
            return f"sib:{tag}"

        def multi_pause_op(x: int) -> str:
            if phase == 1:
                raise RunPausedSignal("first pause", wait_id="w-seq-1", reason="waiting_human")
            if phase == 2:
                store.open_wait(
                    WaitRecord(
                        wait_id="w-seq-2",
                        execution_id=eid,
                        attempt_id="attempt-2",
                        fencing_epoch=cur_epoch,
                        run_id=f"{case_name}_2",
                        step_seq=2,
                        wait_key="policy:seq-2",
                        kind="approval",
                        prompt_text="Approve 2?",
                        response_schema_json=json.dumps(
                            {"type": "object", "properties": {"approved": {"type": "boolean"}}}
                        ),
                        forbid_self_approval=(w2_resolution == "self_approved"),
                        requested_by_principal_id="user:alice",
                        requested_by_actor="alice",
                    )
                )
                raise RunPausedSignal("second pause", wait_id="w-seq-2", reason="waiting_human")
            op_runs.append(x)
            return f"finished:{x}"

        def model_seq(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            if len(messages) == 1:
                parts = [ToolCallPart("multi_pause_op", {"x": 7}, tool_call_id="tc_mp")]
                if with_sibling:
                    parts.insert(0, ToolCallPart("fast_sib", {"tag": "s1"}, tool_call_id="tc_sib"))
                return ModelResponse(parts=parts)
            contents = sorted(f"{p.tool_name}={p.content}" for p in messages[-1].parts)
            return ModelResponse(parts=[TextPart(" | ".join(contents))])

        tools = ["fast_sib", "multi_pause_op"] if with_sibling else ["multi_pause_op"]
        reg = _make_registry(Tool("fast_sib", fast_sib), Tool("multi_pause_op", multi_pause_op))
        agent = AgentSpec(name="seq", backend="pydantic-ai", model="test", prompt="seq", tools=tools)

        store.open_wait(
            WaitRecord(
                wait_id="w-seq-1",
                execution_id=eid,
                attempt_id="attempt-1",
                fencing_epoch=1,
                run_id=f"{case_name}_1",
                step_seq=1,
                wait_key="policy:seq-1",
                kind="approval",
                prompt_text="Approve 1?",
                response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
                requested_by_principal_id="user:alice",
                requested_by_actor="alice",
            )
        )
        with _open_ctx(runs_root, f"{case_name}_1") as ctx1:
            with pytest.raises(RunPausedSignal) as ps1:
                asyncio.run(
                    PydanticAIBackend(model=FunctionModel(model_seq), registry=reg, effect_interpreter=interp1).execute(
                        ctx1, agent, _make_run_spec(tmp_path / case_name, f"{case_name}_1", execution_id=eid)
                    )
                )
            assert ps1.value.wait_id == "w-seq-1"
        assert len(store.list_checkpoints(eid)) == 1

        store.resolve_wait(
            "w-seq-1",
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )

        # Attempt 2: resumes w1 and hits a SECOND RunPausedSignal(w-seq-2) on the same turn!
        phase = 2
        interp2 = _advance_attempt(store, eid, blobs, attempt_id="attempt-2")
        cur_epoch = interp2.fencing_epoch
        with _open_ctx(runs_root, f"{case_name}_2") as ctx2:
            with pytest.raises(RunPausedSignal) as ps2:
                asyncio.run(
                    PydanticAIBackend(model=FunctionModel(model_seq), registry=reg, effect_interpreter=interp2).execute(
                        ctx2, agent, _make_run_spec(tmp_path / case_name, f"{case_name}_2", execution_id=eid)
                    )
                )
            assert ps2.value.wait_id == "w-seq-2"
        assert len(store.list_checkpoints(eid)) == 2

        # Attempt 3: test active, rejected, self_approved, or approved on w-seq-2
        phase = 3
        if w2_resolution == "active":
            with _open_ctx(runs_root, f"{case_name}_3") as ctx3:
                with pytest.raises(RunPausedSignal) as ps3:
                    asyncio.run(
                        PydanticAIBackend(
                            model=FunctionModel(model_seq), registry=reg, effect_interpreter=interp2
                        ).execute(ctx3, agent, _make_run_spec(tmp_path / case_name, f"{case_name}_3", execution_id=eid))
                    )
                assert ps3.value.wait_id == "w-seq-2"
            return None, op_runs, sib_runs

        if w2_resolution == "self_approved":
            store.resolve_wait(
                "w-seq-2",
                status="approved",
                decision="approved",
                response_json=json.dumps({"approved": True}),
                resolved_by_principal_id="user:alice",
                resolved_by_actor="alice",
            )
            interp3 = _advance_attempt(store, eid, blobs, attempt_id="attempt-3", profile_policy=strict_profile)
            with _open_ctx(runs_root, f"{case_name}_3") as ctx3:
                with pytest.raises(ExecutionFencedError, match="self-approved"):
                    asyncio.run(
                        PydanticAIBackend(
                            model=FunctionModel(model_seq), registry=reg, effect_interpreter=interp3
                        ).execute(
                            ctx3,
                            agent,
                            _make_run_spec(
                                tmp_path / case_name, f"{case_name}_3", profile=strict_profile, execution_id=eid
                            ),
                        )
                    )
            return None, op_runs, sib_runs

        is_app = w2_resolution == "approved"
        store.resolve_wait(
            "w-seq-2",
            status="approved" if is_app else "rejected",
            decision="approved" if is_app else "rejected",
            response_json=json.dumps({"approved": is_app}),
            resolved_by_principal_id="user:carol",
            resolved_by_actor="carol",
        )
        interp3 = _advance_attempt(store, eid, blobs, attempt_id="attempt-3")
        with _open_ctx(runs_root, f"{case_name}_3") as ctx3:
            res3 = asyncio.run(
                PydanticAIBackend(model=FunctionModel(model_seq), registry=reg, effect_interpreter=interp3).execute(
                    ctx3, agent, _make_run_spec(tmp_path / case_name, f"{case_name}_3", execution_id=eid)
                )
            )
        return res3.output, op_runs, sib_runs

    # Tail Shape B (single tool)
    _, ops_b_act, _ = _run_seq_case("b-act", with_sibling=False, w2_resolution="active")
    assert ops_b_act == []
    _, ops_b_self, _ = _run_seq_case("b-self", with_sibling=False, w2_resolution="self_approved")
    assert ops_b_self == []
    out_b_rej, ops_b_rej, _ = _run_seq_case("b-rej", with_sibling=False, w2_resolution="rejected")
    assert ops_b_rej == [] and out_b_rej is not None and "w-seq-2 was rejected" in out_b_rej
    out_b_app, ops_b_app, _ = _run_seq_case("b-app", with_sibling=False, w2_resolution="approved")
    assert ops_b_app == [7] and out_b_app == "multi_pause_op=finished:7"

    # Tail Shape C (partial sibling preserved without re-execution!)
    _, ops_c_act, sib_c_act = _run_seq_case("c-act", with_sibling=True, w2_resolution="active")
    assert sib_c_act == ["s1"] and ops_c_act == []
    _, ops_c_self, sib_c_self = _run_seq_case("c-self", with_sibling=True, w2_resolution="self_approved")
    assert sib_c_self == ["s1"] and ops_c_self == []
    out_c_rej, ops_c_rej, sib_c_rej = _run_seq_case("c-rej", with_sibling=True, w2_resolution="rejected")
    assert sib_c_rej == ["s1"] and ops_c_rej == []
    assert out_c_rej is not None and "fast_sib=sib:s1" in out_c_rej and "w-seq-2 was rejected" in out_c_rej
    out_c_app, ops_c_app, sib_c_app = _run_seq_case("c-app", with_sibling=True, w2_resolution="approved")
    assert sib_c_app == ["s1"] and ops_c_app == [7]
    assert out_c_app == "fast_sib=sib:s1 | multi_pause_op=finished:7"

    # 2. Orphan provrun_pause metadata with no unpaired tool calls fails closed with ExecutionFencedError
    store_o, interp_o, blobs_o, _ = _setup_exec(tmp_path / "orphan_pm", exec_id="exec-orphan-pm")
    orphan_msgs = [
        ModelRequest(parts=[UserPromptPart(content="hi")]),
        ModelResponse(parts=[TextPart("already answered")]),
        ModelRequest(parts=[], metadata={"provrun_pause": {"paused_calls": {"tc1": "w1"}, "wait_id": "w1"}}),
    ]
    u_o, s_o = write_checkpoint_blob(blobs_o, kind="messages", data=ModelMessagesTypeAdapter.dump_json(orphan_msgs))
    store_o.record_checkpoint(
        CheckpointRecord(
            execution_id="exec-orphan-pm",
            attempt_id="attempt-1",
            step_seq=1,
            fencing_epoch=1,
            run_id="opm1",
            backend_kind="pydantic_ai",
            messages_uri=u_o,
            messages_sha256=s_o,
        )
    )
    agent_o = AgentSpec(name="opm", backend="pydantic-ai", model="test", prompt="hi")
    with _open_ctx(runs_root, "opm1") as ctx_o:
        with pytest.raises(ExecutionFencedError, match="no matching unpaired tool calls"):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
                    effect_interpreter=interp_o,
                ).execute(ctx_o, agent_o, _make_run_spec(tmp_path / "orphan_pm", "opm1", execution_id="exec-orphan-pm"))
            )


@pytest.mark.skipif(os.name != "posix", reason="POSIX file permission bits required")
def test_round5_docker_uid_differs_restore_modes(tmp_path: Path) -> None:
    """Docker uid_differs=True restores container-accessible modes on /scratch/turns and /workspace."""
    from provrun.code_sandbox import CodeSandboxSession

    blob_root = tmp_path / "blobs"

    # 1. Direct restore_scratch_turns + restore_workspace_delta mode matrix
    src_scratch = tmp_path / "src_scratch"
    (src_scratch / "turns" / "nested").mkdir(parents=True)
    t_log = src_scratch / "turns" / "turn_1_stdout.txt"
    t_log.write_text("turn 1\n", encoding="utf-8")
    os.chmod(t_log, 0o600)
    t_wide = src_scratch / "turns" / "turn_1_stderr.txt"
    t_wide.write_text("err\n", encoding="utf-8")
    os.chmod(t_wide, 0o666)  # must be clamped to 0o644 under uid_differs=True (no container write bits)
    t_sub = src_scratch / "turns" / "nested" / "helper.sh"
    t_sub.write_text("#!/bin/sh\n", encoding="utf-8")
    os.chmod(t_sub, 0o700)
    scratch_uri = snapshot_scratch_turns(src_scratch, blob_root)
    assert scratch_uri is not None

    src_ws = tmp_path / "src_ws"
    (src_ws / "sub" / "deep").mkdir(parents=True)
    ws_data = src_ws / "sub" / "deep" / "data.txt"
    ws_data.write_text("hello", encoding="utf-8")
    os.chmod(ws_data, 0o600)
    ws_exec = src_ws / "bin" / "run.sh"
    ws_exec.parent.mkdir(parents=True)
    ws_exec.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
    os.chmod(ws_exec, 0o700)
    ws_uri = snapshot_workspace_delta(src_ws, blob_root)
    assert ws_uri is not None

    # Default uid_differs=False keeps host-private 0o700 dirs and preserves 0o600/0o700 files.
    dst_s_same = tmp_path / "dst_s_same"
    dst_s_same.mkdir()
    restore_scratch_turns(dst_s_same, blob_root, snapshot_uri=scratch_uri, uid_differs=False)
    assert stat.S_IMODE(os.lstat(dst_s_same / "turns").st_mode) == 0o700
    assert stat.S_IMODE(os.lstat(dst_s_same / "turns" / "nested").st_mode) == 0o700
    assert stat.S_IMODE(os.lstat(dst_s_same / "turns" / "turn_1_stdout.txt").st_mode) == 0o600
    assert stat.S_IMODE(os.lstat(dst_s_same / "turns" / "nested" / "helper.sh").st_mode) == 0o700

    dst_ws_same = tmp_path / "dst_ws_same"
    dst_ws_same.mkdir()
    restore_workspace_delta(dst_ws_same, blob_root, snapshot_uri=ws_uri, uid_differs=False)
    assert stat.S_IMODE(os.lstat(dst_ws_same / "sub").st_mode) == 0o700
    assert stat.S_IMODE(os.lstat(dst_ws_same / "sub" / "deep" / "data.txt").st_mode) == 0o600
    assert stat.S_IMODE(os.lstat(dst_ws_same / "bin" / "run.sh").st_mode) == 0o700

    # uid_differs=True restores 0o755/0o644/0o755 on /scratch/turns and 0o777/0o666/0o777 on /workspace,
    # including widening pre-existing 0o700 roots/nested subdirs and stripping 0o022 write bits on scratch files.
    dst_s_diff = tmp_path / "dst_s_diff"
    (dst_s_diff / "turns" / "nested").mkdir(parents=True)
    os.chmod(dst_s_diff / "turns" / "nested", 0o700)
    os.chmod(dst_s_diff / "turns", 0o700)
    restore_scratch_turns(dst_s_diff, blob_root, snapshot_uri=scratch_uri, uid_differs=True)
    assert stat.S_IMODE(os.lstat(dst_s_diff / "turns").st_mode) == 0o755
    assert stat.S_IMODE(os.lstat(dst_s_diff / "turns" / "nested").st_mode) == 0o755
    assert stat.S_IMODE(os.lstat(dst_s_diff / "turns" / "turn_1_stdout.txt").st_mode) == 0o644
    assert stat.S_IMODE(os.lstat(dst_s_diff / "turns" / "turn_1_stderr.txt").st_mode) == 0o644
    assert stat.S_IMODE(os.lstat(dst_s_diff / "turns" / "nested" / "helper.sh").st_mode) == 0o755

    dst_ws_diff = tmp_path / "dst_ws_diff"
    (dst_ws_diff / "sub").mkdir(parents=True)
    os.chmod(dst_ws_diff / "sub", 0o700)
    os.chmod(dst_ws_diff, 0o700)
    restore_workspace_delta(dst_ws_diff, blob_root, snapshot_uri=ws_uri, uid_differs=True)
    assert stat.S_IMODE(os.lstat(dst_ws_diff).st_mode) == 0o777
    assert stat.S_IMODE(os.lstat(dst_ws_diff / "sub").st_mode) == 0o777
    assert stat.S_IMODE(os.lstat(dst_ws_diff / "sub" / "deep").st_mode) == 0o777
    assert stat.S_IMODE(os.lstat(dst_ws_diff / "sub" / "deep" / "data.txt").st_mode) == 0o666
    assert stat.S_IMODE(os.lstat(dst_ws_diff / "bin" / "run.sh").st_mode) == 0o777

    # 2. End-to-end PydanticAIBackend resume propagates CodeSandboxSession.uid_differs=True
    runs_root = tmp_path / "runs"
    store, interp1, blobs, _ = _setup_exec(tmp_path / "e2e_uid", exec_id="exec-uid-differs")
    ws1 = tmp_path / "e2e_uid" / "a1_ws"
    ws2 = tmp_path / "e2e_uid" / "a2_ws"
    ws1.mkdir(parents=True)
    ws2.mkdir(parents=True)
    rs1 = _make_run_spec(tmp_path / "e2e_uid" / "a1", "r-uid-1", execution_id="exec-uid-differs", workspace_dir=ws1)
    rs2 = _make_run_spec(tmp_path / "e2e_uid" / "a2", "r-uid-2", execution_id="exec-uid-differs", workspace_dir=ws2)
    assert rs1.workspace_dir is not None and rs2.workspace_dir is not None

    pause_once = True

    def write_and_pause() -> str:
        nonlocal pause_once
        if pause_once:
            pause_once = False
            (rs1.scratch_dir / "turns").mkdir(parents=True, exist_ok=True)
            tl = rs1.scratch_dir / "turns" / "turn_1_stdout.txt"
            tl.write_text("from attempt 1\n", encoding="utf-8")
            os.chmod(tl, 0o600)
            (rs1.workspace_dir / "pkg").mkdir(parents=True, exist_ok=True)
            wf = rs1.workspace_dir / "pkg" / "out.txt"
            wf.write_text("payload", encoding="utf-8")
            os.chmod(wf, 0o600)
            raise RunPausedSignal("waiting", wait_id="w-uid-1", reason="waiting_human")
        return "resumed"

    def model_uid(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart("write_and_pause", {}, tool_call_id="tc_u1")])
        return ModelResponse(parts=[TextPart("all done")])

    store.open_wait(
        WaitRecord(
            wait_id="w-uid-1",
            execution_id="exec-uid-differs",
            attempt_id="attempt-1",
            fencing_epoch=1,
            run_id="r-uid-1",
            step_seq=1,
            wait_key="policy:uid-1",
            kind="approval",
            prompt_text="Approve?",
            response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
    )
    reg = _make_registry(Tool("write_and_pause", write_and_pause))
    ag = AgentSpec(name="uid", backend="pydantic-ai", model="test", prompt="uid", tools=["write_and_pause"])

    with _open_ctx(runs_root, "r-uid-1") as ctx1:
        with pytest.raises(RunPausedSignal):
            asyncio.run(
                PydanticAIBackend(model=FunctionModel(model_uid), registry=reg, effect_interpreter=interp1).execute(
                    ctx1, ag, rs1
                )
            )

    store.resolve_wait(
        "w-uid-1",
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )

    sess = CodeSandboxSession(rs2, runtime_kind="docker", image="python:3.12-slim", policy=ProfilePolicy())
    assert sess.uid_differs is False
    sess._uid_differs = True
    assert sess.uid_differs is True
    rs2.code_sandbox_session = sess

    interp2 = _advance_attempt(store, "exec-uid-differs", blobs, attempt_id="attempt-2")
    with _open_ctx(runs_root, "r-uid-2") as ctx2:
        res2 = asyncio.run(
            PydanticAIBackend(model=FunctionModel(model_uid), registry=reg, effect_interpreter=interp2).execute(
                ctx2, ag, rs2
            )
        )
    assert res2.output == "all done"
    assert stat.S_IMODE(os.lstat(rs2.scratch_dir / "turns").st_mode) == 0o755
    assert stat.S_IMODE(os.lstat(rs2.scratch_dir / "turns" / "turn_1_stdout.txt").st_mode) == 0o644
    assert stat.S_IMODE(os.lstat(rs2.workspace_dir / "pkg").st_mode) == 0o777
    assert stat.S_IMODE(os.lstat(rs2.workspace_dir / "pkg" / "out.txt").st_mode) == 0o666
    assert "turn_1" in sess._used_turn_ids


def test_pr2b4_defensive_branches_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise defensive fallback and validation branches across checkpoints and PydanticAIBackend."""
    from types import SimpleNamespace

    from pydantic_ai import DeferredToolRequests

    import provrun.checkpoints as ckpt_mod
    from provrun.backends.pydantic_ai import (
        _attach_pause_metadata,
        _build_deferred_tool_results_from_wait,
        _build_deferred_wait_spec,
        _build_pause_resume_results,
        _extract_unpaired_tool_calls,
        _finalize_steer_consumption,
        _find_matching_deferred_wait,
        _peek_pending_steer,
    )

    # 1. checkpoints._MAX_WORKSPACE_MANIFEST_BYTES cap on snapshot and restore
    ws = tmp_path / "ws_cap"
    ws.mkdir()
    (ws / "alpha_file_name.txt").write_text("hi", encoding="utf-8")
    blobs = tmp_path / "blobs_cap"
    uri = snapshot_workspace_delta(ws, blobs)
    assert uri is not None
    monkeypatch.setattr(ckpt_mod, "_MAX_WORKSPACE_MANIFEST_BYTES", 16)
    with pytest.raises(RunSettingError, match="workspace delta manifest size"):
        snapshot_workspace_delta(ws, blobs)
    dst = tmp_path / "dst_cap"
    dst.mkdir()
    with pytest.raises(RunSettingError, match="manifest.json exceeds size limit"):
        restore_workspace_delta(dst, blobs, snapshot_uri=uri)
    monkeypatch.undo()

    # 2. _build_deferred_wait_payload deeply nested args -> compact_ctx fallback
    deep: Any = "leaf"
    for _ in range(20):
        deep = {"n": deep}
    req_deep = DeferredToolRequests(approvals=[ToolCallPart("deep_op", {"x": deep}, tool_call_id="tc_deep")])
    _, _, _, ctx_json, _ = _build_deferred_wait_spec(req_deep, turn_index=1)
    assert json.loads(ctx_json)["context_truncated"] is True

    # 3. _extract_unpaired_tool_calls with text-only ModelResponse followed by ModelRequest -> []
    assert _extract_unpaired_tool_calls([ModelResponse(parts=[TextPart("ok")]), ModelRequest(parts=[])]) == []

    # 4. _find_matching_deferred_wait fallback store (no list_waits_by_key_prefix) + bad wait rows skipped
    _req_actor = {"requested_by_principal_id": "user:alice", "requested_by_actor": "alice"}
    w_bad_key = WaitRecord(
        wait_id="w-bad-key",
        execution_id="e1",
        attempt_id="a1",
        fencing_epoch=1,
        run_id="r1",
        step_seq=1,
        wait_key="other:1:x",
        kind="approval",
        prompt_text="p",
        response_schema_json="{}",
        **_req_actor,
    )
    w_bad_json = WaitRecord(
        wait_id="w-bad-json",
        execution_id="e1",
        attempt_id="a1",
        fencing_epoch=1,
        run_id="r1",
        step_seq=1,
        wait_key="deferred:1:aaa",
        kind="approval",
        prompt_text="p",
        response_schema_json="{}",
        **_req_actor,
    )
    object.__setattr__(w_bad_json, "context_json", "{not-json")
    w_non_dict = WaitRecord(
        wait_id="w-non-dict",
        execution_id="e1",
        attempt_id="a1",
        fencing_epoch=1,
        run_id="r1",
        step_seq=1,
        wait_key="deferred:1:bbb",
        kind="approval",
        prompt_text="p",
        response_schema_json="{}",
        **_req_actor,
    )
    object.__setattr__(w_non_dict, "context_json", "[]")
    w_match = WaitRecord(
        wait_id="w-match",
        execution_id="e1",
        attempt_id="a1",
        fencing_epoch=1,
        run_id="r1",
        step_seq=1,
        wait_key="deferred:1:ccc",
        kind="approval",
        prompt_text="p",
        response_schema_json="{}",
        context_json=json.dumps({"approvals": [{"tool_call_id": "tc1"}], "calls": []}),
        **_req_actor,
    )

    class _FallbackWaitStore:
        def list_waits(self, *, execution_id: str, limit: int = 500) -> list[WaitRecord]:
            return [w_bad_key, w_bad_json, w_non_dict, w_match]

    assert _find_matching_deferred_wait(_FallbackWaitStore(), "e1", turn_index=1, unpaired_ids={"tc1"}) == w_match

    class _BadPrefixStore:
        def list_waits_by_key_prefix(self, execution_id: str, prefix: str) -> list[WaitRecord]:
            return [w_bad_key]

    assert _find_matching_deferred_wait(_BadPrefixStore(), "e1", turn_index=1, unpaired_ids={"tc1"}) is None

    # 5. _build_deferred_tool_results_from_wait rejects non-object context_json
    store, interp, blobs2, _ = _setup_exec(tmp_path / "def_cov", exec_id="exec-def-cov")
    w_ctx_list = WaitRecord(
        wait_id="w-ctx-list",
        execution_id="exec-def-cov",
        attempt_id="attempt-1",
        fencing_epoch=1,
        run_id="r1",
        step_seq=1,
        wait_key="deferred:1:ddd",
        kind="form",
        status="answered",
        decision="answered",
        prompt_text="p",
        response_schema_json=json.dumps({"type": "object"}),
        response_json=json.dumps({}),
        **_req_actor,
    )
    object.__setattr__(w_ctx_list, "context_json", "[]")
    with _open_ctx(tmp_path / "runs_cov", "r-cov-1") as ctx_cov:
        with pytest.raises(ExecutionFencedError, match="context_json must be a JSON object"):
            _build_deferred_tool_results_from_wait(w_ctx_list, eff_interp=interp, ctx=ctx_cov, hil_policies=())

    # 6. _build_pause_resume_results in historical_replay (active wait + no active wait) and direct active wait
    interp_hist = EffectInterpreter(
        execution_id="exec-def-cov",
        attempt_id="attempt-1",
        fencing_epoch=1,
        store=store,
        blob_root=blobs2,
        mode="historical_replay",
    )
    tc_part = ToolCallPart("op", {}, tool_call_id="tc_x")
    with pytest.raises(RunSettingError, match="interrupted external tool calls"):
        _build_pause_resume_results(
            [tc_part], {"paused_calls": {"tc_x": "w1"}}, eff_interp=interp_hist, hil_policies=()
        )

    w_act = WaitRecord(
        wait_id="w-act-cov",
        execution_id="exec-def-cov",
        attempt_id="attempt-1",
        fencing_epoch=1,
        run_id="r1",
        step_seq=1,
        wait_key="policy:cov",
        kind="approval",
        status="active",
        prompt_text="p",
        response_schema_json=json.dumps({"type": "object", "properties": {"approved": {"type": "boolean"}}}),
        **_req_actor,
    )
    store.open_wait(w_act)
    with pytest.raises(RunSettingError, match="unresolved active wait"):
        _build_pause_resume_results(
            [tc_part], {"paused_calls": {"tc_x": "w-act-cov"}}, eff_interp=interp_hist, hil_policies=()
        )

    class _NoActiveButGetWaitStore:
        def get_active_wait(self, execution_id: str) -> None:
            return None

        def get_wait(self, wait_id: str) -> WaitRecord:
            return w_act

    interp_direct_act = EffectInterpreter(
        execution_id="exec-def-cov",
        attempt_id="attempt-1",
        fencing_epoch=1,
        store=_NoActiveButGetWaitStore(),  # type: ignore[arg-type]
        blob_root=blobs2,
        mode="recovery",
    )
    with pytest.raises(RunPausedSignal) as ps_act:
        _build_pause_resume_results(
            [tc_part], {"paused_calls": {"tc_x": "w-act-cov"}}, eff_interp=interp_direct_act, hil_policies=()
        )
    assert ps_act.value.wait_id == "w-act-cov"

    # 7. End-to-end _restore_pydantic_checkpoint unpaired tool calls with neither pause_meta nor deferred wait
    store_u, interp_u, blobs_u, _ = _setup_exec(tmp_path / "unpaired_e2e", exec_id="exec-unpaired-e2e")
    msgs_u = [
        ModelRequest(parts=[UserPromptPart(content="go")]),
        ModelResponse(parts=[ToolCallPart("op", {}, tool_call_id="tc_lonely")]),
    ]
    u_u, s_u = write_checkpoint_blob(blobs_u, kind="messages", data=ModelMessagesTypeAdapter.dump_json(msgs_u))
    store_u.record_checkpoint(
        CheckpointRecord(
            execution_id="exec-unpaired-e2e",
            attempt_id="attempt-1",
            step_seq=1,
            fencing_epoch=1,
            run_id="ru1",
            backend_kind="pydantic_ai",
            messages_uri=u_u,
            messages_sha256=s_u,
        )
    )
    ag_u = AgentSpec(name="unpaired", backend="pydantic-ai", model="test", prompt="go")
    with _open_ctx(tmp_path / "runs_cov", "ru1") as ctx_u:
        with pytest.raises(ExecutionFencedError, match="no matching deferred wait or pause record"):
            asyncio.run(
                PydanticAIBackend(
                    model=FunctionModel(lambda m, i: ModelResponse(parts=[TextPart("ok")])),
                    effect_interpreter=interp_u,
                ).execute(
                    ctx_u, ag_u, _make_run_spec(tmp_path / "unpaired_e2e", "ru1", execution_id="exec-unpaired-e2e")
                )
            )

    # 8. _peek_pending_steer and _finalize_steer_consumption fallback paths
    drained: list[Any] = []

    class _LegacySteerStore:
        def drain_steer_inbox(self, execution_id: str, *, attempt_id: str, fencing_epoch: int) -> list[Any]:
            row = SimpleNamespace(
                steer_id="st-1",
                seq=1,
                author_principal_id="user:bob",
                author_actor="bob",
                body_text="steer now",
                created_at="2026-12-31T00:00:00Z",
            )
            drained.append(row)
            return [row]

    interp_steer_fb = EffectInterpreter(
        execution_id="exec-steer-fb",
        attempt_id="attempt-1",
        fencing_epoch=1,
        store=_LegacySteerStore(),  # type: ignore[arg-type]
        blob_root=blobs2,
        mode="live",
    )
    assert _peek_pending_steer(interp_steer_fb) == []
    with _open_ctx(tmp_path / "runs_cov", "r-cov-steer") as ctx_st:
        _finalize_steer_consumption(interp_steer_fb, ctx_st, [])
        assert drained == []
        _finalize_steer_consumption(interp_steer_fb, ctx_st, [SimpleNamespace(steer_id="st-1")])
        assert len(drained) == 1

    # 9. _attach_pause_metadata metadata-merge/steer-dedup/stale-pause-strip and ModelResponse-tail else branch
    merged = _attach_pause_metadata(
        [
            ModelRequest(
                parts=[UserPromptPart(content="s1")],
                metadata={"provrun_steer_ids": ["s1", "s2"], "provrun_pause": {"wait_id": "old"}, "custom": "v1"},
            ),
            ModelRequest(
                parts=[UserPromptPart(content="s2")],
                metadata={"provrun_steer_ids": ["s2", "s3"], "custom": "v2"},
            ),
        ],
        paused_calls={"tc1": "w-new"},
        wait_id="w-new",
    )
    assert len(merged) == 1
    assert merged[0].metadata == {
        "custom": "v2",
        "provrun_steer_ids": ["s1", "s2", "s3"],
        "provrun_pause": {"paused_calls": {"tc1": "w-new"}, "wait_id": "w-new"},
    }
    resp_tail = _attach_pause_metadata(
        [ModelResponse(parts=[ToolCallPart("op", {}, tool_call_id="tc1")])],
        paused_calls={"tc1": "w-resp"},
        wait_id="w-resp",
    )
    assert len(resp_tail) == 2 and resp_tail[-1].metadata == {
        "provrun_pause": {"paused_calls": {"tc1": "w-resp"}, "wait_id": "w-resp"}
    }
