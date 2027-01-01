"""Real SIGKILL crash-and-resume demo for Stage 2 durable workflows.

Spawns an isolated child worker subprocess running ``vendor_review`` with
``WorkflowContext.step()`` memoization:

1. Attempt 1 executes ``screen_vendor`` (incrementing a persistent side-effect
   counter on disk and committing its ``provrun_effects`` row + blob), writes
   a ready marker, and enters a pause window before ``draft_risk_memo``.
2. The parent sends ``SIGKILL`` to the child PID mid-run.
3. ``LocalProcessOrchestrator.reconcile()`` detects the dead PID, bumps
   ``fencing_epoch`` and ``recovered_from_epoch``, and seals Attempt 1 with
   ``run_failed`` and ``attempt_recovered`` (verified via ``provevi.verify_run()``).
4. Attempt 2 resumes with ``mode="recovery"``, replays ``screen_vendor`` from
   ``provrun_effects`` WITHOUT re-executing it (disk side-effect counter stays 1),
   pauses on ``VendorDecisionForm``, resolves the wait, and completes Attempt 3.

Run offline:
    uv run python examples/hitl_form_app/crash_and_resume_demo.py
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

from provevi import read_events, verify_run
from provrun import (
    AgentSpec,
    EffectInterpreter,
    ExecutionHandle,
    LocalFileJournalBackend,
    LocalProcessOrchestrator,
    WorkflowBackend,
    run_agent,
)
from provrun.effects import use_effect_interpreter

# Support running directly as `python examples/hitl_form_app/crash_and_resume_demo.py` or imported.
_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from vendor_review import (  # noqa: E402
    APP_URI,
    PROJECT_URI,
    VendorDecisionForm,
    VendorIntakeRequest,
    _ensure_workspace,
    build_vendor_review_workflow,
    register_vendor_review_app,
)

__all__ = ["run_crash_and_resume_demo"]


def _run_child_worker(
    *,
    root: Path,
    exec_id: str,
    attempt_id: str,
    fencing_epoch: int,
    attempt_index: int,
    mode: str,
    intake_json: str,
    counter_file: Path,
    ready_file: Path | None,
) -> int:
    """Execute one vendor_review attempt in a child process (killed by SIGKILL on attempt 1)."""
    cat, ev_store, exec_store, runs_root = _ensure_workspace(root)
    blob_root = root / "blobs"
    blob_root.mkdir(parents=True, exist_ok=True)
    blob_root.chmod(0o700)
    journal = LocalFileJournalBackend(root / "journal")

    def _stall_for_sigkill() -> None:  # pragma: no cover - runs in SIGKILLed child subprocess
        """Write the child PID marker and pause until the parent sends SIGKILL."""
        if ready_file is None:
            return
        if ready_file.is_symlink():
            raise RuntimeError(f"refusing to follow symlink for ready file: {ready_file}")
        # Wait until the parent observes the ready marker and sends SIGKILL.
        flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(ready_file, flags, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(str(os.getpid()))
        time.sleep(30.0)

    wf_fn = build_vendor_review_workflow(
        counter_file=counter_file,
        on_after_step1=_stall_for_sigkill if ready_file is not None else None,
    )
    interp = EffectInterpreter(
        execution_id=exec_id,
        attempt_id=attempt_id,
        fencing_epoch=fencing_epoch,
        store=exec_store,
        blob_root=blob_root,
        mode=mode,
        journal=journal,
    )
    backend = WorkflowBackend(workflows={"vendor_review": wf_fn}, effect_interpreter=interp)
    agent = AgentSpec(
        name="vendor-review",
        backend="workflow",
        model="vendor_review",
        prompt=intake_json,
    )
    with use_effect_interpreter(interp):
        outcome = asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="ops",
                env="dev",
                actor="ops@acme.example",
                runs_root=runs_root,
                store=ev_store,
                bundle_scheme="run",
                app=APP_URI,
                project=PROJECT_URI,
                surface="cli",
                execution_id=exec_id,
                attempt_index=attempt_index,
                backend=backend,
            )
        )
    if outcome.status == "paused":
        active_waits = exec_store.list_waits(execution_id=exec_id, status="active")
        if active_waits:
            exec_store.park_execution(
                exec_id,
                active_wait_id=active_waits[0].wait_id,
                run_ids=[outcome.run_id],
                fencing_epoch=fencing_epoch,
            )
        return 75
    exec_store.attach_run_id(exec_id, outcome.run_id)
    exec_store.transition_status(
        exec_id,
        "completed" if outcome.status == "completed" else "failed",
        fencing_epoch=fencing_epoch,
    )
    return 0 if outcome.status == "completed" else 1


def run_crash_and_resume_demo(work_dir: Path | None = None) -> dict[str, Any]:
    """Send SIGKILL mid-workflow, reconcile with Seal-on-Pause, and resume without re-running Step 1."""
    tmp_ctx = tempfile.TemporaryDirectory(prefix="mahacata-sigkill-demo-") if work_dir is None else None
    root = Path(tmp_ctx.name) if tmp_ctx is not None else work_dir
    assert root is not None
    root.mkdir(parents=True, exist_ok=True)
    try:
        cat, ev_store, exec_store, runs_root = _ensure_workspace(root)
        register_vendor_review_app(cat)

        intake = VendorIntakeRequest(
            vendor_name="Apex Telemetry Systems",
            contract_usd=62_000.0,
            data_classification="regulated",
            justification="Crash-recovery demonstration vendor onboarding.",
        )
        intake_json = intake.model_dump_json()
        counter_file = root / "step_side_effects.json"
        ready_file = root / "attempt1_ready.pid"
        for marker in (counter_file, ready_file):
            if marker.is_symlink():
                raise RuntimeError(f"refusing to follow symlink in work_dir: {marker}")
            if marker.exists():
                marker.unlink()

        existing_runs = {p.name for p in runs_root.iterdir() if p.is_dir()} if runs_root.is_dir() else set()

        exec_id = f"exec-sigkill-{uuid.uuid4().hex[:8]}"
        exec_store.upsert(
            ExecutionHandle(
                execution_id=exec_id,
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="queued",
                requested_by="ops@acme.example",
                metadata={"org": "acme", "app_uri": APP_URI, "surface": "cli"},
            )
        )
        journal = LocalFileJournalBackend(root / "journal")
        orch = LocalProcessOrchestrator(
            exec_store,
            work_dir=root / "orch",
            journal=journal,
            evidence_store=ev_store,
            runs_root=runs_root,
        )

        # 1. Start attempt 1 in a real subprocess, wait until screen_vendor commits, then send SIGKILL!
        att1_id = f"{exec_id}-att-1"
        lease1 = exec_store.acquire_lease(
            exec_id,
            attempt_id=att1_id,
            worker_node_id="local-sigkill-worker",
            lease_seconds=120.0,
        )
        proc = subprocess.Popen(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--child",
                "--root",
                str(root),
                "--exec-id",
                exec_id,
                "--attempt-id",
                att1_id,
                "--fencing-epoch",
                str(lease1.fencing_epoch),
                "--attempt-index",
                "1",
                "--mode",
                "live",
                "--intake-json",
                intake_json,
                "--counter-file",
                str(counter_file),
                "--ready-file",
                str(ready_file),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            exec_store.transition_status(
                exec_id,
                "running",
                external_ref=f"pid:{proc.pid}",
                fencing_epoch=lease1.fencing_epoch,
            )

            deadline = time.monotonic() + 30.0
            while not ready_file.is_file() and time.monotonic() < deadline:
                if proc.poll() is not None:  # pragma: no cover - abnormal child crash guard
                    out, err = proc.communicate()
                    raise RuntimeError(f"attempt 1 exited early ({proc.returncode}): {out}\n{err}")
                time.sleep(0.05)
            if not ready_file.is_file():  # pragma: no cover - abnormal child timeout guard
                raise TimeoutError("attempt 1 never reached ready marker after Step 1")

            # Link the open attempt-1 run folder on the ExecutionHandle so reconcile() seals it.
            new_runs = (
                sorted(p.name for p in runs_root.iterdir() if p.is_dir() and p.name not in existing_runs)
                if runs_root.is_dir()
                else []
            )
            assert new_runs, "attempt 1 must have opened a provevi run folder before SIGKILL"
            att1_run_id = new_runs[-1]
            exec_store.attach_run_id(exec_id, att1_run_id)

            # Send real SIGKILL mid-run!
            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=10)
        finally:
            if proc.poll() is None:  # pragma: no cover - fallback cleanup on early exception
                with contextlib.suppress(ProcessLookupError, OSError):
                    proc.kill()
                with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                    proc.wait(timeout=5)
            if proc.stdout is not None:
                with contextlib.suppress(OSError):
                    proc.stdout.close()
            if proc.stderr is not None:
                with contextlib.suppress(OSError):
                    proc.stderr.close()

        # 2. Run Orchestrator.reconcile() -> Seal-on-Pause recovery!
        reconciled = asyncio.run(orch.reconcile())
        lease_after_reconcile = exec_store.get_lease(exec_id)
        handle_after_reconcile = exec_store.get(exec_id)
        assert lease_after_reconcile is not None and handle_after_reconcile is not None

        att1_events = read_events(runs_root / att1_run_id / "evidence")
        att1_event_types = [e.type for e in att1_events]
        att1_verified = verify_run(runs_root / att1_run_id, catalog=cat, require_bundle=False)

        # Re-queue from the recovered terminal/paused state so Attempt 2 can resume cleanly.
        if handle_after_reconcile.status == "paused":  # pragma: no cover - paused recovery variant
            asyncio.run(orch.resume(exec_id))
        elif handle_after_reconcile.status == "failed":
            exec_store.transition_status(exec_id, "queued", allow_from_terminal=True)

        # 3. Attempt 2 (recovery mode): replays screen_vendor from provrun_effects and pauses on VendorDecisionForm.
        att2_id = f"{exec_id}-att-2"
        lease2 = exec_store.acquire_lease(
            exec_id,
            attempt_id=att2_id,
            worker_node_id="local-sigkill-worker",
            lease_seconds=120.0,
        )
        exec_store.transition_status(exec_id, "running", fencing_epoch=lease2.fencing_epoch)
        rc2 = _run_child_worker(
            root=root,
            exec_id=exec_id,
            attempt_id=att2_id,
            fencing_epoch=lease2.fencing_epoch,
            attempt_index=2,
            mode="recovery",
            intake_json=intake_json,
            counter_file=counter_file,
            ready_file=None,
        )
        assert rc2 == 75, f"expected attempt 2 to park on VendorDecisionForm (rc=75), got {rc2}"

        active_waits = exec_store.list_waits(execution_id=exec_id, status="active")
        assert len(active_waits) == 1
        resolved_w, did_res, _seq = exec_store.resolve_wait(
            active_waits[0].wait_id,
            status="answered",
            decision="answered",
            response_json=VendorDecisionForm(
                decision="approve",
                approved_tier="standard",
                conditions=["post-crash-verified"],
                reviewer_comment="Approved after SIGKILL crash recovery.",
            ).model_dump_json(),
            resolved_by_principal_id="reviewer",
            resolved_by_actor="reviewer@acme.example",
        )
        assert did_res and resolved_w is not None
        asyncio.run(orch.resume(exec_id))

        # 4. Attempt 3 (recovery mode): replays screen_vendor, draft_risk_memo, and VendorDecisionForm -> completes!
        att3_id = f"{exec_id}-att-3"
        lease3 = exec_store.acquire_lease(
            exec_id,
            attempt_id=att3_id,
            worker_node_id="local-sigkill-worker",
            lease_seconds=120.0,
        )
        exec_store.transition_status(exec_id, "running", fencing_epoch=lease3.fencing_epoch)
        rc3 = _run_child_worker(
            root=root,
            exec_id=exec_id,
            attempt_id=att3_id,
            fencing_epoch=lease3.fencing_epoch,
            attempt_index=3,
            mode="recovery",
            intake_json=intake_json,
            counter_file=counter_file,
            ready_file=None,
        )
        assert rc3 == 0, f"expected attempt 3 to complete (rc=0), got {rc3}"

        final_handle = exec_store.get(exec_id)
        assert final_handle is not None
        disk_counts = json.loads(counter_file.read_text(encoding="utf-8"))
        linked_run_ids = list(final_handle.run_ids)
        att2_run_id = linked_run_ids[1]
        att3_run_id = linked_run_ids[-1]
        att2_events = read_events(runs_root / att2_run_id / "evidence")
        att2_screen_replayed = any(
            e.type == "tool_called" and e.data.get("tool") == "screen_vendor" and e.data.get("replayed") is True
            for e in att2_events
        )
        att2_verified = verify_run(runs_root / att2_run_id, catalog=cat, require_bundle=True)
        att3_verified = verify_run(runs_root / att3_run_id, catalog=cat, require_bundle=True)

        return {
            "execution_id": exec_id,
            "final_status": final_handle.status,
            "reconciled_count": len(reconciled),
            "attempt1_epoch": lease1.fencing_epoch,
            "reconciled_epoch": lease_after_reconcile.fencing_epoch,
            "recovered_from_epoch": lease_after_reconcile.recovered_from_epoch,
            "attempt2_epoch": lease2.fencing_epoch,
            "attempt3_epoch": lease3.fencing_epoch,
            "attempt1_run_id": att1_run_id,
            "attempt1_event_types": att1_event_types,
            "attempt1_verified": att1_verified.ok,
            "attempt2_run_id": att2_run_id,
            "attempt2_screen_replayed": att2_screen_replayed,
            "attempt2_verified": att2_verified.ok,
            "attempt3_run_id": att3_run_id,
            "attempt3_verified": att3_verified.ok,
            "disk_step_counts": disk_counts,
            "linked_run_ids": linked_run_ids,
        }
    finally:
        if tmp_ctx is not None:  # pragma: no cover - default temp cleanup
            tmp_ctx.cleanup()


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse parent or child CLI arguments for the SIGKILL crash-and-resume demo."""
    parser = argparse.ArgumentParser(description="SIGKILL crash recovery and WorkflowContext.step() replay demo.")
    parser.add_argument("--work-dir", type=Path, default=None)
    parser.add_argument("--child", action="store_true")
    parser.add_argument("--root", type=Path, default=None)
    parser.add_argument("--exec-id", type=str, default="")
    parser.add_argument("--attempt-id", type=str, default="")
    parser.add_argument("--fencing-epoch", type=int, default=1)
    parser.add_argument("--attempt-index", type=int, default=1)
    parser.add_argument("--mode", type=str, default="live")
    parser.add_argument("--intake-json", type=str, default="{}")
    parser.add_argument("--counter-file", type=Path, default=None)
    parser.add_argument("--ready-file", type=Path, default=None)
    return parser.parse_args(argv)


if __name__ == "__main__":  # pragma: no cover
    args = _parse_args()
    if args.child:
        assert args.root is not None and args.counter_file is not None
        sys.exit(
            _run_child_worker(
                root=args.root,
                exec_id=args.exec_id,
                attempt_id=args.attempt_id,
                fencing_epoch=args.fencing_epoch,
                attempt_index=args.attempt_index,
                mode=args.mode,
                intake_json=args.intake_json,
                counter_file=args.counter_file,
                ready_file=args.ready_file,
            )
        )
    print(json.dumps(run_crash_and_resume_demo(work_dir=args.work_dir), indent=2))
