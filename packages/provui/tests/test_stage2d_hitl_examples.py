"""Offline end-to-end tests for Stage 2D HITL examples, SIGKILL crash recovery, and cross-surface resolve."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from fastapi.testclient import TestClient

from provcat import YamlConfig
from provevi import SqliteStore, compile_profile_policy
from provrun import (
    LocalFileJournalBackend,
    LocalProcessOrchestrator,
    SqliteExecutionStore,
    probe_bwrap,
)
from provui import AllowAllBroker, JobSupervisor, PasswordFileAuthProvider, create_app

_REPO_ROOT = Path(__file__).resolve().parents[3]


def _load_module(name: str, path: Path) -> Any:
    """Import an example script module from path without mutating sys.path permanently."""
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_code_mode_profile_hitl_and_sql_hitl_approval_example(tmp_path: Path) -> None:
    """Verify profile_hitl.yaml policy and full Code Mode HITL approval pause/approve/resume flow."""
    profile_path = _REPO_ROOT / "examples" / "code_mode" / "profile_hitl.yaml"
    raw_doc = yaml.safe_load(profile_path.read_text(encoding="utf-8"))
    policy = compile_profile_policy(raw_doc)
    assert policy.allow_code_mode is True
    assert policy.human_in_loop.enabled is True
    assert policy.human_in_loop.forbid_self_approval is True
    assert any(
        r.id == "approve-payout-export" and "export_payouts" in r.tools for r in policy.human_in_loop.approval_rules
    )

    mod = _load_module("sql_hitl_approval_demo", _REPO_ROOT / "examples" / "code_mode" / "sql_hitl_approval.py")
    assert mod._parse_args(["--workspace", str(tmp_path), "--pause-only"]).pause_only is True
    assert mod._utc_now().endswith("Z")

    if not probe_bwrap().ok:
        pytest.skip("bwrap user namespaces unavailable in this test environment")

    # 1. Full 3-attempt pause -> clarify -> policy approve -> execute-once flow with verified bundles.
    ws_full = tmp_path / "ws_full"
    res = mod.run_demo(workspace=ws_full, auto_approve=True)
    assert res["final_status"] == "completed"
    assert len(res["attempts"]) == 3
    assert [a["status"] for a in res["attempts"]] == ["paused", "paused", "completed"]
    assert all(a["verified"] is True and a["pinned_bundle"] for a in res["attempts"])
    assert res["export_calls_count"] == 1
    assert res["export_calls"][0]["payout_ids"] == ["PO-101", "PO-102", "PO-104"]
    assert len(res["resolved_waits"]) == 2
    assert res["resolved_waits"][0]["wait_key"] == "worker:flagged-payout-clarification"
    assert res["resolved_waits"][1]["wait_key"].startswith("policy:")
    assert res["checkpoints_count"] >= 3
    assert res["active_waits"] == []

    # 2. --pause-only parks on attempt 1 and exposes the active wait cleanly via provui /api/v1/waits.
    ws_pause = tmp_path / "ws_pause"
    paused = mod.run_demo(workspace=ws_pause, auto_approve=False)
    assert paused["final_status"] == "paused"
    assert len(paused["active_waits"]) == 1
    wait_id = paused["active_waits"][0]

    auth = PasswordFileAuthProvider(
        users_file=ws_pause / "users.yaml",
        session_secret="stage2d-test-secret-0123456789abcdef",
    )
    exec_store = SqliteExecutionStore(ws_pause / "executions.db")
    orch = LocalProcessOrchestrator(
        exec_store,
        work_dir=ws_pause / "orch",
        journal=LocalFileJournalBackend(ws_pause / "journal"),
    )
    sup = JobSupervisor(exec_store, work_dir=ws_pause / "sup", runs_root=ws_pause / "runs", orchestrator=orch)
    app = create_app(
        auth_provider=auth,
        broker=AllowAllBroker(),
        catalog_source=YamlConfig(ws_pause / "provcat.yaml", writable=True),
        evidence_store=SqliteStore(ws_pause / "evidence.db"),
        job_supervisor=sup,
    )
    with TestClient(app) as tc:
        tok_op = tc.post("/auth/token", json={"username": "operator", "password": "demo-ops-pass-123"})
        assert tok_op.status_code == 200
        hdrs_op = {"Authorization": f"Bearer {tok_op.json()['access_token']}"}
        # 1) Non-compliance actor is rejected with HTTP 403 (missing required role).
        r_role = tc.post(
            f"/api/v1/waits/{wait_id}/resolve",
            headers=hdrs_op,
            json={"decision": "answered", "response": {"approved": True, "comment": "no-role"}, "resume": False},
        )
        assert r_role.status_code == 403 and "role" in str(r_role.json().get("detail", "")).lower()

        # 2) Compliance actor who IS the requester hits forbid_self_approval (403 "self-approval is forbidden")!
        from provrun import ExecutionHandle, WaitRecord

        self_wid = "wait-self-check-1"
        exec_store.upsert(
            ExecutionHandle(
                execution_id="exec-self-check-1",
                kind="single_run",
                orchestrator_name="local_process",
                topology="in_process",
                status="running",
                requested_by="reviewer@acme.example",
                metadata={"org": "acme"},
            )
        )
        self_lease = exec_store.acquire_lease(
            "exec-self-check-1",
            attempt_id="exec-self-check-1-att-1",
            worker_node_id="test-self-check",
            lease_seconds=60.0,
        )
        exec_store.open_wait(
            WaitRecord(
                wait_id=self_wid,
                execution_id="exec-self-check-1",
                attempt_id="exec-self-check-1-att-1",
                fencing_epoch=self_lease.fencing_epoch,
                run_id="run-self-check-1",
                step_seq=1,
                kind="clarification",
                status="active",
                wait_key="worker:self-check",
                prompt_text="Self approval test",
                response_schema_json='{"type":"object","properties":{"approved":{"type":"boolean"}},"required":["approved"]}',
                required_roles_json='["compliance"]',
                forbid_self_approval=True,
                requested_by_principal_id="reviewer",
                requested_by_actor="reviewer@acme.example",
            )
        )
        exec_store.park_execution(
            "exec-self-check-1",
            active_wait_id=self_wid,
            fencing_epoch=self_lease.fencing_epoch,
        )

        tok = tc.post("/auth/token", json={"username": "reviewer", "password": "demo-review-pass-123"})
        assert tok.status_code == 200
        hdrs = {"Authorization": f"Bearer {tok.json()['access_token']}"}
        r_self = tc.post(
            f"/api/v1/waits/{self_wid}/resolve",
            headers=hdrs,
            json={"decision": "answered", "response": {"approved": True}, "resume": False},
        )
        assert r_self.status_code == 403
        assert "self-approval is forbidden" in str(r_self.json().get("detail", "")).lower()

        w_list = tc.get("/api/v1/waits", headers=hdrs).json()["waits"]
        assert any(w["wait_id"] == wait_id for w in w_list)
        w_det = tc.get(f"/api/v1/waits/{wait_id}", headers=hdrs).json()["wait"]
        assert w_det["ui_doc_ast"] is not None
        assert len(w_det["context"]["flagged_rows"]) == 3

    # 3. Hold / reject clarification branch (approved=False) completes without calling export_payouts!
    ws_hold = tmp_path / "ws_hold"
    held = mod.run_demo(workspace=ws_hold, auto_approve=True, approve_clarification=False)
    assert held["final_status"] == "completed"
    assert held["export_calls_count"] == 0
    assert "Held" in held["response"]

    # 3b. Re-running into an existing workspace reuses provcat.yaml and recreates payouts.db cleanly;
    # passing work_dir (workspace=None) runs the standalone catalog.yaml path.
    assert mod.run_demo(workspace=ws_hold, auto_approve=False)["final_status"] == "paused"
    assert mod.run_demo(work_dir=tmp_path / "ws_standalone", auto_approve=False)["final_status"] == "paused"

    # 4. Refuses symlinked payouts.db inside workspace.
    ws_sym = tmp_path / "ws_sym"
    ws_sym.mkdir()
    (ws_sym / "payouts.db").symlink_to(tmp_path / "does-not-exist.db")
    with pytest.raises(RuntimeError, match="symlink"):
        mod.run_demo(workspace=ws_sym, auto_approve=False)


def test_hitl_form_app_vendor_review_provui_start_form_and_cross_surface(tmp_path: Path) -> None:
    """Verify zero-React vendor_review app, AppManifest start form AST in provui, and cross-surface resolve."""
    mod = _load_module("vendor_review_demo", _REPO_ROOT / "examples" / "hitl_form_app" / "vendor_review.py")
    assert mod._parse_args(["--workspace", str(tmp_path), "--pause-only"]).pause_only is True

    # 1. Full pause -> review -> resume flow verifying memoized steps run exactly once.
    ws_full = tmp_path / "vendor_full"
    res = mod.run_demo(workspace=ws_full, auto_approve=True)
    assert res["has_start_form"] is True
    assert res["final_status"] == "completed"
    assert len(res["attempts"]) == 2
    assert [a["status"] for a in res["attempts"]] == ["paused", "completed"]
    assert all(a["verified"] is True and a["pinned_bundle"] for a in res["attempts"])
    assert res["step_counts"] == {"screen_vendor": 1, "draft_risk_memo": 1, "finalize_onboarding": 1}
    assert res["vendor_decision"]["status"] == "onboarded"
    assert res["vendor_decision"]["decision"]["approved_tier"] == "restricted"

    # 1b. Cover counter_file symlink rejection and on_after_step1 hook directly in-process.
    from types import SimpleNamespace

    sym_counter = tmp_path / "sym_counter.json"
    sym_counter.symlink_to(tmp_path / "missing_counter.json")
    wf_sym = mod.build_vendor_review_workflow(counter_file=sym_counter)
    fake_wf_ctx_sym = SimpleNamespace(
        prompt=mod.VendorIntakeRequest(
            vendor_name="Sym Vendor",
            contract_usd=50000.0,
            data_classification="regulated",
            justification="test",
        ).model_dump_json(),
        step=lambda name, inp, fn, **kw: fn(),
    )
    with pytest.raises(RuntimeError, match="symlink"):
        wf_sym(fake_wf_ctx_sym)

    hook_called: list[bool] = []
    wf_hook = mod.build_vendor_review_workflow(on_after_step1=lambda: hook_called.append(True))

    def _stop_after_hook(*a: Any, **kw: Any) -> Any:
        raise StopIteration("stop-after-step1")

    fake_wf_ctx_hook = SimpleNamespace(
        prompt=fake_wf_ctx_sym.prompt,
        step=lambda name, inp, fn, **kw: fn() if name == "screen_vendor" else _stop_after_hook(),
    )
    with pytest.raises(StopIteration):
        wf_hook(fake_wf_ctx_hook)
    assert hook_called == [True]

    # 2. --pause-only + provui server: inspect App start-form ui_doc_ast, /waits SPA, and cross-surface SSE resolve!
    ws_pause = tmp_path / "vendor_pause"
    paused = mod.run_demo(workspace=ws_pause, auto_approve=False)
    assert paused["final_status"] == "paused"
    assert len(paused["active_waits"]) == 1
    wait_id = paused["active_waits"][0]
    exec_id = paused["execution_id"]

    static_dir = tmp_path / "spa_dist"
    static_dir.mkdir()
    (static_dir / "index.html").write_text("<!doctype html><div id='root'>MahaCata</div>", encoding="utf-8")

    auth = PasswordFileAuthProvider(
        users_file=ws_pause / "users.yaml",
        session_secret="stage2d-vendor-secret-0123456789abcdef",
    )
    exec_store = SqliteExecutionStore(ws_pause / "executions.db")
    orch = LocalProcessOrchestrator(
        exec_store,
        work_dir=ws_pause / "orch",
        journal=LocalFileJournalBackend(ws_pause / "journal"),
    )
    sup = JobSupervisor(exec_store, work_dir=ws_pause / "sup", runs_root=ws_pause / "runs", orchestrator=orch)
    # Prevent background subprocess dispatch during in-process API verification.
    sup.dispatch = lambda: []  # type: ignore[method-assign]
    provui_app = create_app(
        auth_provider=auth,
        broker=AllowAllBroker(),
        catalog_source=YamlConfig(ws_pause / "provcat.yaml", writable=True),
        evidence_store=SqliteStore(ws_pause / "evidence.db"),
        job_supervisor=sup,
        frontend_dist=static_dir,
    )

    from benefits_navigator.web.app import create_app as create_nav_app

    nav_app = create_nav_app(
        provui_url="http://127.0.0.1:8765",
        transport=httpx.ASGITransport(app=provui_app),
    )

    with TestClient(provui_app) as tc_ui, TestClient(nav_app) as tc_nav:
        # Authenticate reviewer in provui and inspect AppManifest start form + /waits SPA.
        login_res = tc_ui.post("/auth/login", json={"username": "reviewer", "password": "demo-review-pass-123"})
        assert login_res.status_code == 200
        tok = tc_ui.post("/auth/token", json={"username": "reviewer", "password": "demo-review-pass-123"}).json()[
            "access_token"
        ]
        hdrs = {"Authorization": f"Bearer {tok}"}

        app_show = tc_ui.get("/api/v1/projects/apps/show", params={"uri": mod.APP_URI}, headers=hdrs)
        assert app_show.status_code == 200, app_show.text
        app_rec = app_show.json()["app"]
        assert app_rec["input_schema"]["title"] == "VendorIntakeRequest"
        assert app_rec["ui_doc_ast"]["version"] == 1
        assert any(n["type"] == "field" and n["name"] == "vendor_name" for n in app_rec["ui_doc_ast"]["nodes"])

        # /waits and /waits/{wait_id} SPA routes serve shell cleanly when signed in.
        assert tc_ui.get("/waits").status_code == 200
        assert tc_ui.get(f"/waits/{wait_id}").status_code == 200

        # Cross-surface: resolve in provui, observe wait_resolved via :8010 /api/waits/events SSE,
        # and confirm :8010 double-resolve returns HTTP 409!
        r_resolve = tc_ui.post(
            f"/api/v1/waits/{wait_id}/resolve",
            headers=hdrs,
            json={
                "decision": "answered",
                "response": {
                    "decision": "approve",
                    "approved_tier": "standard",
                    "conditions": ["verified-cross-surface"],
                    "reviewer_comment": "Approved in provui /waits",
                },
                "resume": False,
            },
        )
        assert r_resolve.status_code == 200, r_resolve.text

        sse_nav = tc_nav.get(
            "/api/waits/events",
            headers=hdrs,
            params={"execution_id": exec_id, "once": "true"},
        )
        assert sse_nav.status_code == 200
        event_seq = r_resolve.json()["event_seq"]
        assert f"id: {event_seq}" in sse_nav.text
        assert "event: wait_resolved" in sse_nav.text and wait_id in sse_nav.text

        # Sending Last-Event-ID at event_seq filters out already-delivered wait_resolved.
        sse_caught_up = tc_nav.get(
            "/api/waits/events",
            headers={**hdrs, "Last-Event-ID": str(event_seq)},
            params={"execution_id": exec_id, "once": "true"},
        )
        assert sse_caught_up.status_code == 200
        assert "wait_resolved" not in sse_caught_up.text

        r_conflict = tc_nav.post(
            f"/api/waits/{wait_id}/resolve",
            headers=hdrs,
            json={
                "decision": "answered",
                "response": {"decision": "reject", "approved_tier": "blocked"},
                "resume": False,
            },
        )
        assert r_conflict.status_code == 409
        c_detail = r_conflict.json()["detail"]
        assert c_detail["wait_id"] == wait_id and c_detail["status"] == "answered"

    # 3. Verify multi-attempt single_run emits Attempt 2 (run_ids[-1]) on provui done frames,
    # public execution summaries, worker finalization, internal /status, AND :8010 /api/executions/{id}/result!
    full_exec_id = res["execution_id"]
    att1_rid = res["attempts"][0]["run_id"]
    att2_rid = res["attempts"][1]["run_id"]
    assert att1_rid != att2_rid

    from provui.jobs import _primary_done_run_id, execution_to_public_dict
    from provui.worker import _finish_execution

    # Verify _primary_done_run_id preserves dag_sweep (run_ids[0]), judge_pass (None), and single_run (run_ids[-1]).
    from provrun import ExecutionHandle

    assert (
        _primary_done_run_id(
            ExecutionHandle(
                execution_id="e-s",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="completed",
                run_ids=("r1", "r2"),
            )
        )
        == "r2"
    )
    assert (
        _primary_done_run_id(
            ExecutionHandle(
                execution_id="e-d",
                kind="dag_sweep",
                orchestrator_name="local_process",
                topology="subprocess",
                status="completed",
                run_ids=("dag-0", "cell-1"),
            )
        )
        == "dag-0"
    )
    assert (
        _primary_done_run_id(
            ExecutionHandle(
                execution_id="e-j",
                kind="judge_pass",
                orchestrator_name="local_process",
                topology="subprocess",
                status="completed",
                run_ids=("j-1",),
            )
        )
        is None
    )
    assert (
        _primary_done_run_id(
            ExecutionHandle(
                execution_id="e-0",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="completed",
                run_ids=(),
            )
        )
        is None
    )

    auth_full = PasswordFileAuthProvider(
        users_file=ws_full / "users.yaml",
        session_secret="stage2d-full-secret-0123456789abcdef",
    )
    store_full = SqliteExecutionStore(ws_full / "executions.db")
    h_full = store_full.get(full_exec_id)
    assert h_full is not None and h_full.run_ids == (att1_rid, att2_rid)
    assert execution_to_public_dict(h_full)["run_id"] == att2_rid

    # Verify _finish_execution across single_run (att2), dag_sweep (dag-0), and judge_pass (None).
    import asyncio as _asyncio
    import json as _json

    from provrun.http_execution_client import SqliteExecutionReporter

    tmp_store = SqliteExecutionStore(tmp_path / "multi_term.db")
    for eid, kind, rids, expect_rid in [
        ("exec-multi-fin", "single_run", ("run-att-1", "run-att-2"), "run-att-2"),
        ("exec-sweep-fin", "dag_sweep", ("dag-0", "cell-1"), "dag-0"),
        ("exec-judge-fin", "judge_pass", ("judge-1",), None),
    ]:
        tmp_store.upsert(
            ExecutionHandle(
                execution_id=eid,
                kind=kind,
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                run_ids=rids,
            )
        )
        s_path = tmp_path / f"{eid}.jsonl"
        assert _finish_execution(
            SqliteExecutionReporter(tmp_store),
            eid,
            status="completed",
            stream_path=s_path,
            exit_code=0,
            suppress_done_run_id=(kind == "judge_pass"),
        )
        df = _json.loads(s_path.read_text(encoding="utf-8").strip().splitlines()[-1])
        assert df["type"] == "done" and df.get("run_id") == expect_rid

    # Verify JobSupervisor._watch_process, reconcile, cancel_execution (queued, local proc, orchestrator),
    # and shutdown all emit run_ids[-1] for multi-attempt single_run!
    sup_dir = tmp_path / "sup_multi"
    sup_orch = LocalProcessOrchestrator(tmp_store, work_dir=sup_dir / "orch")
    sup_multi = JobSupervisor(tmp_store, work_dir=sup_dir, runs_root=tmp_path / "sup_runs", orchestrator=sup_orch)
    sup_multi.dispatch = lambda: []  # type: ignore[method-assign]

    class _FakeProc:
        def __init__(self, rc: int = 0) -> None:
            self.pid = -1
            self._rc = rc

        def wait(self) -> int:
            return self._rc

        def terminate(self) -> None:
            return None

    # 1) _watch_process
    watch_log = sup_dir / "watch.jsonl"
    watch_log.parent.mkdir(parents=True, exist_ok=True)
    tmp_store.upsert(
        ExecutionHandle(
            execution_id="exec-watch-multi",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            run_ids=("w-att-1", "w-att-2"),
            event_log_path=str(watch_log),
            metadata={"source": "provui"},
        )
    )
    fp = _FakeProc(0)
    sup_multi._procs["exec-watch-multi"] = fp  # type: ignore[assignment]
    sup_multi._watch_process("exec-watch-multi", fp, watch_log)  # type: ignore[arg-type]
    assert _json.loads(watch_log.read_text(encoding="utf-8").strip().splitlines()[-1])["run_id"] == "w-att-2"

    # 2) cancel_execution queued path
    q_log = sup_dir / "queued.jsonl"
    q_log.touch()
    tmp_store.upsert(
        ExecutionHandle(
            execution_id="exec-q-multi",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="queued",
            run_ids=("q-att-1", "q-att-2"),
            event_log_path=str(q_log),
            metadata={"source": "provui"},
        )
    )
    _asyncio.run(sup_multi.cancel_execution("exec-q-multi"))
    assert _json.loads(q_log.read_text(encoding="utf-8").strip().splitlines()[-1])["run_id"] == "q-att-2"

    # 3) _cancel_local_proc path
    lp_log = sup_dir / "local_proc.jsonl"
    lp_log.touch()
    tmp_store.upsert(
        ExecutionHandle(
            execution_id="exec-lp-multi",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            run_ids=("lp-att-1", "lp-att-2"),
            event_log_path=str(lp_log),
            metadata={"source": "provui"},
        )
    )
    sup_multi._procs["exec-lp-multi"] = _FakeProc(143)  # type: ignore[assignment]
    _asyncio.run(sup_multi.cancel_execution("exec-lp-multi"))
    assert _json.loads(lp_log.read_text(encoding="utf-8").strip().splitlines()[-1])["run_id"] == "lp-att-2"

    # 4) cancel_execution orchestrator-delegated path
    oc_log = sup_dir / "orch_cancel.jsonl"
    oc_log.touch()
    tmp_store.upsert(
        ExecutionHandle(
            execution_id="exec-oc-multi",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            run_ids=("oc-att-1", "oc-att-2"),
            event_log_path=str(oc_log),
            metadata={"source": "provui"},
        )
    )
    _asyncio.run(sup_multi.cancel_execution("exec-oc-multi"))
    assert _json.loads(oc_log.read_text(encoding="utf-8").strip().splitlines()[-1])["run_id"] == "oc-att-2"

    # 5) reconcile path (dead PID -> reconciled failed handle)
    rec_log = sup_dir / "reconcile.jsonl"
    rec_log.touch()
    tmp_store.upsert(
        ExecutionHandle(
            execution_id="exec-rec-multi",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            external_ref="pid:99999999",
            run_ids=("rec-att-1", "rec-att-2"),
            event_log_path=str(rec_log),
            metadata={"source": "provui"},
        )
    )
    sup_multi.reconcile()
    assert _json.loads(rec_log.read_text(encoding="utf-8").strip().splitlines()[-1])["run_id"] == "rec-att-2"

    # 6) shutdown path
    sh_log = sup_dir / "shutdown.jsonl"
    sh_log.touch()
    tmp_store.upsert(
        ExecutionHandle(
            execution_id="exec-sh-multi",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            run_ids=("sh-att-1", "sh-att-2"),
            event_log_path=str(sh_log),
            metadata={"source": "provui"},
        )
    )
    sup_multi._procs["exec-sh-multi"] = _FakeProc(143)  # type: ignore[assignment]
    sup_multi.shutdown()
    assert _json.loads(sh_log.read_text(encoding="utf-8").strip().splitlines()[-1])["run_id"] == "sh-att-2"

    # Verify :8010 /result resolves Attempt 2's genuine sealed response.json and verified bundle via provui!
    orch_full = LocalProcessOrchestrator(
        store_full,
        work_dir=ws_full / "orch",
        journal=LocalFileJournalBackend(ws_full / "journal"),
    )
    sup_full = JobSupervisor(
        store_full,
        work_dir=ws_full / "sup",
        runs_root=ws_full / "runs",
        orchestrator=orch_full,
    )
    provui_full = create_app(
        auth_provider=auth_full,
        broker=AllowAllBroker(),
        catalog_source=YamlConfig(ws_full / "provcat.yaml", writable=True),
        evidence_store=SqliteStore(ws_full / "evidence.db"),
        job_supervisor=sup_full,
    )
    nav_full = create_nav_app(provui_url="http://127.0.0.1:8765", transport=httpx.ASGITransport(app=provui_full))
    with TestClient(provui_full) as tc_ui_f, TestClient(nav_full) as tc_nav_f:
        tok_f = tc_ui_f.post("/auth/token", json={"username": "reviewer", "password": "demo-review-pass-123"}).json()[
            "access_token"
        ]
        hdrs_f = {"Authorization": f"Bearer {tok_f}"}
        # provui /api/v1/executions/{id}/events synthesized done frame emits att2_rid (NOT att1_rid)!
        ev_r = tc_ui_f.get(f"/api/v1/executions/{full_exec_id}/events", headers=hdrs_f, params={"once": "true"})
        assert ev_r.status_code == 200
        done_frames = [
            _json.loads(line[5:].strip())
            for line in ev_r.text.splitlines()
            if line.startswith("data:") and _json.loads(line[5:].strip()).get("type") == "done"
        ]
        assert len(done_frames) == 1
        assert done_frames[0]["run_id"] == att2_rid and done_frames[0]["run_id"] != att1_rid

        # Also verify dag_sweep emits run_ids[0] and judge_pass emits no run_id on /events and internal /status!
        for eid, kind, rids, expect_rid in [
            ("exec-int-multi-1", "single_run", (att1_rid, att2_rid), att2_rid),
            ("exec-int-sweep-1", "dag_sweep", ("dag-run-0", "cell-run-1"), "dag-run-0"),
            ("exec-int-judge-1", "judge_pass", ("judge-run-1",), None),
        ]:
            int_log = ws_full / "sup" / f"{eid}.jsonl"
            int_log.parent.mkdir(parents=True, exist_ok=True)
            store_full.upsert(
                ExecutionHandle(
                    execution_id=eid,
                    kind=kind,
                    orchestrator_name="local_process",
                    topology="subprocess",
                    status="running",
                    run_ids=rids,
                    event_log_path=str(int_log),
                )
            )
            shim_tok = store_full.mint_worker_token(eid)
            r_st = tc_ui_f.post(
                f"/api/v1/internal/executions/{eid}/status",
                headers={"Authorization": f"Bearer {shim_tok}"},
                json={"status": "completed", "exit_code": 0},
            )
            assert r_st.status_code == 200, r_st.text
            int_done = _json.loads(int_log.read_text(encoding="utf-8").strip().splitlines()[-1])
            assert int_done.get("run_id") == expect_rid

        # Benefits Navigator :8010 /api/executions/{id}/result fetches Attempt 2 response.json + artifacts!
        r_nav_res = tc_nav_f.get(f"/api/executions/{full_exec_id}/result", headers=hdrs_f)
        assert r_nav_res.status_code == 200, r_nav_res.text
        nav_body = r_nav_res.json()
        assert nav_body["run_id"] == att2_rid
        assert nav_body["verified"] is True
        assert "response.json" in nav_body["artifacts"]
        assert nav_body["output"]["status"] == "onboarded"


def test_hitl_form_app_sigkill_crash_and_resume_demo(tmp_path: Path) -> None:
    """Verify real SIGKILL mid-workflow triggers Seal-on-Pause recovery and Step 1 is never re-executed."""
    mod = _load_module("crash_and_resume_demo", _REPO_ROOT / "examples" / "hitl_form_app" / "crash_and_resume_demo.py")
    assert mod._parse_args(["--work-dir", str(tmp_path)]).work_dir == tmp_path
    sig_dir = tmp_path / "sigkill"
    res = mod.run_crash_and_resume_demo(work_dir=sig_dir)
    assert res["final_status"] == "completed"
    assert res["reconciled_count"] >= 1
    assert res["reconciled_epoch"] > res["attempt1_epoch"]
    assert res["recovered_from_epoch"] == res["reconciled_epoch"]
    assert res["attempt2_epoch"] > res["reconciled_epoch"]
    assert "attempt_recovered" in res["attempt1_event_types"]
    assert "run_failed" in res["attempt1_event_types"]
    assert res["attempt1_verified"] is True
    assert res["attempt2_screen_replayed"] is True
    assert res["attempt2_verified"] is True
    assert res["attempt3_verified"] is True
    assert res["disk_step_counts"] == {
        "screen_vendor": 1,
        "draft_risk_memo": 1,
        "finalize_onboarding": 1,
    }
    assert len(res["linked_run_ids"]) == 3

    # Re-running into the same work_dir resets counter_file and attaches the new run (not the stale one).
    res2 = mod.run_crash_and_resume_demo(work_dir=sig_dir)
    assert res2["attempt1_run_id"] != res["attempt1_run_id"]
    assert res2["disk_step_counts"] == {"screen_vendor": 1, "draft_risk_memo": 1, "finalize_onboarding": 1}

    # Symlinked step_side_effects.json in work_dir is refused.
    sym_dir = tmp_path / "sigkill_sym"
    sym_dir.mkdir()
    (sym_dir / "step_side_effects.json").symlink_to(tmp_path / "target.json")
    with pytest.raises(RuntimeError, match="symlink"):
        mod.run_crash_and_resume_demo(work_dir=sym_dir)
