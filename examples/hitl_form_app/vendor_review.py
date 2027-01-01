"""Zero-React cataloged form app mixing WorkflowBackend, pydantic_ai.Agent, and durable HITL waits.

Demonstrates how domain builders create an interactive browser application with
zero custom React or CSS:

1. A cataloged ``app://acme/ops/dev/vendor-review/web`` manifest declares
   ``input_schema`` (``VendorIntakeRequest``) and ``ui_doc`` so ``provui``
   renders the start form natively on the App Overview page.
2. Execution runs a durable ``WorkflowBackend`` workflow with keyed
   ``WorkflowContext.step()`` memoization:
   - ``screen_vendor``: deterministic vendor risk screening (memoized).
   - ``draft_risk_memo``: offline ``pydantic_ai.Agent`` (``FunctionModel``)
     summary memo (memoized).
   - ``human_ask``: pauses on a custom ``VendorDecisionForm`` + ``ui_doc``
     table until a reviewer resolves it in ``provui /waits`` or ``provr waits``.
   - ``finalize_onboarding``: records the final onboarding verdict.

Run offline (no API key needed):
    uv run python examples/hitl_form_app/vendor_review.py
    uv run python examples/hitl_form_app/vendor_review.py --workspace /tmp/mahacata-vendor-ws --pause-only
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import tempfile
import uuid
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from provcat import Catalog, YamlConfig
from provevi import (
    AppManifest,
    Experiment,
    ProjectManifest,
    SqliteStore,
    read_events,
    read_experiment,
    verify_run,
    write_app,
    write_experiment,
    write_project,
)
from provrun import (
    AgentSpec,
    EffectInterpreter,
    ExecutionHandle,
    LocalFileJournalBackend,
    LocalProcessOrchestrator,
    SqliteExecutionStore,
    WorkflowBackend,
    WorkflowContext,
    run_agent,
)
from provrun.effects import use_effect_interpreter

__all__ = [
    "APP_URI",
    "PROJECT_URI",
    "START_FORM_UI_DOC",
    "VENDOR_DECISION_UI_DOC",
    "VendorDecisionForm",
    "VendorIntakeRequest",
    "register_vendor_review_app",
    "run_demo",
]

PROJECT_URI = "project://acme/ops/dev/vendor-review"
EXPERIMENT_URI = "experiment://acme/ops/dev/vendor-review/intake"
APP_URI = "app://acme/ops/dev/vendor-review/web"

START_FORM_UI_DOC = """## Vendor Onboarding Intake

Submit a vendor contract for automated screening and compliance sign-off.

<Field name="vendor_name" label="Vendor legal name" placeholder="e.g. Northwind Cloud Corp" />
<Field name="contract_usd" label="Annual contract value (USD)" />
<Choice name="data_classification" mode="single" label="Data classification" />
<Field name="justification" label="Business justification" multiline="true" />
"""

VENDOR_DECISION_UI_DOC = """## Vendor Compliance Sign-Off

<Callout kind="warning" title="Compliance decision required">
Automated screening and AI risk memo are complete. Review the risk checks below to approve, reject, or request changes.
</Callout>

<Table from="context.risk_checks" columns="check,status,detail" caption="Automated risk checks" />

<Choice name="decision" mode="single" label="Onboarding decision" />
<Choice name="approved_tier" mode="single" label="Approved access tier" />
<Field name="conditions" label="Conditions (comma-separated, optional)" />
<Field name="reviewer_comment" label="Reviewer comment" multiline="true" />
"""


class VendorIntakeRequest(BaseModel):
    """AppManifest start-form input schema rendered natively by provui."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    vendor_name: str = Field(min_length=1, max_length=160)
    contract_usd: float = Field(ge=0.0, le=100_000_000.0)
    data_classification: Literal["public", "internal", "confidential", "regulated"] = "confidential"
    justification: str = Field(default="", max_length=2000)


class VendorDecisionForm(BaseModel):
    """Custom HITL reviewer form submitted via provui /waits or provr waits answer."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    decision: Literal["approve", "reject", "request_changes"]
    approved_tier: Literal["standard", "restricted", "blocked"] = "restricted"
    conditions: list[str] = Field(default_factory=list)
    reviewer_comment: str = Field(default="", max_length=1000)


def _draft_memo_with_pydantic_ai(intake: VendorIntakeRequest, risk_checks: list[dict[str, Any]]) -> dict[str, Any]:
    """Run an offline pydantic_ai.Agent (FunctionModel) to produce a deterministic vendor risk memo."""
    from pydantic_ai import Agent as PydanticAgent
    from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    high_flags = [c["check"] for c in risk_checks if c["status"] != "pass"]

    def _model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        """Return a deterministic offline risk summary for the vendor intake."""
        del messages, info
        flag_summary = ", ".join(high_flags) if high_flags else "none"
        return ModelResponse(
            parts=[
                TextPart(
                    f"Vendor {intake.vendor_name} (${intake.contract_usd:,.2f}, {intake.data_classification}) "
                    f"requires compliance sign-off. Flagged checks: {flag_summary}."
                )
            ]
        )

    agent = PydanticAgent(model=FunctionModel(_model_fn))
    res = agent.run_sync(f"Draft risk memo for {intake.vendor_name}")
    return {"memo": str(res.output), "flagged_checks": high_flags}


def build_vendor_review_workflow(
    *,
    step_counts: dict[str, int] | None = None,
    counter_file: Path | None = None,
    on_after_step1: Any = None,
) -> Any:
    """Return a WorkflowBackend callable mixing keyed steps, offline PydanticAI memo, and human_ask()."""

    def _bump(step_name: str) -> None:
        """Increment in-memory and optional on-disk execution counters for one step."""
        if step_counts is not None:
            step_counts[step_name] = step_counts.get(step_name, 0) + 1
        if counter_file is not None:
            if counter_file.is_symlink():
                raise RuntimeError(f"refusing to follow symlink for step counter file: {counter_file}")
            cur: dict[str, int] = {}
            if counter_file.is_file():
                cur = json.loads(counter_file.read_text(encoding="utf-8"))
            cur[step_name] = int(cur.get(step_name, 0)) + 1
            flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(counter_file, flags, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(json.dumps(cur, sort_keys=True))

    def _workflow(wf_ctx: WorkflowContext) -> str:
        """Execute vendor screening, risk memo drafting, human review, and onboarding."""
        raw_prompt = wf_ctx.prompt
        intake = VendorIntakeRequest.model_validate(json.loads(raw_prompt))

        screening = wf_ctx.step(
            "screen_vendor",
            {"vendor_name": intake.vendor_name, "contract_usd": intake.contract_usd},
            lambda: (
                _bump("screen_vendor"),
                {
                    "vendor_name": intake.vendor_name,
                    "risk_checks": [
                        {
                            "check": "contract_threshold",
                            "status": "review" if intake.contract_usd >= 25_000 else "pass",
                            "detail": f"Annual value ${intake.contract_usd:,.2f}",
                        },
                        {
                            "check": "data_classification",
                            "status": (
                                "review" if intake.data_classification in ("confidential", "regulated") else "pass"
                            ),
                            "detail": f"Handles {intake.data_classification} data",
                        },
                        {
                            "check": "sanctions_list",
                            "status": "pass",
                            "detail": "No sanctions match found",
                        },
                    ],
                },
            )[1],
            key="screen_vendor",
            semantics="idempotent_with_key",
        )

        if on_after_step1 is not None:
            on_after_step1()

        memo_out = wf_ctx.step(
            "draft_risk_memo",
            {"vendor_name": intake.vendor_name, "checks": len(screening["risk_checks"])},
            lambda: (
                _bump("draft_risk_memo"),
                _draft_memo_with_pydantic_ai(intake, screening["risk_checks"]),
            )[1],
            key="draft_risk_memo",
            semantics="idempotent_with_key",
        )

        decision_raw = wf_ctx.human_ask(
            f"Compliance review for {intake.vendor_name}: {memo_out['memo']}",
            schema=VendorDecisionForm,
            ui_doc=VENDOR_DECISION_UI_DOC,
            kind="form",
            wait_key="vendor-decision",
            context={"risk_checks": screening["risk_checks"]},
        )
        decision = VendorDecisionForm.model_validate(decision_raw)

        final_doc = wf_ctx.step(
            "finalize_onboarding",
            {"vendor_name": intake.vendor_name, "decision": decision.decision},
            lambda: (
                _bump("finalize_onboarding"),
                {
                    "vendor_name": intake.vendor_name,
                    "contract_usd": intake.contract_usd,
                    "data_classification": intake.data_classification,
                    "risk_memo": memo_out["memo"],
                    "decision": decision.model_dump(mode="json"),
                    "status": "onboarded" if decision.decision == "approve" else decision.decision,
                },
            )[1],
            key="finalize_onboarding",
            semantics="idempotent_with_key",
        )

        out_dir = wf_ctx.output_dir
        out_dir.mkdir(parents=True, exist_ok=True)
        serialized = json.dumps(final_doc, indent=2, sort_keys=True) + "\n"
        (out_dir / "vendor_decision.json").write_text(serialized, encoding="utf-8")
        (out_dir / "response.json").write_text(serialized, encoding="utf-8")
        return (
            f"Vendor {intake.vendor_name}: {final_doc['status']} "
            f"(tier={decision.approved_tier}, conditions={len(decision.conditions)})."
        )

    return _workflow


def register_vendor_review_app(cat: Catalog) -> AppManifest:
    """Register project://, default experiment://, and zero-React app:// with input_schema and ui_doc start form."""
    write_project(
        cat,
        PROJECT_URI,
        ProjectManifest(
            kind="service",
            description="Zero-React vendor compliance intake and HITL review workflow",
            owner="ops@acme.example",
            default_experiment=EXPERIMENT_URI,
            experiments=(EXPERIMENT_URI,),
        ),
    )
    try:
        read_experiment(cat, EXPERIMENT_URI)
    except Exception:
        write_experiment(
            cat,
            EXPERIMENT_URI,
            Experiment(
                kind="agent-eval",
                description="Vendor review onboarding runs",
                inputs=[],
                metrics=["decision", "verified"],
                project=PROJECT_URI,
                type="online",
            ),
            message="commit vendor-review default experiment",
        )
    manifest = AppManifest(
        name="vendor-review-web",
        description="Zero-React vendor onboarding form rendered natively by provui",
        owner="ops@acme.example",
        surfaces=("web", "cli"),
        entrypoints=("examples/hitl_form_app/vendor_review.py",),
        default_experiment=EXPERIMENT_URI,
        experiments=(EXPERIMENT_URI,),
        input_schema=VendorIntakeRequest.model_json_schema(),
        ui_doc=START_FORM_UI_DOC,
    )
    write_app(cat, APP_URI, manifest)
    return manifest


def _ensure_workspace(workspace: Path) -> tuple[Catalog, SqliteStore, SqliteExecutionStore, Path]:
    """Create or open a provui-ready workspace for the zero-React vendor-review app."""
    import yaml

    from provui.auth import UserRecord, hash_password, save_users_file
    from provui.identity import Principal

    workspace.mkdir(parents=True, exist_ok=True)
    cfg_path = workspace / "provcat.yaml"
    default_schemes = {
        "run": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///runs/{org}/{domain}/{env}/{path}",
        },
        "experiment": {
            "parts": ["org", "domain", "env", "project", "name"],
            "rest": "path",
            "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
        },
    }
    cfg: dict[str, Any] = {
        "stores": {"local": {"driver": "file", "root": str(workspace / "store")}},
        "schemes": dict(default_schemes),
    }
    if cfg_path.is_file():
        loaded = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            cfg = loaded
            cfg.setdefault("stores", {}).setdefault("local", {"driver": "file", "root": str(workspace / "store")})
            schemes = cfg.setdefault("schemes", {})
            for k, v in default_schemes.items():
                schemes.setdefault(k, v)
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")

    users_file = workspace / "users.yaml"
    if not users_file.is_file():
        save_users_file(
            users_file,
            {
                "ops": UserRecord(
                    principal=Principal(
                        id="ops",
                        actor="ops@acme.example",
                        display_name="Ops Requester",
                        org="acme",
                        roles=("user", "researcher"),
                    ),
                    password_hash=hash_password("demo-ops-pass-123"),
                ),
                "reviewer": UserRecord(
                    principal=Principal(
                        id="reviewer",
                        actor="reviewer@acme.example",
                        display_name="Compliance Reviewer",
                        org="acme",
                        roles=("compliance",),
                    ),
                    password_hash=hash_password("demo-review-pass-123"),
                ),
            },
        )
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    ev_store = SqliteStore(workspace / "evidence.db", create=True)
    exec_store = SqliteExecutionStore(workspace / "executions.db")
    return cat, ev_store, exec_store, workspace / "runs"


def run_demo(
    work_dir: Path | None = None,
    *,
    workspace: Path | None = None,
    auto_approve: bool = True,
    intake: VendorIntakeRequest | None = None,
) -> dict[str, Any]:
    """Run the zero-React vendor review app end-to-end across pause, review, and resume."""
    target_dir = workspace if workspace is not None else work_dir
    tmp_ctx = tempfile.TemporaryDirectory(prefix="mahacata-vendor-app-") if target_dir is None else None
    root = Path(tmp_ctx.name) if tmp_ctx is not None else target_dir
    assert root is not None
    root.mkdir(parents=True, exist_ok=True)
    try:
        cat, ev_store, exec_store, runs_root = _ensure_workspace(root)
        app_manifest = register_vendor_review_app(cat)

        req_obj = intake or VendorIntakeRequest(
            vendor_name="Northwind Cloud Corp",
            contract_usd=48_000.0,
            data_classification="regulated",
            justification="Primary warehouse analytics vendor for Q4 reporting.",
        )

        exec_id = f"exec-vendor-{uuid.uuid4().hex[:8]}"
        exec_store.upsert(
            ExecutionHandle(
                execution_id=exec_id,
                kind="single_run",
                orchestrator_name="local_process",
                topology="in_process",
                status="queued",
                requested_by="ops@acme.example",
                metadata={"org": "acme", "app_uri": APP_URI, "surface": "web"},
            )
        )
        blob_root = root / "blobs"
        blob_root.mkdir(parents=True, exist_ok=True)
        blob_root.chmod(0o700)
        journal = LocalFileJournalBackend(root / "journal")
        orch = LocalProcessOrchestrator(exec_store, work_dir=root / "orch", journal=journal)

        step_counts: dict[str, int] = {}
        wf_fn = build_vendor_review_workflow(step_counts=step_counts)
        agent = AgentSpec(
            name="vendor-review",
            backend="workflow",
            model="vendor_review",
            prompt=req_obj.model_dump_json(),
        )

        attempts: list[dict[str, Any]] = []
        resolved_wait_info: dict[str, Any] | None = None

        for attempt_num in (1, 2):
            attempt_id = f"{exec_id}-att-{attempt_num}"
            lease = exec_store.acquire_lease(
                exec_id,
                attempt_id=attempt_id,
                worker_node_id="local-vendor-demo",
                lease_seconds=120.0,
            )
            exec_store.transition_status(exec_id, "running", fencing_epoch=lease.fencing_epoch)
            interp = EffectInterpreter(
                execution_id=exec_id,
                attempt_id=attempt_id,
                fencing_epoch=lease.fencing_epoch,
                store=exec_store,
                blob_root=blob_root,
                mode="live" if attempt_num == 1 else "recovery",
                journal=journal,
            )
            backend = WorkflowBackend(workflows={"vendor_review": wf_fn}, effect_interpreter=interp)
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
                        surface="web",
                        execution_id=exec_id,
                        attempt_index=attempt_num,
                        backend=backend,
                    )
                )
            ver = verify_run(outcome.folder, catalog=cat, require_bundle=True)
            evs = read_events(outcome.folder / "evidence")
            attempts.append(
                {
                    "attempt_index": attempt_num,
                    "run_id": outcome.run_id,
                    "status": outcome.status,
                    "verified": ver.ok,
                    "pinned_bundle": ver.pinned,
                    "event_types": [e.type for e in evs],
                }
            )
            if outcome.status == "paused":
                active_waits = exec_store.list_waits(execution_id=exec_id, status="active")
                assert active_waits, "paused vendor review must leave an active wait"
                active_w = active_waits[0]
                exec_store.park_execution(
                    exec_id,
                    active_wait_id=active_w.wait_id,
                    run_ids=[outcome.run_id],
                    fencing_epoch=lease.fencing_epoch,
                )
                if not auto_approve:
                    break
                resolved, ok, _seq = exec_store.resolve_wait(
                    active_w.wait_id,
                    status="answered",
                    decision="answered",
                    response_json=VendorDecisionForm(
                        decision="approve",
                        approved_tier="restricted",
                        conditions=["annual-soc2-review", "no-prod-pii"],
                        reviewer_comment="Approved with restricted tier conditions.",
                    ).model_dump_json(),
                    resolved_by_principal_id="reviewer",
                    resolved_by_actor="reviewer@acme.example",
                )
                assert ok and resolved is not None
                resolved_wait_info = {
                    "wait_id": resolved.wait_id,
                    "wait_key": resolved.wait_key,
                    "status": resolved.status,
                    "resolved_by_actor": resolved.resolved_by_actor,
                }
                asyncio.run(orch.resume(exec_id))
                continue

            exec_store.attach_run_id(exec_id, outcome.run_id)
            exec_store.transition_status(
                exec_id,
                "completed" if outcome.status == "completed" else "failed",
                fencing_epoch=lease.fencing_epoch,
            )
            break

        final_run = runs_root / attempts[-1]["run_id"]
        decision_file = final_run / "output" / "vendor_decision.json"
        decision_doc = json.loads(decision_file.read_text(encoding="utf-8")) if decision_file.is_file() else None
        return {
            "app_uri": APP_URI,
            "has_start_form": bool(app_manifest.input_schema and app_manifest.ui_doc),
            "execution_id": exec_id,
            "final_status": attempts[-1]["status"],
            "attempts": attempts,
            "step_counts": step_counts,
            "resolved_wait": resolved_wait_info,
            "active_waits": [w.wait_id for w in exec_store.list_waits(execution_id=exec_id, status="active")],
            "vendor_decision": decision_doc,
        }
    finally:
        if tmp_ctx is not None:  # pragma: no cover - default temp cleanup
            tmp_ctx.cleanup()


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the zero-React vendor review demo."""
    parser = argparse.ArgumentParser(description="Run the offline zero-React vendor review HITL demo.")
    parser.add_argument(
        "--workspace",
        type=Path,
        default=None,
        help="Persistent directory seeded with provcat.yaml, evidence.db, executions.db, users.yaml, and bundles.",
    )
    parser.add_argument(
        "--pause-only",
        action="store_true",
        help="Stop after parking on VendorDecisionForm so you can resolve in provui /waits or provr waits answer.",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":  # pragma: no cover
    args = _parse_args()
    print(json.dumps(run_demo(workspace=args.workspace, auto_approve=not args.pause_only), indent=2))
