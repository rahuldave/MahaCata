"""Unified execution hierarchy for single runs, DAG sweeps and judge passes.

``RunExecutor`` defines the common execution contract across:

- ``SingleRunExecutor`` executes one ``AgentSpec`` (or ``RunFile``) through ``run_agent()``.
- ``DagRunExecutor`` opens one coordinator run (``run_kind="dag"``) and runs each cell as a leaf
  child run (``<parent>.<setup_slug>.<node_slug>-<hash>``). It records ``parent_run`` and
  ``depends_on_runs``, and keys cross-sweep gap-fill on staged input and asset digests.
- ``JudgeExecutor`` (``CodeJudge`` and ``RubricJudge``) scores candidate runs catalog-first
  from ``pinned_bundle`` (falling back to local disk) and writes assessments to ``SqliteStore``.

``run_agent()``, ``run_file()``, ``run_sweep()`` and ``run_judge_pass()`` remain first-class
backward-compatible entry points backed by these executors.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from abc import ABC, abstractmethod
from collections.abc import Callable
from pathlib import Path
from typing import Any

from provcat import Catalog
from provevi import EvidenceStore, ProveviError, SqliteStore, open_store, read_app, read_bundle_file
from provevi.sqlite import spec_sha256

from .access import RunScope, StubBroker
from .context import RunContext, default_runs_root, evidence_mode, new_run_id
from .resolve import ProvcatResolver
from .runner import RunOutcome, _lineage, _own_experiment, _RUN_ID, input_name, run_agent, run_file
from .spec import AgentSpec, InputSpec, RunFile

__all__ = [
    "CodeJudge",
    "DagRunExecutor",
    "JudgeExecutor",
    "RubricJudge",
    "RunExecutor",
    "SingleRunExecutor",
    "make_child_run_id",
]

_CHILD_SLUG_RE = re.compile(r"[^a-z0-9_-]+")


def _child_slug(text: str) -> str:
    """Normalize a setup or question ID into a dot-free [a-z0-9_-] slug."""
    cleaned = _CHILD_SLUG_RE.sub("-", text.lower()).strip("-_")
    return cleaned or "step"


def make_child_run_id(
    parent_run_id: str,  # Root DAG coordinator run ID (run-YYYYMMDDTHHMMSSZ-xxxxxxxx)
    setup_name: str,  # Setup or agent name
    node_id: str,  # Question or DAG node identifier
) -> str:  # Dot-free child run ID <= 128 chars (<root>.<setup_slug>.<node_slug>-<hash>)
    """Build a collision-resistant, dot-free child run ID capped at 128 characters."""
    root = parent_run_id.split(".", 1)[0]
    if not _RUN_ID.fullmatch(root):
        raise ValueError(f"parent_run_id {parent_run_id!r} does not start with a valid run ID")
    s_slug = _child_slug(setup_name)
    n_slug = _child_slug(node_id)
    digest = hashlib.sha256(f"{parent_run_id}\0{setup_name}\0{node_id}".encode("utf-8")).hexdigest()[:8]
    budget = 128 - len(root) - 2  # two dots
    max_s = min(64, max(1, budget - 11))
    s_part = s_slug[:max_s].rstrip("-_") or "s"
    max_n = min(64 - 9, max(1, budget - len(s_part) - 9))
    n_part = n_slug[:max_n].rstrip("-_") or "n"
    if len(root) + 2 + len(s_part) + len(n_part) + 9 > 128:  # pragma: no cover - defensive length clamp
        half = min(64, max(12, budget // 2))
        s_part = s_slug[: max(1, half - 9)].rstrip("-_") or "s"
        n_part = n_slug[: max(1, min(55, budget - len(s_part) - 9))].rstrip("-_") or "n"
    return f"{root}.{s_part}.{n_part}-{digest}"


def _read_candidate_response(
    store: SqliteStore,
    run_id: str,
    row: dict[str, Any],
    *,
    catalog: Catalog | None,
    runs_root: Path,
    explicit_root: bool,
    max_response_bytes: int,
) -> str:
    """Read a candidate run's output/response.txt catalog-first, falling back to local disk."""
    from .sweep import _resolve_run_folder, _safe_response_path

    pinned = row.get("pinned_bundle")
    if isinstance(pinned, str) and pinned and catalog is not None:
        try:
            raw = read_bundle_file(catalog, pinned, "output/response.txt")
            if raw is not None:
                return raw[:max_response_bytes].decode("utf-8", errors="replace")
        except Exception:  # pragma: no cover - fallback to local disk when bundle store is unreachable
            pass
    rfolder = _resolve_run_folder(store, run_id, runs_root, confine_to_root=explicit_root)
    resp_file = _safe_response_path(rfolder)
    if resp_file is None:
        raise ProveviError(f"run {run_id!r} has no readable output/response.txt")
    with resp_file.open("rb") as fh:
        return fh.read(max_response_bytes).decode("utf-8", errors="replace")


def _parse_judge_score(text: str) -> tuple[Any, str | None]:
    """Parse a judge model's JSON response ({score, rationale}) or fallback to plain text."""
    stripped = text.strip()
    try:
        parsed = json.loads(stripped)
        if isinstance(parsed, dict) and "score" in parsed:
            rat = parsed.get("rationale")
            return parsed["score"], str(rat) if rat is not None else None
        return parsed, None
    except ValueError:
        return stripped, None


class RunExecutor(ABC):
    """Abstract base executor for provrun runs, DAG sweeps and judge passes."""

    @abstractmethod
    async def execute(self) -> Any:  # Structured execution result
        """Run this unit of work asynchronously and return its structured result."""

    def execute_sync(self) -> Any:  # Structured execution result
        """Run ``execute()`` synchronously in a fresh event loop."""
        return asyncio.run(self.execute())


class SingleRunExecutor(RunExecutor):
    """Execute one ``AgentSpec`` or ``RunFile`` via ``run_agent()`` / ``run_file()``."""

    def __init__(
        self,
        target: AgentSpec | RunFile,  # AgentSpec or RunFile to execute
        *,
        catalog: Catalog,  # Open provcat Catalog
        **kwargs: Any,  # Forwarded to run_agent() or run_file()
    ) -> None:
        self.target = target
        self.catalog = catalog
        self.kwargs = dict(kwargs)

    async def execute(self) -> RunOutcome:  # Completed or failed RunOutcome
        """Run the configured AgentSpec or RunFile and return its RunOutcome."""
        if isinstance(self.target, RunFile):
            return await run_file(self.target, catalog=self.catalog, **self.kwargs)
        return await run_agent(self.target, catalog=self.catalog, **self.kwargs)


class DagRunExecutor(RunExecutor):
    """Execute a ``SweepSpec`` question DAG under one parent coordinator run (``run_kind="dag"``)."""

    def __init__(
        self,
        spec: Any,  # SweepSpec instance
        *,
        catalog: Catalog | None = None,  # Catalog for staging inputs and committing bundles
        runs_root: str | Path | None = None,  # Root folder for per-run directories
        store: EvidenceStore | None = None,  # Evidence store (SqliteStore enables gap-fill)
        mode: str | None = None,  # Optional evidence mode override ("strict" or "lenient")
        bundle_scheme: str | None = None,  # Optional bundle scheme override
        policy: Any = None,  # Optional operator TelemetryPolicy or file path
        app: str | None = None,  # Optional app:// URI override
        skip_existing: bool | None = None,  # Override spec.skip_existing when not None
        on_cell: Callable[[Any], None] | None = None,  # Optional callback after each cell
    ) -> None:
        self.spec = spec
        self.catalog = catalog
        self.runs_root = runs_root
        self.store = store
        self.mode = mode
        self.bundle_scheme = bundle_scheme
        self.policy = policy
        self.app = app
        self.skip_existing = skip_existing
        self.on_cell = on_cell

    async def execute(self) -> Any:  # SweepResult with coordinator dag_run_id and per-cell results
        """Open a DAG coordinator run, execute topological cells as child runs, and seal the coordinator."""
        from .sweep import (
            SweepCellResult,
            SweepResult,
            _find_existing_cell_run,
            _resolve_run_folder,
            _run_cost_usd,
            _safe_response_path,
            topological_questions,
        )

        spec = self.spec
        ordered_questions = topological_questions(spec.questions)
        eff_catalog = self.catalog if self.catalog is not None else Catalog.open()
        eff_store = (
            self.store if self.store is not None else (open_store(spec.settings.store) if spec.settings.store else None)
        )
        explicit_root = self.runs_root is not None
        eff_root = Path(self.runs_root) if self.runs_root is not None else default_runs_root()
        eff_mode = self.mode
        resolved_mode = evidence_mode(spec.settings.env, eff_mode)
        eff_bundle = self.bundle_scheme if self.bundle_scheme is not None else spec.settings.bundle_scheme
        eff_app = self.app if self.app is not None else spec.app
        app_record = None
        if eff_app is not None:
            try:
                app_record = read_app(eff_catalog, eff_app)
            except Exception:
                app_record = None
        eff_exp = spec.experiment
        if eff_exp is None and app_record is not None:
            eff_exp = app_record.app.default_experiment
        eff_skip = spec.skip_existing if self.skip_existing is None else self.skip_existing

        # Open one parent coordinator run (run_kind="dag") for the sweep, pinning experiment/app lineage.
        dag_run_id = new_run_id()
        dag_broker = StubBroker(_own_experiment(eff_exp), physical_schemes=eff_catalog.stores.keys())
        dag_scope = RunScope(
            run_id=dag_run_id,
            org=spec.settings.org,
            domain=spec.settings.domain,
            env=spec.settings.env,
            actor=spec.settings.actor,
        )
        dag_lineage, dag_exp_grant = await _lineage(
            eff_catalog,
            eff_exp,
            None,
            eff_store,
            eff_root,
            dag_broker,
            dag_scope,
            app_record=app_record,
        )
        dag_data: dict[str, Any] = {
            "agent": "dag-coordinator",
            "backend": "dag",
            "run_kind": "dag",
            "spec": {
                "name": "dag-coordinator",
                "backend": "dag",
                "model": "dag",
                "setups": [s.name for s in spec.setups],
                "questions": [q.id for q in ordered_questions],
            },
            **dag_lineage,
        }
        dag_ctx = RunContext.open(
            org=spec.settings.org,
            domain=spec.settings.domain,
            env=spec.settings.env,
            actor=spec.settings.actor,
            broker=dag_broker,
            resolver=ProvcatResolver(eff_catalog),
            catalog=eff_catalog,
            runs_root=eff_root,
            mode=eff_mode,
            bundle_scheme=eff_bundle,
            store=eff_store,
            run_id=dag_run_id,
            data=dag_data,
        )
        if dag_exp_grant is not None:
            try:
                dag_ctx.broker.record(dag_ctx, dag_exp_grant, purpose="experiment")
            except BaseException as exc:  # pragma: no cover - broker deny on coordinator experiment
                dag_ctx.finish(exc)
                raise

        cells: list[SweepCellResult] = []
        by_setup_q: dict[tuple[str, str], SweepCellResult] = {}
        executed = 0
        skipped = 0
        completed = 0
        failed = 0
        skipped_dep = 0
        total_cost = 0.0
        coord_error: BaseException | None = None

        try:
            for setup in spec.setups:
                agent_id = f"{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/{setup.name}"
                for question in ordered_questions:
                    dep_inputs: list[InputSpec] = []
                    dep_allow: list[str] = []
                    dep_run_ids: list[str] = []
                    dep_error: str | None = None

                    for dep_id in question.depends_on:
                        upstream = by_setup_q.get((setup.name, dep_id))
                        if upstream is None or upstream.status != "completed" or upstream.run_id is None:
                            dep_error = f"upstream question {dep_id!r} did not complete"
                            break
                        dep_run_ids.append(upstream.run_id)
                        if upstream.pinned_bundle:
                            base, sep, qs = upstream.pinned_bundle.partition("?")
                            uri = f"{base.rstrip('/')}/output/response.txt{sep}{qs}"
                            dep_inputs.append(InputSpec(uri=uri, name=f"{dep_id}_response.txt"))
                            dep_allow.append(uri)
                        elif upstream.output_path and spec.settings.env == "dev":
                            uri = f"file://{upstream.output_path}"
                            dep_inputs.append(InputSpec(uri=uri, name=f"{dep_id}_response.txt"))
                            dep_allow.append(uri)
                        else:
                            dep_error = (
                                f"upstream question {dep_id!r} has no committed bundle URI for depends_on staging"
                            )
                            break

                    if dep_error is not None:
                        cell = SweepCellResult(
                            setup=setup.name,
                            model=setup.model,
                            question=question.id,
                            status="skipped_dependency",
                            run_id=None,
                            parent_run=dag_run_id,
                            depends_on_runs=tuple(dep_run_ids),
                            error=dep_error,
                        )
                        cells.append(cell)
                        by_setup_q[(setup.name, question.id)] = cell
                        skipped_dep += 1
                        if self.on_cell is not None:
                            self.on_cell(cell)
                        continue

                    all_inputs = [*question.inputs, *dep_inputs]
                    eff_settings = dict(setup.settings)
                    if question.mock_response is not None and setup.backend == "litellm" and not setup.tools:
                        eff_settings["mock_response"] = question.mock_response

                    agent_spec = AgentSpec(
                        name=setup.name,
                        backend=setup.backend,
                        model=setup.model,
                        prompt=question.prompt,
                        instructions=question.instructions if question.instructions is not None else setup.instructions,
                        inputs=all_inputs,
                        tools=list(setup.tools),
                        settings=eff_settings,
                        limits=dict(setup.limits),
                        stream=setup.stream,
                        output_schema=(
                            question.output_schema if question.output_schema is not None else setup.output_schema
                        ),
                    )

                    # Provenance-native cross-sweep gap-fill keyed on current pinned asset/input revisions.
                    reused: dict[str, Any] | None = None
                    if eff_skip and isinstance(eff_store, SqliteStore):
                        expected_inputs = tuple(
                            (inp.uri, f"/input/{input_name(inp.uri, inp.name)}") for inp in all_inputs
                        )
                        reused = _find_existing_cell_run(
                            eff_store,
                            agent_id=agent_id,
                            spec_hash=spec_sha256(agent_spec.to_dict()),
                            experiment=eff_exp,
                            app=eff_app,
                            mode=resolved_mode,
                            bundle_scheme=eff_bundle,
                            parent_run=None,
                            prompt=question.prompt,
                            expected_inputs=expected_inputs,
                            catalog=eff_catalog,
                            env=spec.settings.env,
                            agent_spec=agent_spec,
                        )

                    if reused is not None:
                        rid = reused["run_id"]
                        rfolder = (
                            _resolve_run_folder(eff_store, rid, eff_root, confine_to_root=explicit_root)
                            if isinstance(eff_store, SqliteStore)
                            else None
                        )
                        resp_path = _safe_response_path(rfolder)
                        c_usd = _run_cost_usd(eff_store, rid)
                        if c_usd is not None:
                            total_cost += c_usd
                        cell = SweepCellResult(
                            setup=setup.name,
                            model=setup.model,
                            question=question.id,
                            status="completed",
                            run_id=rid,
                            skipped=True,
                            parent_run=reused.get("parent_run"),
                            depends_on_runs=tuple(reused.get("depends_on_runs") or dep_run_ids),
                            pinned_bundle=reused.get("pinned_bundle"),
                            output_path=str(resp_path) if resp_path is not None else None,
                            cost_usd=c_usd,
                        )
                        cells.append(cell)
                        by_setup_q[(setup.name, question.id)] = cell
                        skipped += 1
                        completed += 1
                        if self.on_cell is not None:
                            self.on_cell(cell)
                        continue

                    allow_list = list(spec.settings.allow) + dep_allow
                    child_run_id = make_child_run_id(dag_run_id, setup.name, question.id)
                    outcome = await SingleRunExecutor(
                        agent_spec,
                        catalog=eff_catalog,
                        runs_root=eff_root,
                        org=spec.settings.org,
                        domain=spec.settings.domain,
                        env=spec.settings.env,
                        actor=spec.settings.actor,
                        mode=eff_mode,
                        bundle_scheme=eff_bundle,
                        store=eff_store,
                        policy=self.policy,
                        telemetry=spec.telemetry,
                        experiment=spec.experiment,
                        app=eff_app,
                        allow=allow_list,
                        parent_run=dag_run_id,
                        run_id=child_run_id,
                        depends_on_runs=dep_run_ids or None,
                    ).execute()
                    executed += 1
                    resp_path = _safe_response_path(outcome.folder)
                    c_usd = _run_cost_usd(eff_store, outcome.run_id)
                    if c_usd is not None:
                        total_cost += c_usd
                    cell = SweepCellResult(
                        setup=setup.name,
                        model=setup.model,
                        question=question.id,
                        status=outcome.status,
                        run_id=outcome.run_id,
                        skipped=False,
                        parent_run=dag_run_id,
                        depends_on_runs=tuple(dep_run_ids),
                        pinned_bundle=outcome.bundle.pinned,
                        output_path=str(resp_path) if resp_path is not None else None,
                        cost_usd=c_usd,
                        error=(
                            f"{outcome.error.__class__.__name__}: {outcome.error}"
                            if outcome.error is not None
                            else None
                        ),
                    )
                    cells.append(cell)
                    by_setup_q[(setup.name, question.id)] = cell
                    if outcome.status == "completed":
                        completed += 1
                    else:
                        failed += 1
                    if self.on_cell is not None:
                        self.on_cell(cell)
        except BaseException as exc:
            coord_error = exc
            raise
        finally:
            dag_ctx.finish(coord_error)

        return SweepResult(
            cells=tuple(cells),
            completed=completed,
            executed=executed,
            skipped=skipped,
            failed=failed,
            skipped_dependency=skipped_dep,
            total_cost_usd=round(total_cost, 8),
            dag_run_id=dag_run_id,
        )


class JudgeExecutor(RunExecutor):
    """Base executor for scoring candidate runs and writing ``provevi_assessments``."""

    def __init__(
        self,
        store: SqliteStore,  # Writable SQLite evidence store receiving assessments
        *,
        run_ids: list[str] | tuple[str, ...],  # Target leaf run IDs to evaluate
        metric_name: str,  # Assessment metric name
        rubric: str = "",  # Rubric description or prompt instructions
        catalog: Catalog | None = None,  # Optional catalog for catalog-first bundle reading
        runs_root: str | Path | None = None,  # Optional local runs root fallback
        actor: str = "judge@local",  # Actor recorded on assessments and judge runs
        scale_min: float = 0.0,  # Minimum score scale bound
        scale_max: float = 1.0,  # Maximum score scale bound
        max_response_bytes: int = 256 * 1024,  # Maximum bytes read from candidate response.txt
        on_assessment: Callable[[dict[str, Any]], None] | None = None,  # Optional per-assessment callback
    ) -> None:
        if not isinstance(metric_name, str) or not metric_name.strip():
            raise ProveviError("metric_name must be a non-empty string")
        self.store = store
        self.run_ids = tuple(run_ids)
        self.metric_name = metric_name
        self.rubric = rubric
        self.catalog = catalog
        self.runs_root = runs_root
        self.actor = actor
        self.scale_min = scale_min
        self.scale_max = scale_max
        self.max_response_bytes = max_response_bytes
        self.on_assessment = on_assessment

    def _load_candidate(self, rid: str, eff_catalog: Catalog | None) -> tuple[dict[str, Any], str]:
        """Load candidate row and response text catalog-first, rejecting DAG coordinators."""
        row = self.store.run(rid)
        if row is None:
            raise ProveviError(f"no run {rid!r} in evidence store")
        if row.get("run_kind") == "dag":
            raise ProveviError(f"run {rid!r} is a DAG coordinator run and cannot be judged directly")
        explicit_root = self.runs_root is not None
        eff_root = Path(self.runs_root) if self.runs_root is not None else default_runs_root()
        text = _read_candidate_response(
            self.store,
            rid,
            row,
            catalog=eff_catalog,
            runs_root=eff_root,
            explicit_root=explicit_root,
            max_response_bytes=self.max_response_bytes,
        )
        return row, text


class CodeJudge(JudgeExecutor):
    """Deterministic Python evaluator writing ``source='code'`` assessments without an agent run."""

    def __init__(
        self,
        store: SqliteStore,  # Writable SQLite evidence store receiving assessments
        *,
        evaluator: Callable[[str, dict[str, Any]], tuple[Any, str | None]],  # Callable returning (score, rationale)
        **kwargs: Any,  # Forwarded to JudgeExecutor.__init__
    ) -> None:
        super().__init__(store, **kwargs)
        self.evaluator = evaluator

    async def execute(self) -> list[dict[str, Any]]:  # Recorded assessment rows
        """Evaluate every candidate run with the deterministic Python callable."""
        recorded: list[dict[str, Any]] = []
        for rid in self.run_ids:
            row, response_text = self._load_candidate(rid, self.catalog)
            score_val, rationale = self.evaluator(response_text, row)
            meta: dict[str, Any] = {"scale_min": self.scale_min, "scale_max": self.scale_max}
            if self.rubric:
                meta["rubric"] = self.rubric
            asmt = self.store.record_assessment(
                target_kind="run",
                target_id=rid,
                name=self.metric_name,
                value=score_val,
                rationale=rationale,
                source="code",
                created_by=self.actor,
                metadata=meta,
            )
            recorded.append(asmt)
            if self.on_assessment is not None:
                self.on_assessment(asmt)
        return recorded


class RubricJudge(JudgeExecutor):
    """Single-LLM rubric judge running each evaluation through ``SingleRunExecutor``."""

    def __init__(
        self,
        store: SqliteStore,  # Writable SQLite evidence store receiving assessments
        *,
        judge_spec: AgentSpec,  # AgentSpec template used for each LLM judge run
        org: str | None = None,  # Optional organization override for judge runs
        domain: str | None = None,  # Optional domain override for judge runs
        env: str | None = None,  # Optional environment override for judge runs
        **kwargs: Any,  # Forwarded to JudgeExecutor.__init__
    ) -> None:
        super().__init__(store, **kwargs)
        self.judge_spec = judge_spec
        self.org = org
        self.domain = domain
        self.env = env

    async def execute(self) -> list[dict[str, Any]]:  # Recorded assessment rows with judge_run_id metadata
        """Run one immutable LLM judge agent per candidate run and record assessments."""
        from .sweep import _safe_response_path

        eff_catalog = self.catalog if self.catalog is not None else Catalog.open()
        eff_root = Path(self.runs_root) if self.runs_root is not None else default_runs_root()
        recorded: list[dict[str, Any]] = []
        for rid in self.run_ids:
            row, response_text = self._load_candidate(rid, eff_catalog)
            prompt_text = (
                f"{self.judge_spec.prompt}\n\n"
                f"Rubric: {self.rubric}\n\n"
                f"Candidate run {rid} output:\n{response_text}\n\n"
                'Respond as JSON: {"score": <number or bool>, "rationale": "<short reason>"}'
            )
            per_run_spec = AgentSpec(
                name=self.judge_spec.name,
                backend=self.judge_spec.backend,
                model=self.judge_spec.model,
                prompt=prompt_text,
                instructions=self.judge_spec.instructions,
                inputs=list(self.judge_spec.inputs),
                tools=list(self.judge_spec.tools),
                settings=dict(self.judge_spec.settings),
                limits=dict(self.judge_spec.limits),
                stream=False,
                output_schema=self.judge_spec.output_schema,
            )
            outcome = await SingleRunExecutor(
                per_run_spec,
                catalog=eff_catalog,
                runs_root=eff_root,
                org=self.org or row.get("org") or "default",
                domain=self.domain or row.get("domain") or "eval",
                env=self.env or row.get("env") or "dev",
                actor=self.actor,
                store=self.store,
                parent_run=rid,
            ).execute()
            if outcome.status != "completed":
                raise ProveviError(f"judge run {outcome.run_id} for {rid} failed: {outcome.error}")
            judge_resp = _safe_response_path(outcome.folder)
            raw_judge_text = judge_resp.read_text(encoding="utf-8", errors="replace") if judge_resp is not None else ""
            score_val, rationale = _parse_judge_score(raw_judge_text)
            asmt = self.store.record_assessment(
                target_kind="run",
                target_id=rid,
                name=self.metric_name,
                value=score_val,
                rationale=rationale,
                source="judge",
                created_by=self.judge_spec.model,
                metadata={
                    "judge_run_id": outcome.run_id,
                    "rubric": self.rubric,
                    "scale_min": self.scale_min,
                    "scale_max": self.scale_max,
                },
            )
            recorded.append(asmt)
            if self.on_assessment is not None:
                self.on_assessment(asmt)
        return recorded
