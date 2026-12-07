"""Multi-run cartesian evaluation sweeps, question DAGs and judge passes built on run_agent.

Every cell in a sweep executes as one immutable ``run_agent()`` run with full hash-chained
evidence. Questions may declare ``depends_on`` to stage an upstream question's sealed
``/output/response.txt`` via its pinned bundle URI and link ``parent_run``. When a
``SqliteStore`` is supplied and ``skip_existing=True``, already-completed matching cells
are reused without calling the model again.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from provcat import Catalog
from provevi import EvidenceStore, ProveviError, RunNotFound, SqliteStore, find_run, open_store, read_app
from provevi.sqlite import spec_sha256
from provevi.telemetry import load_yaml

from .context import default_runs_root
from .errors import RunFileError
from .runner import input_name, run_agent
from .spec import AgentSpec, InputSpec, RunSettings, _input, check_uri

__all__ = [
    "SweepCellResult",
    "SweepQuestion",
    "SweepResult",
    "SweepSetup",
    "SweepSpec",
    "run_judge_pass",
    "run_judge_pass_sync",
    "run_sweep",
    "run_sweep_sync",
    "topological_questions",
]

_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_SLUG_RE = re.compile(r"[^a-z0-9]+")


def _slug(text: str) -> str:
    """Turn a model identifier into a short safe setup suffix."""
    return _SLUG_RE.sub("-", text.lower()).strip("-")[:32] or "model"


@dataclass(frozen=True)
class SweepQuestion:
    """One question or prompt node in a sweep DAG."""

    id: str  # Unique question identifier within the sweep
    prompt: str  # User prompt template sent to the agent
    inputs: tuple[InputSpec, ...] = ()  # Catalog input URIs staged for this question
    depends_on: tuple[str, ...] = ()  # Upstream question IDs whose outputs are staged into this question
    instructions: str | None = None  # Optional system instructions override
    output_schema: dict[str, Any] | None = None  # Optional JSON Schema override
    mock_response: str | None = None  # Optional offline mock response for deterministic tests/demos

    def __post_init__(self) -> None:
        if not isinstance(self.id, str) or not _ID_RE.fullmatch(self.id):
            raise RunFileError(f"sweep question id {self.id!r} must match [A-Za-z0-9][A-Za-z0-9._-]{{0,63}}")
        if not isinstance(self.prompt, str) or not self.prompt.strip():
            raise RunFileError(f"sweep question {self.id!r} must have a non-empty prompt")
        if self.output_schema is not None and not isinstance(self.output_schema, dict):
            raise RunFileError(f"sweep question {self.id!r}: output_schema must be a mapping")


@dataclass(frozen=True)
class SweepSetup:
    """One agent configuration (backend, model, prompt instructions and settings) in a sweep."""

    name: str  # Agent class name recorded in provevi_agents
    backend: str  # "litellm" or "pydantic-ai"
    model: str  # Model identifier as understood by backend
    instructions: str = ""  # System instructions
    tools: tuple[str, ...] = ()  # Allowed tool names
    settings: dict[str, Any] = field(default_factory=dict)  # Non-secret model settings
    limits: dict[str, Any] = field(default_factory=dict)  # Execution limits
    stream: bool = False  # Whether to stream responses
    output_schema: dict[str, Any] | None = None  # Optional default JSON Schema for outputs

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not _ID_RE.fullmatch(self.name):
            raise RunFileError(f"sweep setup name {self.name!r} must match [A-Za-z0-9][A-Za-z0-9._-]{{0,63}}")
        # Validate via AgentSpec so credential-like settings are refused up front.
        try:
            AgentSpec(
                name=self.name,
                backend=self.backend,
                model=self.model,
                prompt="check",
                instructions=self.instructions,
                tools=list(self.tools),
                settings=dict(self.settings),
                limits=dict(self.limits),
                stream=self.stream,
                output_schema=self.output_schema,
            )
        except (TypeError, ValueError) as exc:
            raise RunFileError(f"sweep setup {self.name!r}: {exc}") from exc


def topological_questions(
    questions: tuple[SweepQuestion, ...] | list[SweepQuestion],  # Questions forming a DAG
) -> list[SweepQuestion]:  # Questions ordered so every dependency precedes its dependents
    """Validate and topologically sort sweep questions by ``depends_on``."""
    by_id: dict[str, SweepQuestion] = {}
    order_index: dict[str, int] = {}
    for idx, q in enumerate(questions):
        if q.id in by_id:
            raise RunFileError(f"sweep question id {q.id!r} is duplicated")
        by_id[q.id] = q
        order_index[q.id] = idx

    in_degree: dict[str, int] = {q.id: 0 for q in questions}
    dependents: dict[str, list[str]] = {q.id: [] for q in questions}
    for q in questions:
        for dep in q.depends_on:
            if dep == q.id:
                raise RunFileError(f"sweep question {q.id!r} cannot depend on itself")
            if dep not in by_id:
                raise RunFileError(f"sweep question {q.id!r} depends on unknown question {dep!r}")
            dependents[dep].append(q.id)
            in_degree[q.id] += 1

    ready = sorted([qid for qid, deg in in_degree.items() if deg == 0], key=lambda x: order_index[x])
    ordered: list[SweepQuestion] = []
    while ready:
        current = ready.pop(0)
        ordered.append(by_id[current])
        for nxt in dependents[current]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                ready.append(nxt)
                ready.sort(key=lambda x: order_index[x])

    if len(ordered) != len(questions):
        raise RunFileError("sweep questions contain a circular depends_on cycle")
    return ordered


def _parse_setup_entries(raw_setups: Any, top_models: list[str], where: str) -> tuple[SweepSetup, ...]:
    """Expand setups (with optional per-setup or top-level models list) into SweepSetup entries."""
    if not isinstance(raw_setups, list) or not raw_setups:
        raise RunFileError(f"{where}: setups must be a non-empty list")
    expanded: list[SweepSetup] = []
    seen_names: set[str] = set()
    for idx, raw in enumerate(raw_setups):
        if not isinstance(raw, dict):
            raise RunFileError(f"{where}: setups[{idx}] must be a mapping")
        allowed_keys = {
            "name",
            "backend",
            "model",
            "models",
            "instructions",
            "tools",
            "settings",
            "limits",
            "stream",
            "output_schema",
        }
        unknown = set(raw) - allowed_keys
        if unknown:
            raise RunFileError(f"{where}: setups[{idx}] has unknown keys {sorted(unknown)}")
        base_name = raw.get("name")
        backend = raw.get("backend")
        if not isinstance(base_name, str) or not base_name.strip():
            raise RunFileError(f"{where}: setups[{idx}] requires a string name")
        if not isinstance(backend, str) or not backend.strip():
            raise RunFileError(f"{where}: setups[{idx}] requires a string backend")

        if "models" in raw and "model" in raw:
            raise RunFileError(f"{where}: setups[{idx}] cannot set both model and models")
        if "models" in raw:
            models_raw = raw["models"]
            if not isinstance(models_raw, list) or not models_raw or not all(isinstance(m, str) for m in models_raw):
                raise RunFileError(f"{where}: setups[{idx}].models must be a non-empty list of strings")
            models = list(models_raw)
        elif "model" in raw:
            if not isinstance(raw["model"], str) or not raw["model"].strip():
                raise RunFileError(f"{where}: setups[{idx}].model must be a non-empty string")
            models = [raw["model"]]
        elif top_models:
            models = list(top_models)
        else:
            raise RunFileError(f"{where}: setups[{idx}] must specify model or models")

        tools_raw = raw.get("tools", [])
        if not isinstance(tools_raw, list) or not all(isinstance(t, str) for t in tools_raw):
            raise RunFileError(f"{where}: setups[{idx}].tools must be a list of strings")
        settings_raw = raw["settings"] if "settings" in raw and raw["settings"] is not None else {}
        limits_raw = raw["limits"] if "limits" in raw and raw["limits"] is not None else {}
        if not isinstance(settings_raw, dict) or not isinstance(limits_raw, dict):
            raise RunFileError(f"{where}: setups[{idx}] settings and limits must be mappings")
        stream_val = raw.get("stream", False)
        if not isinstance(stream_val, bool):
            raise RunFileError(f"{where}: setups[{idx}].stream must be true or false")

        for m in models:
            setup_name = base_name if len(models) == 1 else f"{base_name}-{_slug(m)}"
            if setup_name in seen_names:
                raise RunFileError(f"{where}: duplicate expanded setup name {setup_name!r}")
            seen_names.add(setup_name)
            expanded.append(
                SweepSetup(
                    name=setup_name,
                    backend=backend,
                    model=m,
                    instructions=str(raw.get("instructions") or ""),
                    tools=tuple(tools_raw),
                    settings=dict(settings_raw),
                    limits=dict(limits_raw),
                    stream=stream_val,
                    output_schema=raw.get("output_schema"),
                )
            )
    return tuple(expanded)


def _parse_question_entries(raw_questions: Any, where: str) -> tuple[SweepQuestion, ...]:
    """Parse and validate sweep question entries."""
    if not isinstance(raw_questions, list) or not raw_questions:
        raise RunFileError(f"{where}: questions must be a non-empty list")
    out: list[SweepQuestion] = []
    allowed_keys = {"id", "prompt", "inputs", "depends_on", "instructions", "output_schema", "mock_response"}
    for idx, raw in enumerate(raw_questions):
        if not isinstance(raw, dict):
            raise RunFileError(f"{where}: questions[{idx}] must be a mapping")
        unknown = set(raw) - allowed_keys
        if unknown:
            raise RunFileError(f"{where}: questions[{idx}] has unknown keys {sorted(unknown)}")
        raw_inputs = raw.get("inputs") or []
        if not isinstance(raw_inputs, list):
            raise RunFileError(f"{where}: questions[{idx}].inputs must be a list")
        try:
            parsed_inputs = tuple(_input(item) for item in raw_inputs)
        except (TypeError, ValueError) as exc:
            raise RunFileError(f"{where}: questions[{idx}].inputs: {exc}") from exc
        deps_raw = raw.get("depends_on") or []
        if not isinstance(deps_raw, list) or not all(isinstance(d, str) for d in deps_raw):
            raise RunFileError(f"{where}: questions[{idx}].depends_on must be a list of question IDs")
        out.append(
            SweepQuestion(
                id=str(raw.get("id") or ""),
                prompt=str(raw.get("prompt") or ""),
                inputs=parsed_inputs,
                depends_on=tuple(deps_raw),
                instructions=raw.get("instructions"),
                output_schema=raw.get("output_schema"),
                mock_response=raw.get("mock_response"),
            )
        )
    # Validate topological ordering immediately on parse.
    topological_questions(out)
    return tuple(out)


@dataclass(frozen=True)
class SweepSpec:
    """Declarative specification for a cartesian setups x models x questions DAG sweep."""

    settings: RunSettings  # Common run settings (org, domain, env, actor, mode, bundle_scheme, store)
    setups: tuple[SweepSetup, ...]  # Expanded agent setups to evaluate
    questions: tuple[SweepQuestion, ...]  # Question DAG nodes
    app: str | None = None  # Optional cataloged app:// URI
    experiment: str | None = None  # Optional experiment:// URI
    telemetry: dict[str, Any] | None = None  # Optional telemetry narrowing section
    skip_existing: bool = True  # Reuse matching completed runs from SqliteStore when True

    @classmethod
    def from_dict(
        cls,
        doc: Any,  # Parsed sweep YAML/JSON mapping
        *,
        where: str = "<dict>",  # Source label for error messages
    ) -> SweepSpec:  # Validated SweepSpec
        """Validate a parsed sweep document and expand setups x models x question DAG."""
        if not isinstance(doc, dict):
            raise RunFileError(f"{where}: a sweep file must be a mapping")
        allowed = {"run", "setups", "models", "questions", "app", "experiment", "telemetry", "skip_existing"}
        unknown = set(doc) - allowed
        if unknown:
            raise RunFileError(f"{where}: unknown sections {sorted(unknown)}")
        run_sec = doc.get("run") or {}
        if not isinstance(run_sec, dict):
            raise RunFileError(f"{where}: run must be a mapping")
        settings = RunSettings.from_dict(run_sec, where)
        top_models_raw = doc.get("models") or []
        if not isinstance(top_models_raw, list) or not all(isinstance(m, str) for m in top_models_raw):
            raise RunFileError(f"{where}: models must be a list of model strings")
        setups = _parse_setup_entries(doc.get("setups"), top_models_raw, where)
        questions = _parse_question_entries(doc.get("questions"), where)

        exp = doc.get("experiment")
        if exp is not None:
            if not isinstance(exp, str) or not exp.startswith("experiment://"):
                raise RunFileError(f"{where}: experiment must be an experiment:// URI")
            check_uri(exp, f"{where}: experiment")
        app = doc.get("app")
        if app is not None:
            if not isinstance(app, str) or not app.startswith("app://"):
                raise RunFileError(f"{where}: app must be an app:// URI")
            check_uri(app, f"{where}: app")
        tel = doc.get("telemetry")
        if tel is not None and not isinstance(tel, dict):
            raise RunFileError(f"{where}: telemetry must be a mapping")
        skip_existing = doc.get("skip_existing", True)
        if not isinstance(skip_existing, bool):
            raise RunFileError(f"{where}: skip_existing must be true or false")
        return cls(
            settings=settings,
            setups=setups,
            questions=questions,
            app=app,
            experiment=exp,
            telemetry=tel,
            skip_existing=skip_existing,
        )

    @classmethod
    def load(
        cls,
        path: str | Path,  # Path to a YAML sweep specification
    ) -> SweepSpec:  # Validated SweepSpec
        """Read and validate a YAML sweep file (refusing duplicate keys)."""
        p = Path(path)
        try:
            text = p.read_text(encoding="utf-8")
        except OSError as exc:
            raise RunFileError(f"cannot read sweep file {p}: {exc}") from exc
        try:
            doc = load_yaml(text)
        except Exception as exc:
            raise RunFileError(f"{p}: invalid YAML: {exc}") from exc
        return cls.from_dict(doc, where=str(p))


@dataclass(frozen=True)
class SweepCellResult:
    """Outcome of one (setup, question) cell inside a sweep."""

    setup: str  # Setup / agent name
    model: str  # Model identifier
    question: str  # Question ID
    status: str  # completed, failed, cancelled, skipped_dependency
    run_id: str | None  # Executed or reused run ID, or None if skipped_dependency
    skipped: bool = False  # True when an existing completed run was reused via gap-fill
    parent_run: str | None = None  # Primary upstream dependency run ID, if any
    pinned_bundle: str | None = None  # Committed bundle pin, if available
    output_path: str | None = None  # Local sealed response.txt path, if present
    cost_usd: float | None = None  # Estimated call cost for this cell, if known
    error: str | None = None  # Error reason on failure or dependency skip

    def to_dict(self) -> dict[str, Any]:  # JSON-safe summary dictionary for this cell
        """Serialize this cell result to a JSON-safe dictionary."""
        return {
            "setup": self.setup,
            "model": self.model,
            "question": self.question,
            "status": self.status,
            "run_id": self.run_id,
            "skipped": self.skipped,
            "parent_run": self.parent_run,
            "pinned_bundle": self.pinned_bundle,
            "cost_usd": self.cost_usd,
            "error": self.error,
        }


@dataclass(frozen=True)
class SweepResult:
    """Aggregated outcome of an entire multi-run sweep execution."""

    cells: tuple[SweepCellResult, ...]  # Ordered results for every (setup, question) cell
    completed: int  # Total completed cells (executed + gap-filled)
    executed: int  # Cells newly executed in this sweep
    skipped: int  # Existing completed cells reused via idempotent gap-fill
    failed: int  # Cells that failed or were cancelled
    skipped_dependency: int  # Cells skipped because an upstream depends_on question failed
    total_cost_usd: float  # Sum of known USD costs across cells

    def to_dict(self) -> dict[str, Any]:  # JSON-safe sweep summary and per-cell outcomes
        """Serialize the sweep summary and per-cell results to a JSON-safe dictionary."""
        return {
            "total_cells": len(self.cells),
            "completed": self.completed,
            "executed": self.executed,
            "skipped": self.skipped,
            "failed": self.failed,
            "skipped_dependency": self.skipped_dependency,
            "total_cost_usd": round(self.total_cost_usd, 8),
            "cells": [c.to_dict() for c in self.cells],
        }


def _find_existing_cell_run(
    store: SqliteStore,
    *,
    agent_id: str,
    spec_hash: str,
    experiment: str | None,
    app: str | None,
    mode: str,
    bundle_scheme: str | None,
    parent_run: str | None,
    prompt: str,
    expected_inputs: tuple[tuple[str, str], ...],
) -> dict[str, Any] | None:
    """Find an already-completed sealed matching run in store for provenance-native gap-fill."""
    exp_id = (
        experiment.split("?", 1)[0].removeprefix("experiment://").rstrip("/")
        if isinstance(experiment, str) and experiment
        else None
    )
    exp_pinned = experiment if isinstance(experiment, str) and "?" in experiment else None
    canon_app = app.split("?", 1)[0].rstrip("/") if isinstance(app, str) and app else None
    candidates = store.runs_of_agent(agent_id, version=spec_hash)
    for rid in reversed(candidates):
        row = store.run(rid)
        if row is None or row.get("status") != "completed":
            continue
        if row.get("experiment_id") != exp_id:
            continue
        if exp_pinned is not None and row.get("experiment_pin") != exp_pinned:
            continue
        if row.get("app_uri") != canon_app:
            continue
        if row.get("mode") != mode:
            continue
        if row.get("parent_run") != parent_run:
            continue
        if bundle_scheme:
            bundle_uri = str(row.get("bundle_uri") or "")
            if not row.get("pinned_bundle") or not bundle_uri.startswith(f"{bundle_scheme}://"):
                continue
        staged = tuple((inp["uri"], inp["agent_path"]) for inp in store.inputs(rid))
        if staged != expected_inputs:
            continue
        # Require a sealed, valid JSON object manifest in every mode (and complete=True in strict mode).
        rec = store.read_run(rid)
        raw_m = rec.manifest_bytes()
        if raw_m is None:
            continue
        try:
            manifest_doc = json.loads(raw_m)
        except (ValueError, TypeError):
            continue
        if not isinstance(manifest_doc, dict):
            continue
        if mode == "strict" and not manifest_doc.get("complete", False):
            continue
        matched_prompt = False
        for line in rec.lines():
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            if ev.get("type") == "run_created":
                spec_doc = (ev.get("data") or {}).get("spec") or {}
                matched_prompt = spec_doc.get("prompt") == prompt
                break
        if matched_prompt:
            return row
    return None


def _run_cost_usd(store: EvidenceStore | None, run_id: str) -> float | None:
    """Sum recorded cost_usd across model_called events for run_id when available."""
    if not isinstance(store, SqliteStore):
        return None
    rec = store.read_run(run_id)
    total = 0.0
    found = False
    for line in rec.lines():
        try:
            ev = json.loads(line)
        except ValueError:
            continue
        if ev.get("type") == "model_called":
            c = (ev.get("data") or {}).get("cost_usd")
            if isinstance(c, (int, float)) and not isinstance(c, bool):
                total += float(c)
                found = True
    return round(total, 8) if found else None


def _resolve_run_folder(store: SqliteStore, run_id: str, runs_root: Path, *, confine_to_root: bool) -> Path | None:
    """Locate a run's folder safely via find_run(ids_only=True), falling back to store.run_folder."""
    try:
        return find_run(run_id, runs_root, ids_only=True)
    except RunNotFound:
        pass
    folder = store.run_folder(run_id)
    if folder is None or folder.name != run_id or folder.is_symlink():
        return None
    resolved = folder.resolve()
    if confine_to_root and not resolved.is_relative_to(runs_root.resolve()):
        return None
    return resolved


def _safe_response_path(folder: Path | None) -> Path | None:
    """Return a validated non-symlink output/response.txt path inside folder, or None."""
    if folder is None or folder.is_symlink():
        return None
    out_dir = folder / "output"
    if out_dir.is_symlink() or not out_dir.is_dir():
        return None
    resp = out_dir / "response.txt"
    if resp.is_symlink() or not resp.is_file():
        return None
    resolved = resp.resolve()
    return (
        resolved if resolved.is_relative_to(out_dir.resolve()) and resolved.is_relative_to(folder.resolve()) else None
    )


async def run_sweep(
    spec: SweepSpec,  # Validated sweep specification
    *,
    catalog: Catalog | None = None,  # Catalog for staging inputs and committing bundles
    runs_root: str | Path | None = None,  # Root folder for per-run directories
    store: EvidenceStore | None = None,  # Evidence store (SqliteStore enables gap-fill)
    mode: str | None = None,  # Optional evidence mode override ("strict" or "lenient")
    bundle_scheme: str | None = None,  # Optional bundle scheme override
    policy: Any = None,  # Optional operator TelemetryPolicy or file path
    app: str | None = None,  # Optional app:// URI override
    skip_existing: bool | None = None,  # Override spec.skip_existing when not None
    on_cell: Callable[[SweepCellResult], None] | None = None,  # Optional callback after each cell
) -> SweepResult:  # Aggregated sweep outcome
    """Execute a cartesian setups x questions DAG sweep using immutable run_agent() runs."""
    ordered_questions = topological_questions(spec.questions)
    eff_catalog = catalog if catalog is not None else Catalog.open()
    eff_store = store if store is not None else (open_store(spec.settings.store) if spec.settings.store else None)
    explicit_root = runs_root is not None
    eff_root = Path(runs_root) if runs_root is not None else default_runs_root()
    eff_mode = mode
    resolved_mode = eff_mode if eff_mode is not None else ("lenient" if spec.settings.env == "dev" else "strict")
    eff_bundle = bundle_scheme if bundle_scheme is not None else spec.settings.bundle_scheme
    eff_app = app if app is not None else spec.app
    eff_exp = spec.experiment
    if eff_exp is None and eff_app is not None:
        try:
            eff_exp = read_app(eff_catalog, eff_app).app.default_experiment
        except Exception:
            eff_exp = None
    eff_skip = spec.skip_existing if skip_existing is None else skip_existing

    cells: list[SweepCellResult] = []
    by_setup_q: dict[tuple[str, str], SweepCellResult] = {}
    executed = 0
    skipped = 0
    completed = 0
    failed = 0
    skipped_dep = 0
    total_cost = 0.0

    for setup in spec.setups:
        agent_id = f"{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/{setup.name}"
        for question in ordered_questions:
            dep_inputs: list[InputSpec] = []
            dep_allow: list[str] = []
            parent_run_id: str | None = None
            dep_error: str | None = None

            for dep_id in question.depends_on:
                upstream = by_setup_q.get((setup.name, dep_id))
                if upstream is None or upstream.status != "completed" or upstream.run_id is None:
                    dep_error = f"upstream question {dep_id!r} did not complete"
                    break
                parent_run_id = upstream.run_id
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
                    dep_error = f"upstream question {dep_id!r} has no committed bundle URI for depends_on staging"
                    break

            if dep_error is not None:
                cell = SweepCellResult(
                    setup=setup.name,
                    model=setup.model,
                    question=question.id,
                    status="skipped_dependency",
                    run_id=None,
                    error=dep_error,
                )
                cells.append(cell)
                by_setup_q[(setup.name, question.id)] = cell
                skipped_dep += 1
                if on_cell is not None:
                    on_cell(cell)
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
                output_schema=question.output_schema if question.output_schema is not None else setup.output_schema,
            )

            # Provenance-native idempotent gap-fill against SqliteStore.
            reused: dict[str, Any] | None = None
            if eff_skip and isinstance(eff_store, SqliteStore):
                s_hash = spec_sha256(agent_spec.to_dict())
                expected_inputs = tuple((inp.uri, f"/input/{input_name(inp.uri, inp.name)}") for inp in all_inputs)
                reused = _find_existing_cell_run(
                    eff_store,
                    agent_id=agent_id,
                    spec_hash=s_hash,
                    experiment=eff_exp,
                    app=eff_app,
                    mode=resolved_mode,
                    bundle_scheme=eff_bundle,
                    parent_run=parent_run_id,
                    prompt=question.prompt,
                    expected_inputs=expected_inputs,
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
                    pinned_bundle=reused.get("pinned_bundle"),
                    output_path=str(resp_path) if resp_path is not None else None,
                    cost_usd=c_usd,
                )
                cells.append(cell)
                by_setup_q[(setup.name, question.id)] = cell
                skipped += 1
                completed += 1
                if on_cell is not None:
                    on_cell(cell)
                continue

            allow_list = list(spec.settings.allow) + dep_allow
            outcome = await run_agent(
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
                policy=policy,
                telemetry=spec.telemetry,
                experiment=spec.experiment,
                app=eff_app,
                allow=allow_list,
                parent_run=parent_run_id,
            )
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
                parent_run=parent_run_id,
                pinned_bundle=outcome.bundle.pinned,
                output_path=str(resp_path) if resp_path is not None else None,
                cost_usd=c_usd,
                error=f"{outcome.error.__class__.__name__}: {outcome.error}" if outcome.error is not None else None,
            )
            cells.append(cell)
            by_setup_q[(setup.name, question.id)] = cell
            if outcome.status == "completed":
                completed += 1
            else:
                failed += 1
            if on_cell is not None:
                on_cell(cell)

    return SweepResult(
        cells=tuple(cells),
        completed=completed,
        executed=executed,
        skipped=skipped,
        failed=failed,
        skipped_dependency=skipped_dep,
        total_cost_usd=round(total_cost, 8),
    )


def run_sweep_sync(
    spec: SweepSpec,  # Validated sweep specification
    **kwargs: Any,  # Forwarded to run_sweep()
) -> SweepResult:  # Aggregated sweep outcome
    """Synchronous wrapper around ``run_sweep()`` for CLI and scripting use."""
    return asyncio.run(run_sweep(spec, **kwargs))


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


async def run_judge_pass(
    store: SqliteStore,  # Writable SQLite evidence store receiving assessments
    *,
    run_ids: list[str] | tuple[str, ...],  # Target run IDs to evaluate
    metric_name: str,  # Rubric / assessment metric name
    rubric: str = "",  # Judge instructions / grading rubric
    evaluator: Callable[[str, dict[str, Any]], tuple[Any, str | None]] | None = None,  # Deterministic Python scorer
    judge_spec: AgentSpec | None = None,  # Optional LLM judge AgentSpec executed via run_agent()
    catalog: Catalog | None = None,  # Catalog passed to run_agent() when using judge_spec
    runs_root: str | Path | None = None,  # Runs root passed to run_agent() when using judge_spec
    org: str | None = None,  # Org override for judge runs (defaults to target run's org)
    domain: str | None = None,  # Domain override for judge runs (defaults to target run's domain)
    env: str | None = None,  # Env override for judge runs (defaults to target run's env)
    actor: str = "judge@local",  # Actor recorded on judge runs and assessments
    scale_min: float = 0.0,  # Lower bound of numeric score scale
    scale_max: float = 1.0,  # Upper bound of numeric score scale
    max_response_bytes: int = 256 * 1024,  # Maximum bytes read from each run's output/response.txt
    on_assessment: Callable[[dict[str, Any]], None] | None = None,  # Optional progress callback per recorded assessment
) -> list[dict[str, Any]]:  # Recorded provevi assessment rows
    """Score a batch of runs with a deterministic evaluator or an LLM judge run and write assessments."""
    if (evaluator is None) == (judge_spec is None):
        raise ProveviError("run_judge_pass requires exactly one of evaluator or judge_spec")
    if not isinstance(metric_name, str) or not metric_name.strip():
        raise ProveviError("metric_name must be a non-empty string")
    explicit_root = runs_root is not None
    eff_root = Path(runs_root) if runs_root is not None else default_runs_root()
    eff_catalog = catalog if catalog is not None else (Catalog.open() if judge_spec is not None else None)
    recorded: list[dict[str, Any]] = []

    for rid in run_ids:
        row = store.run(rid)
        if row is None:
            raise ProveviError(f"no run {rid!r} in evidence store")
        rfolder = _resolve_run_folder(store, rid, eff_root, confine_to_root=explicit_root)
        resp_file = _safe_response_path(rfolder)
        if resp_file is None:
            raise ProveviError(f"run {rid!r} has no readable output/response.txt")
        with resp_file.open("rb") as fh:
            response_text = fh.read(max_response_bytes).decode("utf-8", errors="replace")

        if evaluator is not None:
            score_val, rationale = evaluator(response_text, row)
            meta: dict[str, Any] = {"scale_min": scale_min, "scale_max": scale_max}
            if rubric:
                meta["rubric"] = rubric
            asmt = store.record_assessment(
                target_kind="run",
                target_id=rid,
                name=metric_name,
                value=score_val,
                rationale=rationale,
                source="code",
                created_by=actor,
                metadata=meta,
            )
            recorded.append(asmt)
            if on_assessment is not None:
                on_assessment(asmt)
            continue

        assert judge_spec is not None
        prompt_text = (
            f"{judge_spec.prompt}\n\n"
            f"Rubric: {rubric}\n\n"
            f"Candidate run {rid} output:\n{response_text}\n\n"
            'Respond as JSON: {"score": <number or bool>, "rationale": "<short reason>"}'
        )
        per_run_spec = AgentSpec(
            name=judge_spec.name,
            backend=judge_spec.backend,
            model=judge_spec.model,
            prompt=prompt_text,
            instructions=judge_spec.instructions,
            inputs=list(judge_spec.inputs),
            tools=list(judge_spec.tools),
            settings=dict(judge_spec.settings),
            limits=dict(judge_spec.limits),
            stream=False,
            output_schema=judge_spec.output_schema,
        )
        outcome = await run_agent(
            per_run_spec,
            catalog=eff_catalog,
            runs_root=eff_root,
            org=org or row.get("org") or "default",
            domain=domain or row.get("domain") or "eval",
            env=env or row.get("env") or "dev",
            actor=actor,
            store=store,
            parent_run=rid,
        )
        if outcome.status != "completed":
            raise ProveviError(f"judge run {outcome.run_id} for {rid} failed: {outcome.error}")
        judge_resp = _safe_response_path(outcome.folder)
        raw_judge_text = judge_resp.read_text(encoding="utf-8", errors="replace") if judge_resp is not None else ""
        score_val, rationale = _parse_judge_score(raw_judge_text)
        asmt = store.record_assessment(
            target_kind="run",
            target_id=rid,
            name=metric_name,
            value=score_val,
            rationale=rationale,
            source="judge",
            created_by=judge_spec.model,
            metadata={
                "judge_run_id": outcome.run_id,
                "rubric": rubric,
                "scale_min": scale_min,
                "scale_max": scale_max,
            },
        )
        recorded.append(asmt)
        if on_assessment is not None:
            on_assessment(asmt)
    return recorded


def run_judge_pass_sync(
    store: SqliteStore,  # Writable SQLite evidence store receiving assessments
    **kwargs: Any,  # Forwarded to run_judge_pass()
) -> list[dict[str, Any]]:  # Recorded provevi assessment rows
    """Synchronous wrapper around ``run_judge_pass()`` for CLI and scripting use."""
    return asyncio.run(run_judge_pass(store, **kwargs))
