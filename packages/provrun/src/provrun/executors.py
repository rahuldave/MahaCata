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
import math
import re
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from provcat import Catalog, NodeBlobCache, NotFound, ProvcatError, parse as parse_uri
from provevi import EvidenceStore, ProveviError, QueryableEvidenceStore, open_store, read_bundle_file
from provevi.sqlite import spec_sha256

from .access import ResourceBroker, RunScope, StubBroker
from .context import RunContext, bundle_scope_for, default_runs_root, evidence_mode, new_run_id
from .errors import RunSettingError
from .orchestrator import DagNodePlan, ExecutionPlan, Orchestrator, RuntimeConfig
from .resolve import ProvcatResolver
from .runner import (
    _RUN_ID,
    RunOutcome,
    _check_policy_surfaces,
    _lineage,
    _normalize_runtime_name,
    _own_experiment,
    _own_resource_uri,
    _resolve_project_and_app,
    _valid_session_id,
    input_name,
    run_agent,
    run_file,
    validate_app_runtime,
)
from .secrets import SecretsManager
from .spec import AgentSpec, InputSpec, RunFile
from .telemetry import Telemetry, load_policy

__all__ = [
    "AgenticJudge",
    "CodeJudge",
    "DagRunExecutor",
    "EloJudge",
    "JudgeExecutor",
    "ReferenceJudge",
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
    store: QueryableEvidenceStore,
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
        store: EvidenceStore | None = None,  # Evidence store (QueryableEvidenceStore enables gap-fill)
        mode: str | None = None,  # Optional evidence mode override ("strict" or "lenient")
        bundle_scheme: str | None = None,  # Optional bundle scheme override
        policy: Any = None,  # Optional operator TelemetryPolicy or file path
        app: str | None = None,  # Optional legacy or 5-segment app:// URI override
        project: str | None = None,  # Optional project:// URI override
        profile_pin: str | None = None,  # Optional resolved profile:// pin recorded on sweep runs
        skip_existing: bool | None = None,  # Override spec.skip_existing when not None
        max_parallel: int = 1,  # Maximum concurrent cells per topological wavefront (>= 1)
        stage_all_outputs: bool = False,  # When True, stage every upstream /output/ file beyond response.txt
        on_cell: Callable[[Any], None] | None = None,  # Optional callback after each cell
        secrets_manager: SecretsManager | None = None,  # Optional SecretsManager for leasing model/MCP credentials
        surface: str | None = None,  # Optional app access surface label (for example react_app, api or cli)
        external_facing: bool = False,  # Whether this sweep invocation is exposed to external callers
        orchestrator: Orchestrator | None = None,  # Optional Orchestrator scheduling each wavefront cell via submit()
        runtime_config: RuntimeConfig | None = None,  # Optional RuntimeConfig attached to cell ExecutionPlans
        runtime: str | None = None,  # Optional runtime label recorded on cell runs and matched by gap-fill
        code_pin: str | None = None,  # Optional pinned code+pkg:// URI recorded on cell runs and matched by gap-fill
        image_digest: str | None = None,  # Optional OCI image digest recorded on cell runs and matched by gap-fill
        code_dir: str | Path | None = None,  # Optional local code package directory for dev workflow runs
        session_id: str | None = None,  # Optional session ID linking coordinator and cell runs
        allow_http_loopback: bool = False,  # Permit http:// loopback MCP servers in BrokerGateway
        node_cache: str | Path | None = None,  # Optional NodeBlobCache root forwarded to orchestrated cell payloads
        tool_registry: Any = None,  # Optional ToolRegistry passed to PydanticAIBackend for tool-using setups
        tools_dir: str | Path | None = None,  # Optional tools folder forwarded to orchestrated cell payloads
        resolved_image: Any = None,  # Optional single host-verified ResolvedImageContext for container setups
        resolved_images: Mapping[str, Any] | None = None,  # Optional per-setup ResolvedImageContext map
    ) -> None:
        if max_parallel < 1:
            raise RunSettingError(f"max_parallel must be >= 1; got {max_parallel!r}")
        if surface is not None:
            if not isinstance(surface, str) or not surface.strip():
                raise RunSettingError("surface must be a non-empty string")
            surface = surface.strip()
        if session_id is not None:
            if not _valid_session_id(session_id):
                raise RunSettingError(f"session_id {session_id!r} must match [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}}")
            session_id = session_id.strip()
        if code_pin is not None:
            if not isinstance(code_pin, str) or not code_pin.strip():
                raise RunSettingError("code_pin must be a non-empty string")
            code_pin = code_pin.strip()
        if image_digest is not None:
            if not isinstance(image_digest, str) or not image_digest.strip():
                raise RunSettingError("image_digest must be a non-empty string")
            image_digest = image_digest.strip()
        if not isinstance(allow_http_loopback, bool):
            raise RunSettingError(f"allow_http_loopback must be a bool; got {type(allow_http_loopback).__name__}")
        if orchestrator is not None and not isinstance(orchestrator, Orchestrator):
            raise RunSettingError(f"orchestrator must be an Orchestrator; got {type(orchestrator).__name__}")
        if runtime_config is not None and not isinstance(runtime_config, RuntimeConfig):
            raise RunSettingError(f"runtime_config must be a RuntimeConfig; got {type(runtime_config).__name__}")
        norm_runtime = _normalize_runtime_name(runtime)
        self.spec = spec
        self.catalog = catalog
        self.runs_root = runs_root
        self.store = store
        self.mode = mode
        self.bundle_scheme = bundle_scheme
        self.policy = policy
        self.app = app
        self.project = project
        self.profile_pin = profile_pin
        self.skip_existing = skip_existing
        self.max_parallel = max_parallel
        self.stage_all_outputs = stage_all_outputs
        self.on_cell = on_cell
        self.secrets_manager = secrets_manager
        self.surface = surface
        self.external_facing = external_facing
        self.orchestrator = orchestrator
        self.runtime_config = runtime_config
        self.runtime = norm_runtime
        self.code_pin = code_pin
        self.image_digest = image_digest
        self.code_dir = code_dir
        self.session_id = session_id
        self.allow_http_loopback = allow_http_loopback
        self.node_cache = node_cache
        self.tool_registry = tool_registry
        self.tools_dir = str(Path(tools_dir).expanduser().resolve()) if tools_dir is not None else None
        self.resolved_image = resolved_image
        self.resolved_images: dict[str, Any] = dict(resolved_images) if resolved_images is not None else {}

    async def execute(self) -> Any:  # SweepResult with coordinator dag_run_id and per-cell results
        """Open a DAG coordinator run, execute topological wavefront cells as child runs, and seal the coordinator."""
        from .sweep import (
            SweepCellResult,
            SweepResult,
            _find_existing_cell_run,
            _parse_dep_ref,
            _resolve_run_folder,
            _run_cost_usd,
            _safe_response_path,
            topological_questions,
            wavefront_questions,
        )

        spec = self.spec
        ordered_questions = topological_questions(spec.questions)
        waves = wavefront_questions(spec.questions)
        eff_catalog = self.catalog if self.catalog is not None else Catalog.open()
        eff_store = (
            self.store if self.store is not None else (open_store(spec.settings.store) if spec.settings.store else None)
        )
        explicit_root = self.runs_root is not None
        eff_root = Path(self.runs_root) if self.runs_root is not None else default_runs_root()
        eff_mode = self.mode
        resolved_mode = evidence_mode(spec.settings.env, eff_mode)
        eff_bundle = self.bundle_scheme if self.bundle_scheme is not None else spec.settings.bundle_scheme
        raw_project = self.project or getattr(spec, "project", None)
        raw_app = self.app or spec.app
        eff_profile_pin = self.profile_pin or spec.settings.profile_pin
        project_record = None
        app_record = None
        app_instance_uri: str | None = None
        if raw_project is not None or raw_app is not None:
            project_record, app_record, app_instance_uri = _resolve_project_and_app(eff_catalog, raw_project, raw_app)
        if app_record is not None:
            eff_profile_pin = validate_app_runtime(
                app_record,
                env=spec.settings.env,
                mode=eff_mode,
                experiment=spec.experiment,
                project_default_experiment=(
                    project_record.project.default_experiment if project_record is not None else None
                ),
                profile_pin=eff_profile_pin,
                surface=self.surface,
            )
        compiled_profile = None
        if eff_profile_pin is not None:
            from provevi import compile_profile_policy, read_profile_chain

            try:
                compiled_profile = compile_profile_policy(
                    read_profile_chain(eff_catalog, eff_profile_pin), profile_pin=eff_profile_pin
                )
                _check_policy_surfaces([compiled_profile], self.surface, external_facing=self.external_facing)
                if raw_project is not None or (
                    project_record is not None and project_record.uri.startswith("project://")
                ):
                    compiled_profile.check_uri_scheme("project")
                if raw_app is not None:
                    compiled_profile.check_uri_scheme("app")
            except (ProveviError, ProvcatError, OSError) as exc:
                raise RunSettingError(str(exc)) from exc
        rc_rt = (
            self.runtime_config.topology
            if self.runtime_config is not None and self.runtime_config.topology == "single_container"
            else None
        )
        raw_rc_image = self.runtime_config.image if self.runtime_config is not None else None
        eff_image_digest = self.image_digest
        if eff_image_digest is None and raw_rc_image is not None and not raw_rc_image.startswith("image://"):
            from .docker_orchestrator import extract_image_digest

            eff_image_digest = extract_image_digest(raw_rc_image) or raw_rc_image
        eff_exp = spec.experiment
        if eff_exp is None and app_record is not None and app_record.app.default_experiment is not None:
            eff_exp = app_record.app.default_experiment
        if eff_exp is None and project_record is not None:
            eff_exp = project_record.project.default_experiment
        if eff_exp is None and project_record is not None:
            raise RunSettingError(
                f"project {project_record.uri} has no default_experiment; "
                "pass experiment or configure default_experiment on the project or app"
            )
        if eff_exp is None and eff_catalog.resolver.handles("experiment"):
            default_proj_uri = f"project://{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/default"
            default_exp_uri = (
                f"experiment://{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/default/default"
            )
            from provevi import read_project as _read_proj

            try:
                default_proj_rec = _read_proj(eff_catalog, default_proj_uri)
            except (ProveviError, ProvcatError):
                default_proj_rec = None
            if default_proj_rec is not None:
                project_record = default_proj_rec
                eff_exp = default_proj_rec.project.default_experiment or default_exp_uri
            else:
                eff_exp = default_exp_uri
        eff_skip = spec.skip_existing if self.skip_existing is None else self.skip_existing

        # Open one parent coordinator run (run_kind="dag") for the sweep, pinning experiment/project lineage.
        dag_tel = Telemetry.prepare(load_policy(self.policy), spec.telemetry, resolved_mode)
        dag_run_id = new_run_id()
        dag_allow = (
            _own_experiment(eff_exp)
            + _own_resource_uri(eff_profile_pin)
            + _own_resource_uri(raw_project)
            + _own_resource_uri(raw_app)
        )
        if compiled_profile is not None or self.secrets_manager is not None:
            dag_broker: Any = ResourceBroker(
                dag_allow,
                physical_schemes=eff_catalog.stores.keys(),
                profile=compiled_profile,
                secrets_manager=self.secrets_manager,
            )
        else:
            dag_broker = StubBroker(dag_allow, physical_schemes=eff_catalog.stores.keys())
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
            project_record=project_record,
            app_record=app_record,
            app_instance_uri=app_instance_uri,
            profile_pin=eff_profile_pin,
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
            "telemetry": dag_tel.record(),
            **dag_lineage,
        }
        if self.surface is not None:
            dag_data["surface"] = self.surface
        if self.session_id is not None:
            dag_data["session_id"] = self.session_id
        if compiled_profile is not None and compiled_profile.profile_sha256 is not None:
            dag_data["profile_sha256"] = compiled_profile.profile_sha256
        dag_b_domain, dag_b_env, dag_b_project, dag_b_experiment = bundle_scope_for(
            dag_lineage.get("experiment"),
            dag_lineage.get("project"),
            org=spec.settings.org,
            domain=spec.settings.domain,
            env=spec.settings.env,
        )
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
            project_name=dag_b_project,
            experiment_name=dag_b_experiment,
            bundle_domain=dag_b_domain,
            bundle_env=dag_b_env,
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
            from .models import ModelResolver

            mres = ModelResolver()
            resolved_setups: list[dict[str, Any]] = []
            for setup in spec.setups:
                resolved_agent = None
                if setup.agent:
                    resolved_agent = mres.resolve_agent(
                        eff_catalog,
                        setup.agent,
                        env=spec.settings.env,
                        mode=resolved_mode,
                        validate_model=not bool(setup.model),
                    )
                eff_model = setup.model or (resolved_agent.model if resolved_agent is not None else "")
                eff_backend = setup.backend
                if not eff_backend:
                    if eff_model.startswith("model://"):
                        rm = mres.resolve_model(eff_catalog, eff_model, env=spec.settings.env, mode=resolved_mode)
                        eff_backend = rm.backend if rm is not None else "litellm"
                    else:
                        eff_backend = "litellm"
                eff_setup_instructions = (
                    setup.instructions
                    if setup.instructions
                    else (resolved_agent.system_prompt or "" if resolved_agent is not None else "")
                )
                eff_tools = (
                    list(setup.tools)
                    if setup.tools
                    else (list(resolved_agent.tools) if resolved_agent is not None else [])
                )
                eff_skills = (
                    list(setup.skills)
                    if setup.skills
                    else (list(resolved_agent.skills) if resolved_agent is not None else [])
                )
                eff_mcp_servers = (
                    list(setup.mcp_servers)
                    if setup.mcp_servers
                    else (list(resolved_agent.mcp_servers) if resolved_agent is not None else [])
                )
                eff_provcat_ro_prefixes = (
                    list(setup.provcat_ro_prefixes)
                    if setup.provcat_ro_prefixes
                    else (list(resolved_agent.provcat_ro_prefixes) if resolved_agent is not None else [])
                )
                eff_llm_models = (
                    list(setup.llm_models)
                    if setup.llm_models
                    else (list(resolved_agent.llm_models) if resolved_agent is not None else [])
                )
                eff_tool_mode = (
                    setup.tool_mode
                    if setup.tool_mode != "direct"
                    else (resolved_agent.tool_mode if resolved_agent is not None else "direct")
                )
                eff_code_runtime_image = setup.code_runtime_image or (
                    resolved_agent.code_runtime_image if resolved_agent is not None else None
                )
                eff_code_pkg_uri = setup.code_pkg_uri or (
                    resolved_agent.code_pkg_uri if resolved_agent is not None else None
                )
                eff_rlm_default_model = setup.rlm_default_model or (
                    resolved_agent.rlm_default_model if resolved_agent is not None else None
                )
                eff_direct_mcp_tools = (
                    list(setup.direct_mcp_tools)
                    if setup.direct_mcp_tools
                    else (list(resolved_agent.direct_mcp_tools) if resolved_agent is not None else [])
                )
                eff_otel_ingest = bool(setup.otel_ingest)
                from .runner import _normalize_runtime_name, _parse_settings_runtime

                norm_settings_rt = _parse_settings_runtime(setup.settings) if isinstance(setup.settings, dict) else None
                raw_explicit_rt = setup.runtime or self.runtime
                explicit_rt = _normalize_runtime_name(raw_explicit_rt) if raw_explicit_rt is not None else None
                if explicit_rt is not None and norm_settings_rt is not None and explicit_rt != norm_settings_rt:
                    raise RunSettingError(
                        f"setup {setup.name!r}: explicit runtime {explicit_rt!r} conflicts with "
                        f"settings['runtime'] {norm_settings_rt!r}"
                    )
                eff_setup_runtime = explicit_rt or norm_settings_rt or rc_rt
                eff_limits = {**(resolved_agent.limits if resolved_agent is not None else {}), **setup.limits}
                eff_output_schema = (
                    setup.output_schema
                    if setup.output_schema is not None
                    else (resolved_agent.output_schema if resolved_agent is not None else None)
                )
                agent_id = f"{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/{setup.name}"
                resolved_setups.append(
                    {
                        "setup": setup,
                        "resolved_agent": resolved_agent,
                        "eff_model": eff_model,
                        "eff_backend": eff_backend,
                        "eff_setup_instructions": eff_setup_instructions,
                        "eff_tools": eff_tools,
                        "eff_skills": eff_skills,
                        "eff_mcp_servers": eff_mcp_servers,
                        "eff_provcat_ro_prefixes": eff_provcat_ro_prefixes,
                        "eff_llm_models": eff_llm_models,
                        "eff_tool_mode": eff_tool_mode,
                        "eff_code_runtime_image": eff_code_runtime_image,
                        "eff_code_pkg_uri": eff_code_pkg_uri,
                        "eff_rlm_default_model": eff_rlm_default_model,
                        "eff_direct_mcp_tools": eff_direct_mcp_tools,
                        "eff_otel_ingest": eff_otel_ingest,
                        "eff_setup_runtime": eff_setup_runtime,
                        "eff_limits": eff_limits,
                        "eff_output_schema": eff_output_schema,
                        "agent_id": agent_id,
                    }
                )

            def _local_output_relpaths(out_path_str: str | None) -> list[str]:
                """Return sorted relative file paths under local upstream output/ folder."""
                if not out_path_str:
                    return []
                out_dir = Path(out_path_str).parent
                if not out_dir.is_dir():
                    return []
                rels: list[str] = []
                for p in sorted(out_dir.rglob("*")):
                    if p.is_file() and not p.is_symlink():
                        rels.append(p.relative_to(out_dir).as_posix())
                return rels

            def _pinned_output_relpaths(
                base_uri: str, selector: Any, local_out_path: str | None
            ) -> list[tuple[str, ...]]:
                """List all output relative segment tuples from a pinned catalog bundle."""
                root_uri = parse_uri(base_uri).child("output")
                found: list[tuple[str, ...]] = []

                def _walk(cur_uri: Any, rel_parts: tuple[str, ...]) -> None:
                    """Recursively enumerate catalog entries under output/ using percent-encoded Uri.child()."""
                    target = str(cur_uri.with_selector(selector)) if selector is not None else str(cur_uri)
                    entries = eff_catalog.list(target)
                    for entry in entries:
                        name = entry.uri.segments[-1] if entry.uri.segments else ""
                        if not name:
                            continue
                        next_parts = (*rel_parts, name)
                        if entry.kind == "folder":
                            _walk(cur_uri.child(name), next_parts)
                        else:
                            found.append(next_parts)

                try:
                    _walk(root_uri, ())
                except NotFound:
                    return [tuple(p.split("/")) for p in _local_output_relpaths(local_out_path)]
                return sorted(set(found))

            def _unique_staged_name(candidate: str, used: set[str], seed: str) -> str:
                """Return a collision-free single-segment staged input name."""
                safe = candidate.replace("/", "__").replace("\\", "__")
                if safe not in used:
                    used.add(safe)
                    return safe
                digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:8]
                stem, dot, ext = safe.rpartition(".")
                unique = f"{stem}_{digest}.{ext}" if dot and stem else f"{safe}_{digest}"
                counter = 1
                while unique in used:  # pragma: no cover - hash collision guard
                    unique = f"{safe}_{digest}_{counter}"
                    counter += 1
                used.add(unique)
                return unique

            async def _execute_cell(sctx: dict[str, Any], question: Any) -> tuple[Any, int, int, int, int, int, float]:
                """Execute or reuse one (setup, question) cell after its wavefront dependencies complete."""
                setup = sctx["setup"]
                resolved_agent = sctx["resolved_agent"]
                eff_model = sctx["eff_model"]
                eff_backend = sctx["eff_backend"]
                eff_setup_instructions = sctx["eff_setup_instructions"]
                eff_tools = sctx["eff_tools"]
                eff_skills = sctx["eff_skills"]
                eff_limits = sctx["eff_limits"]
                eff_output_schema = sctx["eff_output_schema"]
                agent_id = sctx["agent_id"]

                dep_inputs: list[InputSpec] = []
                dep_allow: list[str] = []
                dep_run_ids: list[str] = []
                dep_error: str | None = None
                used_names: set[str] = {input_name(inp.uri, inp.name) for inp in question.inputs}

                for dep_raw in question.depends_on:
                    dep_setup_opt, dep_qid = _parse_dep_ref(dep_raw)
                    dep_setup = dep_setup_opt if dep_setup_opt is not None else setup.name
                    dep_label = f"{dep_setup}_{dep_qid}" if dep_setup_opt is not None else dep_qid
                    upstream = by_setup_q.get((dep_setup, dep_qid))
                    if upstream is None or upstream.status != "completed" or upstream.run_id is None:
                        dep_error = f"upstream question {dep_raw!r} did not complete"
                        break
                    dep_run_ids.append(upstream.run_id)
                    if upstream.pinned_bundle:
                        parsed_pin = parse_uri(upstream.pinned_bundle)
                        base = str(parsed_pin.without_selector())
                        if eff_bundle and upstream.run_id and not base.startswith(f"{eff_bundle}://"):
                            logical_base = (
                                f"{eff_bundle}://{spec.settings.org}/{dag_b_domain}"
                                f"/{dag_b_env}/{dag_b_project}/{dag_b_experiment}/{upstream.run_id}"
                            )
                            logical_pin = eff_catalog.fs(register=False)._to_logical_pin(
                                parse_uri(logical_base), parsed_pin
                            )
                            parsed_pin = parse_uri(logical_pin)
                            base = str(parsed_pin.without_selector())
                        output_root = parse_uri(base).child("output")

                        def _pinned_child_uri(parts: tuple[str, ...]) -> str:
                            """Build a properly percent-encoded pinned child URI under output/."""
                            u = output_root
                            for seg in parts:
                                u = u.child(seg)
                            return (
                                str(u.with_selector(parsed_pin.selector)) if parsed_pin.selector is not None else str(u)
                            )

                        if self.stage_all_outputs:
                            try:
                                rel_tuples = _pinned_output_relpaths(base, parsed_pin.selector, upstream.output_path)
                            except ProvcatError as exc:
                                dep_error = f"failed to list pinned outputs for upstream question {dep_raw!r}: {exc}"
                                break
                            if ("response.txt",) in rel_tuples:
                                uri = _pinned_child_uri(("response.txt",))
                                st_name = _unique_staged_name(
                                    f"{dep_label}_response.txt", used_names, f"{dep_setup}:{dep_qid}:response.txt"
                                )
                                dep_inputs.append(InputSpec(uri=uri, name=st_name))
                                dep_allow.append(uri)
                            for parts in rel_tuples:
                                if parts == ("response.txt",):
                                    continue
                                rel_str = "/".join(parts)
                                extra_uri = _pinned_child_uri(parts)
                                st_name = _unique_staged_name(
                                    f"{dep_label}__{rel_str}", used_names, f"{dep_setup}:{dep_qid}:{rel_str}"
                                )
                                dep_inputs.append(InputSpec(uri=extra_uri, name=st_name))
                                dep_allow.append(extra_uri)
                        else:
                            uri = _pinned_child_uri(("response.txt",))
                            st_name = _unique_staged_name(
                                f"{dep_label}_response.txt", used_names, f"{dep_setup}:{dep_qid}:response.txt"
                            )
                            dep_inputs.append(InputSpec(uri=uri, name=st_name))
                            dep_allow.append(uri)
                    elif upstream.output_path and spec.settings.env == "dev":
                        out_path = Path(upstream.output_path)
                        if not self.stage_all_outputs or out_path.is_file():
                            uri = out_path.as_uri()
                            st_name = _unique_staged_name(
                                f"{dep_label}_response.txt", used_names, f"{dep_setup}:{dep_qid}:response.txt"
                            )
                            dep_inputs.append(InputSpec(uri=uri, name=st_name))
                            dep_allow.append(uri)
                        if self.stage_all_outputs:
                            out_dir = out_path.parent
                            for rel in _local_output_relpaths(upstream.output_path):
                                if rel == "response.txt":
                                    continue
                                extra_uri = (out_dir / rel).as_uri()
                                st_name = _unique_staged_name(
                                    f"{dep_label}__{rel}", used_names, f"{dep_setup}:{dep_qid}:{rel}"
                                )
                                dep_inputs.append(InputSpec(uri=extra_uri, name=st_name))
                                dep_allow.append(extra_uri)
                    else:
                        dep_error = f"upstream question {dep_raw!r} has no committed bundle URI for depends_on staging"
                        break

                if dep_error is not None:
                    cell = SweepCellResult(
                        setup=setup.name,
                        model=eff_model,
                        question=question.id,
                        status="skipped_dependency",
                        run_id=None,
                        parent_run=dag_run_id,
                        depends_on_runs=tuple(dep_run_ids),
                        error=dep_error,
                    )
                    return cell, 0, 0, 0, 0, 1, 0.0

                eff_mcp_servers = sctx["eff_mcp_servers"]
                eff_provcat_ro_prefixes = sctx["eff_provcat_ro_prefixes"]
                eff_llm_models = sctx["eff_llm_models"]
                eff_tool_mode = sctx["eff_tool_mode"]
                eff_code_runtime_image = sctx["eff_code_runtime_image"]
                eff_code_pkg_uri = sctx["eff_code_pkg_uri"]
                eff_rlm_default_model = sctx["eff_rlm_default_model"]
                eff_direct_mcp_tools = sctx["eff_direct_mcp_tools"]
                eff_otel_ingest = sctx["eff_otel_ingest"]
                cell_runtime = sctx["eff_setup_runtime"]
                all_inputs = [*question.inputs, *dep_inputs]
                eff_settings = dict(setup.settings)
                from .backends import backend_supports, load_backend

                if (eff_tool_mode != "direct" or eff_rlm_default_model is not None) and (
                    question.mock_response is not None or eff_settings.get("mock_response") is not None
                ):
                    raise RunSettingError(
                        f"setup {setup.name!r}: mock_response is forbidden when "
                        "tool_mode != 'direct' or rlm_default_model is set"
                    )

                if (
                    question.mock_response is not None
                    and backend_supports(eff_backend, "supports_offline_mock")
                    and eff_tool_mode == "direct"
                    and eff_rlm_default_model is None
                    and not eff_tools
                    and not eff_mcp_servers
                    and not eff_provcat_ro_prefixes
                    and not eff_llm_models
                ):
                    eff_settings["mock_response"] = question.mock_response

                agent_spec = AgentSpec(
                    name=setup.name,
                    backend=eff_backend,
                    model=eff_model,
                    prompt=question.prompt,
                    instructions=(
                        question.instructions if question.instructions is not None else eff_setup_instructions
                    ),
                    inputs=all_inputs,
                    skills=eff_skills,
                    tools=eff_tools,
                    mcp_servers=eff_mcp_servers,
                    provcat_ro_prefixes=eff_provcat_ro_prefixes,
                    llm_models=eff_llm_models,
                    otel_ingest=eff_otel_ingest,
                    workspace_uri=setup.workspace_uri,
                    workspace_mode=setup.workspace_mode,
                    workspace_export_patch=setup.workspace_export_patch,
                    tool_mode=eff_tool_mode,
                    code_runtime_image=eff_code_runtime_image,
                    code_pkg_uri=eff_code_pkg_uri,
                    rlm_default_model=eff_rlm_default_model,
                    direct_mcp_tools=eff_direct_mcp_tools,
                    settings=eff_settings,
                    limits=eff_limits,
                    stream=setup.stream,
                    output_schema=(question.output_schema if question.output_schema is not None else eff_output_schema),
                )

                cell_resolved_image = self.resolved_images.get(setup.name)
                if cell_resolved_image is None and cell_runtime == "single_container":
                    cell_resolved_image = self.resolved_image
                if cell_resolved_image is not None:
                    cell_image_digest = getattr(cell_resolved_image, "image_digest", "") or None
                elif cell_runtime == "single_container":
                    cell_image_digest = eff_image_digest
                elif not self.resolved_images and self.resolved_image is None:
                    cell_image_digest = self.image_digest
                else:
                    cell_image_digest = None
                cell_image_uri = (
                    (cell_resolved_image.image_pinned_uri or cell_resolved_image.image_uri or None)
                    if cell_resolved_image is not None
                    else None
                )
                cell_image_yaml_sha = (
                    (cell_resolved_image.image_yaml_sha256 or None) if cell_resolved_image is not None else None
                )
                cell_image_id = (
                    (cell_resolved_image.image_id or None)
                    if cell_resolved_image is not None
                    and getattr(cell_resolved_image, "image_source_kind", "") == "local_daemon"
                    else None
                )

                # Provenance-native cross-sweep gap-fill keyed on current pinned asset/input/skill revisions.
                reused: dict[str, Any] | None = None
                if eff_skip and isinstance(eff_store, QueryableEvidenceStore):
                    expected_inputs = tuple(
                        [
                            *((inp.uri, f"/input/{input_name(inp.uri, inp.name)}") for inp in all_inputs),
                            *((sk, f"/skills/{input_name(sk, None)}") for sk in eff_skills),
                        ]
                    )
                    gap_project = (
                        project_record.uri
                        if project_record is not None and project_record.uri.startswith("project://")
                        else raw_project
                    )
                    gap_app = (
                        app_instance_uri
                        if app_instance_uri is not None
                        else (
                            project_record.uri
                            if project_record is not None and project_record.uri.startswith("app://")
                            else raw_app
                        )
                    )
                    exp_code_dirty = self.code_dir is not None
                    exp_code_tree_sha: str | None = None
                    if exp_code_dirty and self.code_dir is not None:
                        cdir_path = Path(self.code_dir).expanduser().resolve()
                        if cdir_path.is_dir():
                            from .code_pkg import hash_code_tree

                            exp_code_tree_sha = await asyncio.to_thread(hash_code_tree, cdir_path)
                    if not exp_code_dirty or exp_code_tree_sha is not None:
                        reused = _find_existing_cell_run(
                            eff_store,
                            agent_id=agent_id,
                            spec_hash=spec_sha256(agent_spec.to_dict()),
                            experiment=eff_exp,
                            app=gap_app,
                            project=gap_project,
                            profile_pin=eff_profile_pin,
                            mode=resolved_mode,
                            bundle_scheme=eff_bundle,
                            parent_run=None,
                            prompt=question.prompt,
                            expected_inputs=expected_inputs,
                            catalog=eff_catalog,
                            env=spec.settings.env,
                            agent_spec=agent_spec,
                            expected_agent_pinned=resolved_agent.pinned_uri if resolved_agent is not None else None,
                            expected_agent_sha=resolved_agent.sha256 if resolved_agent is not None else None,
                            expected_runtime=cell_runtime,
                            expected_code_pin=self.code_pin,
                            expected_image_digest=cell_image_digest,
                            expected_image_uri=cell_image_uri,
                            expected_image_yaml_sha256=cell_image_yaml_sha,
                            expected_image_id=cell_image_id,
                            expected_code_dirty=exp_code_dirty,
                            expected_code_tree_sha256=exp_code_tree_sha,
                        )

                if reused is not None:
                    rid = reused["run_id"]
                    rfolder = (
                        _resolve_run_folder(eff_store, rid, eff_root, confine_to_root=explicit_root)
                        if isinstance(eff_store, QueryableEvidenceStore)
                        else None
                    )
                    resp_path = _safe_response_path(rfolder)
                    c_usd = _run_cost_usd(eff_store, rid)
                    cell = SweepCellResult(
                        setup=setup.name,
                        model=eff_model,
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
                    return cell, 0, 1, 1, 0, 0, float(c_usd or 0.0)

                from .runner import _agent_uses_offline_mock

                cell_secrets_manager = (
                    None
                    if (_agent_uses_offline_mock(agent_spec) and eff_profile_pin is None and raw_app is None)
                    else self.secrets_manager
                )
                allow_list = list(spec.settings.allow) + dep_allow
                child_run_id = make_child_run_id(dag_run_id, setup.name, question.id)
                cell_backend = None
                if self.tool_registry is not None and backend_supports(eff_backend, "accepts_tool_registry"):
                    cell_backend = load_backend(eff_backend, registry=self.tool_registry)
                single_exec = SingleRunExecutor(
                    agent_spec,
                    catalog=eff_catalog,
                    runs_root=eff_root,
                    org=spec.settings.org,
                    domain=spec.settings.domain,
                    env=spec.settings.env,
                    actor=spec.settings.actor,
                    backend=cell_backend,
                    mode=eff_mode,
                    bundle_scheme=eff_bundle,
                    store=eff_store,
                    policy=self.policy,
                    telemetry=spec.telemetry,
                    experiment=spec.experiment,
                    app=raw_app,
                    project=raw_project,
                    profile_pin=eff_profile_pin,
                    allow=allow_list,
                    parent_run=dag_run_id,
                    run_id=child_run_id,
                    depends_on_runs=dep_run_ids or None,
                    agent_uri=resolved_agent.uri if resolved_agent is not None else None,
                    agent_pinned=resolved_agent.pinned_uri if resolved_agent is not None else None,
                    agent_sha256=resolved_agent.sha256 if resolved_agent is not None else None,
                    secrets_manager=cell_secrets_manager,
                    surface=self.surface,
                    external_facing=self.external_facing,
                    runtime=cell_runtime,
                    code_pin=self.code_pin,
                    image_digest=cell_image_digest,
                    code_dir=self.code_dir,
                    session_id=self.session_id,
                    allow_http_loopback=self.allow_http_loopback,
                    resolved_image=cell_resolved_image,
                )
                if self.orchestrator is not None:
                    cfg_src = getattr(eff_catalog, "config_source", None)
                    cat_cfg_ref: str | None = None
                    if cfg_src is not None:
                        src_path = getattr(cfg_src, "path", None)
                        src_uri = getattr(cfg_src, "uri", None)
                        if src_path is not None:
                            cat_cfg_ref = str(src_path)
                        elif src_uri is not None:
                            cat_cfg_ref = str(src_uri)
                    ev_store_ref = (
                        eff_store.storage_uri()
                        if eff_store is not None and eff_store.storage_uri() is not None
                        else (spec.settings.store if isinstance(spec.settings.store, str) else None)
                    )
                    run_block: dict[str, Any] = {
                        "org": spec.settings.org,
                        "domain": spec.settings.domain,
                        "env": spec.settings.env,
                        "actor": spec.settings.actor,
                    }
                    if allow_list:
                        run_block["allow"] = list(allow_list)
                    if eff_bundle:
                        run_block["bundle_scheme"] = eff_bundle
                    if ev_store_ref:
                        run_block["store"] = ev_store_ref
                    if eff_profile_pin:
                        run_block["profile_pin"] = eff_profile_pin
                    rf_doc: dict[str, Any] = {"run": run_block, "agent": agent_spec.to_dict()}
                    if spec.experiment:
                        rf_doc["experiment"] = spec.experiment
                    if spec.telemetry:
                        rf_doc["telemetry"] = spec.telemetry
                    eff_node_cache = (
                        str(Path(self.node_cache).expanduser().resolve())
                        if self.node_cache is not None
                        else (
                            str(eff_catalog.cache.root)
                            if isinstance(getattr(eff_catalog, "cache", None), NodeBlobCache)
                            else None
                        )
                    )
                    cell_payload: dict[str, Any] = {
                        "run_file": rf_doc,
                        "catalog_config": cat_cfg_ref,
                        "tenant": getattr(eff_catalog, "tenant", None),
                        "node_cache": eff_node_cache,
                        "evidence_store": ev_store_ref,
                        "runs_root": str(eff_root),
                        "mode": eff_mode,
                        "bundle_scheme": eff_bundle,
                        "policy": (
                            str(self.policy)
                            if isinstance(self.policy, (str, Path))
                            else (
                                dict(self.policy)
                                if isinstance(self.policy, Mapping)
                                else (self.policy.to_dict() if hasattr(self.policy, "to_dict") else None)
                            )
                        ),
                        "project": raw_project,
                        "app": raw_app,
                        "profile_pin": eff_profile_pin,
                        "parent_run": dag_run_id,
                        "run_id": child_run_id,
                        "depends_on_runs": dep_run_ids or None,
                        "agent_uri": resolved_agent.uri if resolved_agent is not None else None,
                        "agent_pinned": resolved_agent.pinned_uri if resolved_agent is not None else None,
                        "agent_sha256": resolved_agent.sha256 if resolved_agent is not None else None,
                        "surface": self.surface,
                        "external_facing": self.external_facing,
                        "runtime": cell_runtime,
                        "code_pin": self.code_pin,
                        "image_digest": cell_image_digest,
                        "code_dir": str(self.code_dir) if self.code_dir is not None else None,
                        "session_id": self.session_id,
                        "allow_http_loopback": self.allow_http_loopback,
                        "tools_dir": self.tools_dir,
                        "resolved_image": (
                            cell_resolved_image.to_dict()
                            if cell_resolved_image is not None and hasattr(cell_resolved_image, "to_dict")
                            else None
                        ),
                    }
                    cell_plan = ExecutionPlan(
                        kind="single_run",
                        run_settings=spec.settings,
                        nodes=(
                            DagNodePlan(
                                node_id=f"{setup.name}:{question.id}",
                                setup_name=setup.name,
                                question_id=question.id,
                                depends_on=tuple(question.depends_on),
                                inputs=tuple(inp.uri for inp in all_inputs),
                            ),
                        ),
                        profile=compiled_profile,
                        runtime_config=self.runtime_config or RuntimeConfig(topology="in_process"),
                        requested_by=spec.settings.actor,
                        max_parallel=1,
                        payload=cell_payload,
                    )
                    cell_handle = await self.orchestrator.submit(cell_plan, callable_fn=single_exec.execute)
                    try:
                        cell_exec_outcome = await self.orchestrator.wait(cell_handle)
                    except asyncio.CancelledError:
                        await self.orchestrator.cancel(cell_handle)
                        raise
                    res_obj = cell_exec_outcome.result
                    if isinstance(res_obj, RunOutcome):
                        outcome = res_obj
                    elif isinstance(res_obj, dict) and isinstance(res_obj.get("run_id"), str):
                        r_id = res_obj["run_id"]
                        r_status = str(res_obj.get("status") or cell_exec_outcome.handle.status)
                        if cell_exec_outcome.handle.status in ("failed", "cancelled") and r_status == "completed":
                            r_status = cell_exec_outcome.handle.status
                        r_folder = Path(res_obj["folder"]) if res_obj.get("folder") else None
                        resp_path = _safe_response_path(r_folder)
                        c_usd = _run_cost_usd(eff_store, r_id)
                        cell = SweepCellResult(
                            setup=setup.name,
                            model=eff_model,
                            question=question.id,
                            status=r_status,
                            run_id=r_id,
                            skipped=False,
                            parent_run=dag_run_id,
                            depends_on_runs=tuple(dep_run_ids),
                            pinned_bundle=res_obj.get("pinned"),
                            output_path=str(resp_path) if resp_path is not None else None,
                            cost_usd=c_usd,
                            error=res_obj.get("error") or cell_exec_outcome.error,
                        )
                        comp_inc = 1 if r_status == "completed" else 0
                        fail_inc = 0 if r_status == "completed" else 1
                        return cell, 1, 0, comp_inc, fail_inc, 0, float(c_usd or 0.0)
                    else:
                        cell = SweepCellResult(
                            setup=setup.name,
                            model=eff_model,
                            question=question.id,
                            status="failed",
                            run_id=cell_exec_outcome.handle.run_ids[0] if cell_exec_outcome.handle.run_ids else None,
                            skipped=False,
                            parent_run=dag_run_id,
                            depends_on_runs=tuple(dep_run_ids),
                            error=cell_exec_outcome.error or f"execution {cell_exec_outcome.handle.status}",
                        )
                        return cell, 1, 0, 0, 1, 0, 0.0
                else:
                    outcome = await single_exec.execute()
                resp_path = _safe_response_path(outcome.folder)
                c_usd = _run_cost_usd(eff_store, outcome.run_id)
                cell = SweepCellResult(
                    setup=setup.name,
                    model=eff_model,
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
                        f"{outcome.error.__class__.__name__}: {outcome.error}" if outcome.error is not None else None
                    ),
                )
                comp_inc = 1 if outcome.status == "completed" else 0
                fail_inc = 0 if outcome.status == "completed" else 1
                return cell, 1, 0, comp_inc, fail_inc, 0, float(c_usd or 0.0)

            for wave in waves:
                wave_pairs = [(sctx, q) for sctx in resolved_setups for q in wave]
                if self.max_parallel <= 1:
                    wave_results = [await _execute_cell(sctx, q) for sctx, q in wave_pairs]
                else:
                    sem = asyncio.Semaphore(self.max_parallel)

                    async def _guarded(sctx: dict[str, Any], q: Any) -> tuple[Any, int, int, int, int, int, float]:
                        """Bound concurrent cells inside one wavefront with semaphore."""
                        async with sem:
                            return await _execute_cell(sctx, q)

                    tasks = [asyncio.create_task(_guarded(sctx, q)) for sctx, q in wave_pairs]
                    try:
                        wave_results = list(await asyncio.gather(*tasks))
                    except BaseException:
                        for task in tasks:
                            if not task.done():
                                task.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)
                        raise
                for cell, ex_i, sk_i, cp_i, fl_i, sd_i, cost_i in wave_results:
                    cells.append(cell)
                    by_setup_q[(cell.setup, cell.question)] = cell
                    executed += ex_i
                    skipped += sk_i
                    completed += cp_i
                    failed += fl_i
                    skipped_dep += sd_i
                    total_cost += cost_i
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
        store: QueryableEvidenceStore,  # Writable SQLite evidence store receiving assessments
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
        secrets_manager: SecretsManager | None = None,  # Optional SecretsManager for LLM judge model credentials
        mode: str | None = None,  # Optional evidence mode ("strict" or "lenient") for judge runs
        bundle_scheme: str | None = None,  # Optional bundle scheme for judge runs
        policy: Any = None,  # Optional TelemetryPolicy or file path for judge runs
        telemetry: dict[str, Any] | None = None,  # Optional telemetry narrowing block for judge runs
        app: str | None = None,  # Optional app:// URI governing judge runs
        project: str | None = None,  # Optional project:// URI governing judge runs
        profile_pin: str | None = None,  # Optional pinned profile:// URI governing judge runs
        surface: str | None = None,  # Optional surface label for judge runs
        external_facing: bool = False,  # Whether this judge pass is exposed to external callers
        runtime: str | None = None,  # Optional runtime label for judge runs
        session_id: str | None = None,  # Optional session ID linking judge runs
        allow_http_loopback: bool = False,  # Permit http:// loopback MCP servers during judge runs
        on_judge_run_id: Callable[[str], None] | None = None,  # Optional callback fired before each judge child run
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
        self.secrets_manager = secrets_manager
        self.mode = mode
        self.bundle_scheme = bundle_scheme
        self.policy = policy
        self.telemetry = telemetry
        self.app = app
        self.project = project
        self.profile_pin = profile_pin
        self.surface = surface
        self.external_facing = external_facing
        self.runtime = _normalize_runtime_name(runtime)
        if session_id is not None:
            if not _valid_session_id(session_id):
                raise RunSettingError(f"session_id {session_id!r} must match [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}}")
            session_id = session_id.strip()
        self.session_id = session_id
        self.allow_http_loopback = allow_http_loopback
        self.on_judge_run_id = on_judge_run_id

    @staticmethod
    def _compose_judge_prompt(base_prompt: str, suffix: str) -> tuple[str, str | None]:
        """Keep prompt:// URIs intact for SingleRunExecutor governance and pinning, else concatenate inline."""
        if base_prompt.startswith("prompt://"):
            return base_prompt, suffix
        return f"{base_prompt}{suffix}", None

    def _single_run_common_kwargs(self) -> dict[str, Any]:
        """Build governance, telemetry, and runtime kwargs forwarded to LLM judge SingleRunExecutor calls."""
        kw: dict[str, Any] = {
            "secrets_manager": self.secrets_manager,
            "external_facing": self.external_facing,
            "allow_http_loopback": self.allow_http_loopback,
        }
        if self.mode is not None:
            kw["mode"] = self.mode
        if self.bundle_scheme is not None:
            kw["bundle_scheme"] = self.bundle_scheme
        if self.policy is not None:
            kw["policy"] = self.policy
        if self.telemetry is not None:
            kw["telemetry"] = self.telemetry
        if self.app is not None:
            kw["app"] = self.app
        if self.project is not None:
            kw["project"] = self.project
        if self.profile_pin is not None:
            kw["profile_pin"] = self.profile_pin
        if self.surface is not None:
            kw["surface"] = self.surface
        if self.runtime is not None:
            kw["runtime"] = self.runtime
        if self.session_id is not None:
            kw["session_id"] = self.session_id
        if self.on_judge_run_id is not None:
            from .context import new_run_id

            jrid = new_run_id()
            self.on_judge_run_id(jrid)
            kw["run_id"] = jrid
        return kw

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


def _validate_assessment_value(val: Any, label: str) -> Any:
    """Validate that a code-judge assessment value is a finite number, bool, or non-empty label."""
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        if isinstance(val, float) and not math.isfinite(val):
            raise ProveviError(f"code judge {label} must be a finite number, got {val!r}")
        return val
    if isinstance(val, str) and val.strip():
        return val
    raise ProveviError(
        f"code judge {label} must be a finite number, bool, or non-empty label, got {type(val).__name__}"
    )


def _extract_dict_score(payload: dict[str, Any], label: str) -> Any:
    """Extract a validated scalar score from a code-judge dict (score, value, or boolean acceptable)."""
    if "acceptable" in payload and payload["acceptable"] is not None:
        acc = payload["acceptable"]
        if not isinstance(acc, bool):
            raise ProveviError(f"code judge {label}.acceptable must be a bool, got {type(acc).__name__}")
    if "score" in payload and payload["score"] is not None:
        return _validate_assessment_value(payload["score"], f"{label}.score")
    if "value" in payload and payload["value"] is not None:
        return _validate_assessment_value(payload["value"], f"{label}.value")
    if "acceptable" in payload and payload["acceptable"] is not None:
        return 1.0 if payload["acceptable"] else 0.0
    raise ProveviError(f"code judge {label} dict must include 'score', 'value', or boolean 'acceptable'")


def _extract_rationale(payload: dict[str, Any]) -> str | None:
    """Extract optional rationale/reason/explanation string from a code-judge mapping."""
    for key in ("rationale", "reason", "explanation"):
        if key in payload and payload[key] is not None:
            return str(payload[key])
    return None


class CodeJudge(JudgeExecutor):
    """Deterministic Python evaluator writing ``source='code'`` assessments without an agent run."""

    def __init__(
        self,
        store: QueryableEvidenceStore,  # Writable SQLite evidence store receiving assessments
        *,
        evaluator: Callable[[str, dict[str, Any]], Any],  # Callable returning (score, rationale[, criteria]) or dict
        **kwargs: Any,  # Forwarded to JudgeExecutor.__init__
    ) -> None:
        super().__init__(store, **kwargs)
        self.evaluator = evaluator

    def _prepare_assessments(self, raw_res: Any, clean_metric: str) -> list[dict[str, Any]]:
        """Validate one evaluator result and build all assessment payloads before writing to the store."""
        extra_criteria: dict[str, Any] = {}
        primary_acceptable: bool | None = None
        primary_score: Any = None
        has_primary_score = False
        rationale: str | None = None

        if isinstance(raw_res, dict):
            raw_crit = raw_res.get("eval_criteria")
            if raw_crit is not None:
                if not isinstance(raw_crit, dict):
                    raise ProveviError(f"code judge eval_criteria must be a dict, got {type(raw_crit).__name__}")
                extra_criteria = dict(raw_crit)
            rationale = _extract_rationale(raw_res)
            if "acceptable" in raw_res and raw_res["acceptable"] is not None:
                if not isinstance(raw_res["acceptable"], bool):
                    raise ProveviError(
                        f"code judge 'acceptable' must be a bool, got {type(raw_res['acceptable']).__name__}"
                    )
                primary_acceptable = raw_res["acceptable"]
            if "score" in raw_res and raw_res["score"] is not None:
                primary_score = _validate_assessment_value(raw_res["score"], "score")
                has_primary_score = True
            elif "value" in raw_res and raw_res["value"] is not None:
                primary_score = _validate_assessment_value(raw_res["value"], "value")
                has_primary_score = True
            elif primary_acceptable is not None:
                primary_score = 1.0 if primary_acceptable else 0.0
                has_primary_score = True
            if not extra_criteria and not has_primary_score:
                raise ProveviError(
                    "code judge dict return must include 'score', 'value', boolean 'acceptable', "
                    "or non-empty 'eval_criteria'"
                )
        elif isinstance(raw_res, tuple):
            if len(raw_res) == 2:
                raw_score, raw_rat = raw_res
                primary_score = _validate_assessment_value(raw_score, "score")
                has_primary_score = True
                rationale = str(raw_rat) if raw_rat is not None else None
            elif len(raw_res) == 3:
                raw_score, raw_rat, third = raw_res
                primary_score = _validate_assessment_value(raw_score, "score")
                has_primary_score = True
                rationale = str(raw_rat) if raw_rat is not None else None
                if third is not None:
                    if not isinstance(third, dict):
                        raise ProveviError(
                            f"code judge 3-tuple third element must be a dict or None, got {type(third).__name__}"
                        )
                    if "eval_criteria" in third:
                        if third["eval_criteria"] is not None and not isinstance(third["eval_criteria"], dict):
                            raise ProveviError(
                                f"code judge eval_criteria must be a dict, got {type(third['eval_criteria']).__name__}"
                            )
                        extra_criteria = dict(third["eval_criteria"] or {})
                        if "acceptable" in third and third["acceptable"] is not None:
                            if not isinstance(third["acceptable"], bool):
                                raise ProveviError(
                                    f"code judge 'acceptable' must be a bool, got {type(third['acceptable']).__name__}"
                                )
                            primary_acceptable = third["acceptable"]
                    else:
                        extra_criteria = dict(third)
            else:
                raise ProveviError(f"code judge tuple return must have 2 or 3 elements, got {len(raw_res)}")
        else:
            raise ProveviError(f"code judge must return a dict or a 2/3-tuple, got {type(raw_res).__name__}")

        base_meta: dict[str, Any] = {"scale_min": self.scale_min, "scale_max": self.scale_max}
        if self.rubric:
            base_meta["rubric"] = self.rubric

        validated_criteria: list[tuple[str, Any, str | None]] = []
        seen_criteria: set[str] = set()
        collided_value: Any = None
        collided_rationale: str | None = None
        has_collided = False

        for crit_name, crit_raw in extra_criteria.items():
            if not isinstance(crit_name, str) or not crit_name.strip():
                raise ProveviError("code judge eval_criteria keys must be non-empty strings")
            clean_crit = crit_name.strip()
            if isinstance(crit_raw, dict):
                c_val = _extract_dict_score(crit_raw, f"eval_criteria[{clean_crit!r}]")
                c_rat = _extract_rationale(crit_raw)
                if c_rat is None:
                    c_rat = rationale
            else:
                c_val = _validate_assessment_value(crit_raw, f"eval_criteria[{clean_crit!r}]")
                c_rat = rationale
            if clean_crit == clean_metric:
                collided_value = c_val
                collided_rationale = c_rat
                has_collided = True
                continue
            if clean_crit in seen_criteria:
                raise ProveviError(f"duplicate criterion {clean_crit!r} in eval_criteria")
            seen_criteria.add(clean_crit)
            validated_criteria.append((clean_crit, c_val, c_rat))

        if validated_criteria:
            crit_names = [name for name, _, _ in validated_criteria]
            pending: list[dict[str, Any]] = []
            for clean_crit, c_val, c_rat in validated_criteria:
                c_meta: dict[str, Any] = {
                    **base_meta,
                    "parent_metric": clean_metric,
                    "criterion": clean_crit,
                    "eval_criteria": crit_names,
                }
                if primary_acceptable is not None:
                    c_meta["acceptable"] = primary_acceptable
                if rationale is not None:
                    c_meta["explanation"] = rationale
                if has_primary_score:
                    c_meta["parent_score"] = primary_score
                pending.append({"name": clean_crit, "value": c_val, "rationale": c_rat, "metadata": c_meta})
            return pending

        if has_primary_score:
            final_val = primary_score
            final_rat = rationale
        elif has_collided:
            final_val = collided_value
            final_rat = collided_rationale
        else:  # pragma: no cover
            raise ProveviError("code judge returned no valid score or eval_criteria")
        meta = dict(base_meta)
        if primary_acceptable is not None:
            meta["acceptable"] = primary_acceptable
        return [{"name": clean_metric, "value": final_val, "rationale": final_rat, "metadata": meta}]

    async def execute(self) -> list[dict[str, Any]]:  # Recorded assessment rows
        """Evaluate every candidate run with the deterministic Python callable.

        Supports evaluators returning ``(score, rationale)``, ``(score, rationale, metadata_or_criteria)``,
        or a dictionary with ``score``/``value``/``acceptable``, optional ``rationale``/``explanation``,
        and optional multi-criterion ``eval_criteria`` mapping. When ``eval_criteria`` is non-empty,
        only the validated individual criterion assessments are recorded (with ``parent_metric``
        and primary metadata) so composite scores are never double-counted.
        """
        clean_metric = self.metric_name.strip() if isinstance(self.metric_name, str) else ""
        if not clean_metric:
            raise ProveviError("metric_name must be a non-empty string")
        recorded: list[dict[str, Any]] = []
        for rid in self.run_ids:
            row, response_text = self._load_candidate(rid, self.catalog)
            raw_res = self.evaluator(response_text, row)
            pending = self._prepare_assessments(raw_res, clean_metric)
            for item in pending:
                asmt = self.store.record_assessment(
                    target_kind="run",
                    target_id=rid,
                    name=item["name"],
                    value=item["value"],
                    rationale=item["rationale"],
                    source="code",
                    created_by=self.actor,
                    metadata=item["metadata"],
                )
                recorded.append(asmt)
                if self.on_assessment is not None:
                    self.on_assessment(asmt)
        return recorded


class RubricJudge(JudgeExecutor):
    """Single-LLM rubric judge running each evaluation through ``SingleRunExecutor``."""

    def __init__(
        self,
        store: QueryableEvidenceStore,  # Writable SQLite evidence store receiving assessments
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
            prompt_text, prompt_suffix = self._compose_judge_prompt(
                self.judge_spec.prompt,
                (
                    f"\n\nRubric: {self.rubric}\n\n"
                    f"Candidate run {rid} output:\n{response_text}\n\n"
                    'Respond as JSON: {"score": <number or bool>, "rationale": "<short reason>"}'
                ),
            )
            per_run_spec = AgentSpec(
                name=self.judge_spec.name,
                backend=self.judge_spec.backend,
                model=self.judge_spec.model,
                prompt=prompt_text,
                instructions=self.judge_spec.instructions,
                inputs=list(self.judge_spec.inputs),
                skills=list(self.judge_spec.skills),
                tools=list(self.judge_spec.tools),
                mcp_servers=list(self.judge_spec.mcp_servers),
                provcat_ro_prefixes=list(self.judge_spec.provcat_ro_prefixes),
                settings=dict(self.judge_spec.settings),
                limits=dict(self.judge_spec.limits),
                stream=False,
                output_schema=self.judge_spec.output_schema,
            )
            judge_exp = _row_experiment_uri(row) if eff_catalog.resolver.handles("experiment") else None
            outcome = await SingleRunExecutor(
                per_run_spec,
                catalog=eff_catalog,
                runs_root=eff_root,
                org=self.org or row.get("org") or "default",
                domain=self.domain or row.get("domain") or "eval",
                env=self.env or row.get("env") or "dev",
                actor=self.actor,
                store=self.store,
                experiment=judge_exp,
                parent_run=rid,
                run_kind="judge",
                prompt_suffix=prompt_suffix,
                **self._single_run_common_kwargs(),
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


_TOKEN_RE = re.compile(r"[a-z0-9]+")


def _row_experiment_uri(row: dict[str, Any]) -> str | None:
    """Return the unpinned experiment:// URI from a candidate run row when present."""
    raw = row.get("experiment_pin") or row.get("experiment_uri") or row.get("experiment_id")
    if not isinstance(raw, str) or not raw.strip():
        return None
    clean = raw.strip().split("?", 1)[0].rstrip("/")
    return clean if clean.startswith("experiment://") else f"experiment://{clean}"


def _token_f1(candidate: str, reference: str) -> tuple[float, int, int, int]:
    """Compute token-level F1 overlap between candidate and reference text."""
    cand = _TOKEN_RE.findall(candidate.lower())
    ref = _TOKEN_RE.findall(reference.lower())
    if not cand and not ref:
        return 1.0, 0, 0, 0
    if not cand or not ref:
        return 0.0, 0, len(ref), len(cand)
    ref_counts: dict[str, int] = {}
    for tok in ref:
        ref_counts[tok] = ref_counts.get(tok, 0) + 1
    overlap = 0
    for tok in cand:
        left = ref_counts.get(tok, 0)
        if left > 0:
            overlap += 1
            ref_counts[tok] = left - 1
    if overlap == 0:
        return 0.0, 0, len(ref), len(cand)
    prec = overlap / len(cand)
    rec = overlap / len(ref)
    return (2.0 * prec * rec) / (prec + rec), overlap, len(ref), len(cand)


def _parse_pairwise_vote(text: str) -> tuple[str, str | None]:
    """Parse an automated pairwise judge reply into (winner, rationale)."""
    stripped = text.strip()
    try:
        parsed = json.loads(stripped)
        if isinstance(parsed, dict):
            raw_winner = str(parsed.get("winner", "")).strip().lower()
            if raw_winner in ("a", "b", "tie"):
                rat = parsed.get("rationale")
                return raw_winner, str(rat) if rat is not None else None
    except ValueError:
        pass
    low = stripped.lower()
    if low in ("a", "b", "tie"):
        return low, None
    raise ProveviError(f"pairwise judge returned invalid winner {stripped!r}; expected JSON with winner a, b, or tie")


class ReferenceJudge(JudgeExecutor):
    """Reference-answer judge comparing each run against a catalog ``answer://`` file or inline text."""

    def __init__(
        self,
        store: QueryableEvidenceStore,  # Writable SQLite evidence store receiving assessments
        *,
        reference_uri: str | None = None,  # Catalog URI (e.g. answer://...) holding the gold answer
        reference_text: str | None = None,  # Inline reference answer text (mutually exclusive with reference_uri)
        judge_spec: AgentSpec | None = None,  # Optional LLM judge AgentSpec; None uses deterministic token F1
        org: str | None = None,  # Optional organization override for LLM judge runs
        domain: str | None = None,  # Optional domain override for LLM judge runs
        env: str | None = None,  # Optional environment override for LLM judge runs
        **kwargs: Any,  # Forwarded to JudgeExecutor.__init__
    ) -> None:
        super().__init__(store, **kwargs)
        if (reference_uri is None) == (reference_text is None):
            raise ProveviError("ReferenceJudge requires exactly one of reference_uri or reference_text")
        self.reference_uri = reference_uri
        self.reference_text = reference_text
        self.judge_spec = judge_spec
        self.org = org
        self.domain = domain
        self.env = env

    def _load_reference(self, eff_catalog: Catalog | None) -> tuple[str, str | None]:
        """Load the reference text and optional pinned URI from the catalog or inline text."""
        if self.reference_text is not None:
            return self.reference_text, None
        assert self.reference_uri is not None
        cat = eff_catalog if eff_catalog is not None else Catalog.open()
        fs = cat.fs(register=False)
        try:
            pinned = fs.pin(self.reference_uri)
            with fs.open(pinned, "rb") as fh:
                text = fh.read(self.max_response_bytes).decode("utf-8", errors="replace")
        except (FileNotFoundError, NotFound, ProvcatError, OSError) as exc:
            raise ProveviError(f"cannot read reference answer {self.reference_uri!r}: {exc}") from exc
        return text, pinned

    async def execute(self) -> list[dict[str, Any]]:  # Recorded reference-graded assessment rows
        """Score every candidate run against the pinned reference answer."""
        from .sweep import _safe_response_path

        eff_catalog = (
            self.catalog
            if self.catalog is not None
            else (Catalog.open() if (self.reference_uri is not None or self.judge_spec is not None) else None)
        )
        ref_text, ref_pin = self._load_reference(eff_catalog)
        eff_root = Path(self.runs_root) if self.runs_root is not None else default_runs_root()
        recorded: list[dict[str, Any]] = []
        for rid in self.run_ids:
            row, response_text = self._load_candidate(rid, eff_catalog)
            meta: dict[str, Any] = {
                "judge_mode": "reference",
                "scale_min": self.scale_min,
                "scale_max": self.scale_max,
            }
            if self.rubric:
                meta["rubric"] = self.rubric
            if self.reference_uri is not None:
                meta["reference_uri"] = self.reference_uri
            if ref_pin is not None:
                meta["reference_pin"] = ref_pin
            if self.judge_spec is None:
                f1, overlap, ref_n, cand_n = _token_f1(response_text, ref_text)
                scaled = round(self.scale_min + f1 * (self.scale_max - self.scale_min), 4)
                rationale = f"token_f1={f1:.3f} (overlap={overlap}/{ref_n} ref, {cand_n} cand)"
                asmt = self.store.record_assessment(
                    target_kind="run",
                    target_id=rid,
                    name=self.metric_name,
                    value=scaled,
                    rationale=rationale,
                    source="code",
                    created_by=self.actor,
                    metadata=meta,
                )
            else:
                assert eff_catalog is not None
                prompt_text, prompt_suffix = self._compose_judge_prompt(
                    self.judge_spec.prompt,
                    (
                        f"\n\nRubric: {self.rubric}\n\n"
                        f"Reference answer:\n{ref_text}\n\n"
                        f"Candidate run {rid} output:\n{response_text}\n\n"
                        'Respond as JSON: {"score": <number or bool>, "rationale": "<short reason>"}'
                    ),
                )
                per_run_spec = AgentSpec(
                    name=self.judge_spec.name,
                    backend=self.judge_spec.backend,
                    model=self.judge_spec.model,
                    prompt=prompt_text,
                    instructions=self.judge_spec.instructions,
                    inputs=list(self.judge_spec.inputs),
                    skills=list(self.judge_spec.skills),
                    tools=list(self.judge_spec.tools),
                    mcp_servers=list(self.judge_spec.mcp_servers),
                    provcat_ro_prefixes=list(self.judge_spec.provcat_ro_prefixes),
                    settings=dict(self.judge_spec.settings),
                    limits=dict(self.judge_spec.limits),
                    stream=False,
                    output_schema=self.judge_spec.output_schema,
                )
                judge_exp = _row_experiment_uri(row) if eff_catalog.resolver.handles("experiment") else None
                outcome = await SingleRunExecutor(
                    per_run_spec,
                    catalog=eff_catalog,
                    runs_root=eff_root,
                    org=self.org or row.get("org") or "default",
                    domain=self.domain or row.get("domain") or "eval",
                    env=self.env or row.get("env") or "dev",
                    actor=self.actor,
                    store=self.store,
                    experiment=judge_exp,
                    parent_run=rid,
                    run_kind="judge",
                    prompt_suffix=prompt_suffix,
                    **self._single_run_common_kwargs(),
                ).execute()
                if outcome.status != "completed":
                    raise ProveviError(f"reference judge run {outcome.run_id} for {rid} failed: {outcome.error}")
                judge_resp = _safe_response_path(outcome.folder)
                raw_judge_text = (
                    judge_resp.read_text(encoding="utf-8", errors="replace") if judge_resp is not None else ""
                )
                score_val, rationale = _parse_judge_score(raw_judge_text)
                meta["judge_run_id"] = outcome.run_id
                asmt = self.store.record_assessment(
                    target_kind="run",
                    target_id=rid,
                    name=self.metric_name,
                    value=score_val,
                    rationale=rationale,
                    source="judge",
                    created_by=self.judge_spec.model,
                    metadata=meta,
                )
            recorded.append(asmt)
            if self.on_assessment is not None:
                self.on_assessment(asmt)
        return recorded


class AgenticJudge(JudgeExecutor):
    """Multi-step tool-using judge running ``SingleRunExecutor`` with staged evidence inputs."""

    def __init__(
        self,
        store: QueryableEvidenceStore,  # Writable SQLite evidence store receiving assessments
        *,
        judge_spec: AgentSpec,  # Tool-capable AgentSpec template used for each judge run
        stage_candidate_bundle: bool = True,  # Stage each candidate's pinned_bundle under /input/candidate when present
        org: str | None = None,  # Optional organization override for judge runs
        domain: str | None = None,  # Optional domain override for judge runs
        env: str | None = None,  # Optional environment override for judge runs
        **kwargs: Any,  # Forwarded to JudgeExecutor.__init__
    ) -> None:
        super().__init__(store, **kwargs)
        self.judge_spec = judge_spec
        self.stage_candidate_bundle = stage_candidate_bundle
        self.org = org
        self.domain = domain
        self.env = env

    async def execute(self) -> list[dict[str, Any]]:  # Recorded agentic-judge assessment rows
        """Run a tool-using judge agent per candidate run and record tool-call metadata."""
        from .sweep import _safe_response_path

        eff_catalog = self.catalog if self.catalog is not None else Catalog.open()
        eff_root = Path(self.runs_root) if self.runs_root is not None else default_runs_root()
        recorded: list[dict[str, Any]] = []
        for rid in self.run_ids:
            row, response_text = self._load_candidate(rid, eff_catalog)
            staged_inputs = list(self.judge_spec.inputs)
            pinned_bundle = row.get("pinned_bundle")
            if self.stage_candidate_bundle and isinstance(pinned_bundle, str) and pinned_bundle:
                staged_inputs.append(InputSpec(uri=pinned_bundle, name="candidate"))
            prompt_text, prompt_suffix = self._compose_judge_prompt(
                self.judge_spec.prompt,
                (
                    f"\n\nRubric: {self.rubric}\n\n"
                    f"Inspect any staged files under /input and evaluate candidate run {rid}.\n"
                    f"Candidate output:\n{response_text}\n\n"
                    'Respond as JSON: {"score": <number or bool>, "rationale": "<short reason>"}'
                ),
            )
            per_run_spec = AgentSpec(
                name=self.judge_spec.name,
                backend=self.judge_spec.backend,
                model=self.judge_spec.model,
                prompt=prompt_text,
                instructions=self.judge_spec.instructions,
                inputs=staged_inputs,
                skills=list(self.judge_spec.skills),
                tools=list(self.judge_spec.tools),
                mcp_servers=list(self.judge_spec.mcp_servers),
                provcat_ro_prefixes=list(self.judge_spec.provcat_ro_prefixes),
                settings=dict(self.judge_spec.settings),
                limits=dict(self.judge_spec.limits),
                stream=False,
                output_schema=self.judge_spec.output_schema,
            )
            judge_exp = _row_experiment_uri(row) if eff_catalog.resolver.handles("experiment") else None
            outcome = await SingleRunExecutor(
                per_run_spec,
                catalog=eff_catalog,
                runs_root=eff_root,
                org=self.org or row.get("org") or "default",
                domain=self.domain or row.get("domain") or "eval",
                env=self.env or row.get("env") or "dev",
                actor=self.actor,
                store=self.store,
                experiment=judge_exp,
                parent_run=rid,
                run_kind="judge",
                prompt_suffix=prompt_suffix,
                **self._single_run_common_kwargs(),
            ).execute()
            if outcome.status != "completed":
                raise ProveviError(f"agentic judge run {outcome.run_id} for {rid} failed: {outcome.error}")
            tool_calls = 0
            for line in self.store.read_run(outcome.run_id).lines():
                try:
                    ev = json.loads(line)
                except ValueError:
                    continue
                if ev.get("type") == "tool_called":
                    tool_calls += 1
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
                    "judge_mode": "agentic",
                    "judge_run_id": outcome.run_id,
                    "tool_calls": tool_calls,
                    "tools": list(self.judge_spec.tools),
                    "rubric": self.rubric,
                    "scale_min": self.scale_min,
                    "scale_max": self.scale_max,
                },
            )
            recorded.append(asmt)
            if self.on_assessment is not None:
                self.on_assessment(asmt)
        return recorded


_PairwiseComparator = Callable[[str, str, dict[str, Any], dict[str, Any]], tuple[str, str | None]]


class EloJudge(JudgeExecutor):
    """Automated pairwise judge recording ``provevi_pairwise`` votes and returning Elo ratings."""

    def __init__(
        self,
        store: QueryableEvidenceStore,  # Writable SQLite evidence store receiving pairwise votes
        *,
        comparator: _PairwiseComparator | None = None,  # Optional deterministic pairwise comparator
        judge_spec: AgentSpec | None = None,  # Optional LLM pairwise judge AgentSpec
        pairs: list[tuple[str, str]] | None = None,  # Optional candidate pairs; None uses all pairs
        org: str | None = None,  # Optional organization override for LLM judge runs
        domain: str | None = None,  # Optional domain override for LLM judge runs
        env: str | None = None,  # Optional environment override for LLM judge runs
        **kwargs: Any,  # Forwarded to JudgeExecutor.__init__
    ) -> None:
        super().__init__(store, **kwargs)
        if (comparator is None) == (judge_spec is None):
            raise ProveviError("EloJudge requires exactly one of comparator or judge_spec")
        self.comparator = comparator
        self.judge_spec = judge_spec
        self.pairs = tuple(pairs) if pairs is not None else None
        self.org = org
        self.domain = domain
        self.env = env

    async def execute(self) -> dict[str, Any]:  # {"votes": [...], "ratings": [...]}
        """Compare candidate pairs, record pairwise votes, and return updated Elo ratings."""
        from .sweep import _safe_response_path

        eff_pairs: list[tuple[str, str]] = (
            list(self.pairs)
            if self.pairs is not None
            else [
                (self.run_ids[i], self.run_ids[j])
                for i in range(len(self.run_ids))
                for j in range(i + 1, len(self.run_ids))
            ]
        )
        if not eff_pairs:
            raise ProveviError("EloJudge requires at least two runs or one pair")
        eff_catalog = (
            self.catalog if self.catalog is not None else (Catalog.open() if self.judge_spec is not None else None)
        )
        eff_root = Path(self.runs_root) if self.runs_root is not None else default_runs_root()
        votes: list[dict[str, Any]] = []
        for rid_a, rid_b in eff_pairs:
            row_a, text_a = self._load_candidate(rid_a, eff_catalog)
            row_b, text_b = self._load_candidate(rid_b, eff_catalog)
            if self.comparator is not None:
                winner, rationale = self.comparator(text_a, text_b, row_a, row_b)
                rater = self.actor
            else:
                assert self.judge_spec is not None and eff_catalog is not None
                prompt_text, prompt_suffix = self._compose_judge_prompt(
                    self.judge_spec.prompt,
                    (
                        f"\n\nCriterion ({self.metric_name}): {self.rubric}\n\n"
                        f"Response A:\n{text_a}\n\n"
                        f"Response B:\n{text_b}\n\n"
                        'Respond as JSON: {"winner": "a" | "b" | "tie", "rationale": "<short reason>"}'
                    ),
                )
                per_pair_spec = AgentSpec(
                    name=self.judge_spec.name,
                    backend=self.judge_spec.backend,
                    model=self.judge_spec.model,
                    prompt=prompt_text,
                    instructions=self.judge_spec.instructions,
                    inputs=list(self.judge_spec.inputs),
                    skills=list(self.judge_spec.skills),
                    tools=list(self.judge_spec.tools),
                    mcp_servers=list(self.judge_spec.mcp_servers),
                    provcat_ro_prefixes=list(self.judge_spec.provcat_ro_prefixes),
                    settings=dict(self.judge_spec.settings),
                    limits=dict(self.judge_spec.limits),
                    stream=False,
                    output_schema=self.judge_spec.output_schema,
                )
                judge_exp = _row_experiment_uri(row_a) if eff_catalog.resolver.handles("experiment") else None
                outcome = await SingleRunExecutor(
                    per_pair_spec,
                    catalog=eff_catalog,
                    runs_root=eff_root,
                    org=self.org or row_a.get("org") or "default",
                    domain=self.domain or row_a.get("domain") or "eval",
                    env=self.env or row_a.get("env") or "dev",
                    actor=self.actor,
                    store=self.store,
                    experiment=judge_exp,
                    parent_run=rid_a,
                    run_kind="judge",
                    prompt_suffix=prompt_suffix,
                    **self._single_run_common_kwargs(),
                ).execute()
                if outcome.status != "completed":
                    raise ProveviError(
                        f"pairwise judge run {outcome.run_id} for ({rid_a}, {rid_b}) failed: {outcome.error}"
                    )
                judge_resp = _safe_response_path(outcome.folder)
                raw_judge_text = (
                    judge_resp.read_text(encoding="utf-8", errors="replace") if judge_resp is not None else ""
                )
                winner, rationale = _parse_pairwise_vote(raw_judge_text)
                rater = self.judge_spec.model
            vote = self.store.record_pairwise(
                question_key=self.metric_name,
                run_a=rid_a,
                run_b=rid_b,
                winner=winner,
                experiment=row_a.get("experiment_id"),
                rationale=rationale,
                created_by=rater,
            )
            votes.append(vote)
            if self.on_assessment is not None:
                self.on_assessment(vote)
        first_exp = votes[0].get("experiment_id") if votes else None
        return {"votes": votes, "ratings": self.store.elo_ratings(experiment=first_exp)}
