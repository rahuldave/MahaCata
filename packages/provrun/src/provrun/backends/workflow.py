"""Deterministic workflow backend executing allowlisted ``provrun.workflows`` callables.

``WorkflowBackend`` runs deterministic Python domain workflows registered under
the ``provrun.workflows`` entry-point group (or an explicit registry passed to
``WorkflowBackend(workflows=...)``). Arbitrary module paths from user requests
are never imported.

Each workflow receives a ``WorkflowContext`` with path-confined helpers over
staged read-only ``/input`` and writable ``/output`` folders. It also includes
``step()`` and ``async_step()`` for hash-chained ``tool_called`` events (with optional
``key`` and ``semantics`` routed through ``EffectInterpreter``), plus ``human_ask()``
for durable human-in-the-loop waits. Structured return values are written to
``/output/response.json`` alongside ``/output/response.txt``.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import math
import os
import re
import tempfile
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from importlib.metadata import entry_points
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from ..effects import (
    MAX_EFFECT_DEPTH,
    EffectInterpreter,
    _validate_strict_json,
    compute_effect_key,
    current_effect_interpreter,
    use_effect_interpreter,
)
from ..errors import RunSettingError
from . import InProcessBackend, RunResult

if TYPE_CHECKING:
    from ..context import RunContext
    from ..spec import AgentSpec, RunSpec, StagedInput

__all__ = [
    "WorkflowBackend",
    "WorkflowContext",
    "WorkflowResult",
    "list_workflows",
    "load_workflow",
    "resolve_workflow_name",
]

_WORKFLOW_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_WORKFLOW_FN = Callable[["WorkflowContext"], Any]


def _reject_nonfinite(constant: str) -> Any:
    """Reject non-standard NaN and Infinity tokens when parsing JSON."""
    raise ValueError(f"non-standard JSON constant {constant!r} is not allowed")


def _loads_strict_json(text: str) -> Any:
    """Parse strict RFC 8259 JSON, rejecting NaN and Infinity constants."""
    return json.loads(text, parse_constant=_reject_nonfinite)


def resolve_workflow_name(
    agent: AgentSpec,  # AgentSpec configuring the workflow name via model or settings['workflow']
) -> str:  # Validated allowlisted workflow name without any 'workflow:' prefix
    """Resolve and validate the workflow identifier from ``agent.settings['workflow']`` and ``agent.model``."""
    settings = agent.settings if isinstance(agent.settings, Mapping) else {}
    has_setting = "workflow" in settings
    settings_wf: str | None = None
    if has_setting:
        raw_setting = settings.get("workflow")
        if not isinstance(raw_setting, str) or not raw_setting.strip():
            raise RunSettingError("workflow backend: settings['workflow'] must be a non-empty string")
        settings_wf = raw_setting.strip().removeprefix("workflow:").strip()
        if not _WORKFLOW_NAME_RE.fullmatch(settings_wf):
            raise RunSettingError(
                f"invalid workflow name {raw_setting!r}; expected [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}}"
            )

    raw_model = agent.model.strip() if isinstance(agent.model, str) else ""
    if raw_model.startswith("model://"):
        if settings_wf is not None:
            raise RunSettingError("workflow backend: settings['workflow'] cannot override a cataloged model:// URI")
        raise RunSettingError("workflow backend: model:// URI must be resolved before calling resolve_workflow_name")
    if raw_model.startswith("workflow:"):
        model_wf = raw_model.removeprefix("workflow:").strip()
        if not model_wf or not _WORKFLOW_NAME_RE.fullmatch(model_wf):
            raise RunSettingError(f"invalid workflow name {raw_model!r}; expected [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}}")
        if settings_wf is not None and settings_wf != model_wf:
            raise RunSettingError(
                f"workflow backend: settings['workflow'] ({settings_wf!r}) conflicts with agent.model ({raw_model!r})"
            )
        return model_wf
    if settings_wf is not None:
        return settings_wf
    if not raw_model or not _WORKFLOW_NAME_RE.fullmatch(raw_model):
        raise RunSettingError(f"invalid workflow name {raw_model!r}; expected [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}}")
    return raw_model


def _safe_rel_path(root: Path, rel_path: str, *, label: str) -> Path:
    """Resolve rel_path strictly inside root, refusing absolute paths, traversal and symlink escapes."""
    if not isinstance(rel_path, str) or not rel_path.strip():
        raise ValueError(f"{label} path must be a non-empty relative path")
    clean = rel_path.strip()
    if clean.startswith("/") or clean.startswith("\\") or "\x00" in clean:
        raise ValueError(f"{label} path {rel_path!r} must be a relative path without NUL bytes")
    rel = Path(clean)
    if any(part in ("", ".", "..") for part in rel.parts):
        raise ValueError(f"{label} path {rel_path!r} contains disallowed traversal segment")
    resolved_root = root.resolve()
    candidate = root / rel
    # Walk every existing path component to reject symlinks escaping root.
    cur = root
    for part in rel.parts:
        cur = cur / part
        if cur.is_symlink():
            raise ValueError(f"{label} path {rel_path!r} traverses a symlink")
    resolved = candidate.resolve()
    if not resolved.is_relative_to(resolved_root) or resolved == resolved_root:  # pragma: no cover - defensive guard
        raise ValueError(f"{label} path {rel_path!r} escapes {label} directory")
    return resolved


@dataclass(frozen=True)
class WorkflowResult:
    """Structured result returned by a deterministic workflow callable."""

    text: str  # Human-readable summary written to /output/response.txt
    data: dict[str, Any] | list[Any] | None = None  # Optional JSON payload written to /output/response.json
    usage: dict[str, int] = field(default_factory=dict)  # Optional counters recorded on sandbox_completed


class WorkflowContext:
    """Execution context passed to deterministic ``WorkflowBackend`` callables.

    Gives path-confined read/write helpers over ``/input`` and ``/output``,
    ``step()`` / ``async_step()`` with optional keyed replay through
    ``EffectInterpreter``, and ``human_ask()`` for durable human waits.
    """

    def __init__(
        self,
        ctx: RunContext,  # Active provrun RunContext owning the evidence recorder and broker
        agent: AgentSpec,  # AgentSpec configuring the workflow name, prompt and settings
        run: RunSpec,  # Staged inputs and confined local run folders
        *,
        effect_interpreter: EffectInterpreter | None = None,  # Optional explicit EffectInterpreter for durable steps
    ) -> None:
        self._ctx = ctx
        self._agent = agent
        self._run = run
        self._effect_interpreter = effect_interpreter
        self.run_id: str = run.run_id  # Unique provrun run identifier
        self.agent_name: str = agent.name  # Agent name from AgentSpec
        self.prompt: str = agent.prompt  # User prompt or JSON-serialized request payload
        self.instructions: str = agent.instructions  # Optional workflow instructions
        self.settings: Mapping[str, Any] = MappingProxyType(dict(agent.settings))  # Non-secret workflow settings
        self.input_dir: Path = run.input_dir  # Staged read-only input folder
        self.output_dir: Path = run.output_dir  # Writable output folder collected into artifacts
        self.scratch_dir: Path = run.scratch_dir  # Writable scratch folder excluded from artifacts
        self.paged_dir: Path | None = run.paged_dir  # Optional sibling read-only paged artifacts folder
        self.skills_dir: Path | None = run.skills_dir  # Optional staged read-only skills folder
        self.context_packs_dir: Path | None = run.context_packs_dir  # Optional read-only context packs folder
        self.workspace_dir: Path | None = run.workspace_dir  # Optional mutable workspace folder separate from /output
        self.inputs: tuple[StagedInput, ...] = tuple(run.inputs)  # Staged input descriptors
        self._env: Mapping[str, str] = MappingProxyType(dict(run.env))

    @property
    def env(self) -> Mapping[str, str]:  # Read-only view of host-leased environment variables
        """Return a read-only mapping of leased environment variables (excluded from repr/evidence)."""
        return self._env

    def __repr__(self) -> str:
        """Return a safe representation that never exposes leased environment variables."""
        return f"WorkflowContext(run_id={self.run_id!r}, agent_name={self.agent_name!r})"

    def input_path(
        self,
        rel_path: str,  # Relative file path under the staged /input directory
    ) -> Path:  # Resolved Path confined inside input_dir
        """Resolve a relative path strictly inside ``input_dir``."""
        return _safe_rel_path(self.input_dir, rel_path, label="input")

    def read_input_bytes(
        self,
        rel_path: str,  # Relative file path under the staged /input directory
    ) -> bytes:  # Raw bytes of the staged input file
        """Read bytes from a path-confined staged file under ``input_dir``."""
        return self.input_path(rel_path).read_bytes()

    def read_input_text(
        self,
        rel_path: str,  # Relative file path under the staged /input directory
        *,
        encoding: str = "utf-8",  # Character encoding used to decode the file
    ) -> str:  # Decoded text content of the staged input file
        """Read UTF-8 text from a path-confined staged file under ``input_dir``."""
        return self.input_path(rel_path).read_text(encoding=encoding)

    def output_path(
        self,
        rel_path: str,  # Relative file path under the run's /output directory
    ) -> Path:  # Resolved Path confined inside output_dir
        """Resolve a relative path strictly inside ``output_dir``."""
        return _safe_rel_path(self.output_dir, rel_path, label="output")

    def paged_path(
        self,
        rel_path: str,  # Relative file path under the run's read-only /paged directory
    ) -> Path:  # Resolved Path confined inside paged_dir
        """Resolve a relative path strictly inside ``paged_dir``."""
        if self.paged_dir is None:
            raise ValueError("paged_dir is not configured for this run")
        return _safe_rel_path(self.paged_dir, rel_path, label="paged")

    def skill_path(
        self,
        rel_path: str,  # Relative file path under the run's read-only /skills directory
    ) -> Path:  # Resolved Path confined inside skills_dir
        """Resolve a relative path strictly inside ``skills_dir``."""
        if self.skills_dir is None:
            raise ValueError("skills_dir is not configured for this run")
        return _safe_rel_path(self.skills_dir, rel_path, label="skills")

    def context_pack_path(
        self,
        rel_path: str,  # Relative file path under the run's read-only /context/packs directory
    ) -> Path:  # Resolved Path confined inside context_packs_dir
        """Resolve a relative path strictly inside ``context_packs_dir``."""
        if self.context_packs_dir is None:
            raise ValueError("context_packs_dir is not configured for this run")
        return _safe_rel_path(self.context_packs_dir, rel_path, label="context_packs")

    def workspace_path(
        self,
        rel_path: str,  # Relative file path under the run's writable /workspace directory
    ) -> Path:  # Resolved Path confined inside workspace_dir
        """Resolve a relative path strictly inside ``workspace_dir``."""
        if self.workspace_dir is None:
            raise ValueError("workspace_dir is not configured for this run")
        return _safe_rel_path(self.workspace_dir, rel_path, label="workspace")

    def write_output_text(
        self,
        rel_path: str,  # Relative file path under /output (for example response.txt)
        text: str,  # UTF-8 text written to the artifact file
    ) -> Path:  # Written artifact Path inside output_dir
        """Atomically write UTF-8 text to a path-confined file under ``output_dir``."""
        target = self.output_path(rel_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=".wf-out-", suffix=".tmp")
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(text)
            os.replace(tmp_path, target)
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise
        return target

    def write_output_json(
        self,
        rel_path: str,  # Relative file path under /output (for example response.json)
        data: Any,  # JSON-serializable object written with UTF-8 encoding
    ) -> Path:  # Written artifact Path inside output_dir
        """Write formatted UTF-8 JSON to a path-confined file under ``output_dir``."""
        payload = json.dumps(data, indent=2, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
        return self.write_output_text(rel_path, payload)

    def _authorize_step(self, name: str) -> None:
        """Enforce agent.tools allowlist and broker tool authorization before running a workflow step."""
        if not isinstance(name, str) or not name.strip():
            raise ValueError("workflow step name must be a non-empty string")
        clean = name.strip()
        if self._agent.tools and clean not in self._agent.tools:
            raise RunSettingError(f"workflow step {clean!r} is not declared in agent.tools")
        grant = self._ctx.broker.authorize_tool(self._ctx, clean)
        self._ctx.broker.record(self._ctx, grant, purpose="workflow_step")

    def _active_interpreter(self) -> EffectInterpreter | None:
        """Return the active ContextVar ``EffectInterpreter`` or the per-context fallback."""
        return current_effect_interpreter() or self._effect_interpreter

    def step(
        self,
        name: str,  # Step or logical tool name recorded on tool_called
        args: Mapping[str, Any],  # JSON-serializable step input summary recorded in evidence
        fn: Callable[[], Any],  # Synchronous zero-arg callable computing the step output
        *,
        key: str | None = None,  # Optional deterministic durability key routed through EffectInterpreter
        semantics: str = "idempotent_with_key",  # Effect delivery semantics when key is set
    ) -> Any:  # Return value produced by fn() or replayed from the cached provrun_effects blob
        """Run or replay one synchronous workflow step and record a hash-chained ``tool_called`` event."""
        self._authorize_step(name)
        clean_name = name.strip()
        interp = self._active_interpreter()
        if key is None:
            if interp is not None and interp.mode == "historical_replay":
                raise RunSettingError(f"historical_replay requires an explicit key for workflow step {clean_name!r}")
            clean_args = dict(args)
            with self._ctx.recorder.step("tool_called", "WorkflowBackend", data={"tool": clean_name}) as ev_step:
                result = fn()
                ev_step.payload = json.dumps({"args": clean_args, "result": result}, default=str, ensure_ascii=False)
            return result
        if interp is None:
            raise RunSettingError(f"keyed workflow step {clean_name!r} requires an active EffectInterpreter")
        if not isinstance(args, Mapping):
            raise RunSettingError(f"effect args must be a mapping, got {type(args).__name__}")
        clean_args = _validate_strict_json(args, max_depth=MAX_EFFECT_DEPTH, label="effect args")
        effect_key = compute_effect_key(interp.execution_id, key)
        with self._ctx.recorder.step(
            "tool_called",
            "WorkflowBackend",
            data={"tool": clean_name, "effect_key": effect_key, "semantics": semantics},
        ) as ev_step:
            result, replayed = interp.run_step(clean_name, clean_args, fn, key=key, semantics=semantics, ctx=self._ctx)
            ev_step.data["replayed"] = replayed
            ev_step.payload = json.dumps(
                {"args": clean_args, "result": result, "replayed": replayed},
                allow_nan=False,
                ensure_ascii=False,
            )
        return result

    async def async_step(
        self,
        name: str,  # Step or logical tool name recorded on tool_called
        args: Mapping[str, Any],  # JSON-serializable step input summary recorded in evidence
        coro_fn: Callable[[], Awaitable[Any]],  # Async zero-arg callable computing the step output
        *,
        key: str | None = None,  # Optional deterministic durability key routed through EffectInterpreter
        semantics: str = "idempotent_with_key",  # Effect delivery semantics when key is set
    ) -> Any:  # Return value produced by awaiting coro_fn() or replayed from the cached provrun_effects blob
        """Run or replay one async workflow step and record a hash-chained ``tool_called`` event."""
        self._authorize_step(name)
        clean_name = name.strip()
        interp = self._active_interpreter()
        if key is None:
            if interp is not None and interp.mode == "historical_replay":
                raise RunSettingError(f"historical_replay requires an explicit key for workflow step {clean_name!r}")
            clean_args = dict(args)
            with self._ctx.recorder.step("tool_called", "WorkflowBackend", data={"tool": clean_name}) as ev_step:
                result = await coro_fn()
                ev_step.payload = json.dumps({"args": clean_args, "result": result}, default=str, ensure_ascii=False)
            return result
        if interp is None:
            raise RunSettingError(f"keyed workflow step {clean_name!r} requires an active EffectInterpreter")
        if not isinstance(args, Mapping):
            raise RunSettingError(f"effect args must be a mapping, got {type(args).__name__}")
        clean_args = _validate_strict_json(args, max_depth=MAX_EFFECT_DEPTH, label="effect args")
        effect_key = compute_effect_key(interp.execution_id, key)
        with self._ctx.recorder.step(
            "tool_called",
            "WorkflowBackend",
            data={"tool": clean_name, "effect_key": effect_key, "semantics": semantics},
        ) as ev_step:
            result, replayed = await interp.run_async_step(
                clean_name, clean_args, coro_fn, key=key, semantics=semantics, ctx=self._ctx
            )
            ev_step.data["replayed"] = replayed
            ev_step.payload = json.dumps(
                {"args": clean_args, "result": result, "replayed": replayed},
                allow_nan=False,
                ensure_ascii=False,
            )
        return result

    def human_ask(
        self,
        prompt: str,  # Prompt shown to the human reviewer
        *,
        schema: Any = None,  # Pydantic BaseModel subclass or Draft 2020-12 JSON Schema mapping
        ui_doc: str | None = None,  # Optional constrained Markdown ui_doc layout
        kind: str = "form",  # Wait kind: "approval", "clarification", "artifact_review", or "form"
        wait_key: str | None = None,  # Optional deterministic key (stored host-prefixed as "workflow:<key>")
        context: Mapping[str, Any] | None = None,  # Optional structured JSON context for <Table> rendering
        deadline_seconds: int | None = None,  # Optional positive wait deadline in seconds
        required_roles: Sequence[str] | None = None,  # Optional reviewer roles authorized to resolve this wait
        forbid_self_approval: bool | None = None,  # Optional override (cannot weaken profile policy floor)
    ) -> Any:  # Validated JSON human response value on replay; raises RunPausedSignal when newly opened
        """Ask a human reviewer for typed input, pausing the run on first call and replaying on resume."""
        interp = self._active_interpreter()
        if interp is None:
            raise RunSettingError("WorkflowContext.human_ask() requires an active EffectInterpreter")
        return interp.human_ask(
            prompt,
            schema=schema,
            ui_doc=ui_doc,
            kind=kind,
            wait_key=wait_key,
            context=context,
            deadline_seconds=deadline_seconds,
            required_roles=required_roles,
            forbid_self_approval=forbid_self_approval,
            ctx=self._ctx,
            profile_policy=self._run.profile,
        )


def list_workflows() -> dict[str, str]:  # Mapping of registered workflow name -> entry-point value
    """List deterministic workflow callables registered under the ``provrun.workflows`` entry-point group."""
    return {ep.name: ep.value for ep in entry_points(group="provrun.workflows")}


def load_workflow(
    name: str,  # Registered workflow name from provrun.workflows or explicit registry
    *,
    registry: Mapping[str, _WORKFLOW_FN] | None = None,  # Optional explicit in-memory workflow registry
) -> _WORKFLOW_FN:  # Resolved workflow callable accepting WorkflowContext
    """Resolve an allowlisted workflow callable by name without importing arbitrary module paths."""
    if not isinstance(name, str) or not _WORKFLOW_NAME_RE.fullmatch(name.strip()):
        raise RunSettingError(f"invalid workflow name {name!r}; expected [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}}")
    clean = name.strip()
    if registry is not None and clean in registry:
        fn = registry[clean]
        if not callable(fn):
            raise RunSettingError(f"workflow {clean!r} in registry is not callable")
        return fn
    eps = {ep.name: ep for ep in entry_points(group="provrun.workflows")}
    if clean not in eps:
        known = sorted(set(eps) | (set(registry) if registry else set()))
        raise RunSettingError(
            f"unknown workflow {clean!r}; register it under the 'provrun.workflows' entry-point group "
            f"(known: {', '.join(known) if known else 'none'})"
        )
    loaded = eps[clean].load()
    if not callable(loaded):
        raise RunSettingError(f"workflow entry point {clean!r} did not load a callable")
    return loaded


def _normalize_workflow_output(raw: Any) -> WorkflowResult:
    """Normalize a workflow callable's return value into a WorkflowResult."""
    if isinstance(raw, WorkflowResult):
        return raw
    if isinstance(raw, (dict, list)):
        text_summary: str
        if isinstance(raw, dict):
            for key in ("summary", "answer", "text", "message"):
                val = raw.get(key)
                if isinstance(val, str) and val.strip():
                    text_summary = val
                    break
            else:
                text_summary = json.dumps(raw, indent=2, ensure_ascii=False, sort_keys=True)
        else:
            text_summary = json.dumps(raw, indent=2, ensure_ascii=False, sort_keys=True)
        return WorkflowResult(text=text_summary, data=raw)
    if isinstance(raw, str):
        return WorkflowResult(text=raw, data=None)
    raise TypeError(f"workflow must return WorkflowResult, dict, list or str; got {type(raw).__name__}")


class WorkflowBackend(InProcessBackend):
    """Deterministic backend executing allowlisted Python workflows with full hash-chained evidence."""

    name = "workflow"
    supports_code_pkg = True

    @classmethod
    def format_model_id(
        cls,
        provider: str,  # Provider name from a ModelManifest (unused by WorkflowBackend)
        pinned_model_id: str,  # Pinned workflow model identifier
    ) -> str:  # Verbatim pinned workflow identifier
        """Return ``pinned_model_id`` verbatim for workflow backends."""
        return pinned_model_id

    def __init__(
        self,
        *,
        workflows: Mapping[str, _WORKFLOW_FN] | None = None,  # Optional explicit in-memory workflow registry
        docker_bin: str | None = None,  # Optional explicit docker CLI path for single_container runs
        attestation_verifier: Callable[[Any], bool] | None = None,  # Optional custom cosign/slsa verifier hook
        effect_interpreter: EffectInterpreter | None = None,  # Optional EffectInterpreter bound during execute()
    ) -> None:
        self._workflows = dict(workflows) if workflows is not None else None
        self._docker_bin = docker_bin
        self._attestation_verifier = attestation_verifier
        self._effect_interpreter = effect_interpreter

    async def execute(
        self,
        ctx: RunContext,  # Active RunContext receiving tool_called and prompt_rendered events
        agent: AgentSpec,  # AgentSpec naming the workflow via settings['workflow'], model, or code+pkg://
        run: RunSpec,  # Staged inputs and local output/scratch folders
    ) -> RunResult:  # RunResult with response text and optional usage counters
        """Execute a ``code+pkg://`` worker over ``provrun-worker-v1`` or an allowlisted in-process workflow."""
        eff_interp = current_effect_interpreter() or self._effect_interpreter
        broker_sess = getattr(run, "broker_session", None)
        run_exec_id = (
            broker_sess.effective_store_execution_id()
            if broker_sess is not None and hasattr(broker_sess, "effective_store_execution_id")
            else getattr(run, "execution_id", None)
        )
        if run_exec_id is not None and eff_interp is not None and eff_interp.execution_id != run_exec_id:
            raise RunSettingError(
                f"EffectInterpreter execution_id {eff_interp.execution_id!r} does not match "
                f"run execution_id {run_exec_id!r}"
            )
        if run.code_manifest is not None:
            from ..code_pkg import resolve_local_sandbox
            from ..docker_orchestrator import run_container_worker
            from ..runner import _normalize_runtime_name
            from ..sandbox_uv import run_sandboxed_worker
            from ..worker_protocol import WorkerRequest

            worker_store = eff_interp.store if eff_interp is not None else getattr(broker_sess, "execution_store", None)
            worker_attempt = (
                eff_interp.attempt_id
                if eff_interp is not None
                else (
                    broker_sess.effective_attempt_id()
                    if broker_sess is not None and hasattr(broker_sess, "effective_attempt_id")
                    else None
                )
            )
            worker_epoch = (
                eff_interp.fencing_epoch if eff_interp is not None else getattr(broker_sess, "fencing_epoch", None)
            )

            manifest = run.code_manifest
            norm_rt = _normalize_runtime_name(run.runtime)
            use_container = norm_rt == "single_container" or (
                norm_rt is None and manifest.local_uv is None and manifest.container is not None
            )
            timeout_val = agent.limits.get("timeout", 120.0)
            if isinstance(timeout_val, bool) or not isinstance(timeout_val, (int, float)):
                raise RunSettingError(f"agent.limits['timeout'] must be a positive number, got {timeout_val!r}")
            timeout = float(timeout_val)
            if not math.isfinite(timeout) or timeout <= 0:
                raise RunSettingError(f"agent.limits['timeout'] must be a positive finite number, got {timeout_val!r}")

            req = WorkerRequest(
                run_id=ctx.run_id,
                prompt=agent.prompt,
                instructions=agent.instructions,
                inputs=tuple(
                    {"name": i.name, "agent_path": i.agent_path, "uri": i.uri, "sha256": i.digest} for i in run.inputs
                ),
                output_schema=agent.output_schema,
                session_id=run.session_id,
                parent_run=run.parent_run,
                execution_id=run.execution_id,
                settings=dict(agent.settings),
                metadata={
                    "code_uri": manifest.uri,
                    "code_pin": manifest.pinned_uri,
                    "code_dirty": run.code_dirty,
                },
            )
            if use_container:
                if manifest.container is None:
                    raise RunSettingError(
                        f"code package {manifest.name!r} has no runtime.container section for single_container"
                    )
                ctx.recorder.emit(
                    "prompt_rendered",
                    self.__class__.__name__,
                    refs=[i.uri for i in run.inputs],
                    payload={
                        "code_pkg": manifest.uri or manifest.name,
                        "runtime": "single_container",
                        "image": (
                            run.resolved_image.image_resolved_ref
                            if run.resolved_image is not None and getattr(run.resolved_image, "image_resolved_ref", "")
                            else manifest.container.image
                        ),
                        "prompt": agent.prompt,
                        "settings": dict(agent.settings),
                    },
                    data={
                        "code_pkg": manifest.uri or manifest.name,
                        "runtime": "single_container",
                        "inputs": len(run.inputs),
                    },
                )
                w_res = await run_container_worker(
                    ctx,
                    run,
                    req,
                    manifest=manifest,
                    code_dir=run.code_dir,
                    mode=ctx.recorder.mode,
                    dirty=run.code_dirty,
                    profile=run.profile,
                    network_mode=run.network_mode,
                    timeout=timeout,
                    execution_id=run.execution_id,
                    docker_bin=self._docker_bin,
                    attestation_verifier=self._attestation_verifier,
                    resolved_image=run.resolved_image,
                    catalog=ctx.catalog,
                    env_name=ctx.env,
                    execution_store=worker_store,
                    attempt_id=worker_attempt,
                    fencing_epoch=worker_epoch,
                )
                return RunResult(w_res.text, 0.0, usage=dict(w_res.usage))

            if manifest.local_uv is None:
                raise RunSettingError(
                    f"code package {manifest.name!r} has no runtime.local_uv section; use a container orchestrator"
                )
            if run.code_dir is None:
                raise RunSettingError(f"code package {manifest.name!r} has no resolved code directory")
            sandbox = resolve_local_sandbox(manifest, agent.settings, mode=ctx.recorder.mode)
            assert sandbox is not None
            ctx.recorder.emit(
                "prompt_rendered",
                self.__class__.__name__,
                refs=[i.uri for i in run.inputs],
                payload={
                    "code_pkg": manifest.uri or manifest.name,
                    "prompt": agent.prompt,
                    "settings": dict(agent.settings),
                },
                data={"code_pkg": manifest.uri or manifest.name, "inputs": len(run.inputs)},
            )
            w_res = await run_sandboxed_worker(
                ctx,
                run,
                req,
                code_dir=run.code_dir,
                entrypoint=manifest.local_uv.entrypoint,
                sandbox=sandbox,
                mode=ctx.recorder.mode,
                dirty=run.code_dirty,
                profile=run.profile,
                lockfile=manifest.source.lockfile,
                expected_lockfile_sha256=manifest.source.lockfile_sha256,
                timeout=timeout,
                extra_env=None,
                execution_store=worker_store,
                attempt_id=worker_attempt,
                fencing_epoch=worker_epoch,
            )
            return RunResult(w_res.text, 0.0, usage=dict(w_res.usage))

        wf_name = resolve_workflow_name(agent)
        wf_fn = load_workflow(wf_name, registry=self._workflows)

        wf_ctx = WorkflowContext(ctx, agent, run, effect_interpreter=eff_interp)
        ctx.recorder.emit(
            "prompt_rendered",
            self.__class__.__name__,
            refs=[i.uri for i in run.inputs],
            payload={"workflow": wf_name, "prompt": agent.prompt, "settings": dict(agent.settings)},
            data={"workflow": wf_name, "inputs": len(run.inputs)},
        )

        with use_effect_interpreter(eff_interp):
            if inspect.iscoroutinefunction(wf_fn) or inspect.iscoroutinefunction(getattr(wf_fn, "__call__", None)):
                raw_out = await wf_fn(wf_ctx)
            else:
                raw_out = await asyncio.to_thread(wf_fn, wf_ctx)

        result = _normalize_workflow_output(raw_out)
        has_json_output = result.data is not None
        json_output: Any = result.data
        if agent.output_schema is not None:
            import jsonschema

            try:
                candidate: Any = result.data if result.data is not None else _loads_strict_json(result.text)
                jsonschema.validate(instance=candidate, schema=agent.output_schema)
                # Enforce strict RFC 8259 JSON (reject NaN/Infinity) before writing response.json.
                json.dumps(candidate, allow_nan=False)
            except Exception:
                stale_json = run.output_dir / "response.json"
                if stale_json.exists() and not stale_json.is_symlink():
                    stale_json.unlink(missing_ok=True)
                raise
            has_json_output = True
            json_output = candidate
        elif has_json_output:
            try:
                json.dumps(json_output, allow_nan=False)
            except Exception:
                stale_json = run.output_dir / "response.json"
                if stale_json.exists() and not stale_json.is_symlink():
                    stale_json.unlink(missing_ok=True)
                raise

        resp_txt = run.output_dir / "response.txt"
        if not resp_txt.exists():
            wf_ctx.write_output_text("response.txt", result.text)
        if has_json_output:
            resp_json = run.output_dir / "response.json"
            if agent.output_schema is not None or not resp_json.exists():
                wf_ctx.write_output_json("response.json", json_output)

        return RunResult(result.text, 0.0, usage=dict(result.usage))
