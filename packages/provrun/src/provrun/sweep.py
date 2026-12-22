"""Multi-run cartesian evaluation sweeps, question DAGs and judge passes built on run_agent.

Every cell in a sweep executes as one immutable ``run_agent()`` run with full hash-chained
evidence. Questions may declare ``depends_on`` to stage an upstream question's sealed
``/output/response.txt`` via its pinned bundle URI and link ``parent_run``. When a
``SqliteStore`` is supplied and ``skip_existing=True``, already-completed matching cells
are reused without calling the model again.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from provcat import Catalog
from provevi import EvidenceStore, ProveviError, QueryableEvidenceStore, RunNotFound, find_run
from provevi.telemetry import load_yaml

from .errors import RunFileError, RunSettingError
from .executors import _parse_judge_score as _parse_judge_score
from .secrets import SecretsManager
from .spec import AgentSpec, InputSpec, RunSettings, _input, check_uri

__all__ = [
    "LintIssue",
    "LintResult",
    "SweepCellResult",
    "SweepQuestion",
    "SweepResult",
    "SweepSetup",
    "SweepSpec",
    "build_sweep_dag",
    "format_sweep_dag_mermaid",
    "lint_sweep_spec",
    "run_judge_pass",
    "run_judge_pass_sync",
    "run_sweep",
    "run_sweep_sync",
    "topological_questions",
    "wavefront_questions",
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
        if self.instructions is not None and not isinstance(self.instructions, str):
            raise RunFileError(f"sweep question {self.id!r}: instructions must be a string")
        if self.mock_response is not None and not isinstance(self.mock_response, str):
            raise RunFileError(f"sweep question {self.id!r}: mock_response must be a string")
        if self.output_schema is not None and not isinstance(self.output_schema, dict):
            raise RunFileError(f"sweep question {self.id!r}: output_schema must be a mapping")


@dataclass(frozen=True)
class SweepSetup:
    """One agent configuration (registered ``agent://`` URI or inline backend/model/prompt) in a sweep."""

    name: str  # Agent class name recorded in provevi_agents
    backend: str = ""  # "litellm" or "pydantic-ai"; optional when agent is set
    model: str = ""  # Model identifier or model:// URI; optional when agent is set
    instructions: str = ""  # System instructions (overrides agent.yaml system_prompt when non-empty)
    tools: tuple[str, ...] = ()  # Allowed tool names (overrides agent.yaml tools when non-empty)
    settings: dict[str, Any] = field(default_factory=dict)  # Non-secret model settings
    limits: dict[str, Any] = field(default_factory=dict)  # Execution limits (merged over agent.yaml limits)
    stream: bool = False  # Whether to stream responses
    output_schema: dict[str, Any] | None = None  # Optional default JSON Schema for outputs
    agent: str | None = None  # Optional cataloged agent:// URI (with optional ?at=commit:...)
    skills: tuple[str, ...] = ()  # Optional skill:// folder URIs (overrides agent.yaml skills when non-empty)
    mcp_servers: tuple[str, ...] = ()  # Optional cataloged mcp:// server URIs (overrides agent.yaml when non-empty)
    provcat_ro_prefixes: tuple[str, ...] = ()  # Optional provcat-ro read-only URI prefixes
    llm_models: tuple[str, ...] = ()  # Optional cataloged model:// URIs exposed via Host LLM Egress Proxy
    otel_ingest: bool = False  # Opt-in flag to start BrokerGateway OTLP ingest even without MCP or LLM models
    workspace_uri: str | None = None  # Optional catalog folder URI projected writable at /workspace
    workspace_mode: str | None = None  # Optional workspace mode ("writable")
    workspace_export_patch: bool | None = None  # Optional override for host /output/workspace.patch export
    tool_mode: str = "direct"  # Tool execution mode: "direct", "code", or "hybrid"
    code_runtime_image: str | None = None  # Optional image:// URI for Docker-backed Code Mode runs
    code_pkg_uri: str | None = None  # Optional code+pkg:// URI for bwrap/sandbox-exec Code Mode runs
    rlm_default_model: str | None = None  # Optional default model:// URI or pinned model ID for /llm/complete
    direct_mcp_tools: tuple[str, ...] = ()  # Direct MCP tools exposed alongside CodeMode in hybrid mode
    runtime: str | None = None  # Optional per-setup runtime override (bwrap, sandbox_exec, single_container, none)

    def __post_init__(self) -> None:
        from .runner import _normalize_runtime_name

        if not isinstance(self.name, str) or not _ID_RE.fullmatch(self.name):
            raise RunFileError(f"sweep setup name {self.name!r} must match [A-Za-z0-9][A-Za-z0-9._-]{{0,63}}")
        if self.runtime is not None:
            try:
                norm_rt = _normalize_runtime_name(self.runtime)
            except RunSettingError as exc:
                raise RunFileError(f"sweep setup {self.name!r}: {exc}") from exc
            object.__setattr__(self, "runtime", norm_rt)
        if self.agent is not None:
            if not isinstance(self.agent, str) or not self.agent.startswith("agent://"):
                raise RunFileError(f"sweep setup {self.name!r}: agent must be an agent:// URI")
            check_uri(self.agent, f"sweep setup {self.name!r}: agent")
            check_backend = self.backend or "litellm"
            check_model = self.model or "agent-manifest"
        else:
            check_backend = self.backend
            check_model = self.model
        # Validate via AgentSpec so credential-like settings are refused up front.
        try:
            AgentSpec(
                name=self.name,
                backend=check_backend,
                model=check_model,
                prompt="check",
                instructions=self.instructions,
                skills=list(self.skills),
                tools=list(self.tools),
                mcp_servers=list(self.mcp_servers),
                provcat_ro_prefixes=list(self.provcat_ro_prefixes),
                llm_models=list(self.llm_models),
                otel_ingest=self.otel_ingest,
                workspace_uri=self.workspace_uri,
                workspace_mode=self.workspace_mode,
                workspace_export_patch=self.workspace_export_patch,
                tool_mode=self.tool_mode,
                code_runtime_image=self.code_runtime_image,
                code_pkg_uri=self.code_pkg_uri,
                rlm_default_model=self.rlm_default_model,
                direct_mcp_tools=list(self.direct_mcp_tools),
                settings=dict(self.settings),
                limits=dict(self.limits),
                stream=self.stream,
                output_schema=self.output_schema,
            )
        except (TypeError, ValueError) as exc:
            raise RunFileError(f"sweep setup {self.name!r}: {exc}") from exc


def _parse_dep_ref(dep: str) -> tuple[str | None, str]:
    """Parse a depends_on entry shaped `question_id` or `setup_name:question_id`."""
    if ":" in dep:
        setup_part, q_part = dep.split(":", 1)
        return setup_part.strip(), q_part.strip()
    return None, dep.strip()


def topological_questions(
    questions: tuple[SweepQuestion, ...] | list[SweepQuestion],  # Questions forming a DAG
) -> list[SweepQuestion]:  # Questions ordered so every dependency precedes its dependents
    """Validate and topologically sort sweep questions by `depends_on`."""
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
            _, dep_qid = _parse_dep_ref(dep)
            if dep_qid == q.id:
                raise RunFileError(f"sweep question {q.id!r} cannot depend on itself")
            if dep_qid not in by_id:
                raise RunFileError(f"sweep question {q.id!r} depends on unknown question {dep!r}")
            dependents[dep_qid].append(q.id)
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


def wavefront_questions(
    questions: tuple[SweepQuestion, ...] | list[SweepQuestion],  # Questions forming a DAG
) -> list[list[SweepQuestion]]:  # Topological wavefront layers where each layer can run in parallel
    """Group sweep questions into topological wavefront layers based on `depends_on` depth."""
    ordered = topological_questions(questions)
    layer_of: dict[str, int] = {}
    buckets: dict[int, list[SweepQuestion]] = {}
    for q in ordered:
        if not q.depends_on:
            lyr = 0
        else:
            lyr = 1 + max(layer_of[_parse_dep_ref(dep)[1]] for dep in q.depends_on)
        layer_of[q.id] = lyr
        buckets.setdefault(lyr, []).append(q)
    return [buckets[idx] for idx in sorted(buckets)]


def _mermaid_node_id(question_id: str) -> str:
    """Convert a question ID into a valid Mermaid flowchart node identifier."""
    safe = re.sub(r"[^A-Za-z0-9_]", "_", question_id)
    if not safe or safe[0].isdigit():
        safe = f"q_{safe}"
    return safe


def build_sweep_dag(
    spec: SweepSpec,  # Validated sweep specification whose questions form a DAG
) -> dict[str, Any]:  # Structured DAG mapping with nodes, edges and topological order
    """Build a structured topological DAG representation with root, dependent and standalone classes."""
    ordered = topological_questions(spec.questions)
    dependents_map: dict[str, list[str]] = {q.id: [] for q in ordered}
    for q in ordered:
        for dep in q.depends_on:
            _, dep_qid = _parse_dep_ref(dep)
            dependents_map[dep_qid].append(q.id)

    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, str]] = []
    for q in ordered:
        has_deps = len(q.depends_on) > 0
        has_children = len(dependents_map[q.id]) > 0
        if has_deps:
            kind = "dependent"
        elif has_children:
            kind = "root"
        else:
            kind = "standalone"
        nodes.append(
            {
                "id": q.id,
                "kind": kind,
                "depends_on": list(q.depends_on),
                "inputs": [inp.uri for inp in q.inputs],
            }
        )
        for dep in q.depends_on:
            dep_setup, dep_qid = _parse_dep_ref(dep)
            edge: dict[str, str] = {"from": dep_qid, "to": q.id}
            if dep_setup:
                edge["from_setup"] = dep_setup
            edges.append(edge)

    return {
        "nodes": nodes,
        "edges": edges,
        "order": [q.id for q in ordered],
    }


def format_sweep_dag_mermaid(
    spec: SweepSpec,  # Validated sweep specification whose questions form a DAG
) -> str:  # Mermaid flowchart TD definition with root, dependent and standalone classes
    """Render a sweep question DAG as a Mermaid ``flowchart TD`` definition."""
    dag = build_sweep_dag(spec)
    lines: list[str] = ["flowchart TD"]
    id_map: dict[str, str] = {}
    used_ids: set[str] = set()
    by_kind: dict[str, list[str]] = {"root": [], "dependent": [], "standalone": []}

    for node in dag["nodes"]:
        qid = node["id"]
        base_mid = _mermaid_node_id(qid)
        mid = base_mid
        suffix = 2
        while mid in used_ids:
            mid = f"{base_mid}_{suffix}"
            suffix += 1
        used_ids.add(mid)
        id_map[qid] = mid
        label = qid.replace('"', "'")
        lines.append(f'    {mid}["{label}"]')
        by_kind[node["kind"]].append(mid)

    seen_edges: set[tuple[str, str]] = set()
    for edge in dag["edges"]:
        pair = (id_map[edge["from"]], id_map[edge["to"]])
        if pair not in seen_edges:
            seen_edges.add(pair)
            lines.append(f"    {pair[0]} --> {pair[1]}")

    lines.append("    classDef root fill:#dcfce7,stroke:#16a34a,color:#14532d")
    lines.append("    classDef dependent fill:#dbeafe,stroke:#2563eb,color:#1e3a8a")
    lines.append("    classDef standalone fill:#f1f5f9,stroke:#64748b,color:#1e293b")
    for kind in ("root", "dependent", "standalone"):
        if by_kind[kind]:
            lines.append(f"    class {','.join(by_kind[kind])} {kind}")
    return "\n".join(lines)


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
            "agent",
            "backend",
            "model",
            "models",
            "instructions",
            "skills",
            "tools",
            "mcp_servers",
            "provcat_ro_prefixes",
            "llm_models",
            "otel_ingest",
            "workspace_uri",
            "workspace_mode",
            "workspace_export_patch",
            "tool_mode",
            "code_runtime_image",
            "code_pkg_uri",
            "rlm_default_model",
            "direct_mcp_tools",
            "runtime",
            "settings",
            "limits",
            "stream",
            "output_schema",
        }
        unknown = set(raw) - allowed_keys
        if unknown:
            raise RunFileError(f"{where}: setups[{idx}] has unknown keys {sorted(unknown, key=repr)}")
        base_name = raw.get("name")
        agent_uri = raw.get("agent")
        if agent_uri is not None:
            if not isinstance(agent_uri, str) or not agent_uri.strip():
                raise RunFileError(f"{where}: setups[{idx}].agent must be an agent:// URI")
            agent_uri = agent_uri.strip()
        backend = raw.get("backend")
        if not isinstance(base_name, str) or not base_name.strip():
            raise RunFileError(f"{where}: setups[{idx}] requires a string name")
        if agent_uri is None:
            if not isinstance(backend, str) or not backend.strip():
                raise RunFileError(f"{where}: setups[{idx}] requires a string backend")
        else:
            if backend is not None and (not isinstance(backend, str) or not backend.strip()):
                raise RunFileError(f"{where}: setups[{idx}].backend must be a non-empty string when provided")
            backend = backend.strip() if isinstance(backend, str) else ""

        if "models" in raw and "model" in raw:
            raise RunFileError(f"{where}: setups[{idx}] cannot set both model and models")
        if "models" in raw:
            models_raw = raw["models"]
            if (
                not isinstance(models_raw, list)
                or not models_raw
                or not all(isinstance(m, str) and m.strip() for m in models_raw)
            ):
                raise RunFileError(f"{where}: setups[{idx}].models must be a non-empty list of strings without blanks")
            models = list(models_raw)
        elif "model" in raw:
            if not isinstance(raw["model"], str) or not raw["model"].strip():
                raise RunFileError(f"{where}: setups[{idx}].model must be a non-empty string")
            models = [raw["model"]]
        elif agent_uri is not None:
            models = [""]
        elif top_models:
            models = list(top_models)
        else:
            raise RunFileError(f"{where}: setups[{idx}] must specify model, models, or agent")

        skills_raw = raw.get("skills", [])
        if not isinstance(skills_raw, list) or not all(isinstance(s, str) for s in skills_raw):
            raise RunFileError(f"{where}: setups[{idx}].skills must be a list of strings")
        tools_raw = raw.get("tools", [])
        if not isinstance(tools_raw, list) or not all(isinstance(t, str) for t in tools_raw):
            raise RunFileError(f"{where}: setups[{idx}].tools must be a list of strings")
        mcp_raw = raw.get("mcp_servers", [])
        if not isinstance(mcp_raw, list) or not all(isinstance(m, str) for m in mcp_raw):
            raise RunFileError(f"{where}: setups[{idx}].mcp_servers must be a list of strings")
        ro_raw = raw.get("provcat_ro_prefixes", [])
        if not isinstance(ro_raw, list) or not all(isinstance(p, str) for p in ro_raw):
            raise RunFileError(f"{where}: setups[{idx}].provcat_ro_prefixes must be a list of strings")
        llm_models_raw = raw.get("llm_models", [])
        if not isinstance(llm_models_raw, list) or not all(isinstance(m, str) for m in llm_models_raw):
            raise RunFileError(f"{where}: setups[{idx}].llm_models must be a list of model:// URI strings")
        otel_ingest_raw = raw.get("otel_ingest", False)
        if not isinstance(otel_ingest_raw, bool):
            raise RunFileError(f"{where}: setups[{idx}].otel_ingest must be true or false")
        ws_uri_raw = raw.get("workspace_uri")
        if ws_uri_raw is not None and (not isinstance(ws_uri_raw, str) or not ws_uri_raw.strip()):
            raise RunFileError(f"{where}: setups[{idx}].workspace_uri must be a non-empty URI string when provided")
        ws_mode_raw = raw.get("workspace_mode")
        if ws_mode_raw is not None and (not isinstance(ws_mode_raw, str) or not ws_mode_raw.strip()):
            raise RunFileError(f"{where}: setups[{idx}].workspace_mode must be a non-empty string when provided")
        ws_patch_raw = raw.get("workspace_export_patch")
        if ws_patch_raw is not None and not isinstance(ws_patch_raw, bool):
            raise RunFileError(f"{where}: setups[{idx}].workspace_export_patch must be true or false")
        tool_mode_raw = raw.get("tool_mode", "direct")
        if not isinstance(tool_mode_raw, str) or not tool_mode_raw.strip():
            raise RunFileError(f"{where}: setups[{idx}].tool_mode must be 'direct', 'code', or 'hybrid'")
        cri_raw = raw.get("code_runtime_image")
        if cri_raw is not None:
            if not isinstance(cri_raw, str) or not cri_raw.strip().startswith("image://") or not cri_raw.strip()[8:]:
                raise RunFileError(f"{where}: setups[{idx}].code_runtime_image must be a non-empty image:// URI string")
        cpu_raw = raw.get("code_pkg_uri")
        if cpu_raw is not None:
            if (
                not isinstance(cpu_raw, str)
                or not cpu_raw.strip().startswith("code+pkg://")
                or not cpu_raw.strip()[11:]
            ):
                raise RunFileError(f"{where}: setups[{idx}].code_pkg_uri must be a non-empty code+pkg:// URI string")
        rdm_raw = raw.get("rlm_default_model")
        if rdm_raw is not None and (not isinstance(rdm_raw, str) or not rdm_raw.strip()):
            raise RunFileError(f"{where}: setups[{idx}].rlm_default_model must be a non-empty string")
        dmt_raw = raw.get("direct_mcp_tools", [])
        if not isinstance(dmt_raw, list) or not all(isinstance(t, str) for t in dmt_raw):
            raise RunFileError(f"{where}: setups[{idx}].direct_mcp_tools must be a list of '<server>/<tool>' strings")
        setup_rt = raw.get("runtime")
        if setup_rt is not None and (not isinstance(setup_rt, str) or not setup_rt.strip()):
            raise RunFileError(f"{where}: setups[{idx}].runtime must be a non-empty string when provided")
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
                    agent=agent_uri,
                    skills=tuple(skills_raw),
                    mcp_servers=tuple(mcp_raw),
                    provcat_ro_prefixes=tuple(ro_raw),
                    llm_models=tuple(llm_models_raw),
                    otel_ingest=otel_ingest_raw,
                    workspace_uri=ws_uri_raw.strip() if isinstance(ws_uri_raw, str) else None,
                    workspace_mode=ws_mode_raw.strip() if isinstance(ws_mode_raw, str) else None,
                    workspace_export_patch=ws_patch_raw,
                    tool_mode=tool_mode_raw.strip().lower(),
                    code_runtime_image=cri_raw.strip() if isinstance(cri_raw, str) else None,
                    code_pkg_uri=cpu_raw.strip() if isinstance(cpu_raw, str) else None,
                    rlm_default_model=rdm_raw.strip() if isinstance(rdm_raw, str) else None,
                    direct_mcp_tools=tuple(t.strip() for t in dmt_raw),
                    runtime=setup_rt.strip() if isinstance(setup_rt, str) else None,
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
            raise RunFileError(f"{where}: questions[{idx}] has unknown keys {sorted(unknown, key=repr)}")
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
    app: str | None = None  # Optional 5-segment app:// URI
    experiment: str | None = None  # Optional experiment:// URI
    telemetry: dict[str, Any] | None = None  # Optional telemetry narrowing section
    skip_existing: bool = True  # Reuse matching completed runs from QueryableEvidenceStore when True
    project: str | None = None  # Optional cataloged project:// URI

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
        allowed = {"run", "setups", "models", "questions", "app", "project", "experiment", "telemetry", "skip_existing"}
        unknown = set(doc) - allowed
        if unknown:
            raise RunFileError(f"{where}: unknown sections {sorted(unknown, key=repr)}")
        run_sec = doc.get("run") or {}
        if not isinstance(run_sec, dict):
            raise RunFileError(f"{where}: run must be a mapping")
        settings = RunSettings.from_dict(run_sec, where)
        top_models_raw = doc.get("models") or []
        if not isinstance(top_models_raw, list) or not all(isinstance(m, str) for m in top_models_raw):
            raise RunFileError(f"{where}: models must be a list of model strings")
        setups = _parse_setup_entries(doc.get("setups"), top_models_raw, where)
        questions = _parse_question_entries(doc.get("questions"), where)
        setup_names = {s.name for s in setups}
        for q in questions:
            for dep in q.depends_on:
                dep_setup, _ = _parse_dep_ref(dep)
                if dep_setup is not None and dep_setup not in setup_names:
                    raise RunFileError(f"{where}: question {q.id!r} depends_on unknown setup {dep_setup!r} in {dep!r}")

        exp = doc.get("experiment")
        if exp is not None:
            if not isinstance(exp, str) or not exp.startswith("experiment://"):
                raise RunFileError(f"{where}: experiment must be an experiment:// URI")
            check_uri(exp, f"{where}: experiment")
            from provcat import parse as parse_uri

            parsed_exp = parse_uri(exp)
            if not parsed_exp.authority or len(parsed_exp.segments) != 4:
                raise RunFileError(
                    f"{where}: experiment must be a 5-segment experiment://org/domain/env/project/exp_name URI"
                )
        app = doc.get("app")
        if app is not None:
            if not isinstance(app, str) or not app.startswith("app://"):
                raise RunFileError(f"{where}: app must be an app:// URI")
            check_uri(app, f"{where}: app")
            from provcat import parse as parse_uri
            from provevi import RESERVED_APP_NAMES

            parsed_app = parse_uri(app)
            if parsed_app.selector is not None or "?" in app:
                raise RunFileError(f"{where}: app must not carry a ?at= selector")
            if not parsed_app.authority or len(parsed_app.segments) != 4:
                raise RunFileError(f"{where}: app must be a 5-segment app://org/domain/env/project/app_name URI")
            if parsed_app.segments[-1].lower() in RESERVED_APP_NAMES:
                raise RunFileError(f"{where}: app uses reserved app name {parsed_app.segments[-1]!r}")
        project = doc.get("project")
        if project is not None:
            if not isinstance(project, str) or not project.startswith("project://"):
                raise RunFileError(f"{where}: project must be a project:// URI")
            check_uri(project, f"{where}: project")
            from provcat import parse as parse_uri

            parsed_proj = parse_uri(project)
            if parsed_proj.selector is not None or "?" in project:
                raise RunFileError(f"{where}: project must not carry a ?at= selector")
            if not parsed_proj.authority or len(parsed_proj.segments) != 3:
                raise RunFileError(f"{where}: project must be a 4-segment project://org/domain/env/project URI")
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
            project=project,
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
class LintIssue:
    """One error or warning reported by ``lint_sweep_spec()``."""

    severity: str  # "error" or "warning"
    path: str  # Section or dotted field path, e.g. "questions[1].depends_on"
    message: str  # Human-readable diagnostic message

    def to_dict(self) -> dict[str, str]:  # JSON-safe dict with severity, path and message
        """Serialize this lint issue to a plain dictionary."""
        return {"severity": self.severity, "path": self.path, "message": self.message}


@dataclass(frozen=True)
class LintResult:
    """Structured result of ``lint_sweep_spec()`` shared across CLI and UI."""

    ok: bool  # True when no issues have severity == "error"
    issues: tuple[LintIssue, ...] = ()  # Ordered errors and warnings

    def to_dict(self) -> dict[str, Any]:  # JSON-safe dict with ok and issues list
        """Serialize this lint result to a plain dictionary."""
        return {"ok": self.ok, "issues": [i.to_dict() for i in self.issues]}


def lint_sweep_spec(
    source: str | dict[str, Any],  # Raw YAML text or parsed sweep specification dict
    *,
    catalog: Catalog | None = None,  # Optional catalog used to verify referenced URIs resolve
) -> LintResult:  # Structured lint result with ok flag and issues
    """Validate a sweep specification (YAML syntax, DAG acyclicity, setups and optional catalog refs)."""
    issues: list[LintIssue] = []
    doc: Any
    if isinstance(source, str):
        try:
            doc = load_yaml(source)
        except Exception as exc:
            return LintResult(ok=False, issues=(LintIssue("error", "$", f"invalid YAML: {exc}"),))
    else:
        doc = source

    try:
        spec = SweepSpec.from_dict(doc, where="sweep")
    except (RunFileError, ValueError, TypeError) as exc:
        return LintResult(ok=False, issues=(LintIssue("error", "$", str(exc)),))

    has_any_q_mock = any(q.mock_response is not None for q in spec.questions)

    def _lint_code_mode_fields(
        idx_n: int,
        *,
        tm: str,
        cri: str | None,
        cpu: str | None,
        rdm: str | None,
        tools_list: list[str],
        dmt_list: list[str],
        settings_map: dict[str, Any],
    ) -> None:
        """Append Code Mode and mock_response conflict lint issues for one effective setup."""
        has_s_mock = settings_map.get("mock_response") is not None
        if (has_any_q_mock or has_s_mock) and (tm != "direct" or rdm is not None):
            issues.append(
                LintIssue(
                    "error",
                    f"setups[{idx_n}]",
                    "mock_response is forbidden when tool_mode != 'direct' or rlm_default_model is set",
                )
            )
        if tm == "direct":
            if cri is not None:
                issues.append(
                    LintIssue(
                        "error",
                        f"setups[{idx_n}].code_runtime_image",
                        "code_runtime_image requires tool_mode='code' or 'hybrid'",
                    )
                )
            if cpu is not None:
                issues.append(
                    LintIssue(
                        "error", f"setups[{idx_n}].code_pkg_uri", "code_pkg_uri requires tool_mode='code' or 'hybrid'"
                    )
                )
            if dmt_list:
                issues.append(
                    LintIssue(
                        "error",
                        f"setups[{idx_n}].direct_mcp_tools",
                        "direct_mcp_tools is only permitted when tool_mode='hybrid'",
                    )
                )
        elif tm == "code":
            if tools_list:
                issues.append(
                    LintIssue(
                        "error",
                        f"setups[{idx_n}].tools",
                        "tool_mode='code' forbids in-process tools; use tool_mode='hybrid'",
                    )
                )
            if dmt_list:
                issues.append(
                    LintIssue(
                        "error",
                        f"setups[{idx_n}].direct_mcp_tools",
                        "direct_mcp_tools is only permitted when tool_mode='hybrid'",
                    )
                )

    for idx, setup in enumerate(spec.setups):
        if setup.agent:
            continue
        _lint_code_mode_fields(
            idx,
            tm=setup.tool_mode,
            cri=setup.code_runtime_image,
            cpu=setup.code_pkg_uri,
            rdm=setup.rlm_default_model,
            tools_list=setup.tools,
            dmt_list=setup.direct_mcp_tools,
            settings_map=setup.settings,
        )

    if catalog is not None:
        from provcat import ProvcatError

        from .models import ModelResolver

        mres = ModelResolver()
        if spec.experiment:
            try:
                catalog.resolve(spec.experiment)
            except ProvcatError as exc:
                issues.append(LintIssue("error", "experiment", f"cannot resolve {spec.experiment}: {exc}"))
        if spec.project:
            from provevi import read_project

            try:
                read_project(catalog, spec.project)
            except Exception as exc:
                issues.append(LintIssue("error", "project", f"cannot resolve {spec.project}: {exc}"))
        for idx, setup in enumerate(spec.setups):
            ag_manifest = None
            if setup.agent:
                if "?" not in setup.agent and spec.settings.env != "dev":
                    issues.append(
                        LintIssue(
                            "warning",
                            f"setups[{idx}].agent",
                            f"unpinned agent URI {setup.agent!r} uses a moving branch; pin with ?at=commit:...",
                        )
                    )
                try:
                    ag_manifest = mres.resolve_agent(
                        catalog,
                        setup.agent,
                        env=spec.settings.env,
                        mode="lenient",
                        validate_model=not bool(setup.model),
                    )
                except Exception as exc:
                    issues.append(LintIssue("error", f"setups[{idx}].agent", str(exc)))
                if ag_manifest is not None:
                    eff_tm = (
                        setup.tool_mode if setup.tool_mode != "direct" else getattr(ag_manifest, "tool_mode", "direct")
                    )
                    eff_cri = setup.code_runtime_image or getattr(ag_manifest, "code_runtime_image", None)
                    eff_cpu = setup.code_pkg_uri or getattr(ag_manifest, "code_pkg_uri", None)
                    eff_rdm = setup.rlm_default_model or getattr(ag_manifest, "rlm_default_model", None)
                    eff_tools_lint = list(setup.tools) if setup.tools else list(getattr(ag_manifest, "tools", ()))
                    eff_dmt_lint = (
                        list(setup.direct_mcp_tools)
                        if setup.direct_mcp_tools
                        else list(getattr(ag_manifest, "direct_mcp_tools", ()))
                    )
                    _lint_code_mode_fields(
                        idx,
                        tm=eff_tm,
                        cri=eff_cri,
                        cpu=eff_cpu,
                        rdm=eff_rdm,
                        tools_list=eff_tools_lint,
                        dmt_list=eff_dmt_lint,
                        settings_map=setup.settings,
                    )
            eff_model = setup.model or (ag_manifest.model if ag_manifest is not None else "")
            if eff_model:
                if eff_model.startswith("model://"):
                    if setup.model or ag_manifest is None:
                        try:
                            mres.resolve_model(catalog, eff_model, env=spec.settings.env, mode="lenient")
                        except Exception as exc:
                            issues.append(LintIssue("error", f"setups[{idx}].model", str(exc)))
                elif eff_model.startswith("code+pkg://"):
                    from .code_pkg import read_code_pkg

                    try:
                        read_code_pkg(catalog, eff_model, mode="lenient")
                    except Exception as exc:
                        issues.append(LintIssue("error", f"setups[{idx}].model", str(exc)))
                elif "model" in getattr(catalog.resolver, "specs", {}):
                    issues.append(
                        LintIssue(
                            "warning",
                            f"setups[{idx}].model",
                            f"bare model {eff_model!r} is unregistered; strict mode requires model://",
                        )
                    )
            eff_instr = setup.instructions or (ag_manifest.system_prompt if ag_manifest is not None else "")
            if eff_instr and eff_instr.startswith("prompt://"):
                instr_path = (
                    f"setups[{idx}].instructions" if setup.instructions else f"setups[{idx}].agent.system_prompt"
                )
                try:
                    mres.resolve_prompt(catalog, eff_instr, mode="lenient")
                except Exception as exc:
                    issues.append(LintIssue("error", instr_path, str(exc)))
            eff_skills = setup.skills if setup.skills else (ag_manifest.skills if ag_manifest is not None else ())
            skills_prefix = f"setups[{idx}].skills" if setup.skills else f"setups[{idx}].agent.skills"
            for sk_idx, sk in enumerate(eff_skills):
                try:
                    catalog.resolve(sk)
                except ProvcatError as exc:
                    issues.append(LintIssue("error", f"{skills_prefix}[{sk_idx}]", str(exc)))
            eff_mcps = (
                setup.mcp_servers if setup.mcp_servers else (ag_manifest.mcp_servers if ag_manifest is not None else ())
            )
            mcp_prefix = f"setups[{idx}].mcp_servers" if setup.mcp_servers else f"setups[{idx}].agent.mcp_servers"
            if eff_mcps:
                from provcat import read_mcp, validate_mcp_uri

                for m_idx, mcp_uri in enumerate(eff_mcps):
                    try:
                        validate_mcp_uri(mcp_uri)
                        read_mcp(catalog, mcp_uri, strict=False)
                    except (ProvcatError, ValueError) as exc:
                        issues.append(LintIssue("error", f"{mcp_prefix}[{m_idx}]", str(exc)))
            eff_llm_models = (
                setup.llm_models if setup.llm_models else (ag_manifest.llm_models if ag_manifest is not None else ())
            )
            llm_prefix = f"setups[{idx}].llm_models" if setup.llm_models else f"setups[{idx}].agent.llm_models"
            for lm_idx, lm_uri in enumerate(eff_llm_models):
                try:
                    mres.resolve_model(catalog, lm_uri, env=spec.settings.env, mode="lenient")
                except Exception as exc:
                    issues.append(LintIssue("error", f"{llm_prefix}[{lm_idx}]", str(exc)))
            eff_rdm = setup.rlm_default_model or (ag_manifest.rlm_default_model if ag_manifest is not None else None)
            if eff_rdm and eff_rdm.startswith("model://"):
                rdm_path = (
                    f"setups[{idx}].rlm_default_model"
                    if setup.rlm_default_model
                    else f"setups[{idx}].agent.rlm_default_model"
                )
                try:
                    mres.resolve_model(catalog, eff_rdm, env=spec.settings.env, mode="lenient")
                except Exception as exc:
                    issues.append(LintIssue("error", rdm_path, str(exc)))
            eff_cri = setup.code_runtime_image or (ag_manifest.code_runtime_image if ag_manifest is not None else None)
            if eff_cri:
                from provcat import read_image

                cri_path = (
                    f"setups[{idx}].code_runtime_image"
                    if setup.code_runtime_image
                    else f"setups[{idx}].agent.code_runtime_image"
                )
                try:
                    read_image(catalog, eff_cri, mode="lenient")
                except Exception as exc:
                    issues.append(LintIssue("error", cri_path, str(exc)))
            eff_cpu = setup.code_pkg_uri or (ag_manifest.code_pkg_uri if ag_manifest is not None else None)
            if eff_cpu:
                from .code_pkg import read_code_pkg

                cpu_path = f"setups[{idx}].code_pkg_uri" if setup.code_pkg_uri else f"setups[{idx}].agent.code_pkg_uri"
                try:
                    read_code_pkg(catalog, eff_cpu, mode="lenient")
                except Exception as exc:
                    issues.append(LintIssue("error", cpu_path, str(exc)))
        for idx, q in enumerate(spec.questions):
            if q.prompt.startswith("prompt://"):
                try:
                    mres.resolve_prompt(catalog, q.prompt, mode="lenient")
                except Exception as exc:
                    issues.append(LintIssue("error", f"questions[{idx}].prompt", str(exc)))
            if q.instructions and q.instructions.startswith("prompt://"):
                try:
                    mres.resolve_prompt(catalog, q.instructions, mode="lenient")
                except Exception as exc:
                    issues.append(LintIssue("error", f"questions[{idx}].instructions", str(exc)))
            for inp_idx, inp in enumerate(q.inputs):
                try:
                    catalog.resolve(inp.uri)
                except ProvcatError as exc:
                    issues.append(LintIssue("error", f"questions[{idx}].inputs[{inp_idx}]", str(exc)))
    return LintResult(ok=not any(i.severity == "error" for i in issues), issues=tuple(issues))


@dataclass(frozen=True)
class SweepCellResult:
    """Outcome of one (setup, question) cell inside a sweep."""

    setup: str  # Setup / agent name
    model: str  # Model identifier
    question: str  # Question ID
    status: str  # completed, failed, cancelled, skipped_dependency
    run_id: str | None  # Executed or reused run ID, or None if skipped_dependency
    skipped: bool = False  # True when an existing completed run was reused via gap-fill
    parent_run: str | None = None  # Parent DAG coordinator run ID, if any
    depends_on_runs: tuple[str, ...] = ()  # Upstream dependency leaf run IDs staged into this cell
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
            "depends_on_runs": list(self.depends_on_runs),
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
    dag_run_id: str | None = None  # Parent DAG coordinator run ID (run_kind="dag")

    def to_dict(self) -> dict[str, Any]:  # JSON-safe sweep summary and per-cell outcomes
        """Serialize the sweep summary and per-cell results to a JSON-safe dictionary."""
        return {
            "dag_run_id": self.dag_run_id,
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
    store: QueryableEvidenceStore,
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
    catalog: Catalog | None = None,
    env: str | None = None,
    agent_spec: AgentSpec | None = None,
    project: str | None = None,
    profile_pin: str | None = None,
    expected_agent_pinned: str | None = None,
    expected_agent_sha: str | None = None,
    expected_runtime: str | None = None,
    expected_code_pin: str | None = None,
    expected_image_digest: str | None = None,
    expected_image_uri: str | None = None,
    expected_image_yaml_sha256: str | None = None,
    expected_image_id: str | None = None,
    expected_code_dirty: bool = False,
    expected_code_tree_sha256: str | None = None,
) -> dict[str, Any] | None:
    """Find an already-completed sealed matching run in store for provenance-native gap-fill."""

    exp_id = (
        experiment.split("?", 1)[0].removeprefix("experiment://").rstrip("/")
        if isinstance(experiment, str) and experiment
        else None
    )
    exp_pinned = experiment if isinstance(experiment, str) and "?" in experiment else None
    exp_sha256: str | None = None
    if isinstance(experiment, str) and experiment and catalog is not None:
        try:
            from provevi import read_experiment

            pinned_exp = read_experiment(catalog, experiment)
            if exp_pinned is None:
                exp_pinned = pinned_exp.pin
            exp_sha256 = pinned_exp.sha256
        except Exception:
            return None
    canon_app = app.split("?", 1)[0].rstrip("/") if isinstance(app, str) and app else None
    if project is not None:
        canon_project = project.split("?", 1)[0].rstrip("/") if isinstance(project, str) and project else None
    elif canon_app is not None:
        from provevi import ProveviError, project_of_app

        try:
            canon_project = project_of_app(canon_app)
        except ProveviError:
            canon_project = None
    else:
        canon_project = None

    # Resolve current pins AND content digests for inputs, model://, prompt://, and instructions prompt://
    # so moving or unversioned file:// catalog assets never reuse a stale run from an older revision.
    expected_input_digests: tuple[tuple[str, str, str | None, str | None], ...] | None = None
    if catalog is not None and expected_inputs:
        resolved_inp: list[tuple[str, str, str | None, str | None]] = []
        for uri, agent_path in expected_inputs:
            try:
                snap = catalog.snapshot(uri)
            except Exception:
                return None
            resolved_inp.append((uri, agent_path, str(snap.pinned), snap.digest))
        expected_input_digests = tuple(resolved_inp)

    expected_model_pin: str | None = None
    expected_model_sha: str | None = None
    expected_prompt_pin: str | None = None
    expected_prompt_sha: str | None = None
    expected_instr_pin: str | None = None
    expected_instr_sha: str | None = None
    if catalog is not None and agent_spec is not None:
        from .models import ModelResolver

        mres = ModelResolver()
        if agent_spec.model.startswith("model://"):
            try:
                rm = mres.resolve_model(catalog, agent_spec.model, env=env, mode=mode)
            except Exception:
                return None
            expected_model_pin = rm.pinned_uri
            expected_model_sha = rm.sha256
        if agent_spec.prompt.startswith("prompt://"):
            try:
                rp_text, rp_pin = mres.resolve_prompt(catalog, agent_spec.prompt, mode=mode)
            except Exception:
                return None
            expected_prompt_pin = rp_pin
            expected_prompt_sha = hashlib.sha256(rp_text.encode("utf-8")).hexdigest()
        if agent_spec.instructions and agent_spec.instructions.startswith("prompt://"):
            try:
                ri_text, ri_pin = mres.resolve_prompt(catalog, agent_spec.instructions, mode=mode)
            except Exception:
                return None
            expected_instr_pin = ri_pin
            expected_instr_sha = hashlib.sha256(ri_text.encode("utf-8")).hexdigest()
        if not expected_code_dirty:
            from .code_pkg import read_code_pkg, resolve_code_pkg_uri, resolve_container_runtime
            from .runner import _parse_settings_runtime, _select_code_runtime

            code_pkg_uri = resolve_code_pkg_uri(agent_spec.backend, agent_spec.model, agent_spec.settings)
            if code_pkg_uri is not None:
                try:
                    cm = read_code_pkg(catalog, code_pkg_uri, mode=mode)
                    eff_rt = _select_code_runtime(cm, agent_spec.settings, explicit_runtime=expected_runtime, mode=mode)
                except Exception:
                    return None
                if expected_code_pin is None:
                    expected_code_pin = cm.pinned_uri
                expected_runtime = eff_rt
                if expected_runtime == "single_container" and cm.container is not None:
                    try:
                        eff_ct = resolve_container_runtime(cm, catalog=catalog, mode=mode)
                    except Exception:
                        return None
                    if expected_image_digest is None and eff_ct.digest:
                        expected_image_digest = eff_ct.digest
                    img_m = eff_ct.image_manifest
                    if img_m is not None:
                        if expected_image_uri is None:
                            expected_image_uri = img_m.pinned_uri or img_m.uri or None
                        if expected_image_yaml_sha256 is None and img_m.sha256:
                            expected_image_yaml_sha256 = img_m.sha256
                        if expected_image_id is None and img_m.source.kind == "local_daemon" and img_m.image_id:
                            expected_image_id = img_m.image_id
            elif expected_runtime is None:
                try:
                    expected_runtime = _parse_settings_runtime(agent_spec.settings)
                except Exception:
                    return None
    elif agent_spec is not None and expected_runtime is None and not expected_code_dirty:
        from .runner import _parse_settings_runtime

        try:
            expected_runtime = _parse_settings_runtime(agent_spec.settings)
        except Exception:
            return None

    candidates = store.runs_of_agent(agent_id, version=spec_hash)
    for rid in reversed(candidates):
        row = store.run(rid)
        if row is None or row.get("status") != "completed" or row.get("run_kind") == "dag":
            continue
        if row.get("experiment_id") != exp_id:
            continue
        if exp_pinned is not None and row.get("experiment_pin") != exp_pinned:
            continue
        if exp_sha256 is not None and row.get("experiment_sha256") != exp_sha256:
            continue
        if row.get("project_uri") != canon_project:
            continue
        if row.get("app_uri") != canon_app:
            continue
        if row.get("profile_pin") != profile_pin:
            continue
        if row.get("mode") != mode:
            continue
        if parent_run is not None and row.get("parent_run") != parent_run:
            continue
        if bundle_scheme:
            bundle_uri = str(row.get("bundle_uri") or "")
            if not row.get("pinned_bundle") or not bundle_uri.startswith(f"{bundle_scheme}://"):
                continue
        raw_staged = [
            inp
            for inp in store.inputs(rid)
            if inp.get("role") not in ("context_pack", "paged", "workspace")
            and str(inp.get("agent_path") or "") != "/workspace"
            and not str(inp.get("agent_path") or "").startswith(("/context/packs/", "/paged/", "paged:", "/workspace/"))
        ]
        if expected_input_digests is not None:
            staged_digests = tuple(
                (inp["uri"], inp["agent_path"], inp.get("pinned"), inp.get("sha256")) for inp in raw_staged
            )
            if staged_digests != expected_input_digests:
                continue
        else:
            staged = tuple((inp["uri"], inp["agent_path"]) for inp in raw_staged)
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
        matched_created = False
        for line in rec.lines():
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            if ev.get("type") == "run_created":
                ev_data = ev.get("data") or {}
                spec_doc = ev_data.get("spec") or {}
                if spec_doc.get("prompt") != prompt:
                    break
                if expected_model_pin is not None and (
                    ev_data.get("model_pinned") != expected_model_pin
                    or ev_data.get("model_sha256") != expected_model_sha
                ):
                    break
                if expected_prompt_pin is not None and (
                    ev_data.get("prompt_pinned") != expected_prompt_pin
                    or ev_data.get("prompt_sha256") != expected_prompt_sha
                ):
                    break
                if expected_instr_pin is not None and (
                    ev_data.get("instructions_pinned") != expected_instr_pin
                    or ev_data.get("instructions_sha256") != expected_instr_sha
                ):
                    break
                if expected_agent_pinned is not None and (
                    ev_data.get("agent_pinned") != expected_agent_pinned
                    or ev_data.get("agent_sha256") != expected_agent_sha
                ):
                    break
                if ev_data.get("runtime") != expected_runtime:
                    break
                if ev_data.get("code_pin") != expected_code_pin:
                    break
                if ev_data.get("image_digest") != expected_image_digest:
                    break
                if expected_image_uri is not None and ev_data.get("image_uri") != expected_image_uri:
                    break
                if (
                    expected_image_yaml_sha256 is not None
                    and ev_data.get("image_yaml_sha256") != expected_image_yaml_sha256
                ):
                    break
                if expected_image_id is not None:
                    recorded_id = ev_data.get("image_id")
                    if recorded_id is not None:
                        if recorded_id != expected_image_id:
                            break
                    elif ev_data.get("container_image") != expected_image_id:
                        break
                if bool(ev_data.get("code_dirty")) != expected_code_dirty:
                    break
                if expected_code_dirty and ev_data.get("code_tree_sha256") != expected_code_tree_sha256:
                    break
                matched_created = True
                break
        if matched_created:
            return row
    return None


def _run_cost_usd(store: EvidenceStore | None, run_id: str) -> float | None:
    """Sum recorded cost_usd across model_called events for run_id when available."""
    if not isinstance(store, QueryableEvidenceStore):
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


def _resolve_run_folder(
    store: QueryableEvidenceStore, run_id: str, runs_root: Path, *, confine_to_root: bool
) -> Path | None:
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
    store: EvidenceStore | None = None,  # Evidence store (QueryableEvidenceStore enables gap-fill)
    mode: str | None = None,  # Optional evidence mode override ("strict" or "lenient")
    bundle_scheme: str | None = None,  # Optional bundle scheme override
    policy: Any = None,  # Optional operator TelemetryPolicy or file path
    app: str | None = None,  # Optional 5-segment app:// URI override
    project: str | None = None,  # Optional cataloged project:// URI override
    profile_pin: str | None = None,  # Optional resolved profile:// pin recorded on sweep runs
    skip_existing: bool | None = None,  # Override spec.skip_existing when not None
    max_parallel: int = 1,  # Maximum concurrent cells per topological wavefront (>= 1)
    stage_all_outputs: bool = False,  # When True, stage all upstream /output/ files beyond response.txt
    on_cell: Callable[[SweepCellResult], None] | None = None,  # Optional callback after each cell
    secrets_manager: SecretsManager | None = None,  # Optional SecretsManager for leasing model/MCP credentials
    surface: str | None = None,  # Optional app access surface label (for example react_app, api or cli)
    external_facing: bool = False,  # Whether this sweep invocation is exposed to external callers
    orchestrator: Any = None,  # Optional Orchestrator scheduling each wavefront cell via submit()
    runtime_config: Any = None,  # Optional RuntimeConfig attached to cell ExecutionPlans
    runtime: str | None = None,  # Optional runtime label recorded on cell runs and matched by gap-fill
    code_pin: str | None = None,  # Optional pinned code+pkg:// URI recorded on cell runs and matched by gap-fill
    image_digest: str | None = None,  # Optional OCI image digest recorded on cell runs and matched by gap-fill
    code_dir: str | Path | None = None,  # Optional local code package directory for dev workflow runs
    session_id: str | None = None,  # Optional session ID linking coordinator and cell runs
    allow_http_loopback: bool = False,  # Permit http:// loopback MCP servers in BrokerGateway
    node_cache: str | Path | None = None,  # Optional NodeBlobCache root forwarded to orchestrated cell payloads
    tool_registry: Any = None,  # Optional ToolRegistry passed to PydanticAIBackend for tool-using setups
    resolved_image: Any = None,  # Optional single host-verified ResolvedImageContext for container setups
    resolved_images: dict[str, Any] | None = None,  # Optional per-setup ResolvedImageContext map
) -> SweepResult:  # Aggregated sweep outcome
    """Execute a cartesian setups x questions DAG sweep through `DagRunExecutor`."""
    from .executors import DagRunExecutor

    return await DagRunExecutor(
        spec,
        catalog=catalog,
        runs_root=runs_root,
        store=store,
        mode=mode,
        bundle_scheme=bundle_scheme,
        policy=policy,
        app=app,
        project=project,
        profile_pin=profile_pin,
        skip_existing=skip_existing,
        max_parallel=max_parallel,
        stage_all_outputs=stage_all_outputs,
        on_cell=on_cell,
        secrets_manager=secrets_manager,
        surface=surface,
        external_facing=external_facing,
        orchestrator=orchestrator,
        runtime_config=runtime_config,
        runtime=runtime,
        code_pin=code_pin,
        image_digest=image_digest,
        code_dir=code_dir,
        session_id=session_id,
        allow_http_loopback=allow_http_loopback,
        node_cache=node_cache,
        tool_registry=tool_registry,
        resolved_image=resolved_image,
        resolved_images=resolved_images,
    ).execute()


def run_sweep_sync(
    spec: SweepSpec,  # Validated sweep specification
    **kwargs: Any,  # Forwarded to run_sweep()
) -> SweepResult:  # Aggregated sweep outcome
    """Synchronous wrapper around ``run_sweep()`` for CLI and scripting use."""
    return asyncio.run(run_sweep(spec, **kwargs))


async def run_judge_pass(
    store: QueryableEvidenceStore,  # Writable SQLite evidence store receiving assessments
    *,
    run_ids: list[str] | tuple[str, ...],  # Target run IDs to evaluate
    metric_name: str,  # Rubric / assessment metric name
    rubric: str = "",  # Judge instructions / grading rubric
    evaluator: Callable[[str, dict[str, Any]], tuple[Any, str | None]] | None = None,  # Deterministic Python scorer
    judge_spec: AgentSpec | None = None,  # Optional LLM judge AgentSpec executed via SingleRunExecutor
    catalog: Catalog | None = None,  # Catalog passed to SingleRunExecutor and catalog-first bundle reads
    runs_root: str | Path | None = None,  # Runs root passed to SingleRunExecutor and local fallback
    org: str | None = None,  # Org override for judge runs (defaults to target run's org)
    domain: str | None = None,  # Domain override for judge runs (defaults to target run's domain)
    env: str | None = None,  # Env override for judge runs (defaults to target run's env)
    actor: str = "judge@local",  # Actor recorded on judge runs and assessments
    scale_min: float = 0.0,  # Lower bound of numeric score scale
    scale_max: float = 1.0,  # Upper bound of numeric score scale
    max_response_bytes: int = 256 * 1024,  # Maximum bytes read from each run's output/response.txt
    on_assessment: Callable[[dict[str, Any]], None] | None = None,  # Optional progress callback per recorded assessment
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
) -> list[dict[str, Any]]:  # Recorded provevi assessment rows
    """Score a batch of runs via ``CodeJudge`` or ``RubricJudge`` and write assessments."""
    from .executors import CodeJudge, RubricJudge

    if (evaluator is None) == (judge_spec is None):
        raise ProveviError("run_judge_pass requires exactly one of evaluator or judge_spec")
    if evaluator is not None:
        return await CodeJudge(
            store,
            run_ids=run_ids,
            metric_name=metric_name,
            rubric=rubric,
            evaluator=evaluator,
            catalog=catalog,
            runs_root=runs_root,
            actor=actor,
            scale_min=scale_min,
            scale_max=scale_max,
            max_response_bytes=max_response_bytes,
            on_assessment=on_assessment,
        ).execute()
    assert judge_spec is not None
    return await RubricJudge(
        store,
        run_ids=run_ids,
        metric_name=metric_name,
        rubric=rubric,
        judge_spec=judge_spec,
        catalog=catalog,
        runs_root=runs_root,
        org=org,
        domain=domain,
        env=env,
        actor=actor,
        scale_min=scale_min,
        scale_max=scale_max,
        max_response_bytes=max_response_bytes,
        on_assessment=on_assessment,
        secrets_manager=secrets_manager,
        mode=mode,
        bundle_scheme=bundle_scheme,
        policy=policy,
        telemetry=telemetry,
        app=app,
        project=project,
        profile_pin=profile_pin,
        surface=surface,
        external_facing=external_facing,
        runtime=runtime,
        session_id=session_id,
        allow_http_loopback=allow_http_loopback,
        on_judge_run_id=on_judge_run_id,
    ).execute()


def run_judge_pass_sync(
    store: QueryableEvidenceStore,  # Writable SQLite evidence store receiving assessments
    **kwargs: Any,  # Forwarded to run_judge_pass()
) -> list[dict[str, Any]]:  # Recorded provevi assessment rows
    """Synchronous wrapper around ``run_judge_pass()`` for CLI and scripting use."""
    return asyncio.run(run_judge_pass(store, **kwargs))
