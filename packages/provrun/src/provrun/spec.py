"""Specs describing what an agent is and what one run of it gets.

``AgentSpec`` is portable data. It says what the agent is, and nothing about
where it runs, so the same spec can go to an in-process backend now and to
Docker or Foundry later. ``RunSpec`` is what a stager makes for one run,
holding the staged inputs, where the agent sees them, and where it writes.
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import yaml
from provevi import ProveviError, check_store_uri
from provevi.telemetry import load_yaml

from .context import check_scheme, check_segment
from .errors import RunFileError, RunSettingError

__all__ = [
    "VALID_TOOL_MODES",
    "AgentSpec",
    "InputSpec",
    "RunFile",
    "RunSettings",
    "RunSpec",
    "StagedInput",
    "build_rerun_spec",
]

VALID_TOOL_MODES: tuple[str, ...] = ("direct", "code", "hybrid")

# A setting with one of these words in its name can carry a credential, for
# example extra_headers with an API key. The spec goes into the evidence, so
# such settings are refused; keys come from the environment of the provider.
_SECRET_SETTING = re.compile(r"key|secret|auth|header|password|credential|extra_body|base_url|api_base", re.I)


@dataclass
class InputSpec:
    """One input of an agent, a catalog URI staged for the agent under /input."""

    uri: str  # The catalog URI of the input
    name: str | None = None  # The name under /input; defaults to the last part of the URI
    mode: str = "mounted_snapshot"  # Access mode for the broker; run_agent refuses pinned_read with RunSettingError


@dataclass
class AgentSpec:
    """What an agent is, including its backend, model, prompt, inputs and tools.

    It says nothing of where the agent runs. A setting whose name can carry a
    credential, such as api_key, raises ValueError."""

    name: str  # The agent's name; the evidence and the access requests record it
    backend: str  # "litellm" or "pydantic-ai", the name of a backend in the entry point group provrun.backends
    model: str  # The model, as the backend names it, such as openai:gpt-4o for pydantic-ai
    prompt: str  # The user prompt
    instructions: str = ""  # The system instructions
    inputs: list[InputSpec] = field(default_factory=list)  # The catalog inputs the agent reads
    tools: list[str] = field(default_factory=list)  # The names of the tools it may call, such as grep_file
    settings: dict[str, Any] = field(default_factory=dict)  # Model settings, for example temperature
    limits: dict[str, Any] = field(default_factory=dict)  # For example request_limit, retries, timeout in seconds
    stream: bool = False  # Ask for the reply in pieces; the evidence still records each whole response
    output_schema: dict[str, Any] | None = None  # Optional JSON Schema mapping describing structured output
    skills: list[str] = field(default_factory=list)  # Optional skill:// folder URIs staged read-only for the agent
    mcp_servers: list[str] = field(default_factory=list)  # Optional mcp:// catalog URIs served via BrokerGateway
    provcat_ro_prefixes: list[str] = field(default_factory=list)  # Optional provcat-ro demand-paging URI prefixes
    llm_models: list[str] = field(default_factory=list)  # Optional model:// URIs served via Host LLM Egress Proxy
    otel_ingest: bool = False  # Opt-in flag to start BrokerGateway OTLP ingest even without MCP or LLM models
    workspace_uri: str | None = None  # Optional catalog folder URI CoW-cloned writable at /workspace
    workspace_mode: str | None = None  # Optional workspace mode ("writable" creates /workspace even without URI)
    workspace_export_patch: bool | None = None  # Optional override for host /output/workspace.patch export
    tool_mode: str = "direct"  # Tool execution mode: "direct", "code", or "hybrid"
    code_runtime_image: str | None = None  # Optional image:// URI for Docker-backed Code Mode runs
    code_pkg_uri: str | None = None  # Optional code+pkg:// URI for bwrap/sandbox-exec Code Mode runs
    rlm_default_model: str | None = None  # Optional default model:// URI or pinned model ID for /llm/complete
    direct_mcp_tools: list[str] = field(default_factory=list)  # Direct MCP tools exposed alongside CodeMode in hybrid

    def __post_init__(self):
        refused = sorted(k for k in self.settings if _SECRET_SETTING.search(k))
        if refused:
            raise ValueError(
                f"agent spec: settings {refused} can carry a credential, and the spec goes into "
                "the evidence; set the key in the environment of the provider instead"
            )
        if self.output_schema is not None and not isinstance(self.output_schema, dict):
            raise TypeError("agent spec: output_schema must be a JSON Schema mapping")
        if not isinstance(self.skills, list) or not all(isinstance(s, str) for s in self.skills):
            raise TypeError("agent spec: skills must be a list of URI strings")
        for s in self.skills:
            check_uri(s, "agent spec: skill")
            if not s.startswith("skill://"):
                raise ValueError(f"agent spec: skill must start with skill://; got {s!r}")
        if not isinstance(self.mcp_servers, list) or not all(isinstance(m, str) for m in self.mcp_servers):
            raise TypeError("agent spec: mcp_servers must be a list of mcp:// URI strings")
        for m in self.mcp_servers:
            check_uri(m, "agent spec: mcp_server")
            if not m.startswith("mcp://"):
                raise ValueError(f"agent spec: mcp_server must start with mcp://; got {m!r}")
        if not isinstance(self.provcat_ro_prefixes, list) or not all(
            isinstance(p, str) for p in self.provcat_ro_prefixes
        ):
            raise TypeError("agent spec: provcat_ro_prefixes must be a list of URI prefix strings")
        from provcat import parse as _parse_uri

        for p in self.provcat_ro_prefixes:
            check_uri(p, "agent spec: provcat_ro_prefix")
            parsed_p = _parse_uri(p)
            if parsed_p.scheme.lower() == "file":
                raise ValueError(f"agent spec: provcat_ro_prefix cannot use file://; got {p!r}")
            if parsed_p.selector is not None:
                raise ValueError(f"agent spec: provcat_ro_prefix must not carry a ?at= selector; got {p!r}")
        if not isinstance(self.llm_models, list) or not all(isinstance(m, str) for m in self.llm_models):
            raise TypeError("agent spec: llm_models must be a list of model:// URI strings")
        cleaned_llm_models: list[str] = []
        for m in self.llm_models:
            clean_m = m.strip()
            check_uri(clean_m, "agent spec: llm_model")
            if not clean_m.startswith("model://"):
                raise ValueError(f"agent spec: llm_model must start with model://; got {m!r}")
            cleaned_llm_models.append(clean_m)
        self.llm_models = cleaned_llm_models
        if not isinstance(self.otel_ingest, bool):
            raise TypeError("agent spec: otel_ingest must be true or false")
        if self.workspace_uri is not None:
            check_uri(self.workspace_uri, "agent spec: workspace_uri")
            self.workspace_uri = self.workspace_uri.strip()
        if self.workspace_mode is not None:
            if not isinstance(self.workspace_mode, str) or self.workspace_mode.strip().lower() != "writable":
                raise ValueError(f"agent spec: workspace_mode must be 'writable', got {self.workspace_mode!r}")
            self.workspace_mode = "writable"
        if self.workspace_export_patch is not None and not isinstance(self.workspace_export_patch, bool):
            raise TypeError("agent spec: workspace_export_patch must be true or false")
        if not isinstance(self.tool_mode, str) or self.tool_mode.strip().lower() not in VALID_TOOL_MODES:
            raise ValueError(f"agent spec: tool_mode must be one of {VALID_TOOL_MODES}, got {self.tool_mode!r}")
        self.tool_mode = self.tool_mode.strip().lower()
        if self.code_runtime_image is not None:
            if not isinstance(self.code_runtime_image, str):
                raise TypeError("agent spec: code_runtime_image must be an image:// URI string")
            clean_cri = self.code_runtime_image.strip()
            check_uri(clean_cri, "agent spec: code_runtime_image")
            if not clean_cri.startswith("image://"):
                raise ValueError(
                    f"agent spec: code_runtime_image must start with image://; got {self.code_runtime_image!r}"
                )
            self.code_runtime_image = clean_cri
        if self.code_pkg_uri is not None:
            if not isinstance(self.code_pkg_uri, str):
                raise TypeError("agent spec: code_pkg_uri must be a code+pkg:// URI string")
            clean_cpu = self.code_pkg_uri.strip()
            check_uri(clean_cpu, "agent spec: code_pkg_uri")
            if not clean_cpu.startswith("code+pkg://"):
                raise ValueError(f"agent spec: code_pkg_uri must start with code+pkg://; got {self.code_pkg_uri!r}")
            self.code_pkg_uri = clean_cpu
        if self.code_runtime_image is not None and self.code_pkg_uri is not None:
            raise ValueError("agent spec: cannot set both code_runtime_image and code_pkg_uri")
        if self.rlm_default_model is not None:
            if not isinstance(self.rlm_default_model, str) or not self.rlm_default_model.strip():
                raise ValueError("agent spec: rlm_default_model must be a non-empty string")
            clean_rdm = self.rlm_default_model.strip()
            if clean_rdm.startswith("model://"):
                check_uri(clean_rdm, "agent spec: rlm_default_model")
            self.rlm_default_model = clean_rdm
        if not isinstance(self.direct_mcp_tools, list) or not all(isinstance(t, str) for t in self.direct_mcp_tools):
            raise TypeError("agent spec: direct_mcp_tools must be a list of '<server>/<tool>' strings")
        cleaned_direct: list[str] = []
        for entry in self.direct_mcp_tools:
            clean_e = entry.strip()
            srv_part, sep, tool_part = clean_e.rpartition("/")
            if not sep or not srv_part.strip() or not tool_part.strip():
                raise ValueError(
                    f"agent spec: direct_mcp_tools entry must be '<server>/<tool>' or 'mcp://.../<tool>', got {entry!r}"
                )
            if srv_part.startswith("mcp://"):
                check_uri(srv_part, "agent spec: direct_mcp_tools")
            cleaned_direct.append(clean_e)
        self.direct_mcp_tools = cleaned_direct

    @classmethod
    def from_dict(
        cls,
        d: dict,  # The agent section of a run file; an input is a URI or a mapping of InputSpec's fields
    ) -> AgentSpec:  # The checked spec
        """Check the types of each key and the input URIs, and make the spec.

        Raises ValueError or TypeError."""
        d = dict(d)
        unknown = set(d) - set(cls.__dataclass_fields__)
        if unknown:
            raise ValueError(f"agent spec: unknown keys {sorted(unknown, key=repr)}")
        for k in ("name", "backend", "model", "prompt", "instructions"):
            if k in d and not isinstance(d[k], str):
                raise TypeError(f"agent spec: {k} must be a string")
        if not isinstance(d.get("stream", False), bool):
            raise TypeError("agent spec: stream must be true or false")
        for k in ("settings", "limits"):
            if k in d and not isinstance(d[k], dict):
                raise TypeError(f"agent spec: {k} must be a mapping")
        if d.get("output_schema") is not None and not isinstance(d["output_schema"], dict):
            raise TypeError("agent spec: output_schema must be a JSON Schema mapping")
        if not isinstance(d.get("tools", []), list) or not all(isinstance(t, str) for t in d.get("tools", [])):
            raise TypeError("agent spec: tools must be a list of names")
        if not isinstance(d.get("skills", []), list) or not all(isinstance(s, str) for s in d.get("skills", [])):
            raise TypeError("agent spec: skills must be a list of URI strings")
        if not isinstance(d.get("mcp_servers", []), list) or not all(
            isinstance(m, str) for m in d.get("mcp_servers", [])
        ):
            raise TypeError("agent spec: mcp_servers must be a list of mcp:// URI strings")
        if not isinstance(d.get("provcat_ro_prefixes", []), list) or not all(
            isinstance(p, str) for p in d.get("provcat_ro_prefixes", [])
        ):
            raise TypeError("agent spec: provcat_ro_prefixes must be a list of URI prefix strings")
        if not isinstance(d.get("llm_models", []), list) or not all(
            isinstance(m, str) for m in d.get("llm_models", [])
        ):
            raise TypeError("agent spec: llm_models must be a list of model:// URI strings")
        if not isinstance(d.get("otel_ingest", False), bool):
            raise TypeError("agent spec: otel_ingest must be true or false")
        if d.get("workspace_uri") is not None and not isinstance(d["workspace_uri"], str):
            raise TypeError("agent spec: workspace_uri must be a URI string")
        if d.get("workspace_mode") is not None and not isinstance(d["workspace_mode"], str):
            raise TypeError("agent spec: workspace_mode must be a string")
        if d.get("workspace_export_patch") is not None and not isinstance(d["workspace_export_patch"], bool):
            raise TypeError("agent spec: workspace_export_patch must be true or false")
        if "tool_mode" in d and not isinstance(d["tool_mode"], str):
            raise TypeError("agent spec: tool_mode must be a string")
        if d.get("code_runtime_image") is not None and not isinstance(d["code_runtime_image"], str):
            raise TypeError("agent spec: code_runtime_image must be an image:// URI string")
        if d.get("code_pkg_uri") is not None and not isinstance(d["code_pkg_uri"], str):
            raise TypeError("agent spec: code_pkg_uri must be a code+pkg:// URI string")
        if d.get("rlm_default_model") is not None and not isinstance(d["rlm_default_model"], str):
            raise TypeError("agent spec: rlm_default_model must be a string")
        if not isinstance(d.get("direct_mcp_tools", []), list) or not all(
            isinstance(t, str) for t in d.get("direct_mcp_tools", [])
        ):
            raise TypeError("agent spec: direct_mcp_tools must be a list of '<server>/<tool>' strings")
        if not isinstance(d.get("inputs", []), list):
            raise TypeError("agent spec: inputs must be a list")
        d["inputs"] = [_input(i) for i in d.get("inputs", [])]
        return cls(**d)

    def to_dict(
        self,
    ) -> dict:  # Every field, the inputs as mappings too
        """The spec as plain values, as run_created records it."""
        out = asdict(self)
        if out.get("output_schema") is None:
            out.pop("output_schema", None)
        if not out.get("skills"):
            out.pop("skills", None)
        if not out.get("mcp_servers"):
            out.pop("mcp_servers", None)
        if not out.get("provcat_ro_prefixes"):
            out.pop("provcat_ro_prefixes", None)
        if not out.get("llm_models"):
            out.pop("llm_models", None)
        if not out.get("otel_ingest"):
            out.pop("otel_ingest", None)
        if out.get("workspace_uri") is None:
            out.pop("workspace_uri", None)
        if out.get("workspace_mode") is None:
            out.pop("workspace_mode", None)
        if out.get("workspace_export_patch") is None:
            out.pop("workspace_export_patch", None)
        if out.get("tool_mode", "direct") == "direct":
            out.pop("tool_mode", None)
        if out.get("code_runtime_image") is None:
            out.pop("code_runtime_image", None)
        if out.get("code_pkg_uri") is None:
            out.pop("code_pkg_uri", None)
        if out.get("rlm_default_model") is None:
            out.pop("rlm_default_model", None)
        if not out.get("direct_mcp_tools"):
            out.pop("direct_mcp_tools", None)
        return out


def check_uri(text, what: str) -> None:
    """Refuse text that is not a provcat URI."""
    from provcat import UriError, parse

    if not isinstance(text, str):
        raise TypeError(f"{what} must be a URI string; got {text!r}")
    try:
        parse(text)
    except UriError as e:
        raise ValueError(f"{what}: {e}") from e


def _input(i) -> InputSpec:
    """Validate and convert a raw YAML input entry into an InputSpec."""
    if isinstance(i, dict):
        for k, v in i.items():
            if not isinstance(v, str) and not (k == "name" and v is None):
                raise TypeError(f"agent spec: input {k} must be a string")
        spec = InputSpec(**i)
    else:
        spec = InputSpec(uri=i)
    check_uri(spec.uri, "agent spec: input")
    return spec


@dataclass(frozen=True)
class StagedInput:
    """One input as a stager staged it for one run."""

    name: str  # Its name under the input folder
    uri: str  # The URI as asked for
    pinned: str  # The physical URI at a fixed version, as the snapshot pinned it
    digest: str  # The SHA-256 of the snapshot, which verify_inputs checks after the run
    kind: str  # "file" or "folder"
    host_path: Path  # Where the backend reads it
    agent_path: str  # Where the agent sees it, for example /input/report.txt


@dataclass
class RunSpec:
    """What a stager makes for one run, and a backend runs.

    It holds the staged inputs, where the agent sees them, and where it writes."""

    run_id: str  # The run's ID
    inputs: list[StagedInput]  # The staged inputs
    input_dir: Path  # The folder that holds the staged inputs, read-only
    output_dir: Path  # The folder the agent writes its results to
    scratch_dir: Path  # The agent's working folder, not part of the bundle
    agent_input: str = "/input"  # Where the agent sees input_dir
    agent_output: str = "/output"  # Where the agent sees output_dir
    agent_scratch: str = "/scratch"  # Where the agent sees scratch_dir
    env: dict[str, str] = field(default_factory=dict, repr=False)  # Leased env vars for backends; excluded from repr
    skills: list[StagedInput] = field(default_factory=list)  # Staged skill:// folders, read-only
    skills_dir: Path | None = None  # Folder holding staged skills, read-only when present
    agent_skills: str = "/skills"  # Where the agent sees skills_dir
    paged_dir: Path | None = None  # Separate sibling folder for demand-paged artifacts, mounted read-only at /paged
    agent_paged: str = "/paged"  # Where the agent sees paged_dir
    context_packs: list[StagedInput] = field(default_factory=list)  # Staged read-only context packs
    context_packs_dir: Path | None = None  # Folder holding staged context packs, read-only when present
    agent_context_packs: str = "/context/packs"  # Where the agent sees context_packs_dir
    workspace_dir: Path | None = None  # Optional mutable workspace separate from /output (symlinks allowed here)
    workspace_source_dir: Path | None = None  # Immutable host baseline snapshot dir used for workspace.patch diffing
    agent_workspace: str = "/workspace"  # Where the agent sees workspace_dir
    tools_dir: Path | None = None  # Optional read-only /tools root directory (supersedes tools_bin_dir when set)
    agent_tools_dir: str = "/tools"  # Where the agent sees tools_dir
    tools_bin_dir: Path | None = None  # Optional read-only helper bin directory mounted at /tools/bin
    agent_tools_bin: str = "/tools/bin"  # Where the agent sees tools_bin_dir
    broker_socket_path: Path | None = None  # Optional per-run Broker Gateway Unix socket mounted into the sandbox
    agent_broker_socket: str = "/run/mahacata/broker.sock"  # Where the sandbox sees broker_socket_path
    broker_url: str | None = None  # Optional Broker Gateway HTTP URL (loopback relay or internal sidecar)
    broker_token: str | None = field(default=None, repr=False)  # Per-run Broker Gateway bearer token
    code_dir: Path | None = None  # Resolved code package directory mounted read-only at /code
    code_manifest: Any = None  # Resolved CodeManifest for code+pkg:// execution
    code_dirty: bool = False  # True when running an unpinned local --code-dir in dev mode
    runtime: str | None = None  # Effective execution runtime (bwrap, sandbox_exec, none, single_container)
    network_mode: str = "none"  # Container network mode (none, internal, host)
    profile: Any = field(default=None, repr=False)  # Optional compiled ProfilePolicy enforced by worker runtimes
    session_id: str | None = None  # Optional multi-turn session ID forwarded to worker request
    parent_run: str | None = None  # Optional parent run ID forwarded to worker request
    execution_id: str | None = None  # Optional orchestration execution ID propagated to container labels
    resolved_image: Any = None  # Optional host-verified ResolvedImageContext for single_container runs
    runtime_inventory: dict[str, Any] | None = None  # Optional runtime_inventory.json payload for sandbox_started
    runtime_inventory_sha256: str | None = None  # Canonical SHA-256 hex digest of runtime_inventory
    code_sandbox_session: Any = field(default=None, repr=False)  # Active CodeSandboxSession for Code Mode runs
    tool_index: dict[str, Any] | None = field(default=None, repr=False)  # Host snapshot of allowed MCP tools
    broker_gateway: Any = field(default=None, repr=False)  # Active host BrokerGateway for hybrid direct MCP calls
    broker_session: Any = field(default=None, repr=False)  # Active host BrokerGatewaySession for turn attribution
    code_venv_dir: Path | None = None  # Optional cached uv virtualenv used for code+pkg Code Mode runs
    _sandbox_started_emitted: bool = field(default=False, init=False, repr=False, compare=False)  # Internal emit guard


def _check_named_uri(value: Any, label: str, scheme: str, where: str) -> str:
    """Validate a selector-free catalog URI with an expected scheme, org, and name."""
    if not isinstance(value, str) or not value.startswith(f"{scheme}://"):
        raise RunFileError(f"{where}: {label} is a URI which starts with {scheme}://")
    from provcat import UriError, parse

    try:
        parsed = parse(value)
    except UriError as e:
        raise RunFileError(f"{where}: {label}: {e}") from e
    if parsed.selector is not None:
        raise RunFileError(f"{where}: {label} must not carry a ?at= selector")
    if not parsed.authority or not parsed.segments:
        raise RunFileError(f"{where}: {label} must include an org and name")
    if scheme == "project" and len(parsed.segments) != 3:
        raise RunFileError(f"{where}: {label} must be a 4-segment project://org/domain/env/project URI")
    if scheme == "app":
        from provevi import RESERVED_APP_NAMES

        if len(parsed.segments) != 4:
            raise RunFileError(f"{where}: {label} must be a 5-segment app://org/domain/env/project/app_name URI")
        if parsed.segments[-1].lower() in RESERVED_APP_NAMES:
            raise RunFileError(f"{where}: {label} uses reserved app name {parsed.segments[-1]!r}")
    return str(parsed).rstrip("/")


def _parse_run_doc(doc: Any, where: str) -> tuple[dict, AgentSpec, Any, str | None, str | None, str | None]:
    """Validate the top-level sections of a parsed run file mapping."""
    if not isinstance(doc, dict):
        raise RunFileError(f"{where}: a run file is a mapping with run and agent sections")
    unknown = set(doc) - {"run", "agent", "telemetry", "experiment", "app", "project"}
    if unknown:
        raise RunFileError(f"{where}: unknown sections {sorted(unknown, key=repr)}")
    if "agent" not in doc:
        raise RunFileError(f"{where}: no agent section")
    run = doc.get("run") or {}
    if not isinstance(run, dict):
        raise RunFileError(f"{where}: the run section must be a mapping")
    if not isinstance(doc["agent"], dict):
        raise RunFileError(f"{where}: the agent section must be a mapping")
    telemetry = doc.get("telemetry")
    if telemetry is not None and not isinstance(telemetry, dict):
        raise RunFileError(f"{where}: the telemetry section must be a mapping")
    experiment = doc.get("experiment")
    if experiment is not None:
        if not isinstance(experiment, str) or not experiment.startswith("experiment://"):
            raise RunFileError(f"{where}: experiment is the URI of an experiment, which starts with experiment://")
        from provcat import UriError, parse

        try:
            parsed_exp = parse(experiment)
        except UriError as e:
            raise RunFileError(f"{where}: experiment: {e}") from e
        if not parsed_exp.authority or len(parsed_exp.segments) != 4:
            raise RunFileError(
                f"{where}: experiment must be a 5-segment experiment://org/domain/env/project/exp_name URI"
            )
    app = _check_named_uri(doc["app"], "app", "app", where) if doc.get("app") is not None else None
    project = _check_named_uri(doc["project"], "project", "project", where) if doc.get("project") is not None else None
    try:
        agent = AgentSpec.from_dict(doc["agent"])
    except (TypeError, ValueError) as e:
        raise RunFileError(f"{where}: the agent section: {e}") from e
    return dict(run), agent, telemetry, experiment, app, project


def _read_run_file(path: Path) -> tuple[dict, AgentSpec, Any, str | None, str | None, str | None]:
    """Read and validate the top-level sections of a YAML run file."""
    path = Path(path)
    try:
        doc = load_yaml(path.read_text()) or {}
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as e:
        raise RunFileError(f"cannot read the run file {path}: {e}") from e
    return _parse_run_doc(doc, str(path))


def load_run_file(path: Path) -> tuple[dict, AgentSpec]:
    """Read a run file: a ``run`` section with org, domain, env and actor, an
    ``agent`` section that is an agent spec, and optional ``telemetry``,
    ``experiment``, ``project`` and ``app`` sections, which ``RunFile.load`` keeps. A key written twice is refused. The
    run section comes back as it is written; ``RunFile.load`` also checks it."""
    run, agent, _, _, _, _ = _read_run_file(path)
    return run, agent


@dataclass(frozen=True)
class RunSettings:
    """The run section of a run file, holding who runs, where, and what else the stub broker allows."""

    org: str  # The org, one part of the run URI
    domain: str  # The domain, one part of the run URI
    env: str  # The environment, one part of the run URI, such as dev or prod
    actor: str  # Who runs it
    allow: tuple[str, ...] = ()  # More URIs the stub broker allows, besides the agent's inputs
    bundle_scheme: str | None = None  # A logical scheme to write the bundle through; None keeps it in the run folder
    store: str | None = None  # The evidence store, such as sqlite:///evidence.db; the file store if None
    profile_pin: str | None = None  # Optional resolved profile:// pin recorded on the run

    KEYS = ("org", "domain", "env", "actor", "allow", "bundle_scheme", "store", "profile_pin")

    @classmethod
    def from_dict(
        cls,
        d: dict,  # The run section of a run file
        where: str = "the run section",  # What to call it in an error
    ) -> RunSettings:  # The checked settings
        "Check the run section and make the settings. Raises RunFileError."
        unknown = set(d) - set(cls.KEYS)
        if unknown:
            raise RunFileError(f"{where}: unknown keys {sorted(unknown, key=repr)}")
        missing = [k for k in ("org", "domain", "env", "actor") if not d.get(k)]
        if missing:
            raise RunFileError(f"{where} needs {missing}")
        for k in ("org", "domain", "env", "actor", "bundle_scheme", "store", "profile_pin"):
            if d.get(k) is not None and not isinstance(d[k], str):
                raise RunFileError(f"{where}: {k} must be a string")
        allow = d.get("allow") or []
        if not isinstance(allow, list) or not all(isinstance(a, str) for a in allow):
            raise RunFileError(f"{where}: allow must be a list of URIs")
        profile_pin = d.get("profile_pin")
        if profile_pin is not None and not profile_pin.startswith("profile://"):
            raise RunFileError(f"{where}: profile_pin must start with profile://")
        try:
            for k in ("org", "domain", "env"):
                check_segment(k, d[k])
            if d.get("bundle_scheme") is not None:
                check_scheme(d["bundle_scheme"])
            for a in allow:
                check_uri(a, "allow")
            if d.get("store") is not None:
                check_store_uri(d["store"])
            if profile_pin is not None:
                check_uri(profile_pin, "profile_pin")
        except (RunSettingError, ProveviError, TypeError, ValueError) as e:
            raise RunFileError(f"{where}: {e}") from e
        return cls(
            d["org"],
            d["domain"],
            d["env"],
            d["actor"],
            tuple(allow),
            d.get("bundle_scheme"),
            d.get("store"),
            profile_pin,
        )


@dataclass(frozen=True)
class RunFile:
    """A checked run file with its run settings and its agent spec."""

    settings: RunSettings  # The run section
    agent: AgentSpec  # The agent section
    telemetry: dict | None = None  # The telemetry section, which narrows the operator's policy
    experiment: str | None = None  # The experiment the run belongs to, experiment://org/domain/env/project/name
    app: str | None = None  # Optional 5-segment user-facing app://org/domain/env/project/app_name URI
    project: str | None = None  # Optional cataloged project URI, project://org/domain/env/name

    @classmethod
    def from_dict(
        cls,
        doc: dict[str, Any],  # In-memory mapping with run, agent and optional lineage sections
        where: str = "run file",  # Label included in validation error messages
    ) -> RunFile:  # The checked run file
        """Validate an in-memory run mapping without writing a temporary file.

        Raises RunFileError, including when ``agent.settings`` holds secret-like keys."""
        run, agent, telemetry, experiment, app, project = _parse_run_doc(doc, where)
        return cls(RunSettings.from_dict(run, f"{where}: the run section"), agent, telemetry, experiment, app, project)

    @classmethod
    def from_yaml(
        cls,
        text: str,  # YAML text describing a run file (duplicate keys are refused)
        where: str = "run file",  # Label included in validation error messages
    ) -> RunFile:  # The checked run file
        """Parse and validate a YAML run file string without writing a temporary file.

        Raises RunFileError on invalid YAML, duplicate keys or invalid fields."""
        try:
            doc = load_yaml(text) or {}
        except yaml.YAMLError as e:
            raise RunFileError(f"cannot read {where}: {e}") from e
        return cls.from_dict(doc, where=where)

    @classmethod
    def load(
        cls,
        path: str | Path,  # The run file, in YAML
    ) -> RunFile:  # The checked run file
        """Read and check a run file.

        Raises RunFileError. The telemetry section is checked against the policy, and the experiment is pinned,
        when the run starts."""
        run, agent, telemetry, experiment, app, project = _read_run_file(Path(path))
        return cls(RunSettings.from_dict(run, f"{path}: the run section"), agent, telemetry, experiment, app, project)


def build_rerun_spec(
    store: Any,  # Open provevi EvidenceStore (SqliteStore or FileStore)
    run_id: str,  # Recorded leaf run ID to reconstruct a run file from
    *,
    runs_dir: Path | None = None,  # Runs root folder when store is not queryable
    actor_override: str | None = None,  # Optional actor string replacing the original run's actor
    org_fallback: str = "default",  # Fallback org when missing from recorded run_created data
) -> dict[str, Any]:  # Validated plain run-file mapping ready for RunFile.from_dict or YAML export
    """Reconstruct a validated ``RunFile`` mapping from a recorded run's ``run_created`` event."""
    from provevi import EvidenceEvent, ProveviError, QueryableEvidenceStore, find_run
    from provevi.store import FolderRecord

    row: dict[str, Any] | None = None
    staged_inputs: list[dict[str, Any]] = []
    if isinstance(store, QueryableEvidenceStore):
        row = store.run(run_id)
        if row is None:
            raise ProveviError(f"no run {run_id!r} in evidence store")
        if row.get("run_kind") == "dag":
            raise ProveviError(f"run {run_id!r} is a DAG coordinator run; specify a leaf run ID")
        record = store.read_run(run_id)
        staged_inputs = store.inputs(run_id)
    else:
        eff_runs_dir = runs_dir if runs_dir is not None else getattr(store, "root", None)
        folder = find_run(run_id, eff_runs_dir)
        ev_dir = folder / "evidence" if (folder / "evidence").is_dir() else folder
        record = FolderRecord(ev_dir)

    created_ev: EvidenceEvent | None = None
    event_inputs: list[dict[str, Any]] = []
    event_ws_pinned: str | None = None
    bundle_uri: str | None = row.get("bundle_uri") if row is not None else None
    for line in record.lines():
        try:
            ev = EvidenceEvent.from_line(line)
        except (ValueError, TypeError):
            continue
        if ev.type == "run_created" and created_ev is None:
            created_ev = ev
        elif ev.type == "input_staged":
            ap = str(ev.data.get("agent_path") or "")
            refs = list(ev.refs or [])
            if ev.data.get("role") == "workspace" or ap == "/workspace" or ap.startswith("/workspace/"):
                if event_ws_pinned is None and len(refs) >= 2 and isinstance(refs[1], str) and refs[1]:
                    event_ws_pinned = refs[1]
                continue
            if ev.data.get("role") in ("skill", "context_pack", "paged") or ap.startswith(
                ("/skills/", "/context/packs/", "/paged/", "paged:")
            ):
                continue
            event_inputs.append(
                {
                    "uri": refs[0] if len(refs) >= 1 else None,
                    "pinned": refs[1] if len(refs) >= 2 else None,
                    "agent_path": ev.data.get("agent_path"),
                }
            )
        elif ev.type in ("run_completed", "run_failed", "run_paused", "bundle_written") and bundle_uri is None:
            b = ev.data.get("bundle")
            if isinstance(b, str) and "://" in b:
                bundle_uri = b

    if created_ev is None:
        raise ProveviError(f"run {run_id!r} has no run_created event")
    d = created_ev.data
    if d.get("run_kind") == "dag":
        raise ProveviError(f"run {run_id!r} is a DAG coordinator run; specify a leaf run ID")
    spec_dict = d.get("spec") if isinstance(d.get("spec"), dict) else {}
    params = (row.get("params") or {}) if row is not None else {}
    run_env = str(d.get("env") or (row.get("env") if row else None) or "dev")

    raw_inputs = staged_inputs if staged_inputs else event_inputs
    rerun_inputs: list[dict[str, Any]] = []
    staged_ws_pinned: str | None = event_ws_pinned
    for inp in raw_inputs:
        agent_path = str(inp.get("agent_path") or "")
        if inp.get("role") == "workspace" or agent_path == "/workspace" or agent_path.startswith("/workspace/"):
            p_ws = inp.get("pinned")
            if staged_ws_pinned is None and isinstance(p_ws, str) and p_ws:
                staged_ws_pinned = p_ws
            continue
        if inp.get("role") in ("skill", "context_pack", "paged") or agent_path.startswith(
            ("/skills/", "/context/packs/", "/paged/", "paged:")
        ):
            continue
        logical_uri = inp.get("uri")
        pinned_uri = inp.get("pinned")
        chosen_uri = (pinned_uri or logical_uri) if run_env == "dev" else logical_uri
        if not isinstance(chosen_uri, str) or not chosen_uri:
            continue
        entry: dict[str, Any] = {"uri": chosen_uri}
        if agent_path:
            entry["name"] = Path(agent_path).name
        rerun_inputs.append(entry)
    if not rerun_inputs and isinstance(spec_dict.get("inputs"), list):
        for orig in spec_dict["inputs"]:
            if isinstance(orig, dict) and isinstance(orig.get("uri"), str):
                entry = {"uri": orig["uri"]}
                if orig.get("name"):
                    entry["name"] = orig["name"]
                rerun_inputs.append(entry)
            elif isinstance(orig, str):
                rerun_inputs.append({"uri": orig})

    agent_section: dict[str, Any] = {
        "name": spec_dict.get("name") or d.get("agent") or params.get("agent") or "agent",
        "backend": spec_dict.get("backend") or d.get("backend") or params.get("backend") or "litellm",
        "model": spec_dict.get("model") or params.get("model") or "gpt-4o-mini",
        "prompt": spec_dict.get("prompt") or "",
        "instructions": spec_dict.get("instructions") or "",
        "inputs": rerun_inputs,
        "tools": list(spec_dict.get("tools") or []),
        "settings": dict(spec_dict.get("settings") or {}),
        "limits": dict(spec_dict.get("limits") or {}),
        "stream": bool(spec_dict.get("stream", False)),
    }
    if spec_dict.get("skills"):
        agent_section["skills"] = list(spec_dict["skills"])
    if spec_dict.get("mcp_servers"):
        agent_section["mcp_servers"] = list(spec_dict["mcp_servers"])
    if spec_dict.get("provcat_ro_prefixes"):
        agent_section["provcat_ro_prefixes"] = list(spec_dict["provcat_ro_prefixes"])
    if spec_dict.get("llm_models"):
        agent_section["llm_models"] = list(spec_dict["llm_models"])
    if spec_dict.get("otel_ingest"):
        agent_section["otel_ingest"] = bool(spec_dict["otel_ingest"])
    if spec_dict.get("workspace_uri"):
        ws_logical = str(spec_dict["workspace_uri"])
        ws_scheme = ws_logical.split("://", 1)[0] if "://" in ws_logical else ""
        use_ws_pin = (
            run_env == "dev"
            and staged_ws_pinned is not None
            and "://" in staged_ws_pinned
            and staged_ws_pinned.split("://", 1)[0] == ws_scheme
        )
        agent_section["workspace_uri"] = staged_ws_pinned if use_ws_pin else ws_logical
    if spec_dict.get("workspace_mode"):
        agent_section["workspace_mode"] = str(spec_dict["workspace_mode"])
    if spec_dict.get("workspace_export_patch") is not None:
        agent_section["workspace_export_patch"] = bool(spec_dict["workspace_export_patch"])
    if spec_dict.get("tool_mode") and str(spec_dict["tool_mode"]).strip().lower() != "direct":
        agent_section["tool_mode"] = str(spec_dict["tool_mode"]).strip().lower()
    if spec_dict.get("code_runtime_image"):
        agent_section["code_runtime_image"] = str(spec_dict["code_runtime_image"])
    if spec_dict.get("code_pkg_uri"):
        agent_section["code_pkg_uri"] = str(spec_dict["code_pkg_uri"])
    if spec_dict.get("rlm_default_model"):
        agent_section["rlm_default_model"] = str(spec_dict["rlm_default_model"])
    if spec_dict.get("direct_mcp_tools"):
        agent_section["direct_mcp_tools"] = list(spec_dict["direct_mcp_tools"])
    if spec_dict.get("output_schema") is not None:
        agent_section["output_schema"] = dict(spec_dict["output_schema"])

    run_section: dict[str, Any] = {
        "org": str(d.get("org") or (row.get("org") if row else None) or org_fallback),
        "domain": str(d.get("domain") or (row.get("domain") if row else None) or "default"),
        "env": run_env,
        "actor": str(actor_override or created_ev.actor or (row.get("actor") if row else None) or "local"),
    }
    if isinstance(bundle_uri, str) and "://" in bundle_uri:
        scheme = bundle_uri.split("://", 1)[0]
        if scheme != "file":
            run_section["bundle_scheme"] = scheme
    prof_pin = d.get("profile_pin") or (row.get("profile_pin") if row else None)
    if isinstance(prof_pin, str) and prof_pin.startswith("profile://"):
        run_section["profile_pin"] = prof_pin

    run_file_doc: dict[str, Any] = {"run": run_section, "agent": agent_section}
    proj_uri = d.get("project") or (row.get("project_uri") if row else None)
    app_inst = d.get("app_instance") or (row.get("app_uri") if row else None)
    if isinstance(proj_uri, str) and proj_uri.startswith("project://"):
        run_file_doc["project"] = proj_uri
    if isinstance(app_inst, str) and app_inst.startswith("app://"):
        run_file_doc["app"] = app_inst

    exp_pin = d.get("experiment_pin") or (row.get("experiment_pin") if row else None)
    exp_raw = d.get("experiment") or (row.get("experiment_id") if row else None)
    if isinstance(exp_pin, str) and exp_pin.startswith("experiment://"):
        run_file_doc["experiment"] = exp_pin
    elif isinstance(exp_raw, str) and exp_raw:
        run_file_doc["experiment"] = exp_raw if exp_raw.startswith("experiment://") else f"experiment://{exp_raw}"

    RunFile.from_dict(run_file_doc, where=f"rerun-spec({run_id})")
    return run_file_doc
