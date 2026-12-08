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

__all__ = ["AgentSpec", "InputSpec", "RunFile", "RunSettings", "RunSpec", "StagedInput"]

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
            raise ValueError(f"agent spec: unknown keys {sorted(unknown)}")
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
    env: dict[str, str] = field(default_factory=dict)  # Environment variables for the agent; no backend reads them yet
    skills: list[StagedInput] = field(default_factory=list)  # Staged skill:// folders, read-only
    skills_dir: Path | None = None  # Folder holding staged skills, read-only when present
    agent_skills: str = "/skills"  # Where the agent sees skills_dir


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
    return str(parsed)


def _parse_run_doc(doc: Any, where: str) -> tuple[dict, AgentSpec, Any, str | None, str | None, str | None]:
    """Validate the top-level sections of a parsed run file mapping."""
    if not isinstance(doc, dict):
        raise RunFileError(f"{where}: a run file is a mapping with run and agent sections")
    unknown = set(doc) - {"run", "agent", "telemetry", "experiment", "app", "project"}
    if unknown:
        raise RunFileError(f"{where}: unknown sections {sorted(unknown)}")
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
    if experiment is not None and (not isinstance(experiment, str) or not experiment.startswith("experiment://")):
        raise RunFileError(f"{where}: experiment is the URI of an experiment, which starts with experiment://")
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
            raise RunFileError(f"{where}: unknown keys {sorted(unknown)}")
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
    experiment: str | None = None  # The experiment the run belongs to, experiment://org/team/env/project/name
    app: str | None = None  # Optional user-facing app:// URI (or legacy project app:// URI)
    project: str | None = None  # Optional cataloged project URI, project://org/team/env/name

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
