"""An experiment: a question a team asks again and again in a project.

An experiment is a folder in the catalog, at a logical URI such as
``experiment://acme/risk/dev/credit/q``, holding one file, ``experiment.yaml``.
A commit of the folder is a version, so the folder must be in a store with
commits. The file says what every run of the experiment shares::

    kind: agent-eval
    description: Does a retrieval step raise accuracy on the revenue questions?
    inputs:
      - data+table://acme/risk/dev/evals/revenue
    metrics: [accuracy]

``kind`` is ``agent-eval``, an agentic experiment for evals, or ``ml``, a
machine-learning experiment. The file holds no agent spec, so one experiment
can try many agents. ``write_experiment`` writes and commits the file, and
``read_experiment`` reads it at a pin. A run names its experiment beside its
agent, and records the pin and the file's hash in ``run_created``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import yaml

from .errors import ProveviError
from .events import sha256_bytes

if TYPE_CHECKING:
    from provcat import Catalog

__all__ = [
    "KINDS",
    "Experiment",
    "PinnedExperiment",
    "experiments_compatible",
    "read_experiment",
    "write_experiment",
]

#: The kinds of experiment.
KINDS = ("agent-eval", "ml")

#: The name of the experiment's file in its folder.
FILE = "experiment.yaml"

_KEYS = ("kind", "description", "inputs", "metrics", "project", "app", "type")


def _check_optional_project(value: Any, *, label: str = "app") -> str | None:
    """Validate an optional project:// or legacy app:// URI declared in experiment.yaml."""
    if value is None:
        return None
    from provcat import UriError, parse

    if not isinstance(value, str) or not (value.startswith("project://") or value.startswith("app://")):
        raise ProveviError(f"an experiment's {label} must be a project:// or app:// URI, not {value!r}")
    try:
        parsed = parse(value)
    except UriError as exc:
        raise ProveviError(f"an experiment's {label} is not a valid URI: {exc}") from exc
    if parsed.selector is not None:
        raise ProveviError(f"an experiment's {label} must not carry a ?at= selector: {value!r}")
    if not parsed.authority or not parsed.segments:
        raise ProveviError(f"an experiment's {label} must include an org and name: {value!r}")
    return str(parsed)


def _check_optional_type(value: Any) -> str | None:
    """Validate an optional freeform compatibility tag declared in experiment.yaml."""
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip() or any(ch in value for ch in ("\x00", "\r", "\n")):
        raise ProveviError("an experiment's type must be non-empty single-line text")
    return value.strip()


@dataclass(frozen=True)
class Experiment:
    """What every run of an experiment shares.

    Raises ProveviError for a kind, a description, inputs, metrics, app or type that are not valid, and
    TypeError for inputs or metrics that are not a list or a tuple of texts and cannot be looped over."""

    kind: str  # One of `KINDS`: `agent-eval` or `ml`
    description: str  # The question the experiment asks; not empty
    inputs: tuple[str, ...] = field(default=())  # The logical URIs that each run reads, such as an eval set
    metrics: tuple[str, ...] = field(default=())  # The names of the metrics each run reports, such as `accuracy`
    app: str | None = None  # Deprecated alias for project (project:// or legacy app:// URI)
    type: str | None = None  # Optional freeform compatibility tag for comparing runs across experiments
    project: str | None = None  # Optional project:// URI owning this experiment

    def __post_init__(self):
        if self.kind not in KINDS:
            raise ProveviError(f"an experiment's kind is {' or '.join(KINDS)}, not {self.kind!r}")
        if not isinstance(self.description, str) or not self.description.strip():
            raise ProveviError("an experiment needs a description")
        for name, values in (("inputs", self.inputs), ("metrics", self.metrics)):
            if isinstance(values, str) or not all(isinstance(v, str) and v for v in values):
                raise ProveviError(f"an experiment's {name} must be a list of texts")
        object.__setattr__(self, "inputs", tuple(self.inputs))
        object.__setattr__(self, "metrics", tuple(self.metrics))
        raw_proj = self.project if self.project is not None else self.app
        label = "project" if self.project is not None else "app"
        canon = _check_optional_project(raw_proj, label=label)
        object.__setattr__(self, "project", canon)
        object.__setattr__(self, "app", canon)
        object.__setattr__(self, "type", _check_optional_type(self.type))

    def to_dict(self) -> dict[str, Any]:  # Mapping matching experiment.yaml; unset project and type are omitted
        """The experiment as the mapping its file holds."""
        out: dict[str, Any] = {
            "kind": self.kind,
            "description": self.description,
            "inputs": list(self.inputs),
            "metrics": list(self.metrics),
        }
        if self.project is not None:
            if self.project.startswith("project://"):
                out["project"] = self.project
            else:
                out["app"] = self.project
        if self.type is not None:
            out["type"] = self.type
        return out

    def to_bytes(self) -> bytes:  # The YAML, in UTF-8
        """The file, as YAML with its keys in a fixed order."""
        return yaml.safe_dump(self.to_dict(), sort_keys=False, allow_unicode=True).encode()

    @classmethod
    def from_bytes(
        cls,
        raw: bytes,  # The bytes of an `experiment.yaml`
        where: str = "the experiment",  # What to call the file in an error, such as its pinned URI
    ) -> Experiment:  # The experiment the file holds
        """Read the experiment in a file.

        Raises ProveviError for a file that is not an experiment, or has a key it does not know."""
        try:
            data = yaml.safe_load(raw.decode("utf-8"))
        except (UnicodeDecodeError, yaml.YAMLError) as e:
            raise ProveviError(f"{where} is not YAML: {e}") from e
        if not isinstance(data, dict):
            raise ProveviError(f"{where} is not a mapping")
        unknown = sorted(set(data) - set(_KEYS), key=str)
        if unknown:
            raise ProveviError(f"{where} has keys an experiment does not have: {', '.join(map(str, unknown))}")
        for name in ("inputs", "metrics"):
            if data.get(name) is not None and not isinstance(data[name], list):
                raise ProveviError(f"{where}: an experiment's {name} must be a list of texts")
        try:
            return cls(
                data.get("kind"),
                data.get("description"),
                tuple(data.get("inputs") or ()),
                tuple(data.get("metrics") or ()),
                app=data.get("app"),
                type=data.get("type"),
                project=data.get("project"),
            )
        except ProveviError as e:
            raise ProveviError(f"{where}: {e}") from None
        except TypeError as e:
            raise ProveviError(f"{where}: an experiment's inputs and metrics must be lists of texts") from e


@dataclass(frozen=True)
class PinnedExperiment:
    """An experiment as one version holds it."""

    uri: str  # The experiment's URI, with no selector
    pin: str  # The URI pinned to the version, with `?at=commit:`
    sha256: str  # The SHA-256 of `experiment.yaml` at that version
    experiment: Experiment  # The experiment that file holds


def _compat_fields(item: Experiment | PinnedExperiment | dict[str, Any]) -> tuple[str | None, str | None, str | None]:
    """Extract (uri, project_or_app, type) from an Experiment, PinnedExperiment or query dict."""
    if isinstance(item, PinnedExperiment):
        return item.uri, item.experiment.project, item.experiment.type
    if isinstance(item, Experiment):
        return None, item.project, item.type
    if isinstance(item, dict):
        uri = item.get("uri") if isinstance(item.get("uri"), str) and item.get("uri") else None
        proj = item.get("project") or item.get("project_uri") or item.get("app") or item.get("app_uri")
        exp_type = item.get("type") or item.get("exp_type")
        return (
            uri,
            proj if isinstance(proj, str) and proj else None,
            exp_type if isinstance(exp_type, str) and exp_type else None,
        )
    raise ProveviError(f"cannot check compatibility of {type(item).__name__}")


def experiments_compatible(
    first: Experiment | PinnedExperiment | dict[str, Any],  # First experiment to compare
    second: Experiment | PinnedExperiment | dict[str, Any],  # Second experiment to compare
) -> bool:  # True when runs of first and second are comparable
    """Return True when two experiments share the same URI, the same ``app`` or the same ``type``."""
    uri_a, app_a, type_a = _compat_fields(first)
    uri_b, app_b, type_b = _compat_fields(second)
    if uri_a is not None and uri_a == uri_b:
        return True
    if app_a is not None and app_a == app_b:
        return True
    if type_a is not None and type_a == type_b:
        return True
    return False


def _folder(uri: str) -> str:
    """The experiment's URI with no selector. Raises ProveviError for one
    that is not an experiment's."""
    if not isinstance(uri, str) or not uri.startswith("experiment://"):
        raise ProveviError(f"{uri!r} is not an experiment's URI, which starts with experiment://")
    base = uri.split("?", 1)[0]
    if base.endswith("/" + FILE):
        raise ProveviError(f"{uri}: name the experiment's folder, not its file")
    return base


def write_experiment(
    catalog: Catalog,  # The catalog to write through
    uri: str,  # The experiment's folder, such as `experiment://acme/risk/dev/credit/q`, with no `?at=`
    experiment: Experiment,  # The experiment to write
    message: str,  # The commit message
) -> PinnedExperiment:  # The new version, as `read_experiment` reads it
    """Write an experiment's file in its folder, and commit the folder.

    The catalog's hooks see the write and the commit. Raises ProveviError, and provcat's errors, as for a
    store with no commits."""
    base = _folder(uri)
    if "?" in uri:
        raise ProveviError(f"{uri}: write an experiment at its URI, with no ?at=")
    raw = experiment.to_bytes()
    catalog.put(f"{base}/{FILE}", raw)
    catalog.commit(base, message)
    return read_experiment(catalog, base)


def read_experiment(
    catalog: Catalog,  # The catalog to read through
    uri: str,  # The experiment's folder, with `?at=` to name a version
) -> PinnedExperiment:  # The experiment, its pin and its file's hash
    """Read an experiment at a pinned version.

    The version is the newest, or the one that the URI's ``?at=`` names. Raises ProveviError for a store whose
    pin names no version, as a file store's does."""
    base = _folder(uri)
    pinned = str(catalog.pin(uri))
    if "?at=commit:" not in pinned:
        raise ProveviError(f"{uri}: its store has no commits, so the experiment cannot be pinned")
    selector = pinned.split("?at=", 1)[1]
    pin = f"{base}?at={selector}"
    raw = catalog.read(f"{base}/{FILE}?at={selector}")
    return PinnedExperiment(base, pin, sha256_bytes(raw), Experiment.from_bytes(raw, f"{pin}/{FILE}"))


def experiment_problems(catalog, created_data: dict) -> list[str]:
    """What is wrong with the experiment that a run's run_created data names:
    a pin that cannot be read, a file whose hash differs from the one the
    run recorded, or experiment_project/experiment_app/experiment_type that
    differs from the pinned experiment.yaml. An empty list for a run that
    names no experiment."""
    uri, pin, digest = (created_data.get(k) for k in ("experiment", "experiment_pin", "experiment_sha256"))
    if uri is None and pin is None and digest is None:
        if any(created_data.get(k) is not None for k in ("experiment_project", "experiment_app", "experiment_type")):
            return ["the run records experiment_project, experiment_app or experiment_type without an experiment"]
        return []
    if not all(isinstance(x, str) and x for x in (uri, pin, digest)):
        return ["the run names an experiment without its URI, its pin and its hash"]
    try:
        base = _folder(pin)
        if base != _folder(uri):
            return [f"the experiment's pin {pin} is not of {uri}"]
        if "?at=commit:" not in pin or "&" in pin or "#" in pin:
            return [f"the experiment's pin {pin} names no commit"]
        if "?at=commit:" in uri and uri != pin:
            return [f"the run named {uri}, but its pin is {pin}"]
        raw = catalog.read(f"{base}/{FILE}?at={pin.split('?at=', 1)[1]}")
    except Exception as e:  # provcat raises its own errors, and the store may be unreachable
        return [f"cannot read the experiment at {pin}: {e}"]
    if sha256_bytes(raw) != digest:
        return [f"the experiment at {pin} has changed: its hash is not {digest}"]
    try:
        parsed = Experiment.from_bytes(raw, f"{pin}/{FILE}")
    except ProveviError as e:
        return [str(e)]
    problems: list[str] = []
    expected_owner = parsed.project or parsed.app
    recorded_project = created_data.get("experiment_project")
    recorded_app = created_data.get("experiment_app")
    if expected_owner is None:
        if recorded_project is not None:
            problems.append(f"the run's experiment_project is {recorded_project!r}, and {pin} says None")
        if recorded_app is not None:
            problems.append(f"the run's experiment_app is {recorded_app!r}, and {pin} says None")
    elif expected_owner.startswith("project://"):
        if recorded_project != expected_owner:
            problems.append(f"the run's experiment_project is {recorded_project!r}, and {pin} says {expected_owner!r}")
        if recorded_app is not None and recorded_app != expected_owner:
            problems.append(f"the run's experiment_app is {recorded_app!r}, and {pin} says {expected_owner!r}")
    else:
        if recorded_app != expected_owner:
            problems.append(f"the run's experiment_app is {recorded_app!r}, and {pin} says {expected_owner!r}")
        if recorded_project is not None and recorded_project != expected_owner:
            problems.append(f"the run's experiment_project is {recorded_project!r}, and {pin} says {expected_owner!r}")
    recorded_type = created_data.get("experiment_type")
    if recorded_type != parsed.type:
        problems.append(f"the run's experiment_type is {recorded_type!r}, and {pin} says {parsed.type!r}")
    run_owner = created_data.get("project") or created_data.get("app")
    if isinstance(run_owner, str) and run_owner and expected_owner is not None:
        canon_run_owner = run_owner.split("?", 1)[0].rstrip("/")
        if canon_run_owner != expected_owner:
            noun = "project" if created_data.get("project") else "app"
            problems.append(f"the run's {noun} is {canon_run_owner!r}, and {pin} belongs to {expected_owner!r}")
    return problems
