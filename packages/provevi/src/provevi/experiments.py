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

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import re
from typing import TYPE_CHECKING, Any

import yaml

from .errors import ProveviError
from .events import sha256_bytes

if TYPE_CHECKING:
    from provcat import Catalog

__all__ = [
    "FILTER_NAME_RE",
    "KINDS",
    "Experiment",
    "PinnedExperiment",
    "delete_saved_filter",
    "experiments_compatible",
    "list_saved_filters",
    "project_of_experiment",
    "read_experiment",
    "save_filter_preset",
    "write_experiment",
]

#: Valid saved-filter preset filename stem under ``experiment://.../saved_filters/<name>.yaml``.
FILTER_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")

#: The kinds of experiment.
KINDS = ("agent-eval", "ml")

#: The name of the experiment's file in its folder.
FILE = "experiment.yaml"

_KEYS = ("kind", "description", "inputs", "metrics", "project", "type")


def _check_optional_project(value: Any) -> str | None:
    """Validate an optional project:// URI declared in experiment.yaml."""
    if value is None:
        return None
    from provcat import UriError, parse

    if not isinstance(value, str) or not value.startswith("project://"):
        raise ProveviError(f"an experiment's project must be a project:// URI, not {value!r}")
    try:
        parsed = parse(value)
    except UriError as exc:
        raise ProveviError(f"an experiment's project is not a valid URI: {exc}") from exc
    if parsed.selector is not None:
        raise ProveviError(f"an experiment's project must not carry a ?at= selector: {value!r}")
    if not parsed.authority or len(parsed.segments) != 3:
        raise ProveviError(f"an experiment's project must match project://org/domain/env/project: {value!r}")
    return str(parsed).rstrip("/")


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

    Raises ProveviError for a kind, a description, inputs, metrics, project or type that are not valid, and
    TypeError for inputs or metrics that are not a list or a tuple of texts and cannot be looped over."""

    kind: str  # One of `KINDS`: `agent-eval` or `ml`
    description: str  # The question the experiment asks; not empty
    inputs: tuple[str, ...] = field(default=())  # The logical URIs that each run reads, such as an eval set
    metrics: tuple[str, ...] = field(default=())  # The names of the metrics each run reports, such as `accuracy`
    project: str | None = None  # Optional project:// URI owning this experiment
    type: str | None = None  # Optional freeform compatibility tag for comparing runs across experiments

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
        object.__setattr__(self, "project", _check_optional_project(self.project))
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
            out["project"] = self.project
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
                project=data.get("project"),
                type=data.get("type"),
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
    """Extract (uri, project, type) from an Experiment, PinnedExperiment or query dict."""
    if isinstance(item, PinnedExperiment):
        return item.uri, item.experiment.project, item.experiment.type
    if isinstance(item, Experiment):
        return None, item.project, item.type
    if isinstance(item, dict):
        uri = item.get("uri") if isinstance(item.get("uri"), str) and item.get("uri") else None
        proj = item.get("project") or item.get("project_uri")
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
    """Return True when two experiments share the same URI, the same ``project`` or the same ``type``."""
    uri_a, proj_a, type_a = _compat_fields(first)
    uri_b, proj_b, type_b = _compat_fields(second)
    if uri_a is not None and uri_a == uri_b:
        return True
    if proj_a is not None and proj_a == proj_b:
        return True
    if type_a is not None and type_a == type_b:
        return True
    return False


def _folder(uri: str) -> str:
    """Validate and return a 5-segment experiment://org/domain/env/project/exp_name folder URI with no selector."""
    from provcat import UriError, parse

    if not isinstance(uri, str) or not uri.startswith("experiment://"):
        raise ProveviError(f"{uri!r} is not an experiment's URI, which starts with experiment://")
    base = uri.split("?", 1)[0].rstrip("/")
    if base.endswith("/" + FILE):
        raise ProveviError(f"{uri}: name the experiment's folder, not its file")
    try:
        parsed = parse(base)
    except UriError as exc:
        raise ProveviError(f"{uri!r} is not a valid experiment URI: {exc}") from exc
    if not parsed.authority or len(parsed.segments) != 4:
        raise ProveviError(f"{uri}: an experiment URI must match experiment://org/domain/env/project/exp_name")
    return str(parsed).rstrip("/")


def project_of_experiment(
    uri: str,  # 5-segment experiment://org/domain/env/project/exp_name URI (optional ?at= selector)
) -> str:  # Owning canonical 4-segment project:// URI
    """Return the owning ``project://org/domain/env/project`` URI for a 5-segment ``experiment://`` URI."""
    from provcat import parse

    base = _folder(uri)
    parsed = parse(base)
    return f"project://{parsed.authority}/{'/'.join(parsed.segments[:3])}"


def write_experiment(
    catalog: Catalog,  # The catalog to write through
    uri: str,  # The experiment's 5-segment folder, e.g. `experiment://acme/risk/dev/credit/q`, with no `?at=`
    experiment: Experiment,  # The experiment to write
    message: str,  # The commit message
) -> PinnedExperiment:  # The new version, as `read_experiment` reads it
    """Write an experiment's file in its folder, and commit the folder.

    Automatically sets ``project`` from ``uri`` when omitted, and refuses a
    mismatched ``project``. The catalog's hooks see the write and the commit.
    Raises ProveviError, and provcat's errors, as for a store with no commits."""
    base = _folder(uri)
    if "?" in uri:
        raise ProveviError(f"{uri}: write an experiment at its URI, with no ?at=")
    expected_project = project_of_experiment(base)
    if experiment.project is None:
        experiment = Experiment(
            kind=experiment.kind,
            description=experiment.description,
            inputs=experiment.inputs,
            metrics=experiment.metrics,
            project=expected_project,
            type=experiment.type,
        )
    elif experiment.project != expected_project:
        raise ProveviError(
            f"{base}: experiment.project {experiment.project!r} does not match owning project {expected_project!r}"
        )
    raw = experiment.to_bytes()
    catalog.put(f"{base}/{FILE}", raw)
    catalog.commit(base, message)
    return read_experiment(catalog, base)


def read_experiment(
    catalog: Catalog,  # The catalog to read through
    uri: str,  # The experiment's 5-segment folder, with optional `?at=` to name a version
) -> PinnedExperiment:  # The experiment, its pin and its file's hash
    """Read an experiment at a pinned version.

    The version is the newest, or the one that the URI's ``?at=`` names. Raises ProveviError for a store whose
    pin names no commit, or when ``experiment.yaml`` omits or mismatches its owning ``project://`` URI."""
    base = _folder(uri)
    expected_project = project_of_experiment(base)
    pinned = str(catalog.pin(uri))
    if "?at=commit:" not in pinned:
        raise ProveviError(f"{uri}: its store has no commits, so the experiment cannot be pinned")
    selector = pinned.split("?at=", 1)[1]
    pin = f"{base}?at={selector}"
    raw = catalog.read(f"{base}/{FILE}?at={selector}")
    exp = Experiment.from_bytes(raw, f"{pin}/{FILE}")
    if exp.project != expected_project:
        raise ProveviError(f"{pin}/{FILE}: project {exp.project!r} must match owning project {expected_project!r}")
    return PinnedExperiment(base, pin, sha256_bytes(raw), exp)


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
    uri_project = project_of_experiment(base)
    if parsed.project != uri_project:
        problems.append(f"{pin}/{FILE}: project {parsed.project!r} does not match owning project {uri_project!r}")
    expected_project = parsed.project
    recorded_project = created_data.get("experiment_project")
    if expected_project is None:
        if recorded_project is not None:
            problems.append(f"the run's experiment_project is {recorded_project!r}, and {pin} says None")
    elif recorded_project != expected_project:
        problems.append(f"the run's experiment_project is {recorded_project!r}, and {pin} says {expected_project!r}")
    recorded_type = created_data.get("experiment_type")
    if recorded_type != parsed.type:
        problems.append(f"the run's experiment_type is {recorded_type!r}, and {pin} says {parsed.type!r}")
    run_project = created_data.get("project")
    if isinstance(run_project, str) and run_project and expected_project is not None:
        canon_run_project = run_project.split("?", 1)[0].rstrip("/")
        if canon_run_project != expected_project:
            problems.append(f"the run's project is {canon_run_project!r}, and {pin} belongs to {expected_project!r}")
    return problems


def list_saved_filters(
    catalog: Catalog,  # Open provcat Catalog holding the experiment folder
    experiment_uri: str,  # Selectorless experiment:// folder URI
    *,
    safe_check: Callable[[str], None] | None = None,  # Optional store confinement check per URI
) -> tuple[list[dict[str, Any]], list[str]]:  # Tuple of (sorted saved filter dicts, warning strings)
    """List saved filter YAML presets stored under ``experiment://.../saved_filters/``."""
    from provcat import NotFound, StoreError

    base = _folder(experiment_uri).rstrip("/")
    folder = f"{base}/saved_filters"
    if safe_check is not None:
        safe_check(folder)
    items: list[dict[str, Any]] = []
    warnings: list[str] = []
    try:
        entries = catalog.list(folder)
    except (NotFound, StoreError):
        entries = []
    for entry in entries:
        if entry.kind != "file" or not entry.uri.segments:
            continue
        fname = entry.uri.segments[-1]
        if fname == ".provcat":
            continue
        if not fname.endswith(".yaml"):
            warnings.append(f"skipped {fname}: expected a .yaml file")
            continue
        stem = fname[:-5]
        if not FILTER_NAME_RE.fullmatch(stem):
            warnings.append(f"skipped {fname}: filter name {stem!r} must match [A-Za-z0-9][A-Za-z0-9._-]{{0,63}}")
            continue
        f_uri = f"{folder}/{fname}"
        try:
            if safe_check is not None:
                safe_check(f_uri)
            doc = yaml.safe_load(catalog.read(f_uri).decode("utf-8", errors="replace"))
        except Exception as exc:
            warnings.append(f"skipped {fname}: failed to read or parse YAML ({type(exc).__name__})")
            continue
        if isinstance(doc, Mapping):
            items.append(
                {
                    "name": stem,
                    "uri": f_uri,
                    "description": str(doc.get("description") or ""),
                    "filters": dict(doc.get("filters")) if isinstance(doc.get("filters"), Mapping) else {},
                    "created_by": doc.get("created_by"),
                }
            )
        else:
            warnings.append(f"skipped {fname}: YAML root must be a mapping")
    items.sort(key=lambda x: x["name"])
    return items, warnings


def _commit_if_supported(catalog: Catalog, folder_uri: str, message: str, *, fallback_uri: str) -> str:
    """Commit folder_uri when the backing store supports commits, returning the resulting URI or pin."""
    from provcat import CommitsNotSupported, NothingToCommit, StoreError

    def _reuse_existing_pin() -> str:
        """Return existing folder pin when a commit reports no file changes."""
        try:
            existing_pin = str(catalog.pin(folder_uri))
        except Exception:
            return fallback_uri
        if "?at=" in existing_pin:
            return f"{folder_uri}?at={existing_pin.split('?at=', 1)[1]}"
        return existing_pin

    try:
        pinned = str(catalog.commit(folder_uri, message))
    except (NotImplementedError, CommitsNotSupported):
        return fallback_uri
    except NothingToCommit:
        return _reuse_existing_pin()
    except StoreError as exc:
        msg = str(exc).lower()
        if "nothing to commit" in msg or "no changes" in msg:
            return _reuse_existing_pin()
        if (
            "no files to commit" in msg
            or "has no commits" in msg
            or "does not support" in msg
            or "not versioned" in msg
        ):
            return fallback_uri
        raise
    if "?at=" in pinned:
        return f"{folder_uri}?at={pinned.split('?at=', 1)[1]}"
    return pinned


def save_filter_preset(
    catalog: Catalog,  # Open provcat Catalog holding the experiment folder
    experiment_uri: str,  # Selectorless experiment:// folder URI
    name: str,  # Saved filter preset name matching FILTER_NAME_RE
    *,
    filters: Mapping[str, Any],  # Filter field mapping persisted in the preset YAML
    description: str = "",  # Short description of the preset
    created_by: str | None = None,  # Optional author actor string
    message: str | None = None,  # Optional commit message on versioned stores
    safe_check: Callable[[str], None] | None = None,  # Optional store confinement check per URI
) -> tuple[dict[str, Any], str]:  # Tuple of (saved_filter dict, committed pin or file URI)
    """Write and commit one saved filter YAML preset under ``experiment://.../saved_filters/<name>.yaml``."""
    base = _folder(experiment_uri).rstrip("/")
    clean_name = name.strip()
    if not FILTER_NAME_RE.fullmatch(clean_name):
        raise ProveviError("saved filter name must match [A-Za-z0-9][A-Za-z0-9._-]{0,63}")
    f_uri = f"{base}/saved_filters/{clean_name}.yaml"
    if safe_check is not None:
        safe_check(f_uri)
    doc: dict[str, Any] = {
        "name": clean_name,
        "description": description.strip(),
        "created_by": created_by,
        "filters": dict(filters),
    }
    raw = yaml.safe_dump(doc, sort_keys=True, allow_unicode=True).encode("utf-8")
    catalog.put(f_uri, raw)
    pinned = _commit_if_supported(catalog, base, message or f"save filter {clean_name}", fallback_uri=f_uri)
    return {**doc, "uri": f_uri}, pinned


def delete_saved_filter(
    catalog: Catalog,  # Open provcat Catalog holding the experiment folder
    experiment_uri: str,  # Selectorless experiment:// folder URI
    name: str,  # Saved filter preset name matching FILTER_NAME_RE
    *,
    message: str | None = None,  # Optional commit message on versioned stores
    safe_check: Callable[[str], None] | None = None,  # Optional store confinement check per URI
) -> tuple[str, str]:  # Tuple of (deleted file URI, committed pin or experiment folder URI)
    """Delete one saved filter YAML preset under ``experiment://.../saved_filters/<name>.yaml``."""
    base = _folder(experiment_uri).rstrip("/")
    clean_name = name.strip()
    if not FILTER_NAME_RE.fullmatch(clean_name):
        raise ProveviError("invalid saved filter name")
    f_uri = f"{base}/saved_filters/{clean_name}.yaml"
    if safe_check is not None:
        safe_check(f_uri)
    catalog.delete(f_uri)
    pinned = _commit_if_supported(catalog, base, message or f"delete saved filter {clean_name}", fallback_uri=base)
    return f_uri, pinned
