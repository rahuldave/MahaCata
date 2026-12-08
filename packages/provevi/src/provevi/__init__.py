"""Store, read and check the evidence of provrun's runs.

A program checks a run as ``prove verify`` does::

    from provevi import find_run, verify_run

    check = verify_run(find_run("run-20261031T164032Z-451450d6"))
    print(check.to_dict())

provrun writes runs through a store: ``FileStore``, or ``SqliteStore``, which
also answers queries across runs. ``open_store`` opens one from a URI. Every
error that provevi raises on purpose is a ``ProveviError``.

``TelemetryPolicy`` reads the operator's telemetry policy, which says what
may record or send data from a run besides the evidence. ``shown_at`` and
``replay`` give what a viewer of a run's live feed may see.

An ``Experiment`` is a catalog object that runs name; ``write_experiment``
and ``read_experiment`` write it and read it at a pin, through provcat.
"""

from .apps import APP_KINDS, AppManifest, AppRecord, delete_app, list_apps, read_app, write_app
from .profiles import (
    AUTHORITY_LEVELS,
    OVERRIDE_POLICIES,
    ProfileChainNode,
    ProfileChainResult,
    ProfileResolution,
    read_profile,
    read_profile_chain,
    resolve_profile,
    write_profile,
)
from .projects import (
    PROJECT_KINDS,
    ProjectManifest,
    ProjectRecord,
    delete_project,
    list_projects,
    read_project,
    write_project,
)
from .evals import (
    ASSESSMENT_SOURCES,
    PAIRWISE_WINNERS,
    cohens_kappa,
    compute_elo,
    numeric_score,
    parse_assessment_value,
    percentile,
)
from .checks import (
    ENDINGS,
    RunCheck,
    bundle_pin,
    read_bundle_file,
    read_events,
    verify,
    verify_against,
    verify_bundle,
    verify_experiment,
    verify_outputs,
    verify_run,
    verify_store_copy,
)
from .errors import CannotReadBack, EvidenceError, ProveviError, RunNotFound
from .events import CONFIDENCE, EvidenceEvent, canonical, now, sha256_bytes
from .experiments import (
    KINDS,
    Experiment,
    PinnedExperiment,
    experiments_compatible,
    read_experiment,
    write_experiment,
)
from .live import answer_of, payload_of, replay, shown_at
from .runs import default_runs_root, find_run, list_runs
from .sqlite import APP_STATUSES, SCHEMA_VERSION, SqliteRecord, SqliteRunWriter, SqliteStore
from .telemetry import (
    BLOCKED,
    LEVELS,
    MLFLOW_DATABASES,
    MODEL_KEYS,
    PROBLEM,
    RUN_MODEL_KEYS,
    Destination,
    Library,
    TelemetryPolicy,
    attributes_for,
    blocked_data,
    distribution_of,
    normal_endpoint,
    otlp_traces_target,
    plain_app,
    plain_attribute,
    plain_experiment,
    plain_name,
    plain_project,
    plain_span_name,
    span_libraries,
    split_body,
)
from .store import (
    EvidenceStore,
    FileRunWriter,
    FileStore,
    FolderRecord,
    JsonlSink,
    PayloadStore,
    RunRecord,
    RunWriter,
    Sink,
    check_store_uri,
    open_store,
)

__all__ = [
    "CONFIDENCE",
    "ENDINGS",
    "CannotReadBack",
    "SCHEMA_VERSION",
    "EvidenceError",
    "EvidenceEvent",
    "EvidenceStore",
    "FileRunWriter",
    "FileStore",
    "FolderRecord",
    "JsonlSink",
    "PayloadStore",
    "ProveviError",
    "RunCheck",
    "RunNotFound",
    "RunRecord",
    "RunWriter",
    "Sink",
    "SqliteRecord",
    "SqliteRunWriter",
    "SqliteStore",
    "bundle_pin",
    "canonical",
    "check_store_uri",
    "default_runs_root",
    "find_run",
    "list_runs",
    "now",
    "open_store",
    "read_bundle_file",
    "read_events",
    "replay",
    "sha256_bytes",
    "shown_at",
    "answer_of",
    "payload_of",
    "verify",
    "verify_against",
    "verify_bundle",
    "verify_experiment",
    "verify_outputs",
    "verify_run",
    "verify_store_copy",
    "APP_KINDS",
    "APP_STATUSES",
    "ASSESSMENT_SOURCES",
    "AUTHORITY_LEVELS",
    "AppManifest",
    "AppRecord",
    "OVERRIDE_POLICIES",
    "PAIRWISE_WINNERS",
    "PROJECT_KINDS",
    "ProfileChainNode",
    "ProfileChainResult",
    "ProfileResolution",
    "ProjectManifest",
    "ProjectRecord",
    "cohens_kappa",
    "compute_elo",
    "delete_app",
    "delete_project",
    "list_apps",
    "list_projects",
    "numeric_score",
    "parse_assessment_value",
    "percentile",
    "read_app",
    "read_profile",
    "read_profile_chain",
    "read_project",
    "resolve_profile",
    "write_app",
    "write_profile",
    "write_project",
    "KINDS",
    "Experiment",
    "PinnedExperiment",
    "experiments_compatible",
    "read_experiment",
    "write_experiment",
    "BLOCKED",
    "LEVELS",
    "MLFLOW_DATABASES",
    "PROBLEM",
    "MODEL_KEYS",
    "RUN_MODEL_KEYS",
    "Destination",
    "Library",
    "TelemetryPolicy",
    "attributes_for",
    "blocked_data",
    "distribution_of",
    "normal_endpoint",
    "otlp_traces_target",
    "plain_app",
    "plain_attribute",
    "plain_experiment",
    "plain_name",
    "plain_project",
    "plain_span_name",
    "span_libraries",
    "split_body",
]
