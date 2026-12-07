"""Run agents and model calls on catalog data, and record the evidence of each run.

A program uses provrun as ``provr`` does::

    from provcat import Catalog
    from provrun import RunFile, run_file_sync

    outcome = run_file_sync(RunFile.load("run.yaml"), catalog=Catalog.open())
    print(outcome.to_dict())

A program that shows a run as it goes, such as a web server, starts it with
``start_run`` and follows its live feed; ``provrun.live`` says how.

Every error that provrun raises on purpose is a ``ProvrunError``.
"""

from .access import AccessDenied, Broker, Grant, StubBroker
from .backends import Backend
from .context import RunContext, current_run, default_runs_root, find_run
from .cost import BUNDLED_MODEL_PRICES, estimate_call_cost, extract_usage_details, lookup_model_prices
from .errors import ProvrunError, RunFileError, RunNotFound, RunSettingError
from .evidence import EvidenceError, read_events
from .live import LiveRun, start_run
from .outputs import Artifact, Outputter
from .resolve import ProvcatResolver, Resolver, Snapshot
from .runner import RunOutcome, run_agent, run_file, run_file_sync
from .spec import AgentSpec, InputSpec, RunFile, RunSettings
from .stagers import InProcessStager, InputCheckError, Stager
from .sweep import (
    SweepCellResult,
    SweepQuestion,
    SweepResult,
    SweepSetup,
    SweepSpec,
    run_judge_pass,
    run_judge_pass_sync,
    run_sweep,
    run_sweep_sync,
    topological_questions,
)

__all__ = [
    "AccessDenied",
    "AgentSpec",
    "Artifact",
    "BUNDLED_MODEL_PRICES",
    "Backend",
    "Broker",
    "EvidenceError",
    "Grant",
    "InProcessStager",
    "InputCheckError",
    "InputSpec",
    "LiveRun",
    "Outputter",
    "ProvcatResolver",
    "ProvrunError",
    "Resolver",
    "RunContext",
    "RunFile",
    "RunFileError",
    "RunNotFound",
    "RunOutcome",
    "RunSettingError",
    "RunSettings",
    "Snapshot",
    "Stager",
    "StubBroker",
    "SweepCellResult",
    "SweepQuestion",
    "SweepResult",
    "SweepSetup",
    "SweepSpec",
    "current_run",
    "default_runs_root",
    "estimate_call_cost",
    "extract_usage_details",
    "find_run",
    "lookup_model_prices",
    "read_events",
    "run_agent",
    "run_file",
    "run_file_sync",
    "run_judge_pass",
    "run_judge_pass_sync",
    "run_sweep",
    "run_sweep_sync",
    "start_run",
    "topological_questions",
]
