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

from .access import (
    GRANTED_BY_RESOURCE_BROKER,
    RESOURCE_SCHEMES,
    AccessDenied,
    Broker,
    Grant,
    ResourceBroker,
    StubBroker,
)
from .backends import Backend
from .context import RunContext, current_run, default_runs_root, find_run
from .cost import BUNDLED_MODEL_PRICES, estimate_call_cost, extract_usage_details, lookup_model_prices
from .errors import ProvrunError, RunFileError, RunNotFound, RunSettingError
from .evidence import EvidenceError, read_events
from .executors import (
    AgenticJudge,
    CodeJudge,
    DagRunExecutor,
    EloJudge,
    JudgeExecutor,
    ReferenceJudge,
    RubricJudge,
    RunExecutor,
    SingleRunExecutor,
    make_child_run_id,
)
from .live import LiveRun, start_run
from .models import (
    AgentManifest,
    ModelEndpoint,
    ModelManifest,
    ModelResolver,
    list_agents,
    list_models,
    parse_agent_manifest,
    parse_model_manifest,
    read_agent,
    read_model,
    write_agent,
    write_model,
)
from .orchestrator import (
    EXECUTION_KINDS,
    EXECUTION_STATUSES,
    EXECUTION_TOPOLOGIES,
    TERMINAL_EXECUTION_STATUSES,
    DagNodePlan,
    ExecutionHandle,
    ExecutionOutcome,
    ExecutionPlan,
    ExecutionStore,
    LocalProcessOrchestrator,
    Orchestrator,
    RuntimeConfig,
    default_executions_db,
    new_execution_id,
)
from .outputs import Artifact, Outputter
from .resolve import ProvcatResolver, Resolver, Snapshot
from .runner import RunOutcome, run_agent, run_file, run_file_sync
from .secrets import (
    VALID_CREDENTIAL_SCHEMES,
    AzureKeyVaultSecretsManager,
    ChainedSecretsManager,
    LocalEncryptedSecretsManager,
    LocalEnvSecretsManager,
    SecretError,
    SecretLease,
    SecretsManager,
    default_secrets_manager,
    parse_credential_ref,
)
from .spec import AgentSpec, InputSpec, RunFile, RunSettings, build_rerun_spec
from .stagers import InputCheckError, LocalBindStager, Stager
from .sweep import (
    LintIssue,
    LintResult,
    SweepCellResult,
    SweepQuestion,
    SweepResult,
    SweepSetup,
    SweepSpec,
    build_sweep_dag,
    format_sweep_dag_mermaid,
    lint_sweep_spec,
    run_judge_pass,
    run_judge_pass_sync,
    run_sweep,
    run_sweep_sync,
    topological_questions,
    wavefront_questions,
)

__all__ = [
    "AccessDenied",
    "AgentManifest",
    "AgentSpec",
    "AgenticJudge",
    "Artifact",
    "AzureKeyVaultSecretsManager",
    "BUNDLED_MODEL_PRICES",
    "Backend",
    "Broker",
    "ChainedSecretsManager",
    "CodeJudge",
    "DagNodePlan",
    "DagRunExecutor",
    "EXECUTION_KINDS",
    "EXECUTION_STATUSES",
    "EXECUTION_TOPOLOGIES",
    "EloJudge",
    "EvidenceError",
    "ExecutionHandle",
    "ExecutionOutcome",
    "ExecutionPlan",
    "ExecutionStore",
    "GRANTED_BY_RESOURCE_BROKER",
    "Grant",
    "InputCheckError",
    "InputSpec",
    "JudgeExecutor",
    "LintIssue",
    "LintResult",
    "LiveRun",
    "LocalBindStager",
    "LocalEncryptedSecretsManager",
    "LocalEnvSecretsManager",
    "LocalProcessOrchestrator",
    "ModelEndpoint",
    "ModelManifest",
    "ModelResolver",
    "Orchestrator",
    "Outputter",
    "ProvcatResolver",
    "ProvrunError",
    "RESOURCE_SCHEMES",
    "ReferenceJudge",
    "Resolver",
    "ResourceBroker",
    "RubricJudge",
    "RunContext",
    "RunExecutor",
    "RunFile",
    "RunFileError",
    "RunNotFound",
    "RunOutcome",
    "RunSettingError",
    "RunSettings",
    "RuntimeConfig",
    "SecretError",
    "SecretLease",
    "SecretsManager",
    "SingleRunExecutor",
    "Snapshot",
    "Stager",
    "StubBroker",
    "SweepCellResult",
    "SweepQuestion",
    "SweepResult",
    "SweepSetup",
    "SweepSpec",
    "TERMINAL_EXECUTION_STATUSES",
    "VALID_CREDENTIAL_SCHEMES",
    "build_rerun_spec",
    "build_sweep_dag",
    "current_run",
    "default_executions_db",
    "default_runs_root",
    "default_secrets_manager",
    "estimate_call_cost",
    "extract_usage_details",
    "find_run",
    "format_sweep_dag_mermaid",
    "lint_sweep_spec",
    "list_agents",
    "list_models",
    "lookup_model_prices",
    "make_child_run_id",
    "new_execution_id",
    "parse_agent_manifest",
    "parse_credential_ref",
    "parse_model_manifest",
    "read_agent",
    "read_events",
    "read_model",
    "run_agent",
    "run_file",
    "run_file_sync",
    "run_judge_pass",
    "run_judge_pass_sync",
    "run_sweep",
    "run_sweep_sync",
    "start_run",
    "topological_questions",
    "wavefront_questions",
    "write_agent",
    "write_model",
]
