# Execution orchestrator and containerized runtime architecture spec

## Summary

> **Implementation status.** Sections 1 and 2 below record the original pre-Phase-0 audit that motivated this spec. The single-store invariant, `Orchestrator(ABC)`, `ExecutionStore(ABC)` (`executions.db`), `LocalProcessOrchestrator`, `LocalDockerOrchestrator`, `SecretsManager`, `ResourceBroker`, `ProfilePolicy`, and `LocalBindStager` in Section 3 are now built on `main`. Multi-container Compose and remote orchestrators remain deferred.

This document audits `provcat`, `provrun`, `provevi`, and `provui`, and specifies an `Orchestrator` control plane inside `provrun`. The core idea is to introduce `Orchestrator` first and refactor current local runs and `provui`'s `JobSupervisor` onto `LocalProcessOrchestrator` before adding any Docker code. Once every local run, DAG sweep, and judge pass flows through `Orchestrator`, containerized execution plugs in cleanly in two stages. First comes a single local Docker container for the whole flow, and second comes multi-container Docker Compose per-node DAG execution. The same `Orchestrator` contract also acts as the tracking and control seam for future remote orchestrators such as Kubernetes Jobs, Argo, Azure Container Apps, or cloud orbs.

The existing codebase provides four strong foundations. Those foundations are immutable `provcat` pinning and `tree_digest` snapshots, the `/input`, `/output`, `/scratch`, and `/skills` layout in `RunSpec`, the async `Backend`/`RunHandle` interface, and `DagRunExecutor`'s child-run lineage model. Six architectural gaps block safe containerized execution and unified tracking today. First, `provrun` has no `Orchestrator` seam, leaving `JobSupervisor` trapped inside `provui`. Second, `profile.yaml` enforcement is passive, catalog reads happen before `Broker`, and store drivers and workers use ambient credentials. Third, `Stager` and `EvidenceRecorder` are host-path and in-process coupled, and DAG handoff is sequential and single-file.

## Section 1: Current abstractions inventory

### `provcat` catalog, cache, hooks, and `fsspec`

| Component | Location | Current strengths | Fit for orchestrated and containerized runs |
|---|---|---|---|
| `Catalog` | `packages/provcat/src/provcat/catalog.py:72-528` | Resolves logical URIs, pins moving refs, snapshots pinned versions, commits bundles | Strong logical and physical separation with immutable `?at=commit:` and `?at=version:` pins |
| `LocalCache` and `snapshot()` | `packages/provcat/src/provcat/cache.py:121-561` | Content-addressed read-only snapshots, CoW clones, `tree_digest` (`provcat-tree-v1`), symlink rejection | Strong local cache for Docker bind mounts; `tree_digest` is portable across remote transports |
| `CatalogFileSystem` and `CatalogTransaction` | `packages/provcat/src/provcat/fs.py:105-783` | `fsspec` adapter preserving `?at=` selectors and routing I/O through hooks | Single sync API; needs a verified read-only tree sync primitive |
| `Hooks`, `Context`, `Request` | `packages/provcat/src/provcat/hooks.py:66-453` | Middleware chain across 16 spots (`resolve`, `pin`, `fetch`, `snapshot`, `put`, `commit`) | Ready for host-side broker gates; boundary holds once agents move out of the host process |
| `Store` and drivers | `packages/provcat/src/provcat/stores/__init__.py:77-178` | Uniform `stat`, `list`, `pin`, `fetch`, `put`, `delete`, plus `commit` and `branch` | Pluggable storage layer; currently assumes host `Path` and ambient SDK credentials |

### `provrun` specs, staging, backends, and executors

| Component | Location | Current strengths | Fit for orchestrated and containerized runs |
|---|---|---|---|
| `AgentSpec`, `InputSpec`, `RunSpec`, `RunSettings` | `packages/provrun/src/provrun/spec.py:31-350` | Pure portable data refusing secret-like settings; `RunSpec` already defines `/input`, `/output`, `/scratch`, `/skills` | Container path contract already matches Docker mounts |
| `RunContext` and `EvidenceRecorder` | `packages/provrun/src/provrun/context.py:120-328` | Owns run lifecycle, hash-chained `events.jsonl`, SHA-256 `payloads/`, `manifest.json`, catalog bundle commit | Host caller-of-record model holds when containers cannot touch `EvidenceRecorder` or `SqliteStore` |
| `Broker`, `Grant`, `RunScope`, `StubBroker` | `packages/provrun/src/provrun/access.py:70-290` | Pre-open `decide_early` and in-run `request`, emitting `access_requested`, `access_granted`, `access_denied` | Good decision log; `Grant` carries no credential lease or DB proxy handle |
| `ProvcatResolver`, `Stager`, `LocalBindStager` | `packages/provrun/src/provrun/resolve.py:24-72`, `stagers.py:33-94` | Pins URIs, snapshots read-only copies, stages `/input/<name>` and `/skills/<name>`, verifies input `tree_digest` post-run | Clean local mount model; needs a remote push/pull transport seam |
| `Backend`, `RunHandle`, `InProcessBackend` | `packages/provrun/src/provrun/backends/__init__.py:85-248` | Async `start`, `poll`, `result`, `cancel`, `stream`, `run`, plus `RunHandle(run_id, backend, task, remote_id)` | Good single-run execution interface beneath `Orchestrator` |
| `Outputter` | `packages/provrun/src/provrun/outputs.py:24-58` | Walks `/output`, rejects symlinks and special files, computes `tree_digest`, emits `output_artifact_created` | Directly reusable by host post-container verification |
| `RunExecutor`, `DagRunExecutor`, `JudgeExecutor` | `packages/provrun/src/provrun/executors.py:125-1192` | `run_kind="dag"` coordinator, child run IDs, `parent_run`, `depends_on_runs`, gap-fill, catalog-first judge reads | Defines *what* executes; needs to emit an `ExecutionPlan` handled by `Orchestrator` |

### `provevi` and `provui` profiles, stores, and `JobSupervisor`

| Component | Location | Current strengths | Fit for orchestrated and containerized runs |
|---|---|---|---|
| `provevi.profiles` | `packages/provevi/src/provevi/profiles.py:38-438` | `profile://` inheritance chains, `ProfileResolution`, reserved `execution`, `sandbox`, `access`, `data`, `tools` sections | Declarative hook exists; needs recursive merge, sub-schema validation, and runtime enforcement |
| `SqliteStore` and `FileStore` | `packages/provevi/src/provevi/sqlite.py`, `store.py` | Indexes `project_uri`, `app_uri`, `profile_pin`, `run_kind`, `depends_on_runs`, `pinned_bundle` | `SqliteStore` must stay host-side; containers never mount `evidence.db` |
| `JobSupervisor` and `worker.py` | `packages/provui/src/provui/jobs.py`, `worker.py` | SQLite `provui_jobs` queue, isolated subprocess worker, SSE tailing, `_BlockedFileStore` | Currently `provui`-only and tied to `/proc/{pid}` + `os.killpg`; should become a thin web facade over `provrun`'s `Orchestrator` |

## Section 2: Concrete gaps and host-local couplings

1. **No `Orchestrator` seam in `provrun` (`provui/jobs.py:110-138, 901-989`, `provrun/executors.py:125-565`).** Control, status tracking, live event streaming, cancellation, and crash reconciliation live only inside `provui.jobs.JobSupervisor`, which polls `/proc/{pid}` and sends `os.killpg`. CLI runs (`provr run`, `provr sweep`, `provr judge`) bypass it completely, so they never show up in the GUI Jobs Queue and cannot be cancelled from the GUI or dispatched to Docker or remote controllers.
2. **Passive `profile.yaml` enforcement (`runner.py:189-197, 352`, `profiles.py:50-150, 251-275`).** `profile_pin` is stored only as metadata in `run_created`. `resolve_profile()` performs only a 1-level shallow merge, nested control loosening is unchecked, and nothing enforces `execution`, `sandbox`, `access`, or `tools` at run time.
3. **Pre-broker catalog reads and ambient credentials (`runner.py:293-337`, `models.py:120-157`, `provui/jobs.py:44, 512-516`, `provcat/stores/*.py`).** `_run_agent()` reads `model://`, `prompt://`, and `project://` before `Broker` runs, defaults to auto-allow `StubBroker`, ignores `ModelEndpoint.credential_ref`, and `JobSupervisor._worker_env()` forwards host cloud and LLM credentials into every worker. Store drivers read host env vars directly.
4. **Host-path `Stager` coupling and skill bypass (`stagers.py:33-94`, `runner.py:619-640`, `provcat/fs.py:437-467`).** `_stage_skills()` bypasses `Stager`, `verify_inputs()` skips skills and checks only `i.host_path`, `CatalogFileSystem.get()` writes mutable trees without `tree_digest` verification, and POSIX `chmod(0o555)` does not protect files inside containers without `:ro` mounts.
5. **In-process `RunContext`, `EvidenceRecorder`, and `Telemetry` coupling (`context.py:51, 183-210`, `telemetry.py:200-334`).** `current_run()` uses a `ContextVar`, `add_note` and `evidence_capability` mutate `ctx.recorder` in-process, `grep_file` shells out to host `rg`, and `Telemetry.applied()` mutates host `os.environ` and global OTel providers.
6. **Sequential, single-file DAG handoff (`executors.py:311-370`, `sweep.py:671-840`).** `DagRunExecutor` runs strictly sequentially, restricts `depends_on` to same-setup `output/response.txt` (falling back to host `file://` in `dev`), and omits runtime, image digest, and profile hash from gap-fill keys.

## Section 3: Proposed architecture centered on `Orchestrator`

### Core-first single-store invariant (no shadow DBs, no legacy shims)

The Python APIs and CLIs (`provc`, `prove`, `provr`) are sacrosanct. `provui` (`provu`) is a thin web add-on over them, not a parallel system with its own database or domain logic. Because the system is still under active design, no backward-compatibility shims or duplicate stores are kept.

Every piece of durable state has exactly one owning package and store:

| Store | Owner | Purpose |
|---|---|---|
| `provcat.yaml` / `etcd://` and `LocalCache` | `provcat` (`provc`) | Catalog config (`stores`, `schemes`, `entries`, `stages`, `projects`), cache, and committed manifests (`model://`, `agent://`, `profile://`, `prompt://`, `experiment://`, `mcp://`, `answer://`, `saved_filters`) |
| `evidence.db` and `<runs_root>/<run_id>/` | `provevi` (`prove`) | Immutable hash-chained run evidence, payloads, assessments and pairwise votes (Schema v9; `apps:` lives in `provcat` config) |
| `executions.db` and `<work_dir>/<execution_id>/` | `provrun` (`provr`) | Single mutable execution registry (`provrun_executions`), worker event logs, and outputs for both CLI and web runs |
| Encrypted secrets vault (`PROVRUN_VAULT_PATH`) | `provrun` (`provr`) | Host-side encrypted `local-vault:` credentials |
| Users file (`PROVUI_USERS_FILE`) | `provui` (`provu`) | Web-only login credentials and session signing |

Four consequences follow directly from this rule:

1. **Delete `jobs.db` and `/api/v1/jobs*`.** `provui` keeps no `provui_jobs` table, no `JobStore`, no `PROVUI_JOBS_DB`, and no `job-*` IDs. Both `provr` and `provui` submit, list, stream, cancel, and reconcile executions in `executions.db` (`PROVEVI_EXECUTIONS_DB`, defaulting to sibling `executions.db` beside `evidence.db`). The web frontend and HTTP API expose only `/api/v1/executions*`.
2. **Core packages never read `PROVUI_*` variables.** `provevi` and `provrun` read `PROVEVI_STORE` and `PROVEVI_EXECUTIONS_DB` only. `provui` reads those same core variables (with `provu serve --evidence-db` and `--executions-db` overrides).
3. **One execution schema, one SSE streamer, and one redactor.** `ExecutionStore` defines one ID format (`exec-<YYYYMMDDTHHMMSSZ>-<hex8>`), one status enum (`queued`, `running`, `completed`, `failed`, `cancelled`, with no `"error"` alias), and one kind enum (`single_run`, `dag_sweep`, `judge_pass`, `mlflow_copy`, `tour`). All web and CLI runs flow through one serializer (`execution_to_public_dict`), one path redactor, one safe-file confinement check, and one SSE streamer (`_tail_execution_sse`, shared by `/api/v1/executions/{id}/events` and `/api/v1/runs/{run_id}/events`).
4. **Core owns domain helpers; web delegates.** Logic that `provui` previously copied from CLIs (`rerun-spec` reconstruction, manifest discovery, trace waterfalls, Elo and summary rollups, saved-filter CRUD, and duplicate run-verify endpoints) moves into core `provrun`/`provevi`/`provcat` helpers called directly by `provui`. Legacy 4-segment `apps:` config fallbacks, `InProcessStager`, `EvidenceRecorder.payloads`, and runtime `inspect.signature` version shims are retired rather than maintained.

### Layered control plane and caller-of-record boundary

`provrun` remains the host-side caller of record for provenance, access grants, and `SqliteStore`. Every execution surface (`provr` CLI, Python callers, and `provui`) submits an `ExecutionPlan` to an `Orchestrator`.

```mermaid
flowchart TD
    CLI["provr CLI / Python API"] --> O
    UI["provui Web API (thin facade over Orchestrator)"] --> O
    O["provrun Orchestrator (control, tracking, status, events, cancel, reconcile)"]
    O --> B["1. ProfilePolicy + ResourceBroker (authorize URIs, tools, models, DB grants)"]
    O --> S["2. StagingTransport + CatalogFileSystem.sync_readonly (fsspec sync and mounts)"]
    O --> M["3. BrokerGateway (MCP proxy, provcat-ro, optional LLM and OTLP proxy)"]
    O --> R["4. Runtime Driver (LocalProcess -> LocalDocker single -> LocalDocker Compose -> RemoteOrchestrator)"]
    R --> E["5. Host Verify, TraceImporter, Outputter, RunContext.finish -> SqliteStore and run:// bundle"]
```

The figure above shows how `Orchestrator` sits above staging, mediation, and runtime drivers. Both CLI and GUI read and control the same active executions through one shared registry.

### Core `Orchestrator` contract (`provrun.orchestrator`)

```python
@dataclass(frozen=True)
class ExecutionPlan:
    """Declarative unit of work submitted to an Orchestrator."""

    kind: str  # "single_run" | "dag_sweep" | "judge_pass"
    execution_id: str  # Stable orchestration ID (or coordinator run_id)
    run_settings: RunSettings
    nodes: tuple[DagNodePlan, ...]  # 1 node for single_run; topological DAG for sweep
    profile: ProfilePolicy | None = None
    runtime_config: RuntimeConfig = field(default_factory=RuntimeConfig)
    requested_by: str = ""
    max_parallel: int = 1


@dataclass(frozen=True)
class ExecutionHandle:
    """Persistent tracking handle returned immediately by Orchestrator.submit()."""

    execution_id: str
    orchestrator_name: str  # "local_process" | "local_docker" | "remote_k8s" | ...
    topology: str  # "in_process" | "single_container" | "compose" | "remote"
    run_ids: tuple[str, ...] = ()  # Root / coordinator / child run IDs
    external_ref: str | None = None  # Local PID, Docker container ID, Compose project, or K8s Job UID
    status: str = "queued"  # "queued" | "running" | "completed" | "failed" | "cancelled"


class Orchestrator(ABC):
    """Controlling and tracking seam for local processes, local Docker, Compose, and remote controllers."""

    name: str

    @abstractmethod
    async def submit(self, plan: ExecutionPlan) -> ExecutionHandle: ...
    @abstractmethod
    async def status(self, handle_or_id: ExecutionHandle | str) -> ExecutionHandle: ...
    @abstractmethod
    async def list_executions(self, *, status: str | None = None, limit: int = 100) -> list[ExecutionHandle]: ...
    @abstractmethod
    async def stream_events(self, handle_or_id: ExecutionHandle | str) -> AsyncIterator[dict[str, Any]]: ...
    @abstractmethod
    async def cancel(self, handle_or_id: ExecutionHandle | str) -> ExecutionHandle: ...
    @abstractmethod
    async def wait(self, handle_or_id: ExecutionHandle | str) -> ExecutionOutcome: ...
    @abstractmethod
    async def reconcile(self) -> list[ExecutionHandle]: ...
```

### Shared single-store execution registry (`ExecutionStore`)

`provrun.orchestrator.ExecutionStore` (`executions.db`, table `provrun_executions`) is the sole execution store for the entire monorepo. It replaces `provui`'s `jobs.db` completely so `provr` CLI runs and `provui` web runs share one atomic row per execution.

To eliminate dual-store races and support bounded web queues cleanly, `ExecutionStore` provides four core guarantees:

1. **Single table, full lifecycle fields.** Each row stores `execution_id`, `kind`, `orchestrator_name`, `topology`, `status`, `run_ids_json`, `external_ref`, `requested_by`, `event_log_path`, `log_path`, `started_at`, `finished_at`, `exit_code`, `result_json`, `error`, `metadata_json`, and `updated_at`.
2. **Atomic queue claim (`claim_next_queued`).** Inside a SQLite `BEGIN IMMEDIATE` transaction, `ExecutionStore` checks the active `running` count against `max_concurrent` and atomically transitions the oldest `queued` row to `running`. If the CLI cancels a queued row first, `claim_next_queued` skips it and no worker ever spawns.
3. **Atomic transition result (`transition_status`).** Status updates run inside `BEGIN IMMEDIATE`, refuse to overwrite any terminal row (`completed`, `failed`, `cancelled`), and return `(handle, transitioned: bool)`. Reconcile loops and cancel handlers append NDJSON failure or completion events only when `transitioned` is `True`, preventing corrupted logs on finished runs.
4. **Orchestrator-owned concurrency and process control.** `LocalProcessOrchestrator(store, max_concurrent=...)` owns subprocess spawning, PID-start-tick verification, `SIGTERM` to `SIGKILL` escalation, and crash reconciliation for both CLI and web runs. `provui` becomes a thin HTTP and RBAC adapter that builds `ExecutionPlan` requests and delegates every action to `Orchestrator`.

### Three `Orchestrator` implementations over time

1. **`LocalProcessOrchestrator` (Phase 0, pre-Docker refactor).**
   - Supports `in_process` (fast sync/async library and CLI execution) and `subprocess` (isolated worker process with clean env allowlist, replacing `provui`'s bespoke `JobSupervisor` spawn/reconcile loop).
   - Runs `SingleRunExecutor`, `DagRunExecutor`, and `JudgeExecutor` through the exact same `ExecutionPlan` -> `Broker` -> `Stager` -> `Execute` -> `Verify & Seal` pipeline that Docker will use.
   - `provr run`, `provr sweep`, `provr judge`, and `provui` all route through `LocalProcessOrchestrator`.
2. **`LocalDockerOrchestrator` (Phases 1 and 2, 2026 Docker target).**
   - **Phase 1 (`topology="single_container"`):** Runs the entire single run or full DAG sweep inside **one** hardened Docker container (`--network=none` default, `--read-only`, `--cap-drop=ALL`, `--user uid:gid`, explicit env allowlist). Host runs broker checks and gap-fill upfront, stages inputs and skills `:ro` via `CatalogFileSystem.sync_readonly()`, mounts `/output:rw` and `/scratch:rw`, launches `provrun.container_entrypoint`, tails NDJSON events through `stream_events()`, and verifies and seals each run and `run://` bundle on the host. `cancel()` maps directly to `docker stop`.
   - **Phase 2 (`topology="compose"`).** Runs a multi-step DAG as a multi-container Docker Compose graph (one container per node or service, optional per-setup images, shared internal Docker network, and host DB/LLM proxy). The orchestrator schedules topological wavefronts with `com.mahacata.execution_id` labels and hands verified upstream artifacts between containers via pinned `run://` bundles (or `:ro` staged copies in `dev`). It tears down the Compose stack cleanly on completion or `cancel()`.
3. **`RemoteOrchestrator` (future seam, deferred beyond 2026).**
   - Implements the exact same `Orchestrator` ABC to submit `ExecutionPlan`s to an external orchestrator (Kubernetes Jobs, Argo Workflows, Azure Container Apps Jobs, or cloud orbs).
   - `external_ref` stores the remote job/workflow ID, `StagingTransport` swaps from local bind mounts to `RemoteStagingTransport` (object-store sync + `Store.issue_presigned_read()`), `stream_events()` tails the remote log/event stream, `cancel()` cancels the remote job, and host `verify` + `EvidenceRecorder` still seal provenance when remote outputs arrive.

### Supporting seams beneath `Orchestrator`

- **`SecretsManager` (`provrun.secrets`).** Resolves `credential_ref` URIs (`env:`, `local-vault:`, `azure-kv:`, `vault:`, `role:`, and `auth-file:` for subscription-auth CLIs) strictly on the host into time-bounded `SecretLease` objects. Ships `LocalEnvSecretsManager` and `LocalEncryptedSecretsManager` first, with `AzureKeyVaultSecretsManager` behind the exact same interface.
- **`ProfilePolicy` (`provevi.profiles`).** Recursive dict merge and nested loosening checks (`network_mode`, `read_only_rootfs`, `allow_privileged`, `per_node_isolation`, DB `read_only`, and `max_rows`), compiled and enforced by `Orchestrator.submit()`.
- **`ResourceBroker` (`provrun.access`).** Authorizes `profile://`, `project://`, `experiment://`, `agent://`, `model://`, `prompt://`, `mcp://`, inputs, skills, and tools **before** catalog reads, delegating secret resolution to `SecretsManager` without exposing ambient host credentials.
- **`CatalogFileSystem.sync_readonly()` and `StagingTransport` (`provcat.fs`, `provrun.stagers`).** Unifies inputs and skills into one verified read-only staging step (`LocalBindStager` now; `RemoteStagingTransport` later). Static files and pinned table snapshots (Parquet, Delta, Iceberg) stay on `data+table://` and `fsspec`.
- **Unified `mcp://` HTTP gateway and agent-to-agent propagation (`provrun.mediation`, `provcat`).** External live databases (Postgres, Snowflake, Databricks Unity Catalog SQL, Iceberg REST query endpoints, vector stores) and other agentic services register as `mcp://` endpoints in `provcat` and speak Streamable HTTP MCP (WebMCP). Unlike Unix sockets, HTTP MCP over an internal Docker Compose network scales identically to remote networks over HTTPS and mTLS. Every agent-to-agent MCP call propagates signed provenance headers (`parent_run`, `experiment_id`, `experiment_pin`, `trace_id`, `grant_id`) so each called agent records its own evidence run linked to the caller.
- **`provrun.container_entrypoint` and `TraceImporter` (`provrun.runtime`).** Container-side runner executes `LiteLLMBackend` or `PydanticAIBackend` (or custom `:8088` `POST /responses` image) and emits NDJSON steps to an outbox stream that host `TraceImporter` validates and writes into `EvidenceRecorder`.

### Wavefronts versus streaming in Docker Compose

Prior evaluation workbench designs grouped DAG questions into topological dependency levels (wavefronts) and ran ephemeral `docker run --rm` containers per `(setup, model, question, file)` using `ThreadPoolExecutor`, with no inter-node streaming. MahaCata's `LocalDockerOrchestrator` supports both patterns cleanly on the same `Orchestrator` contract:

1. **Batch wavefront mode (default for sweeps and evals).** Each node in a topological layer runs in an ephemeral container (or shares the single Phase 1 container). The host verifies input and output hashes between wavefronts, checks gap-fill cache hits, and skips downstream nodes if an upstream step fails.
2. **Warm service and streaming mode (Compose).** For multi-agent graphs or streaming pipelines, Compose starts long-lived `mcp://` service containers (databases, tools, sub-agents) alongside the orchestrator network. Agents call each other or stream tokens and tool events over Streamable HTTP MCP (WebMCP) and SSE without paying cold container startup on every turn, while every sub-agent invocation still opens a child `RunContext` carrying `parent_run` and `experiment_pin`.

## Section 4: Phased implementation roadmap

### Phase 0: Local `Orchestrator` and `SecretsManager` foundation (pre-Docker refactor)

1. Introduce `ExecutionPlan`, `ExecutionHandle`, `ExecutionStore` (`executions.db`), `Orchestrator`, and `LocalProcessOrchestrator` in `provrun`.
2. Introduce `SecretsManager` (`LocalEnvSecretsManager` and `LocalEncryptedSecretsManager`, with `AzureKeyVaultSecretsManager` seam) wired into `ResourceBroker` and `ModelEndpoint.credential_ref`, replacing ad-hoc environment variable lookups for provider keys and subscription-auth CLIs.
3. Refactor `run_file()`, `SingleRunExecutor`, `DagRunExecutor`, `JudgeExecutor`, and `provr` CLI to submit through `LocalProcessOrchestrator`, generalizing `DagRunExecutor` to support wavefront scheduling (`max_parallel`), cross-setup `depends_on`, and full `/output/` artifact handoff.
4. **Phase 0C single-store cutover in `provui`.** Delete `jobs.db`, `JobStore`, `JobRecord`, `PROVUI_JOBS_DB`, and the duplicate `/api/v1/jobs*` endpoints. Move bounded queue dispatch (`claim_next_queued`, `max_concurrent`) and atomic `transition_status` into `provrun`'s `ExecutionStore` and `LocalProcessOrchestrator`. Point `provui` (backend and frontend `api.ts`) directly at `Orchestrator`, `executions.db`, and `/api/v1/executions*` with one unified serializer, path redactor, and SSE streamer. Remove `PROVUI_EVIDENCE_DB` fallbacks from core `provevi` and `provrun`.
5. Implement recursive profile merge, `ProfilePolicy` enforcement, broker-before-read `ResourceBroker`, and unified `CatalogFileSystem.sync_readonly()` plus `LocalBindStager` (covering both inputs and skills).
6. **Example verification gate and compat-trap cleanup.** Verify every existing tour and ported example (`examples/financial_analysis/` and `examples/custom_executors/`) runs end to end through `LocalProcessOrchestrator`, `ExecutionStore`, and `SecretsManager`. Retire audited compat traps (shared core `build_rerun_spec`, unified `provcat.discover` manifest discovery, single run-verify route, core trace/Elo/filter helpers, retiring legacy 4-segment `apps:` config fallbacks, `InProcessStager`, `EvidenceRecorder.payloads`, and `inspect.signature` shims) before Phase 0D noun/URI finalization and UI tour fixes.

### Phase 1: Local Docker single container (whole flow)

1. Implement `LocalDockerOrchestrator(topology="single_container")`, `provrun.container_entrypoint`, and host `TraceImporter`.
2. Support running both single runs and whole DAG sweeps inside one hardened Docker container with `:ro` mounts for `/input` and `/skills`, `:rw` mounts for `/output` and `/scratch`, `--user uid:gid`, and `docker stop` cancellation.
3. Key sweep gap-fill (`_find_existing_cell_run`) on `runtime`, `image_digest`, `profile_pin`, and staged artifact digests.

### Phase 2: Local Docker Compose (multi-container per-node DAG and streaming example)

1. Extend `LocalDockerOrchestrator` with `topology="compose"` supporting per-node or per-setup container images, verified artifact handoff between nodes (`pinned_bundle` in `strict`, `:ro` staged copies in `dev`), Compose labels, and an exported reference `compose.yaml` in the coordinator bundle.
2. Enforce `profile.sandbox.per_node_isolation` so strict profiles refuse `single_container` sharing across nodes.
3. **Add a streaming multi-agent example** built on top of `examples/financial_analysis/`, demonstrating warm Compose services streaming tokens and tool events over Streamable HTTP MCP (WebMCP) and SSE with linked `parent_run` and `experiment_pin` provenance.

### Stage (a): Cataloged `mcp://` infrastructure, GitHub MCP and reusable headless agent

1. Add `AzureKeyVaultSecretsManager` behind the Phase 0 `SecretsManager` interface.
2. Add cataloged `mcp://` service manifests in `provcat` and a Streamable HTTP MCP (WebMCP) mediation gateway. The gateway mediates live databases (Postgres, Unity Catalog or Iceberg query endpoints, vector stores) and external API tools, enforcing read-only and row or schema limits.
3. Build a cataloged GitHub MCP server backed by `SecretsManager` and a reusable GitHub-repository Q&A `agent://` manifest whose prompt is versioned as a cataloged `prompt://` commit.
4. Validate the GitHub MCP and reusable agent headless through `provrun` experiments (no UX surface yet) with full hash-chained evidence and optional host HTTP LLM and OTLP proxy support (`ambient_credentials_allowed: false`).

### Stage (b): Phase 6 stakeholder role panes (the Views)

1. Build the role-specific workspace panes for `executive`, `compliance`, `user`, `researcher` and `systems` backed by real Docker runs, cataloged `mcp://` services, versioned prompts, reusable `agent://` definitions and CLI-to-GUI parity.
2. Design the role views so they display where each run executes (host process, single Docker container, Docker Compose or external surface) and account for inversion of control when external apps invoke agents outside `provui`.

### Stage (c): Agent-as-MCP, multi-surface apps and inversion of control

1. Expose the Stage (a) reusable GitHub Q&A agent itself as a cataloged `mcp://` (WebMCP) service independent of any fixed input or output data shape. Derive its contract from the workflow YAML and propagate `parent_run`, `experiment_id`, `experiment_pin`, `trace_id` and `grant_id` headers so every call records a linked run in `provevi`.
2. Build two distinct access surfaces reusing that same `mcp://` agent. One is a web chat app for repository Q&A, and the other is a CLI app that lists commits on any requested date.
3. Give each app its own tracking experiment (`app://` plus `experiment://`) and add prompt-improvement experiments that produce new `prompt://` versions which can be promoted back to the original apps.
4. Spec and implement inversion-of-control attachment so external UX surfaces outside `provrun` attach cleanly to `provrun` orchestration, `ExecutionStore` and `provevi` evidence tracking.

### Stage (d): Spec-to-reality gap audit

1. Re-run a full audit comparing the live repository against all planning documents and internal architecture specs to verify every gap is closed or tracked.

### Future seams (deferred beyond 2026)

`RemoteOrchestrator` (Kubernetes Jobs, Argo, Azure Container Apps, cloud orbs), `RemoteStagingTransport` (`Store.issue_presigned_read()` and object-store staging), distributed cache locking without `fcntl.flock`, and remote `EvidenceServerSink`.

## Section 5: Settled decisions and remaining open questions

### Settled decisions

1. **Single execution store and core-first rule (Q1, Option B).** `executions.db` (`provrun.orchestrator.ExecutionStore`, auto-derived beside `evidence.db` or set via `PROVEVI_EXECUTIONS_DB`) is the sole execution store for both `provr` and `provui`. `jobs.db`, `JobStore`, and `/api/v1/jobs*` are deleted with no backward-compatibility mirror. Core APIs and CLIs are sacrosanct; `provui` is a thin web add-on over them and never introduces duplicate stores or copies of core domain logic.
2. **Phase 0 CLI execution mode (Q2).** `provr run` and `provr sweep` run `in_process` by default while registering a live `ExecutionHandle` (with PID and signal cancellation) in `ExecutionStore`. Subprocess isolation is reserved for `--isolated` and `provui` web jobs.
3. **Phase 2 Compose control (Q4).** `LocalDockerOrchestrator` drives DAG wavefronts from the host (preserving per-node gap-fill and mid-DAG hash verification) while applying Compose labels and exporting a reference `compose.yaml` artifact.
4. **Phase 1 container image protocol (Q5).** Ship the standardized `provrun-runner` image (`provrun.container_entrypoint` for `litellm` and `pydantic-ai` specs) first in Phase 1, and add the custom `:8088` `POST /responses` image adapter right after.

5. **Secrets and live data access (Q3 and Q6).** Introduce a host-side `SecretsManager` abstraction (`LocalEnvSecretsManager` and `LocalEncryptedSecretsManager` first, `AzureKeyVaultSecretsManager` next) instead of ad-hoc env lookups. Unify live external databases (Postgres, Databricks Unity Catalog, Iceberg query services) and agent-to-agent services under cataloged `mcp://` Streamable HTTP (WebMCP) endpoints rather than Unix sockets so the same transport scales from local Docker Compose to remote networks. Every sub-agent call propagates `parent_run` and `experiment_id`/`experiment_pin`, while static table snapshots stay on `data+table://` and `fsspec`.

6. **Delivery order.** Complete the three current PRs first (Slice 3 CLI-GUI parity, Slice 2 Mermaid and SVG DAG diagram, Slice 1 ported financial-analysis and custom-executor examples). Next, execute Phases 0 to 2 of this spec (`LocalProcessOrchestrator`, `SecretsManager`, local Docker single container, local Docker Compose and the streaming example). Then run Stage (a) for cataloged `mcp://` infra, GitHub MCP and the reusable headless agent, followed by Stage (b) for Phase 6 stakeholder role panes. Finish with Stage (c) (agent-as-MCP, web chat and CLI apps, prompt-versioning experiments and external-surface inversion of control) and Stage (d) (full spec-to-reality gap audit).

### Remaining open items

All architectural decisions for Phases 0 to 2 and Stages (a) to (d) are settled and ready to schedule after Slices 3, 2 and 1 merge.
