# Interface-to-implementation audit across MahaCata

## Summary

This document records a codebase audit of every core interface-to-implementation boundary across `provcat`, `provevi`, `provrun`, `provclient`, and `provui`. Each seam is classified as clean (callers depend only on an ABC or Protocol), leaky (callers inspect concrete types, invoke non-ABC methods, or run raw SQL), or missing ABC (a concrete class is wired directly everywhere).

Blocking items are assigned to [Spec 1](code-and-meta-harness-execution-spec.md) or [Spec 2](context-and-brokered-mcp-projection-spec.md). Non-blocking cleanups are listed separately for follow-up tasks.

## 1. `provcat`

| Seam | Interface | Concrete implementations | Status | Exact file and line evidence | Assignment |
|---|---|---|---|---|---|
| Stores | `stores/__init__.py:Store(ABC)` | `LocalStore`, `ObjectStore`, `S3Store`, `GcsStore`, `AzureStore`, `LakefsStore`, `GithubStore`, `HfStore` | Partially resolved | `issue_presigned_read()` and `credential_provider` injection are now implemented (Spec 1); callers still duck-type capability attributes (`commit`, `log`, `branch`, `merge`, `supports_commits`, `driver`). | Done (presigned read + cred injection); follow-up (capability methods) |
| Cache | `cache.py:Cache(ABC)` | `cache.py:LocalCache`, `node_cache.py:NodeBlobCache` | Clean | `Cache(ABC)` extracted with `snapshot()`, `Catalog(..., cache=...)` injection, lock-free `NodeBlobCache` + CoW projection helpers, and all `Store` drivers typed against `Cache`. | Done (Phase 2A / Spec 2) |
| Resolver | `resolver.py:Resolver(ABC)` | `TemplateResolver` | Leaky | Callers read non-ABC `.specs`, `.entries`, `.serves()` (`catalog.py:117-118,195`, `fs.py:214`, `discover.py:202,207,276`, `provrun/models.py:559`, `provrun/sweep.py:633`). | Follow-up |
| ConfigSource | `config.py:ConfigSource(ABC)` | `EmptyConfig`, `YamlConfig`, `EtcdConfig` | Leaky | `provui/catalog_api.py:337,342-345` and `provui/app.py:202,338` check `isinstance(source, EtcdConfig/YamlConfig)`; `provui/jobs.py:416-418` hard-codes `YamlConfig(cfg_path)`; `EtcdConfig` does not override `locked()`. | Follow-up |
| Hooks | None | `hooks.py:Hooks` | Missing ABC | `hooks.py:323,334` checks `isinstance(..., Hooks)`; `provui/catalog_api.py:486` reads `cat.hooks.chains` directly. | Follow-up |
| Catalog and VFS | `fsspec.AbstractFileSystem` (`CatalogFileSystem`); none for `Catalog` | `Catalog`, `CatalogFileSystem` | Missing ABC / Leaky | Callers read or mutate `cat.stores` directly (`provrun/models.py:96,418`, `provrun/executors.py:306`, `provui/worker.py:490-492`, `provui/jobs_api.py:973-975`, `provui/eval_api.py:365-367`). | Spec 2 (staging); follow-up (`cat.stores` mutation) |

## 2. `provevi`

| Seam | Interface | Concrete implementations | Status | Exact file and line evidence | Assignment |
|---|---|---|---|---|---|
| Evidence store, writer, record, and sink | `store.py:EvidenceStore(ABC)`, `QueryableEvidenceStore(EvidenceStore)`, `RunWriter(Sink)`, `RunRecord(ABC)`, `Sink(ABC)` | `FileStore`, `FileRunWriter`, `FolderRecord`, `JsonlSink`, `SqliteStore`, `SqliteRunWriter`, `SqliteRecord` | Clean | `QueryableEvidenceStore(EvidenceStore)` defines the full cross-run query, assessment, Elo, lineage, span, `open_writable()`, `runs_of_agent_uri()`, `runs_of_span()`, and `assessment_target()` contract; `EvidenceStore.storage_path()`/`storage_uri()` eliminate `.path` and `FileStore`/`SqliteStore` type checks; raw SQL in `provui` removed; `RunWriter.writes_local_files` allows non-file writers to seal without disk files. | Done (Phase 2A) |
| PayloadStore | `store.py:PayloadStore(ABC)` | `store.py:FilePayloadStore` | Clean | `PayloadStore(ABC)` extracted and injectable into `FileRunWriter`/`SqliteRunWriter`; `provui/evidence_api.py` reads payloads through `QueryableEvidenceStore.read_run().payload_bytes()` and hardened `FolderRecord.payload_bytes()` without walking local directories directly. | Done (Phase 2A) |
| Registries (`profiles`, `projects`, `apps`, `experiments`) | None (module functions) | `profiles.py`, `projects.py`, `apps.py`, `experiments.py` | Missing ABC / Leaky | `projects.py:222,234,374-375` and `apps.py:373,387-388` branch on `isinstance(source, Catalog/ConfigSource)` and mutate `source.config` in place. | Follow-up |

## 3. `provrun`

| Seam | Interface | Concrete implementations | Status | Exact file and line evidence | Assignment |
|---|---|---|---|---|---|
| Orchestrator | `orchestrator.py:Orchestrator(ABC)` | `LocalProcessOrchestrator`, `LocalDockerOrchestrator` | Clean | `launch_claimed()`, `release_leases()`, `storage_roots()`, and `reconcile(predicate=..., skip_ids=...)` lifted onto `Orchestrator(ABC)`; `provui/jobs.py` works against any orchestrator without concrete checks. | Done (Spec 1) |
| ExecutionStore | `orchestrator.py:ExecutionStore(ABC)` | `orchestrator.py:SqliteExecutionStore` | Clean | `ExecutionStore(ABC)` extracted with `SqliteExecutionStore` local backend (`storage_dir()`, `db_path()`); remote `HttpExecutionStore` remains deferred to Spec 1 Step 3. | Done (Spec 1); `HttpExecutionStore` deferred |
| SecretsManager | `secrets.py:SecretsManager(ABC)` | `LocalEnvSecretsManager`, `LocalEncryptedSecretsManager`, `AzureKeyVaultSecretsManager`, `ChainedSecretsManager` | Clean | `Broker.secrets_manager` lifted onto `Broker(ABC)` and `provcat.Catalog(..., credential_provider=...)` provides the store credential seam. | Done (Spec 1 & Spec 2) |
| Broker | `access.py:Broker(ABC)` | `StubBroker`, `ResourceBroker`, `_ProfileBoundBroker` | Clean | `secrets_manager`, `active_profile`, `allow_uris()`, `with_profile()`, `authorize_tool()`, `authorize_model()`, and `authorize_mcp()` lifted onto `Broker(ABC)`; all `isinstance`/`getattr` broker checks and `.allow`/`.profile` mutations removed from `runner.py`, `backends/workflow.py`, and `worker_protocol.py`. | Done (Phase 2A) |
| Stager | `stagers.py:Stager(ABC)` | `LocalBindStager` | Clean | `stage_skills()`, `prepare_paged_dir()`, `stage_workspace()`, `stage_tools_bin()`, and `mount_specs()` lifted onto `Stager(ABC)`; `LocalBindStager` uses `NodeBlobCache` CoW projection without hardlinks. | Done (Spec 1 & Spec 2) |
| Staging Resolver | `resolve.py:Resolver(ABC)` | `ProvcatResolver` | Clean | Implements `snapshot()` locally and pairs with `provrun.staging_transport` (`build_staging_manifest`, `RemoteStagingTransport`) for credential-free remote staging. | Done (Spec 2) |
| Backend | `backends/__init__.py:Backend(ABC)` | `InProcessBackend`, `LiteLLMBackend`, `PydanticAIBackend`, `WorkflowBackend` | Clean | `WorkflowBackend` executes cataloged `code+pkg://` workers over `provrun-worker-v1` (`bwrap`, `sandbox-exec`, Docker); `PydanticAIBackend` exposes `BrokerGateway` MCP tools via `broker_gateway_toolset()` and injects leased credentials via `provider_factory` without mutating host `os.environ`. | Done (Spec 1 & Spec 2) |
| RunExecutor | `executors.py:RunExecutor(ABC)` | `SingleRunExecutor`, `DagRunExecutor`, `JudgeExecutor` subclasses | Clean | `DagRunExecutor` dispatches wavefront cells through `Orchestrator.submit()` when an orchestrator is provided; `JudgeExecutor` subclasses type against `QueryableEvidenceStore`. | Done (Spec 1 & Spec 2) |
| Outputter and Telemetry | None | `outputs.py:Outputter`, `telemetry.py:Telemetry` | Missing ABC | Direct concrete instantiation (`runner.py:1405`); `Telemetry` mutates global OTel providers and `os.environ`; `destinations.py:536-543` checks `isinstance(store, SqliteStore/FileStore)`. | Spec 2 (`destinations.py`); follow-up (ABCs) |

## 4. `provclient` and `provui`

| Seam | Interface | Concrete implementations | Status | Exact file and line evidence | Assignment |
|---|---|---|---|---|---|
| `provclient` SDK | None | `client.py:PlatformClient`, `AsyncPlatformClient` | Missing ABC (clean boundary) | Concrete `httpx` clients with zero server-internal imports. An optional Protocol can be added as a follow-up. | Follow-up |
| `provui` AuthProvider | `auth.py:AuthProvider(ABC)` | `PasswordFileAuthProvider` | Clean | All guards and routers depend strictly on `AuthProvider` (`guard.py:130`, `web_guard.py:622`, `app.py:399,457`). | Done |
| `provui` PermissionBroker | `broker.py:PermissionBroker(ABC)` | `AllowAllBroker` | Clean (minor leak in `for_run`) | Routers depend strictly on `PermissionBroker`; base `for_run()` (`broker.py:95`) reads `catalog.stores.keys()`. | Follow-up |
| `provui` JobSupervisor and routers | `Orchestrator`, `ExecutionStore`, `QueryableEvidenceStore` | `jobs.py:JobSupervisor`, `app.py`, `worker.py`, `*_api.py` | Mostly clean | `JobSupervisor` and routers now target `Orchestrator(ABC)`, `ExecutionStore(ABC)` and `QueryableEvidenceStore` with all raw SQL removed; remaining follow-ups are `YamlConfig` (`jobs.py`) and `cat.stores` confinement mutation (`worker.py`). | Done (orchestrator/executions/raw SQL); follow-up (`YamlConfig`, `cat.stores`) |

## 5. Recommended remediation order

1. **Phase 1 (with Spec 1 Step 1).** Fix `ExecutionStore(ABC)`, `provui/jobs.py` -> `Orchestrator` ABC, `DagRunExecutor` -> `Orchestrator.submit()`, `Stager(ABC)` + `Backend` wire contract, and `provcat.Store` credential injection + `issue_presigned_read()`. Then implement `code+pkg://`, `provrun-worker-v1`, local `uv` + `bwrap`, and Docker / remote SSH orchestration.
2. **Phase 2 (with Spec 2 Steps 1 to 3).** Fix `QueryableEvidenceStore` (removing raw SQL in `provui` and local-file checks in `provrun/evidence.py`), `PayloadStore(ABC)`, `Cache(ABC)`, and `Broker(ABC)`. Then implement the lock-free node blob cache, Broker Gateway, and built-in `provcat` WebMCP.
3. **Phase 3 (with Spec 2 Step 4, isolated).** Split `provevi` trace storage into typed content-addressed segments (`system_frame`, `turn_message`, `tool_output`, `compaction_derivation`, `context_view`) with backfill and verification tests over existing seeded financial-analysis and Benefits Navigator traces.
4. **Follow-up tasks (non-blocking).** Add `Store` commit/branch capability mixins, clean up `Resolver` `.specs`, add `EtcdConfig` `locked()` and fix `jobs.py:416`, clean up registries, add `Hooks`/`Outputter`/`Telemetry` ABCs, and add optional `provclient` Protocols.
