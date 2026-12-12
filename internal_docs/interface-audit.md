# Interface-to-implementation audit across MahaCata

## Summary

This document records a codebase audit of every core interface-to-implementation boundary across `provcat`, `provevi`, `provrun`, `provclient`, and `provui`. Each seam is classified as clean (callers depend only on an ABC or Protocol), leaky (callers inspect concrete types, invoke non-ABC methods, or run raw SQL), or missing ABC (a concrete class is wired directly everywhere).

Blocking items are assigned to [Spec 1](code-and-meta-harness-execution-spec.md) or [Spec 2](context-and-brokered-mcp-projection-spec.md). Non-blocking cleanups are listed separately for follow-up tasks.

## 1. `provcat`

| Seam | Interface | Concrete implementations | Status | Exact file and line evidence | Assignment |
|---|---|---|---|---|---|
| Stores | `stores/__init__.py:Store(ABC)` | `LocalStore`, `ObjectStore`, `S3Store`, `GcsStore`, `AzureStore`, `LakefsStore`, `GithubStore`, `HfStore` | Leaky | No `issue_presigned_read()`; cloud and forge stores read ambient host env or CLI creds (`s3.py:68-78`, `gcs.py:54-66`, `azure.py:77`, `github.py:184-200`, `hf.py:310`); callers duck-type non-ABC store attributes (`commit`, `log`, `branch`, `merge`, `supports_commits`, `refs_in_path`, `ts_names_branch`, `fetch_pins`, `driver`) and inspect `type(store).put is Store.put` (`catalog.py:136,203,227,446-448`, `fs.py:287-288`, `provrun/models.py:97,420`, `provui/catalog_api.py:315,325-332`). | Spec 1 (presigned read + cred injection); follow-up (capability methods) |
| Cache | None | `cache.py:LocalCache` | Missing ABC | `Store` ABC hard-codes `cache: LocalCache` (`stores/__init__.py:122-174`); `Catalog.__init__` instantiates `LocalCache` directly (`catalog.py:128`); relies on `fcntl.flock` (`cache.py:348-361`) and host inode/mtime. | Spec 2 |
| Resolver | `resolver.py:Resolver(ABC)` | `TemplateResolver` | Leaky | Callers read non-ABC `.specs`, `.entries`, `.serves()` (`catalog.py:117-118,195`, `fs.py:214`, `discover.py:202,207,276`, `provrun/models.py:559`, `provrun/sweep.py:633`). | Follow-up |
| ConfigSource | `config.py:ConfigSource(ABC)` | `EmptyConfig`, `YamlConfig`, `EtcdConfig` | Leaky | `provui/catalog_api.py:337,342-345` and `provui/app.py:202,338` check `isinstance(source, EtcdConfig/YamlConfig)`; `provui/jobs.py:416-418` hard-codes `YamlConfig(cfg_path)`; `EtcdConfig` does not override `locked()`. | Follow-up |
| Hooks | None | `hooks.py:Hooks` | Missing ABC | `hooks.py:323,334` checks `isinstance(..., Hooks)`; `provui/catalog_api.py:486` reads `cat.hooks.chains` directly. | Follow-up |
| Catalog and VFS | `fsspec.AbstractFileSystem` (`CatalogFileSystem`); none for `Catalog` | `Catalog`, `CatalogFileSystem` | Missing ABC / Leaky | Callers read or mutate `cat.stores` directly (`provrun/models.py:96,418`, `provrun/executors.py:306`, `provui/worker.py:490-492`, `provui/jobs_api.py:973-975`, `provui/eval_api.py:365-367`). | Spec 2 (staging); follow-up (`cat.stores` mutation) |

## 2. `provevi`

| Seam | Interface | Concrete implementations | Status | Exact file and line evidence | Assignment |
|---|---|---|---|---|---|
| Evidence store, writer, record, and sink | `store.py:EvidenceStore(ABC)`, `RunWriter(Sink)`, `RunRecord(ABC)`, `Sink(ABC)` | `FileStore`, `FileRunWriter`, `FolderRecord`, `JsonlSink`, `SqliteStore`, `SqliteRunWriter`, `SqliteRecord` | Leaky | About 24 query, assessment, Elo, and lineage methods live only on `SqliteStore`. Callers use negative `isinstance(store, FileStore)` guards (`checks.py:467`, `cli.py:77+`, `_cli_ops.py:72+`, `provrun/runner.py:1304`, `provrun/destinations.py:536-543`), `hasattr(store, "run")` (`live.py:333`, `checks.py:424`), concrete `SqliteStore` annotations across `provrun` and `provui`, raw SQL in `provui/catalog_api.py:3224` (`store._query`) and `provui/eval_api.py:558,568` (`sqlite_connect(store.path)`), and `.path` access in `provui/eval_api.py:541` and `provui/evidence_api.py:1041,1103`. `provrun/evidence.py:313-316` requires local `events.jsonl` and `manifest.json` files on disk. | Spec 2 (`QueryableEvidenceStore`) |
| PayloadStore | None | `store.py:PayloadStore` | Missing ABC | Hard-codes local `<folder>/<sha256>` disk layout (`store.py:95,322`, `sqlite.py:1838`); `provui/evidence_api.py:295-306` walks local `evidence/payloads/` directly. | Spec 2 |
| Registries (`profiles`, `projects`, `apps`, `experiments`) | None (module functions) | `profiles.py`, `projects.py`, `apps.py`, `experiments.py` | Missing ABC / Leaky | `projects.py:222,234,374-375` and `apps.py:373,387-388` branch on `isinstance(source, Catalog/ConfigSource)` and mutate `source.config` in place. | Follow-up |

## 3. `provrun`

| Seam | Interface | Concrete implementations | Status | Exact file and line evidence | Assignment |
|---|---|---|---|---|---|
| Orchestrator | `orchestrator.py:Orchestrator(ABC)` | `LocalProcessOrchestrator` | Leaky | `LocalProcessOrchestrator` rejects topologies outside `{"in_process", "subprocess"}` (`orchestrator.py:1089`) and `auth-file:` leases (`L1046-1054`). `provui/jobs.py:461,480,969-979` rejects any non-`LocalProcessOrchestrator` and calls non-ABC `launch_claimed()`, `release_leases()`, and `reconcile(predicate=...)`. | Spec 1 |
| ExecutionStore | None | `orchestrator.py:ExecutionStore` | Missing ABC | Concrete SQLite class and `.path` wired across `orchestrator.py:1013-1015,1234`, `orchestrator_worker.py:35`, `provui/app.py:379-380`, `provui/jobs.py:330,370,882`, `provui/worker.py:562+`, and `provrun/cli.py:225`. | Spec 1 |
| SecretsManager | `secrets.py:SecretsManager(ABC)` | `LocalEnvSecretsManager`, `LocalEncryptedSecretsManager`, `AzureKeyVaultSecretsManager`, `ChainedSecretsManager` | Clean ABC / Leaky consumers | ABC itself is clean. `runner.py:1140` probes `getattr(broker, "secrets_manager", None)` and `provcat` stores ignore `SecretsManager`. | Spec 1 & Spec 2 |
| Broker | `access.py:Broker(ABC)` | `StubBroker`, `ResourceBroker`, `_ProfileBoundBroker` | Leaky | `authorize_tool()` and `authorize_model()` exist only on `ResourceBroker` and `_ProfileBoundBroker` (`runner.py:395,408`), not on `Broker(ABC)`. `runner.py:370-1041` branches on `isinstance` and mutates `.allow` and `.profile`; `workflow.py:221` uses `getattr(broker, "authorize_tool", None)`. | Spec 2 |
| Stager | `stagers.py:Stager(ABC)` | `LocalBindStager` | Leaky | Missing `stage_skills()` and mount-spec contract; `runner.py:1399` checks `isinstance(stager, LocalBindStager)`. `LocalBindStager` imports `provcat.cache` and assumes host `Path` + `chmod(0o555)`. | Spec 1 & Spec 2 |
| Staging Resolver | `resolve.py:Resolver(ABC)` | `ProvcatResolver` | Clean (local-path assumption) | Implements `snapshot()` cleanly, returning `LocalCache` host paths rather than remote staging manifests or presigned URLs. | Spec 2 |
| Backend | `backends/__init__.py:Backend(ABC)` | `InProcessBackend`, `LiteLLMBackend`, `PydanticAIBackend`, `WorkflowBackend` | Leaky | Concrete backends assume host-process execution, mutate `os.environ` (`litellm.py:160,217`, `pydantic_ai.py:242-256`), reject non-`in_process` tools (`pydantic_ai.py:318`), or load Python `entry_points` (`workflow.py:259,276`). | Spec 1 & Spec 2 |
| RunExecutor | `executors.py:RunExecutor(ABC)` | `SingleRunExecutor`, `DagRunExecutor`, `JudgeExecutor` subclasses | Leaky | `DagRunExecutor` spawns child cells with `asyncio.create_task` instead of `Orchestrator.submit()` (`executors.py:754-774`). All `JudgeExecutor` subclasses require concrete `SqliteStore` (`L809,901,1082,1224,1364,1473`). | Spec 1 (`DagRunExecutor`); Spec 2 (`JudgeExecutor`) |
| Outputter and Telemetry | None | `outputs.py:Outputter`, `telemetry.py:Telemetry` | Missing ABC | Direct concrete instantiation (`runner.py:1405`); `Telemetry` mutates global OTel providers and `os.environ`; `destinations.py:536-543` checks `isinstance(store, SqliteStore/FileStore)`. | Spec 2 (`destinations.py`); follow-up (ABCs) |

## 4. `provclient` and `provui`

| Seam | Interface | Concrete implementations | Status | Exact file and line evidence | Assignment |
|---|---|---|---|---|---|
| `provclient` SDK | None | `client.py:PlatformClient`, `AsyncPlatformClient` | Missing ABC (clean boundary) | Concrete `httpx` clients with zero server-internal imports. An optional Protocol can be added as a follow-up. | Follow-up |
| `provui` AuthProvider | `auth.py:AuthProvider(ABC)` | `PasswordFileAuthProvider` | Clean | All guards and routers depend strictly on `AuthProvider` (`guard.py:130`, `web_guard.py:622`, `app.py:399,457`). | Done |
| `provui` PermissionBroker | `broker.py:PermissionBroker(ABC)` | `AllowAllBroker` | Clean (minor leak in `for_run`) | Routers depend strictly on `PermissionBroker`; base `for_run()` (`broker.py:95`) reads `catalog.stores.keys()`. | Follow-up |
| `provui` JobSupervisor and routers | None | `jobs.py:JobSupervisor`, `app.py`, `worker.py`, `*_api.py` | Heavily leaky | Locked to `LocalProcessOrchestrator` (`jobs.py:322,334,371,461,480-481,969`), SQLite `ExecutionStore` (`app.py:379`, `worker.py:562+`), concrete `SqliteStore` and raw SQL (`catalog_api.py:3224`, `eval_api.py:541,558,568`, `evidence_api.py:1041,1103`), `YamlConfig` (`jobs.py:416`), and `cat.stores` mutation (`worker.py:490-492`). | Spec 1 (orchestrator/executions); Spec 2 (evidence/raw SQL) |

## 5. Recommended remediation order

1. **Phase 1 (with Spec 1 Step 1).** Fix `ExecutionStore(ABC)`, `provui/jobs.py` -> `Orchestrator` ABC, `DagRunExecutor` -> `Orchestrator.submit()`, `Stager(ABC)` + `Backend` wire contract, and `provcat.Store` credential injection + `issue_presigned_read()`. Then implement `code+pkg://`, `provrun-worker-v1`, local `uv` + `bwrap`, and Docker / remote SSH orchestration.
2. **Phase 2 (with Spec 2 Steps 1 to 3).** Fix `QueryableEvidenceStore` (removing raw SQL in `provui` and local-file checks in `provrun/evidence.py`), `PayloadStore(ABC)`, `Cache(ABC)`, and `Broker(ABC)`. Then implement the lock-free node blob cache, Broker Gateway, and built-in `provcat` WebMCP.
3. **Phase 3 (with Spec 2 Step 4, isolated).** Split `provevi` trace storage into typed content-addressed segments (`system_frame`, `turn_message`, `tool_output`, `compaction_derivation`, `context_view`) with backfill and verification tests over existing seeded financial-analysis and Benefits Navigator traces.
4. **Follow-up tasks (non-blocking).** Add `Store` commit/branch capability mixins, clean up `Resolver` `.specs`, add `EtcdConfig` `locked()` and fix `jobs.py:416`, clean up registries, add `Hooks`/`Outputter`/`Telemetry` ABCs, and add optional `provclient` Protocols.
