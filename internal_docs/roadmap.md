# MahaCata unified roadmap (single-machine first)

MahaCata builds every core execution, durability, human-in-the-loop (HITL), and CLI-agent feature to run on one machine with SQLite, local `bwrap`/`sandbox-exec`/Docker, and local `provui`. Multi-machine SSH, Postgres, and cloud registry or identity integrations come after.

## Current baseline on `main`

All five packages (`provcat`, `provclient`, `provevi`, `provrun`, `provui`) have the baseline below in place, tested and documented:

- **Catalog and storage (`provcat`).** Logical URI resolution, tenant isolation, rooted `file` commits, `s3`, `gcs`, `azure`, `lakefs`, `github`, and `hf` drivers. Also lock-free `NodeBlobCache` with module-level `project_readonly()`, `project_writable()`, and `assert_distinct_inodes()` helpers, plus `issue_presigned_read()` on S3 and lakeFS. Catalog types include `mcp://` (`mcp.yaml`) and `image://` (`image.yaml`, own default vs `ext/`, `registries:`, `admit` hooks, `image_basic_gate`).
- **Execution and isolation (`provrun`).** `Orchestrator` and `ExecutionStore` ABCs, `LocalProcessOrchestrator`, `LocalDockerOrchestrator`, and `code+pkg://` (`code.yaml`) with `bwrap`, macOS `sandbox-exec`, and hardened Docker (`--pull=never`). Host-side `ImageResolver` with ephemeral `DOCKER_CONFIG`, `provr images`, `SecretsManager`, `ResourceBroker`, `ProfilePolicy`, `BrokerGateway` (`mcp://`, Host LLM Egress Proxy with an extensible `LlmProviderDialect` registry, normalized `/llm/complete` with RLM caps, and OTLP ingest), and `HttpExecutionClient`. Also automatic sandbox relays, Docker `--internal` proxy sidecar, `provcat-ro` paging, the polyglot `/tools` bus (`index.json`, `mcp-call`, `llm-query`, ANSI wrappers, `provrun_tools.py`), `runtime_inventory.json`, `PydanticAIBackend` `broker_gateway_toolset()`, and Code Mode (`tool_mode: code|hybrid`, `CodeSandboxSession`, `CodeModeToolset`). Writable `/workspace` CoW projection with `O_NOFOLLOW` `/output` collection, plus `provr` sweeps and judges, are also in place.
- **Evidence (`provevi`).** Hash-chained `FileStore` and `SqliteStore` (Schema v9), `runs_of_project`, `runs_of_app`, `runs_of_session`, `runs_of_surface`, `runs_of_profile`, `runs_of_model`, `runs_of_agent_uri`, `runs_of_image`, `runs_of_span`, `verify_run()`, catalog-first bundle reading, `ProfilePolicy`, and opt-in MLflow export.
- **Web platform and SDK (`provui`, `provclient`).** FastAPI control plane with `/api/v1/internal/executions/*` scoped shim endpoints, plus the React/TypeScript operator console (Projects, Apps, Experiments, Eval Workbench, Evidence 7-tab view with verified `runtime_inventory` and `Code Execution Turns`, Data, Models, Agents, Profiles, Images `/images`). Also `@require` and web URL guards, `provclient` `httpx`-only SDK, Docker `code+pkg://` and `image://` web sweeps, Benefits Navigator `v1`/`v2`, Financial Analysis, and offline Code Mode examples.

## Core security and evidentiary invariant

Keeping credentials out of workers protects audit integrity, because the host handles all evidence sealing and catalog commits:

- **Untrusted worker (sandbox or container).** Runs with zero cloud, catalog-write, or SQLite credentials and never receives a Control Plane status token. Reads pinned files from read-only `/input`, `/paged`, `/skills`, `/context/packs`, `/tools/bin`, and `/code`. Writes only to `:rw /workspace`, `/scratch`, `/output`, and its trace stream (`PROVRUN_EVENTS_OUT`). Calls approved tools or models only through `BrokerGateway`.
- **Trusted host or VM shim (control plane).** Holds `SecretsManager`, catalog write credentials, and either `evidence.db` or a scoped Control Plane HTTP token. Captures live LLM, MCP, and OTLP traffic (`confidence="observed"`) and ingests fixed harness hooks (`confidence="parsed"`). Validates `/output` with `O_NOFOLLOW` to reject symlinks, hardlinks, and special files. Hashes every file and event into `provevi`, seals the immutable `run://` bundle, commits outputs to `provcat`, and only then posts terminal execution status.

## Priority order (Stages 1 to 5)

### Stage 1 (done on `main`): Local relays, Host LLM Egress Proxy, and Control Plane HTTP API

Detailed build spec: [Stage 1 Spec](stage1-relays-llm-proxy-control-plane-spec.md). Merged on `main` (PRs #127 to #130).

1. **Sandbox relays.** Automatic `TcpToUdsRelay` inside `bwrap --unshare-net` and `sandbox-exec`, plus an isolated proxy sidecar container on `LocalDockerOrchestrator`'s `--internal` bridge network.
2. **Host LLM Egress Proxy.** `/api/v1/broker/{execution_id}/llm/{anthropic,openai,codex}` and `/api/v1/broker/{execution_id}/otel/v1/traces` routes on `BrokerGateway`. The proxy injects model credentials from `SecretsManager`, streams SSE responses live, and records `observed` `model_called` events in `provevi`.
3. **Local Control Plane HTTP API.** `/api/v1/internal/executions/*` and `HttpExecutionClient` (`ExecutionReporter`) backed locally by `SqliteExecutionStore` with per-execution scoped tokens restricted to trusted host or VM execution shims.
4. **Writable `/workspace` and host `/output` collection.** `workspace_uri`, `workspace_mode`, and `workspace_export_patch` wired through `provcat.project_writable()` and `LocalBindStager.stage_workspace()`, with `O_NOFOLLOW`, `S_ISREG`, and `st_nlink == 1` validation on `/output`.

### Stage 1.5 (done on `main`): Code Mode, RLM, and extensible LLM proxy

Detailed build spec: [Stage 1.5 Spec](stage1_5-code-mode-spec.md). Merged on `main` (PRs #131 to #138). Stage 1.5 landed before Stage 2 so durability, effect replay, and HITL cover Code Mode turns, `/scratch` state, and recursive model calls from the start.

1. **Extensible LLM proxy and `/llm/complete` (PR 1.5A, PRs #131 to #134).** `BrokerGateway` uses a per-instance `LlmProviderDialect` registry (`anthropic`, `openai`, `codex`, `gemini`, `openrouter`, plus custom OpenAI-compatible or local servers) in place of the fixed provider table. `POST /api/v1/broker/{execution_id}/llm/complete` runs over pinned-IP HTTP and enforces monotonic `ProfilePolicy` RLM caps on calls, concurrency, tokens, and USD spend.
2. **Polyglot `/tools` bus and visible runtime inventory (PR 1.5A, PR #134).** The host projects `/tools/index.json`, `/tools/py/provrun_tools.py` (`mcp.*` with `/scratch` auto-spill plus `llm.query()`), `/tools/bin/llm-query`, and ANSI-style `/tools/bin/<server>/<tool>` wrappers into sandboxes. It records digest-cached `runtime_inventory.json` on `sandbox_started`, and `provevi` verifies it.
3. **Persistent `CodeSandboxSession`, `CodeModeToolset`, examples, and docs (PR 1.5B, PR #135).** Opt-in `tool_mode: code` and `hybrid` (`direct` stays default) require `ProfilePolicy.allow_code_mode`. `PydanticAIBackend` exposes `search_tools` and `run_code` over a persistent `bwrap`, `sandbox-exec`, or Docker sandbox, with `/scratch/turns/` logs and `code_turn_id` correlation. The repo also ships runnable offline SQL composition and RLM examples.
4. **`provui` Evidence tab viewer (PR 1.5C, PRs #136 to #137).** `provui` renders verified `runtime_inventory.json` and `code_executed` turns linked to their `observed` MCP and LLM calls.

### Stage 2 (next): Local durability with checkpoints and typed HITL

Detailed build spec: [Stage 2 Spec](stage2-durability-hitl-spec.md). Primary references: [Execution Runtime Architecture](execution-runtime-architecture-spec.md) and [App Service Integration](app-service-integration-spec.md).

1. **Split `ExecutionStore` and `JournalBackend` on one machine first (PR 2A).** `SqliteExecutionStore` keeps small relational coordination tables (`PRAGMA foreign_keys=ON`, `provrun_worker_leases` with `fencing_epoch` and `recovered_from_epoch`, thin `provrun_checkpoints` pointers with `scratch_snapshot_uri`, `provrun_effects`, `provrun_waits`, `provrun_wait_events`, `provrun_steer_inbox`, and `provrun_sessions`). Append-only per-execution logs sit behind a separate `JournalBackend` ABC (`LocalFileJournalBackend` in Stage 2, and S3 or Azure Blob epoch batches in Stage 5). Sealed `provevi` `run://` chains stay immutable (Schema v10 with `run_paused` and `execution_id` linkage). PR 2A also adds `delivery_semantics` on `mcp.yaml` plus `Orchestrator.park()` and `resume()`.
2. **Seal-on-Pause recovery and mixed runtime checkpoints (PRs 2A and 2B).** Each paused or interrupted attempt seals into an immutable `provevi` run linked by `execution_id`, and a new linked attempt resumes from the latest checkpoint. Per-turn checkpoints cover `PydanticAIBackend` (`DeferredToolRequests` and Stage 1.5 Code Mode `/scratch/turns/`) and `provrun-worker-v1` checkpoint and pause frames. `WorkflowContext.step()` adds backwards-compatible memoization backed by `provrun_effects`.
3. **Compiled `ProfilePolicy.human_in_loop`, core `hitl.py` and `ui_doc.py` validators, and HITL entry paths (PR 2B).** PR 2B compiles `ProfilePolicy.human_in_loop` and validates Pydantic schemas and pure-data `ui_doc` layouts before storage. It intercepts gated tool calls in `BrokerGateway` (`202 waiting_human`), wires `DeferredToolRequests`, and replaces the Stage 1.5 `human.ask()` stub in `/tools/py/provrun_tools.py`.
4. **Numbered wait SSE, `provui` form renderer, CLI, and SDK (PR 2C).** Waits and `app://` start forms model approvals, clarifications, reviews, and forms with built-in (`ApprovalResponse`, `QuestionResponse`, `ChoiceResponse`) or custom Pydantic models. Each form pairs its schema with pure-data `ui_doc` (constrained Markdown plus seven safe declarative tags and zero JavaScript). PR 2C ships `/api/v1/waits*`, numbered `provrun_wait_events` broadcast-and-dismiss SSE, `/steer`, and the `provui` `/waits` form renderer. It also adds `provclient` wait and `waiting_human` helpers plus `provr waits`, `provr steer`, and `provr attach`.
5. **Local testable HITL examples and docs (PR 2D).** PR 2D adds a gated Code Mode approval example (`examples/code_mode/sql_hitl_approval.py` with `profile_hitl.yaml`) and a reviewer override flow in `examples/benefits_navigator/` (`code+pkg://` worker plus `provclient` web UI). It ships a minimal zero-React form-filling app (`examples/hitl_form_app/`) that tests `WorkflowContext.step()` and `SIGKILL` crash recovery, and updates site docs.

### Stage 3: `claude -p`, `codex`, and `agy` harnesses, fixed hooks, and child agents

Primary references: [Code and Meta-Harness Spec](code-and-meta-harness-execution-spec.md) (Steps 4 to 5) and [provevi Plan](../docs/provevi-plan.md) (Phase 6).

1. **Harness packaging.** Build `ClaudeHarness`, `CodexHarness`, and `AgyHarness` under `code+pkg://` (`kind: harness`) running inside `@sha256:` pinned `image://` containers or `bwrap` sandboxes.
2. **Fixed hooks, OTLP capture, and `--resume`.** Wire fixed CLI hooks (`PreToolUse`, `PostToolUse`, `SubagentStart`, `Stop`, Codex JSONL/OTLP, AGY hooks) plus `provevi` Phase 6 OTLP capture alongside the Stage 1 Host LLM Egress Proxy. Persist external session IDs in Stage 2 checkpoints for crash-safe `--resume`.
3. **Polyglot child-agent spawning and Agent-as-MCP.** Expose `provrun.spawn_run`, `provrun.await_runs`, `provrun.cancel_run`, and `provrun.get_run_output` on `BrokerGateway` with monotonic `ProfilePolicy` tightening and tree budgets. Add `provr export-mcp` (`kind: agent_mcp` in `mcp.yaml`).

### Stage 4: Local RBAC, stratified context traces, admission gates, and polish

Primary references: [Context and Brokered MCP Spec](context-and-brokered-mcp-projection-spec.md) (Step 4), [Image Distribution Spec](image-distribution-spec.md) (PR 2D), [UI Spec](ui-spec.md) (Phase 6), and [Workbench Parity Audit](workbench-parity-and-cli-audit.md).

1. **Local `PermissionBroker`.** Replace `AllowAllBroker` with an ACL- and `ProfilePolicy`-backed `PermissionBroker` on top of `PasswordFileAuthProvider` across web URLs, APIs, `provrun`, and `provcat`.
2. **Stratified context trace storage.** Split `provevi` trace bodies into content-addressed segments (`system_frame`, `turn_message`, `tool_output`, `compaction_derivation`) referenced by per-call `context_view` hash lists, with replay backfill tests.
3. **Local admission and scanner gates (Spec 2 PR 2D).** Add Trivy, Grype, and SBOM admission hooks, `Catalog.set_stage()` and `delete_stage()` promotion gates, and `data://` commit admission hooks (schema, license, PII).
4. **Operator polish.** Finish Phase 6 stakeholder role panes, open CLI-to-GUI parity gaps, and example ports (`csv_retriever`, `summary_executor`).

### Stage 5 (deferred): multi-machine orchestration and cloud enterprise integrations

Primary references: [Image Distribution Spec](image-distribution-spec.md) (PRs 2A to 2C), [Code and Meta-Harness Spec](code-and-meta-harness-execution-spec.md) (Steps 3, 6), [UI Spec](ui-spec.md) (Phase 7), and [provevi Plan](../docs/provevi-plan.md) (Phase 7).

1. **Enterprise stores.** Add `PostgresExecutionStore`, `PostgresEvidenceStore`, and `BlobPayloadStore` behind the Stage 2 interfaces.
2. **Multi-machine execution and image distribution.** Add `RemoteSshDockerOrchestrator`, Compose per-node DAG isolation (`per_node_isolation: true`), `UnregistrySshTransport` (Spec 2 PR 2B), `oci_layout` plus GCS/Azure `issue_presigned_read()` (Spec 2 PR 2C), and the outbound mTLS `provrun-worker` daemon.
3. **Cloud auth, models, and `api://`.** Add cloud registry `role:` exchange for Azure ACR, GCP GAR, and AWS ECR (Spec 2 PR 2A) and `EntraAuthProvider` (OIDC/PKCE). Add AWS Bedrock, Azure Foundry, and GCP Vertex adapters, canary traffic weights on `app://`, and cataloged `api://` surfaces.

## Specification index

| Document | Role in roadmap |
|---|---|
| [stage1-relays-llm-proxy-control-plane-spec.md](stage1-relays-llm-proxy-control-plane-spec.md) | Detailed build spec for Stage 1 (done on `main`) |
| [stage1_5-code-mode-spec.md](stage1_5-code-mode-spec.md) | Detailed build spec for Stage 1.5 (done on `main`: Code Mode, RLM, extensible LLM proxy) |
| [stage2-durability-hitl-spec.md](stage2-durability-hitl-spec.md) | Detailed build spec for Stage 2 (next: local durability, checkpointing, typed HITL, `ui_doc`, examples) |
| [image-catalog-spec.md](image-catalog-spec.md) | Spec 1 (`image://` Part 1, built on `main`) |
| [image-distribution-spec.md](image-distribution-spec.md) | Spec 2 (PR 2D in Stage 4; PRs 2A to 2C in Stage 5) |
| [code-and-meta-harness-execution-spec.md](code-and-meta-harness-execution-spec.md) | Steps 1 to 2 done; Steps 3 to 6 (including `provrun-worker` daemon) split across Stages 1, 3, and 5 |
| [context-and-brokered-mcp-projection-spec.md](context-and-brokered-mcp-projection-spec.md) | Steps 1 to 3 done; relay tail in Stage 1; Step 4 in Stage 4 |
| [execution-runtime-architecture-spec.md](execution-runtime-architecture-spec.md) | Orchestrator and Docker baseline (Phases 0 and 1 done; Phase 2 Compose and remote/durable in Stages 1, 2, 5) |
| [app-service-integration-spec.md](app-service-integration-spec.md) | Phases A to C done; Phase D in Stages 4 to 5 |
| [ui-spec.md](ui-spec.md) | Phases 1 to 5 done; Phases 6 to 7 in Stages 4 to 5 |
| [workbench-parity-and-cli-audit.md](workbench-parity-and-cli-audit.md) | CLI-to-GUI parity and example ports (Stage 4) |
| [docs/provrun-plan.md](../docs/provrun-plan.md) & [docs/provevi-plan.md](../docs/provevi-plan.md) | Package plans (Phase 6 in Stage 3; Phase 7 in Stage 5) |
