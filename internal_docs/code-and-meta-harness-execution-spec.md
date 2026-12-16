# Spec 1 - `code+pkg://` packaging and meta-harness orchestration

## Summary

This specification defines how MahaCata packages and runs all four classes of agentic and deterministic work in local development, local containers, and remote machines. It extends [Execution orchestrator and containerized runtime architecture spec](execution-runtime-architecture-spec.md) and [System Nouns, URI Grammars, Resolution, and Local Folder Commits](nouns-and-uris-spec.md). Current declarative runs continue to work, and MahaCata keeps one execution store.

The design separates what runs (catalog-modeled, version-pinned nouns) from where it runs (the `Orchestrator` driver). `provrun` is a generic Uber Orchestrator and Meta-Harness, and it never `pip`-installs per-application business logic into its own Python environment.

## 1. Problems this spec solves

Our Benefits Navigator Phase C work and codebase audit found five gaps in the current runtime.

1. **Unmodeled per-app code plugins.** `WorkflowBackend` currently discovers workflows through in-process Python `importlib.metadata` entry points (`provrun.workflows`). Every new application would have to install its code and dependencies into `provrun`'s environment, which already carries strict pins such as `litellm==1.83.0`. Edits to Python source also change behavior without a catalog commit pin.
2. **DAG wavefronts bypass `Orchestrator`.** `DagRunExecutor` schedules `wavefront_questions()` in-process with `asyncio.create_task` instead of calling `Orchestrator.submit()` for each cell. An uber orchestrator cannot schedule individual DAG cells across separate containers or remote machines while that bypass exists.
3. **Hard-coded local-process assumptions.** `LocalProcessOrchestrator` rejects every topology except `in_process` and `subprocess`, and `provui`'s `JobSupervisor` hard-codes `subprocess`. In addition, sweep gap-fill (`_find_existing_cell_run`) ignores `topology`, `code+pkg://` pin, and container `image_digest`.
4. **No safe path for freeform CLI harnesses.** `_VALID_BACKENDS` accepts only `litellm`, `pydantic-ai`, and `workflow`. As a result, `provrun` cannot wrap autonomous CLI coding harnesses (`claude -p`, `codex`, and other CLI coding agents) with host-side credential substitution or lossless LLM telemetry. It also cannot separate mutable code workspaces from sealed `/output`. `_RUN_ID` also enforces a 2-dot depth limit that blocks arbitrary-depth sub-agent trees.
5. **No fast, isolated local development path for custom code.** Developers should not have to rebuild and boot a Docker image on every edit to a Python workflow or Pydantic-AI agent. At the same time, local runs must use the same contract as production containers.

## 2. Four execution forms

Every run in MahaCata belongs to one of four catalog-modeled execution forms.

| Form | What runs | Catalog nouns used | Typical workload |
|---|---|---|---|
| **1. Declarative** | Built-in generic runner (`litellm`, `pydantic-ai` declarative) | `agent://`, `prompt://`, `skill://`, `model://`, optional `mcp://` | Evals, Q&A, prompt sweeps, user-assembled DAGs with zero custom code |
| **2. Packaged custom code** | Domain workflows, coded Pydantic-AI agents, custom executors | `code+pkg://` (pinned forge commit + lockfile + optional OCI image) | Benefits Navigator (`benefits_v1`), custom retrieval/scoring pipelines |
| **3. Remote services** | External databases, APIs, microservices, Agent-as-MCP | `mcp://`, `api://` (called via Broker Gateway) | Postgres, Snowflake, Unity Catalog, Iceberg, GitHub, reusable Agent-as-MCP |
| **4. Freeform CLI harnesses** | Autonomous coding and research harnesses (`claude -p`, `codex`, other CLI coding agents) | `code+pkg://` (`kind: harness` image/runtime) + `profile://` + `mcp://` | Open-ended engineering, self-generated scripts, dynamic sub-agent spawning |

All four forms share one ownership tree (`project://` -> `app://` / `experiment://` -> `run://`), the same `ProfilePolicy` compiler, and the same `SecretsManager`. They also write to the single `executions.db` and `evidence.db` stores.

## 3. The `code` namespace (`code://` and `code+pkg://`)

MahaCata already uses `code://org/repo/env/<path>` in [System Nouns, URI Grammars, Resolution, and Local Folder Commits](nouns-and-uris-spec.md) for read-only forge file paths backed by `provcat`'s `github` and `hf` drivers. Because `TemplateResolver` maps one `SchemeSpec` per scheme, overloading `code://` with a 4-segment `domain`-scoped manifest would collide with existing `code://org/repo/env/<path>` routes.

Mirroring the `data://` versus `data+table://` split, this spec introduces `code+pkg://` for runnable code package manifests (`code.yaml`). Deterministic workflows and coded agents then share one versioned code model without colliding with raw repository reads.

### 3.1 URI grammar and storage

- **Runnable code package manifest.** `code+pkg://org/domain/env/name` (4 segments, like `agent://` and `profile://`) stores `code.yaml` in a commit-capable tenant catalog store (`?at=commit:<sha256>`).
- **Forge source reference inside `code.yaml`.** The `source` block pins an immutable 40-character Git commit (`source.repo` plus `source.commit`, resolving through `provcat`'s `github` driver as `github://owner/repo?at=commit:<40-char-sha>`).
- **Read-only source file reads.** Current `code://org/repo/env/<path>` inputs stay unchanged when `provrun` stages raw source files into `/input`.

### 3.2 `code.yaml` schema

```yaml
api_version: provrun.code/v1
kind: workflow          # workflow | agent | tool | harness
name: benefits-v1
description: Deterministic physical therapy coverage check workflow

source:
  repo: github://acme-org/benefits-navigator
  commit: 9f3c1e7a8b4d2f0c1a5e6b7d8c9f0a1b2c3d4e5f
  subdir: examples/benefits_navigator
  lockfile: uv.lock
  lockfile_sha256: "9b74c9897bac770ffc029102a200c5de..."

runtime:
  # Local rapid development runtime (allowed only in dev / lenient mode)
  local_uv:
    python: ">=3.11"
    entrypoint: ["python", "-m", "benefits_navigator.worker"]
    sandbox: bwrap      # bwrap (Linux) | sandbox_exec (macOS) | none (dev-only override)

  # Immutable container runtime (mandatory in staging and prod / strict mode)
  container:
    image: ghcr.io/acme-org/benefits-navigator@sha256:4a7f...
    attestation: cosign # cosign | slsa | mounted_source (when base_image + ro source mount is used)
    entrypoint: ["python", "-m", "benefits_navigator.worker"]
    user: "1000:1000"

wire_protocol: provrun-worker-v1
io_schema:
  input: data://acme/benefits/staging/schemas/request.json?at=commit:...
  output: data://acme/benefits/staging/schemas/response.json?at=commit:...
```

### 3.3 Source and build pinning invariants

1. **Source identity is always a forge commit.** Every `code.yaml` commit pins an exact 40-character Git SHA (`source.commit`) and `lockfile_sha256` so auditors can trace any execution straight to reviewed source code.
2. **Verified source-to-container correspondence in `staging` and `prod`.** A Git commit alone does not freeze base OS libraries or rebuilt upstream wheels, and an unsigned OCI image label is trivially spoofable. In `strict` mode (`staging` and `prod`), `ProfilePolicy` requires `runtime.container.image` to pin an `@sha256:...` digest from `allowed_image_registries`, and verifies source-to-image correspondence in one of two ways. Either the orchestrator verifies a cryptographic build attestation (`cosign` or SLSA provenance binding `source.commit`, `subdir`, and `lockfile_sha256` to the image digest), or it mounts the verified `source.commit` checkout read-only into a digest-pinned dependency base image (`attestation: mounted_source`).
3. **Dirty working trees are `dev`-only.** During local development, `provr run --code-dir ./path` may run a local working tree before you commit it to GitHub. The orchestrator hashes the directory tree (`tree_sha256`), stamps `code_dirty: true` and `code_tree_sha256` onto the run record, and rejects `code_dirty: true` whenever `mode="strict"` or `profile.execution.allow_dirty_code` is `false`.
4. **Migration off `provrun.workflows` entry points.** Once `code+pkg://` and `provrun-worker-v1` land, `benefits_navigator` migrates from `[project.entry-points."provrun.workflows"]` to `code+pkg://acme/benefits/staging/benefits-v1`. Root `pyproject.toml` drops `mahacata-benefits-navigator` from the shared workspace runtime dependencies, and `WorkflowBackend` executes `code+pkg://` targets strictly over the worker wire protocol.

## 4. Worker wire contract (`provrun-worker-v1`)

Every custom workflow, coded agent, declarative container runner, and harness adapter uses one uniform wire protocol. The protocol is identical across Linux `bwrap`, macOS `sandbox-exec`, local Docker, and remote Azure VM containers.

### 4.1 No internal imports in user code

User code packaged under `code+pkg://` MUST NOT need `provcat`, `provevi`, `provrun`, or `provui` installed in its environment. An optional zero-dependency helper package (`provworker`, pure stdlib) may wrap the file and NDJSON helpers. User code can also read JSON and write NDJSON directly in any language (Python, Node, Rust, Go).

### 4.2 Filesystem and environment contract

The orchestrator prepares seven directories and the worker environment variables before it starts the worker entrypoint. Detailed filesystem and projection rules are in [Spec 2](context-and-brokered-mcp-projection-spec.md).

- `/input` (`:ro`, mode `0o555`) holds declared, digest-verified input files and `/input/_request.json` (with `_request.json` reserved in `_validate_stage_names()`). That file carries the run request (`run_id`, `execution_id`, `prompt`, structured `inputs`, `output_schema`, `session_id`, `parent_run`, and non-secret `metadata`).
- `/paged` (`:ro`, separate mountpoint from `/input`) exposes demand-paged catalog artifacts materialized by the host Broker Gateway so `/input`'s pre-run and post-run `tree_digest` stays immutable.
- `/skills` (`:ro`, mode `0o555`) holds staged `skill://` folders.
- `/context/packs` (`:ro`, mode `0o555`) holds curated read-only context packs (bundled files, manifests, or read-only prior trace sets).
- `/output` (`:rw`) receives final artifacts written by the worker (`/output/response.json` and/or `/output/response.txt` plus any declared output files). Symlinks in `/output` remain forbidden by `Outputter.collect()`.
- `/scratch` (`:rw`) holds ephemeral temporary files discarded after exit.
- `/workspace` (`:rw`, optional for code harnesses) holds mutable code checkouts where symlinks such as `.venv`, `node_modules`, and `.git` are allowed. On exit, the harness exports a clean diff/patch or explicit artifact files into `/output`.
- `PROVRUN_REQUEST_PATH` defaults to `/input/_request.json`, and `PROVRUN_EVENTS_OUT` points to an append-only regular NDJSON file (`/run/provrun-events/events.ndjson` in `bwrap` and Docker; avoid POSIX FIFOs so open/close ordering never deadlocks). `PYTHONPATH=/code/src:/code` exposes both `src/`-layout and flat packages. When the profile permits brokered MCP or LLM proxy calls, the orchestrator also injects `PROVRUN_BROKER_URL` or `PROVRUN_BROKER_SOCKET`, plus `ANTHROPIC_BASE_URL` and `OPENAI_BASE_URL` for future LLM harnesses. For per-run authentication, `bwrap` uses a scoped token file (`PROVRUN_BROKER_TOKEN_FILE=/run/mahacata/broker.token`) instead of an environment variable, while Docker and in-process workers receive `PROVRUN_BROKER_TOKEN`.

### 4.3 NDJSON outbox events and host verification

During a run, the worker appends one JSON line per step to `PROVRUN_EVENTS_OUT`:

```json
{"schema": "provrun-worker-v1", "seq": 1, "ts": "2026-12-11T10:00:01Z", "kind": "step_completed", "tool": "lookup_members", "args": {"member_id": "M001"}, "result": {"plan_id": "acme_gold_ppo_2026"}}
```

The host's `TraceImporter` tails `PROVRUN_EVENTS_OUT` in real time to drive `Orchestrator.stream_events()` (SSE in `provui` and `provclient`) and writes validated records into `EvidenceRecorder`.

- Events emitted by the worker carry `confidence="parsed"` (matching `provevi.events.CONFIDENCE`).
- Events observed outside the sandbox by the orchestrator, stager, Broker Gateway, and host LLM proxy carry `confidence="observed"` and form the authoritative hash chain.
- After exit, the host checks `/input` digests a second time to confirm no input changed during the run. It validates `/output/response.json` against `output_schema` under strict RFC 8259 JSON, which rejects `NaN` and `Infinity`. It then closes the evidence chain (sealing `evidence/manifest.json`) and commits the `run://` bundle.

## 5. Local development versus staging and production tiers

Developers need sub-second edit-test loops on custom Python code without losing isolation in `staging` and `prod`. Because `provrun-worker-v1` is identical across runtimes, MahaCata maps each environment to a runtime tier.

| Tier | Runtime | Startup | Source Pin | Policy / Strict Mode |
|---|---|---|---|---|
| **Local `dev` (Linux)** | Isolated per-app `uv` venv + `bubblewrap` (`bwrap`) | ~15–50 ms | Forge commit + `uv.lock` (or `dirty: true` local dir) | `mode="lenient"` only; `bwrap` mounts literal `/input` `:ro`, `/output` `:rw`, `--unshare-net`, `--unshare-pid`, `--die-with-parent`, `--clearenv` |
| **Local `dev` (macOS)** | Isolated per-app `uv` venv + `sandbox-exec` (Seatbelt) | ~20–60 ms | Forge commit + `uv.lock` (or `dirty: true` local dir) | `mode="lenient"` only; Seatbelt denies network (except optional literal host Broker Gateway Unix socket) and restricts reads/writes to approved host folders; optional local container for Linux parity |
| **Local `dev-parity`** | `LocalDockerOrchestrator` with source bind-mount into cached deps image | ~0.5–1.5 s | Local dir or forge commit + deps image digest | Tests exact Linux ABI and OCI hardening locally before pushing |
| **`staging` / `prod`** | `LocalDockerOrchestrator` or remote container runtime | ~0.5–3 s | Mandatory `source.commit` + `image@sha256:...` | Mandatory `mode="strict"`; `local_uv` and `code_dirty: true` rejected at preflight |

### 5.1 Isolated `uv` and `bwrap` for local development

1. **Per-lockfile dependency venv cache (no `.pth` cache poisoning).** The orchestrator keys an isolated dependency environment under `<cache>/venvs/<python_abi>-<lockfile_sha256>/`. When a project's ABI and `uv.lock` hash match a cached venv, `provrun` invokes `<venv>/bin/python` directly (~10 ms, zero `uv` resolver overhead). When `uv.lock` changes, `provrun` sets `UV_PROJECT_ENVIRONMENT=<venv_dir>` and runs `uv sync --frozen --no-install-project --project <code_dir>`. At runtime, the mounted read-only code directory is passed on `PYTHONPATH` so two commits or dirty trees sharing a `uv.lock` never collide through editable `.pth` links.
2. **Literal container paths and per-run loopback broker under `bwrap`.** On Linux, `provrun` starts `bwrap` with `--ro-bind` to mount staged inputs at literal `/input`, paged inputs at `/paged`, skills at `/skills`, context packs at `/context/packs`, and code plus `.venv` read-only. It passes `--bind` for `/output` and `/scratch`, along with `--unshare-user`, `--unshare-net`, `--unshare-pid`, `--die-with-parent`, and `--clearenv`. When the profile permits Broker MCP tools or the Host LLM Egress Proxy, `provrun` bind-mounts a per-run host Unix socket at `/run/mahacata/broker.sock`. A tiny in-sandbox loopback forwarder maps `127.0.0.1:<port>` to that socket so standard HTTP SDKs, `claude -p`, `codex`, `ANTHROPIC_BASE_URL`, `OPENAI_BASE_URL`, and `PROVRUN_BROKER_URL` work with zero external network. Every request carries the per-run `PROVRUN_BROKER_TOKEN` sentinel authenticated by the host relay.
3. **Ubuntu AppArmor preflight.** Some Linux distributions set `kernel.apparmor_restrict_unprivileged_userns=1`, which blocks unprivileged user and network namespaces. Preflight runs a 10 ms probe using the exact namespace flags (`bwrap --unshare-user --unshare-net --unshare-pid --ro-bind /usr /usr --ro-bind /bin /bin --ro-bind /lib /lib -- /bin/true`, adapting library paths for the host). If the probe fails, preflight stops with an explicit remediation message (install an AppArmor profile or switch to `--runtime docker`). It does not fall back to an unisolated run.

## 6. Freeform CLI harnesses

MahaCata is a meta-harness over autonomous CLI harnesses (`claude -p`, `codex`, and other CLI coding agents). It wraps their execution and evidence capture rather than replacing their internal agent loops.

### 6.1 Host LLM proxy for credentials and lossless evidence

[Claude Code and Codex hooks research](../docs/provevi-research/agent-hooks-claude-codex.md) documents known blind spots in vendor CLI hooks and OTel exporters. Those blind spots include encrypted or stripped reasoning blocks, 64 KB truncation, omitted raw request bodies, and WebSearch bypasses. In addition, if a container holds raw API keys or writable `~/.claude` or `~/.codex` credential stores, prompt-injected shell commands can steal them.

MahaCata solves both problems with a host-side LLM Egress Proxy attached to the Broker Gateway.

- The container receives only a short-lived dummy bearer sentinel and `ANTHROPIC_BASE_URL` / `OPENAI_BASE_URL` that point to the run's Broker Gateway endpoint (with `CLAUDE_CODE_SUBPROCESS_ENV_SCRUB` or equivalent enabled).
- Outside the sandbox, the host proxy resolves the real credential through `SecretsManager` (`env:`, `local-vault:`, `azure-kv:`, or a read-only `auth-file:` subscription token). It injects the real auth header and forwards the request upstream. It also records lossless prompt, response, token, KV-cache, and compaction metrics into `provevi` (`confidence="observed"`).
- After the CLI exits, `TraceImporter` also imports native CLI transcripts (`claude -p --output-format json` or Codex session JSONL) as `confidence="parsed"` supplemental artifacts.

### 6.2 Sub-agent spawning without `docker.sock`

Freeform harnesses frequently spawn helper sub-agents or request isolated test containers. Mounting `/var/run/docker.sock` into an agent container is strictly forbidden because it grants host-root equivalence and bypasses `ProfilePolicy`.

Instead, when a profile permits sub-agent delegation (`profile.delegation.allow_subruns: true`), the Broker Gateway exposes a host `provrun.spawn_run` MCP tool.

- Each child call opens a real `ExecutionPlan` and child `RunContext` on the Uber Orchestrator whose `parent_run` links to the caller and inherits `experiment_pin`.
- The orchestrator compiles the child's effective `ProfilePolicy` monotonically. A child can tighten controls (`network_mode`, budgets, allowed tools), and the compiler rejects any override that loosens the parent's policy.
- Depth and fan-out caps (`profile.delegation.max_depth`, `max_child_runs`, `max_total_usd`) stop runaway recursive agent loops.

### 6.3 `_RUN_ID` depth limits and `DagRunExecutor` scheduling

Arbitrary-depth meta-harness trees and distributed DAGs require two codebase refactors.

1. **Arbitrary lineage depth.** Every child run keeps a flat, collision-free run ID (`run-<UTC>-<hex8>`). Arbitrary nesting is stored through the `parent_run` foreign key and `session_id` column in `evidence.db`, rather than in dot-separated `_RUN_ID` segments capped at depth 2. Current `<root>.<setup>.<node>` IDs remain only as optional human labels in sweep metadata.
2. **Orchestrator-scheduled DAG wavefronts.** `DagRunExecutor` submits every wavefront cell through `Orchestrator.submit()` while honoring `max_parallel` and `per_node_isolation`. `_find_existing_cell_run()` includes `runtime`, `code_pin`, and `image_digest` in its cache keys so a new container image or `code+pkg://` commit invalidates stale cells automatically.

## 7. Agent-as-MCP export and bound-context composition

An `mcp://` endpoint can expose another MahaCata agent (`agent://` or `code+pkg://`), especially when that agent is bound to private domain documents, tables, or internal tools. For example, a risk team can export a fraud-detection agent as `mcp://acme/risk/prod/fraud-detection` so downstream apps or orchestrating agents call it as a typed MCP tool without touching its underlying data.

### 7.1 Three-part composed context

When a caller invokes an Agent-as-MCP tool, the exported agent executes with a context composed from three distinct layers.

1. **Caller request input.** The typed arguments passed by the caller matching the exported tool's input signature, plus any caller-supplied document URIs authorized by both the caller's `Broker` (`ResourceBroker` URI allowlist, org/env scope, and `ProfilePolicy`) and the target's `Broker` and `target.profile`. That dual check prevents confused-deputy read escalation.
2. **Agent definition.** The exported agent's own pinned `agent://` manifest, `prompt://`, `skill://`, `model://`, and optional `code+pkg://` package.
3. **Export-bound context.** The pinned `data://` documents, context packs, and downstream `mcp://` services that were bound when the agent was exported as an MCP (for example, fraud policy manuals, watchlists, and a read-only transaction-ledger MCP).

This boundary encapsulates both data and privileges. The caller needs permission only to call `mcp://acme/risk/prod/fraud-detection`. The caller does not need to know about, pass, or hold direct read grants to the fraud agent's internal documents or downstream MCPs.

### 7.2 Export signature, unified `mcp.yaml` contract, and recursion guards

MahaCata will provide an export command (such as `provr export-mcp`) that wraps a pinned `agent://` or `code+pkg://` unit into a cataloged `mcp://org/domain/env/name` manifest (`mcp.yaml` with `kind: agent_mcp`, sharing the unified `provcat.mcp/v1` schema in [Spec 2](context-and-brokered-mcp-projection-spec.md)) and exposes it over Streamable HTTP (WebMCP).

```yaml
api_version: provcat.mcp/v1
kind: agent_mcp           # external_mcp | agent_mcp | builtin_mcp
name: fraud-detection
description: Score a transaction against pinned fraud policy documents and ledger history
transport: streamable_http
hosting:
  mode: broker_gateway    # broker_gateway (hosted by Uber Control Plane) | internal_service
  url: null               # required when hosting.mode == internal_service
target:
  agent: agent://acme/risk/prod/fraud-detector?at=commit:...  # set agent or code
  code: null              # optional code+pkg://org/domain/env/name?at=commit:...
  profile: profile://acme/risk/prod/fraud-agent?at=commit:...
  experiment: experiment://acme/risk/prod/fraud-service/online
bound_context:
  inputs:
    - data://acme/risk/prod/policies/fraud_rules.md?at=commit:...
    - data://acme/risk/prod/tables/merchant_risk.csv?at=commit:...
  skills:
    - skill://acme/risk/prod/fraud-service/anomaly-checks?at=commit:...
  mcps:
    - mcp://acme/risk/prod/ledger-readonly
signature:
  tool_name: assess_fraud_risk
  input_schema: data://acme/risk/prod/schemas/fraud_input.json?at=commit:...
  output_schema: data://acme/risk/prod/schemas/fraud_output.json?at=commit:...
policy:
  read_only: true
  allowed_tools:
    - assess_fraud_risk
  allowed_callers:
    - "app://acme/risk/prod/*"
    - "project://acme/risk/prod/*"
  max_rows: null
  max_response_bytes: 262144
  rate_limit_rpm: 60
  timeout_seconds: 60
propagate_provenance: true
```

- **Typed signature.** `signature.input_schema` and `signature.output_schema` define the MCP tool's JSON Schema contract, either derived from the agent or `code+pkg://` `io_schema` or declared explicitly at export time.
- **Linked signed provenance.** Because `propagate_provenance: true`, every call through the Broker Gateway forwards `X-Mahacata-Parent-Run`, `X-Mahacata-Experiment-Id`, `X-Mahacata-Experiment-Pin`, `X-Mahacata-App-Uri`, `X-Mahacata-Profile-Pin`, `X-Mahacata-Grant-Id`, W3C `traceparent` and `tracestate`, and a short-lived HMAC-SHA256 signature header (`X-Mahacata-Provenance-Sig` with `exp` and `jti` anti-replay nonce) matching [App service integration spec](app-service-integration-spec.md). The exported agent opens its own child `RunContext` in `provevi`. That run records both the caller link (`parent_run`) and the agent's own bound `inputs`, `skills`, and downstream `mcps`.
- **Cycle, depth, budget, and cross-env controls.** The Broker Gateway enforces cycle detection across the active call chain (`A -> B -> A` rejected), `max_depth`, `max_child_runs`, and cumulative `max_total_usd` caps identically to `provrun.spawn_run`. Cross-environment calls (for example, `dev` calling a `prod` `mcp://`) remain blocked by `check_mcp_uri()` unless the caller's `ProfilePolicy` explicitly lists the URI under `allowed_cross_env_mcps`.
- **Independent governance.** The exported agent executes inside its own sandbox under `target.profile`, constrained by `policy.allowed_callers` and any tighter caller budget or timeout caps. Its bound secrets and documents stay isolated from the caller's sandbox.

## 8. Uber Control Plane and multi-machine execution

The main machine runs the Uber Control Plane (`provui` + `provrun` orchestrator + `ExecutionStore` + `SecretsManager` + Broker Gateway + Evidence Sink). Worker execution scales from one machine to many machines without changing workflows or specs.

```text
                ┌───────────────────────────────────────────────────────┐
                │          Main Machine (Uber Control Plane)            │
                │  provui API │ Orchestrator │ ExecutionStore (SQLite)  │
                │  SecretsManager │ Broker/LLM Gateway │ Evidence Sink  │
                └──────────────┬───────────────────────┬────────────────┘
                               │                       │
        ┌──────────────────────▼──────┐      ┌─────────▼──────────────────────┐
        │   Local Execution (dev/1-VM)│      │ Remote VMs (Azure VM / Cloud)  │
        │   - uv + bwrap (dev)        │      │ Phase 1-2: SSH host runner +   │
        │   - LocalDockerOrchestrator │      │   air-gapped Docker container  │
        │   - Docker Compose (DAGs)   │      │ Phase 3: provrun-worker daemon │
        └─────────────────────────────┘      │   (outbound mTLS + NVMe cache) │
                                             └────────────────────────────────┘
```

### 8.1 Control Plane HTTP contract (deferred to Step 3 / remote workers)

Trusted host-side orchestrator runners and remote VM worker shims (never untrusted agent containers) will talk to the main machine over one authenticated HTTPS/mTLS control plane API (including `HttpExecutionStore` claim and status routes alongside the endpoints below).

- `POST /api/v1/internal/executions/{execution_id}/heartbeat` sends liveness, state transitions, and container ID registration for crash reconciliation.
- `POST /api/v1/internal/executions/{execution_id}/events` ingests batched NDJSON outbox events into `TraceImporter` and `EvidenceRecorder` instead of direct SQLite writes from remote hosts.
- `GET /api/v1/internal/executions/{execution_id}/staging-manifest` returns the pinned URI manifest plus short-lived presigned read URLs (`Store.issue_presigned_read()`) or catalog download endpoints.
- `POST /api/v1/internal/executions/{execution_id}/bundle-upload` uploads sealed `/output` artifacts so the Uber Control Plane commits the `run://` bundle atomically when the worker host lacks direct catalog write credentials.
- `/api/v1/broker/{execution_id}/mcp`, `/api/v1/broker/{execution_id}/llm/anthropic`, and `/api/v1/broker/{execution_id}/llm/openai` serve the scoped Broker Gateway for MCP and LLM Egress Proxy calls (specified in [Spec 2](context-and-brokered-mcp-projection-spec.md)).

### 8.2 Main-machine push and remote worker daemon

1. **Phases 1 and 2 (zero permanent VM daemons, host-side trust boundary preserved).** `LocalDockerOrchestrator` runs containers locally, and `RemoteSshDockerOrchestrator` runs a short-lived host-side runner step over SSH on remote Linux or Azure VMs with `com.mahacata.execution_id` labels. Outside the agent container, that host-side runner fetches the staging manifest and presigned blobs into the VM's node cache. It starts the untrusted agent container with `--network=none` (or an internal-only bridge to an SSH-forwarded host Broker Gateway). It also streams NDJSON outbox events back to `/api/v1/internal/executions/{execution_id}/events` and uploads sealed `/output` after exit. The untrusted agent container never receives Control Plane write credentials or presigned object-store URLs. If the main machine restarts mid-run, `reconcile()` reattaches through container labels.
2. **Phase 3 (fleet scale with optional `provrun-worker` daemon).** When workloads span NAT-isolated Azure VMs without inbound SSH, spot fleets, or heavy multi-container NVMe caches, deploy a small stateless `provrun-worker` daemon on each VM. It connects outbound over mTLS to the same Control Plane HTTP API and claims queued `ExecutionPlan`s. It also manages the VM's shared content-addressed NVMe cache and runs a local node relay for the Broker Gateway.

## 9. Interface contracts and leak remediation

Before implementing new Spec 1 runtimes, fix five concrete interface leaks recorded in [Interface-to-implementation audit](interface-audit.md) so local `bwrap`, local Docker, and remote SSH Docker plug into the same contracts without host-process hacks.

1. **`ExecutionStore(ABC)` (`provrun/orchestrator.py`).** Extract an `ExecutionStore` ABC covering the full execution persistence surface (`upsert`, `get`, `list`, `list_reconcilable`, `find_by_run_id`, `claim_next_queued`, `transition_status`, `update_status`, `mark_cancel_requested`, `attach_run_id`, `append_event`, `read_events`, `count_running`). Keep `SqliteExecutionStore` locally and implement `HttpExecutionStore` over Section 8.1's Control Plane HTTP API so remote workers and `provui` never touch `execution_store.path`.
2. **`provui/jobs.py` decoupled from `LocalProcessOrchestrator`.** Remove all concrete checks and instantiations (`jobs.py:322,334,371,461,480-481,969`) and non-ABC calls (`launch_claimed`, `release_leases`, `reconcile(predicate=..., skip_ids=...)`). Route all execution lifecycle, lease cleanup, and reconciliation strictly through `Orchestrator` ABC methods so `LocalDockerOrchestrator` and `RemoteSshDockerOrchestrator` work with zero `provui` changes.
3. **`DagRunExecutor` scheduled through `Orchestrator.submit()` (`provrun/executors.py`).** Replace in-process `asyncio.create_task` calls to `SingleRunExecutor.execute()` (`executors.py:754-774`) with `Orchestrator.submit()` so every DAG cell respects `max_parallel`, `per_node_isolation`, and container or remote VM placement.
4. **`Stager(ABC)` and `Backend(ABC)` extended for isolated runtimes (`provrun/stagers.py`, `provrun/backends/`).** Lift `stage_skills()` and mount-spec generation onto `Stager(ABC)` (removing `isinstance(stager, LocalBindStager)` in `runner.py:1399`), and decouple `WorkflowBackend` and `PydanticAIBackend` from in-process `entry_points` and host `os.environ` mutation via `provrun-worker-v1`.
5. **`provcat.Store` remote staging and credential injection (`provcat/stores/`).** Add an optional `issue_presigned_read()` capability on `Store` and pass explicit credentials (or a credential provider callable, without adding a `provcat` -> `provrun` package dependency) rather than reading ambient host environment variables or CLI tokens inside `S3Store`, `GcsStore`, `AzureStore`, `GithubStore`, and `HfStore`.

## 10. Phased implementation plan

1. **Step 1 (Interface leak fixes, `code+pkg://` manifest, `provrun-worker-v1`, and local `uv` + `bwrap`).**
   - Fix all five Section 9 interface leaks first (`ExecutionStore(ABC)`, `provui/jobs.py` -> `Orchestrator` ABC, `DagRunExecutor` -> `Orchestrator.submit()`, `Stager(ABC)` `stage_skills()`, and `provcat.Store` credential injection seam).
   - Add `code+pkg://` manifest schema (`code.yaml`), `provcat` discovery and pinning, and `ProfilePolicy` rules (`allow_dirty_code`, `allowed_code_uris`, `allowed_runtimes`, `allowed_image_registries`).
   - Implement `provrun-worker-v1` host runner, `TraceImporter`, isolated `uv` venv cache (`--no-install-project`), and Linux `bwrap` (and macOS `sandbox-exec`) sandbox driver.
   - Migrate `examples/benefits_navigator` (`benefits_v1`) off `provrun.workflows` entry points onto `code+pkg://acme/benefits/staging/benefits-v1` and remove `mahacata-benefits-navigator` from root `pyproject.toml` runtime coupling.
   - Lift `_RUN_ID` depth limits, and key sweep gap-fill on `runtime`, `code_pin`, and `image_digest`.
2. **Step 2 (Single-container Docker through `LocalDockerOrchestrator`).**
   - Implement `LocalDockerOrchestrator(topology="single_container")` with the same `provrun-worker-v1` contract inside hardened OCI containers (`--read-only`, `--cap-drop=ALL`, `--user`, `--network=none` or broker-only internal bridge).
   - Enforce mandatory `image@sha256:...` plus verified build attestation or `mounted_source` correspondence in `staging` and `prod`.
3. **Step 3 (Multi-container Compose, remote SSH Docker, and Control Plane HTTP API).**
   - Add Control Plane HTTP endpoints (`/api/v1/internal/executions/*`) so containers and remote VMs need zero direct SQLite or catalog-write credentials.
   - Add Compose per-node DAG isolation (`per_node_isolation: true`) and `RemoteSshDockerOrchestrator` (host-side SSH runner + air-gapped agent container) to dispatch runs to remote Azure VMs.
4. **Step 4 (Freeform CLI meta-harness for `claude -p`, `codex`, and other CLI coding agents).**
   - Add the Host LLM Egress Proxy (`SecretsManager` credential substitution plus lossless prompt, token, and compaction capture).
   - Add `/workspace` CoW mounts with patch and artifact export, and add brokered `provrun.spawn_run` sub-agent delegation.
5. **Step 5 (Agent-as-MCP export with bound context and typed signature).**
   - Add `kind: agent_mcp` in `mcp.yaml` and a `provr export-mcp` command that exports a pinned `agent://` or `code+pkg://` with its `bound_context` (inputs, skills, downstream MCPs), JSON Schema `signature`, caller ACLs, and cycle/depth/budget guards. Every invocation records a linked child run in `provevi`.
6. **Step 6 (Optional fleet `provrun-worker` daemon).**
   - Add an outbound mTLS `provrun-worker` daemon on the Step 3 Control Plane HTTP contract for NAT-isolated or multi-VM NVMe fleets.
