# Spec 2 - Context and data projection with brokered MCP

## Summary

This specification defines how MahaCata projects cataloged data, prompts, skills, context packs, live systems, and run history into an isolated sandbox. It covers local `bwrap`, local Docker, and remote Azure VM containers. The design keeps host credentials out of sandboxes, avoids kernel FUSE in unprivileged containers, and stops raw dumps from filling an LLM's context window.

This spec pairs with [Spec 1](code-and-meta-harness-execution-spec.md). It applies ideas from Rémi Louf's public *The Typical Set* essays on `ansi` (his open-source Rust Plan-9 agent harness in *Everything Is a File*) and *Context as Virtual Memory* inside MahaCata's provenance and security model.

## 1. Files versus brokered MCP

MahaCata divides agent-visible resources into two surfaces instead of putting every resource into POSIX files or large LLM tool schemas.

| Resource class | Projection surface | Why this surface wins |
|---|---|---|
| **Immutable, content-addressed artifacts and context packs** (`data://` files and table snapshots, `prompt://`, `skill://`, curated context packs, prior `run://` outputs, raw trace logs) | **Read-only POSIX mounts** (`/input`, `/skills`, `/context/packs`) | Matches `ansi`'s strength for file and file-like structures and bundled context packs. Native ergonomics for Python, `rg`, `jq`, and autonomous CLIs (`claude -p`, `codex`). Deterministic SHA-256 `tree_digest` verification before and after execution. Zero runtime network needed. |
| **Live, filtered, dynamic-filesystem, or side-effecting systems** (Postgres, Snowflake, Unity Catalog, Iceberg SQL, GitHub, internal APIs, Agent-as-MCP, child-run spawning, lazy `provcat` browsing/search) | **Agent-driven WebMCP (Streamable HTTP `mcp://` / `api://`) through the MahaCata Broker Gateway** | Cleaner and safer than kernel FUSE or 9P for dynamic filesystem-level browsing and lazy paging, while also supporting parameterized queries (`WHERE`, joins, pagination), streaming responses, and host-side upstream auth. |

**Namespace is the security boundary.** If a file is not mounted into the sandbox, the agent cannot see it. If an `mcp://` server is not registered on the run's Broker Gateway endpoint, the agent cannot reach it. The execution namespace enforces access control rather than prompt instructions.

## 2. Uniform sandbox filesystem layout

Every sandbox runtime (`bwrap`, local Docker, and remote VM container) presents the same POSIX directory layout.

| Path inside sandbox | Mode | Backing store | Bundled on exit? | Purpose |
|---|---|---|---|---|
| `/input/<name>` | `:ro` (`0o555`/`0o444`) | Node cache CoW projection of pinned `data://` / `run://` / `prompt://` URIs | No (digests recorded in `events.jsonl`) | Declared immutable inputs plus `/input/_request.json` (`_request.json` reserved in `_validate_stage_names()`) |
| `/paged/<digest>` | `:ro` (separate mountpoint from `/input`) | Host-writable sibling directory populated on demand when agent invokes `provcat.stage` and bind-mounted `:ro` into the sandbox | No (each page-in recorded as `input_staged`) | Lazy demand-paged catalog artifacts (kept outside `/input` so `/input`'s `0o555` `tree_digest` stays immutable) |
| `/skills/<name>` | `:ro` (`0o555`/`0o444`) | Node cache CoW projection of pinned `skill://` folders | No (digests recorded in `events.jsonl`) | Versioned skill bundles (`SKILL.md` and scripts) |
| `/context/packs/<name>` | `:ro` (`0o555`/`0o444`) | Node cache CoW projection of pinned context packs or read-only prior trace sets | No (digests recorded in `events.jsonl`) | Curated file-based context packs |
| `/tools/bin` | `:ro` | Optional thin CLI helpers (`mcp-call`) | No | Lets `bash`-first agents invoke Broker MCP tools and pipe to `jq` / `grep` |
| `/workspace` | `:rw` (optional) | Per-run CoW copy or overlay over pinned repo or `code+pkg://` tree (kernel `mount -t overlay` requires host `CAP_SYS_ADMIN`; rootless Linux and macOS use copy-on-write / file copy) | No (explicit diff/patch + outputs copied to `/output`) | Mutable coding workspace for freeform harnesses (`claude -p`, `codex`); symlinks allowed inside `/workspace` |
| `/output` | `:rw` | Per-run host directory | **Yes** (sealed into `run://` bundle) | Final artifacts (`/output/response.json`, `/output/response.txt`, exported reports/patches); symlinks remain forbidden by `Outputter.collect()` |
| `/scratch` | `:rw` | Ephemeral per-run tmpfs or host dir | No (discarded after exit) | Temporary intermediate files, filtered MCP results, scratch scripts |

### 2.1 Separate `/workspace` and `/output` directories

`Outputter.collect()` strictly rejects symlinks when it seals `/output`, which prevents symlink-escape reads of host files. Freeform CLI harnesses (`claude -p`, `codex`) routinely create `.venv`, `node_modules`, and `.git` trees that contain symlinks. A separate `/workspace` tree keeps symlinks inside the sandbox while `/output` stays a symlink-free artifact export directory. That split preserves zero-trust sealing and keeps those tools usable.

### 2.2 Host database isolation

`evidence.db`, `executions.db`, `users.yaml`, and `provcat.yaml` (which may hold store configs) are never mounted (even read-only) in any container or `bwrap` sandbox. When an outer meta-harness agent inspects earlier run traces or scores, the host projects immutable read-only trace files into `/input` or `/context/packs`. The host can also serve them through the read-only `provcat` and `provevi` MCP endpoints.

## 3. Content-addressed node cache and CoW projection

### 3.1 Kernel FUSE and 9P limits inside containers

Mounting FUSE (`BlobFuse2`, `s3fs`, or custom `provcat` FUSE) or 9P inside agent containers introduces three failure modes:

1. **Privilege escalation surface.** In-container FUSE requires `/dev/fuse` and typically `CAP_SYS_ADMIN`. That requirement conflicts directly with `ProfilePolicy.allow_privileged: false`.
2. **Operational fragility.** A host-side FUSE mount bind-mounted into containers can wedge container processes into uninterruptible sleep (`D` state) if the FUSE daemon restarts or stalls.
3. **Performance cliffs.** Code search (`rg`, `find`) and Python module imports generate thousands of tiny `stat`/`open` syscalls that suffer severe kernel-to-userspace context-switch penalties over FUSE or 9P.

### 3.2 Node-level content-addressed cache

Each worker host or VM keeps a lock-free content-addressed blob cache on local NVMe. This cache scales across multiple containers and remote Azure VMs without the single-host `fcntl.flock` assumptions in `packages/provcat/src/provcat/cache.py`:

```text
<node_cache_root>/
  blobs/sha256/<ab>/<cd>/<full_sha256>    # immutable, chmod 0444, written atomically via temp + os.replace
  trees/<tree_digest>/                    # read-only materialized directory snapshots
```

1. **Host pins every URI once.** Before dispatch, the Uber Control Plane resolves every input and skill to `?at=commit:<id>` and computes its expected content digests (`staging-manifest`).
2. **Remote fetch without ambient store credentials.** On the main machine, `LocalBindStager` pulls from `provcat` directly. On a remote VM, `RemoteStagingTransport` fetches missing `sha256` blobs through short-lived presigned read URLs (`Store.issue_presigned_read()`) or the Control Plane staging endpoint. It verifies each blob's `sha256` before it renames the file into `blobs/sha256/`, so all future runs on that VM reuse the cached download.
3. **Safe CoW projection into each sandbox.**
   - **Preferred (XFS `reflink=1` or Btrfs).** `cp --reflink=always` gives instant zero-copy isolation with independent inodes.
   - **OverlayFS (for large `/workspace` checkouts).** Mount an immutable `lowerdir` in the node cache under a per-run `upperdir`/`workdir` on NVMe. Parallel containers then share the OS page cache.
   - **Fallback (ext4).** Copy files into the run's staging directory (`chmod 0o444`/`0o555`) and check `tree_digest` before start and after exit.
   - **Forbidden (hardlinks).** Sharing an inode through a hardlink into a container is strictly forbidden. A compromised container that runs `chmod` or writes through a shared inode could corrupt the node cache and sibling runs.

## 4. Agent-driven MCP calls through the MahaCata Broker Gateway

### 4.1 Agent-driven filtering before context

A host LLM loop often inserts raw MCP JSON responses straight into the model's `tool_result` message. Large responses, such as 50 KB of GitHub commits or SQL rows, then fill the LLM context window.

Following `ansi`, MahaCata lets the sandboxed agent issue WebMCP calls interactively and filter results locally before adding data to its prompt.

- **Form 2 (custom code) and Form 4 (`claude -p`, `codex`).** The agent calls MCP tools directly from Python, `claude -p`'s native MCP client, or a thin `/tools/bin/mcp-call` CLI piped into `jq` or `grep` (`mcp-call github list_commits --since 2026-12-01 | jq '.[].sha'`). The agent can also save raw output to `/scratch` and slice it locally.
- **Form 1 (declarative no-code agents).** For a run without a container or shell (pure `LiteLLM` or `Pydantic-AI` declarative eval), the host runner calls the same Broker Gateway for tool calls. The gateway applies the same policy, secrets, and evidence logging.

### 4.2 Narrow sandbox transport without general internet

Agent-driven MCP calls MUST NOT grant general internet access or expose upstream credentials in the sandbox.

| Sandbox runtime | Network posture | Single allowed channel to Broker Gateway |
|---|---|---|
| **Linux `bwrap` (`dev`)** | `--unshare-user --unshare-net` (no external network interfaces) | Per-run host Unix socket bind-mounted at `/run/mahacata/broker.sock`, paired with a tiny in-sandbox loopback TCP-to-Unix forwarder (`127.0.0.1:<port>`) so HTTP SDKs and CLIs call `/api/v1/broker/{execution_id}/mcp` and `/llm/*` using `PROVRUN_BROKER_TOKEN`. |
| **Local Docker container** | Per-run `internal: true` Docker network (no default internet route; isolates each run from other containers and external hosts while allowing traffic to its per-run sidecar) | Unprivileged thin sidecar proxy on the per-run internal bridge forwarding strictly to a bind-mounted host Unix socket on the host Broker Gateway (where `SecretsManager` lives). Container calls `http://mahacata-broker:8090/api/v1/broker/{execution_id}/mcp` (and `/llm/*`) with a short-lived per-run bearer token. |
| **Remote VM container** | Per-run `internal: true` VM Docker network (zero direct Control Plane or S3 access) | Container calls the local node proxy sidecar, which forwards over an SSH-tunneled or mTLS host relay on the VM back to the main machine's Broker Gateway (`/api/v1/broker/{execution_id}/...`). |

### 4.3 Broker Gateway enforcement on every call

Every MCP and API request passes through the host-side Broker Gateway before it reaches any upstream system.

1. **Namespace-level allowlist.** `GET /tools` and `POST /mcp` expose only the `mcp://` servers and tool names permitted by the run's compiled `ProfilePolicy`. Unapproved servers do not exist in the run's gateway namespace.
2. **Host-side credential substitution.** The Broker Gateway fetches upstream tokens (GitHub PAT, Snowflake/Postgres password, Azure Key Vault secret, LLM API key) through `SecretsManager` on the host. Upstream secrets never enter the sandbox environment or filesystem.
3. **Guardrails and caps.** Each `mcp.yaml` manifest and `ProfilePolicy` can enforce `read_only: true`, SQL `max_rows`, response byte caps (`max_response_bytes`), and `rate_limit_rpm`.
4. **Signed provenance propagation.** When an `mcp://` endpoint is another MahaCata service (Agent-as-MCP), the gateway injects `X-Mahacata-Parent-Run`, `X-Mahacata-Experiment-Id`, `X-Mahacata-Experiment-Pin`, `X-Mahacata-App-Uri`, `X-Mahacata-Profile-Pin`, `X-Mahacata-Grant-Id`, W3C `traceparent` and `tracestate`, and an HMAC-SHA256 `X-Mahacata-Provenance-Sig` (with `exp` and `jti` anti-replay nonce) matching [App service integration spec](app-service-integration-spec.md). The downstream service then opens a linked child `RunContext` in `provevi`.
5. **Authoritative `observed` evidence.** The gateway logs every `access_requested`, `access_granted`, `access_denied`, and `tool_called` event into `provevi` with `confidence="observed"`, along with server URI, tool name, argument digest, response digest, latency, and byte count. That evidence stays tamper-evident even when prompt-injected code runs in the sandbox.

### 4.4 Exfiltration threat model and policy controls

Any interactive tool whose arguments leave the sandbox creates a narrow covert exfiltration channel. For example, prompt-injected code could encode staged `/input` secrets into a GitHub search query string. MahaCata addresses this risk in `ProfilePolicy`.

- **Data-classification isolation.** Profiles that run over restricted `/input` datasets set `allowed_mcp_servers: ["mcp://acme/platform/prod/provcat-ro"]` (local catalog read-only only) and forbid external web, email, or write-capable MCPs in the same run.
- **Full argument audit.** The Broker Gateway records every outgoing tool argument payload (content-addressed in `provevi`) so compliance audits can inspect exact outbound parameters.
- **Two-phase split when needed.** Sensitive runs that also need external search split into two separate DAG nodes. An external search node with zero sensitive inputs feeds a sealed artifact into an air-gapped analysis node with zero external MCPs.

## 5. Read-only `provcat` MCP and context as virtual memory

### 5.1 Demand paging for large catalog corpora

A full copy of a 50 GB repository or data lake into `/input` wastes disk and startup time. Whole files in prompts also waste tokens. MahaCata includes a built-in, broker-hosted `provcat` read-only MCP server (`mcp://<org>/<domain>/<env>/provcat-ro`, such as `platform`) scoped to the run's `ProfilePolicy.allowed_schemes` and URI prefixes.

| Tool | Behavior | Provenance recorded |
|---|---|---|
| `provcat.list(uri_prefix)` | Lists catalog entries and commit pins matching allowed prefixes | `observed` catalog list event |
| `provcat.stat(uri)` | Returns size, `sha256`, commit pin, and metadata without fetching bytes | `observed` stat event |
| `provcat.read_range(uri, offset_line, limit_lines, max_bytes)` | Returns bounded line slices capped by `max_bytes` from a pinned artifact | `access_granted` + `input_staged` (`role: "paged"`, `agent_path: "paged:read_range"`, pinned `sha256`) indexed by `SqliteStore.runs_reading()` |
| `provcat.grep(uri_prefix, pattern, max_matches)` | Searches pinned text files host-side and returns matching file/line citations | `observed` query + `input_staged` (`role: "paged"`, `agent_path: "paged:grep"`) lineage edges for matched pinned URIs |
| `provcat.stage(uri)` | Materializes a pinned artifact into `/paged/<digest>` (read-only mountpoint) for heavy local Python/DuckDB/pandas processing | `access_granted` + `input_staged` (`role: "paged"`, `agent_path: "/paged/<digest>"`) indexed by `SqliteStore.runs_reading()` |

Every demand-paged read pins the exact `?at=commit:` version and writes an `input_staged` lineage edge tagged `role: "paged"` into `provevi`. As a result, reverse data lineage (`SqliteStore.runs_reading()`, which queries `provevi_inputs`) works identically for lazy-paged inputs and upfront declared inputs. Both `build_rerun_spec()` (`packages/provrun/src/provrun/spec.py`) and `_find_existing_cell_run()` (`packages/provrun/src/provrun/sweep.py`) MUST filter out `role == "paged"` (and `paged:` or `/paged/` paths) so demand-paged reads are never promoted into upfront `/input` mounts or treated as sweep gap-fill mismatches.

### 5.2 Stratified trace storage and future context system seam

Active working-memory management (a prompt compiler, `mlock` pin manager, eviction policy, and KV-cache prefix optimizer) is deferred to a future Context System spec based on *Context as Virtual Memory*. This spec focuses on node caching, staging, and demand paging, while fixing one foundational gap in `provevi` trace storage so the backing journal separates distinct parts of context from the start.

Today, storing an entire rendered prompt array as one undifferentiated JSON blob on every `model_called` event duplicates static system prompts on every turn and blurs the boundary between pinned instructions, user turns, raw tool results, and compacted summaries. `provevi` will instead store context as typed, content-addressed segments referenced by a lightweight per-call view.

| Segment kind | Stored how | Why it is separated |
|---|---|---|
| **`system_frame`** | Content-addressed once by `sha256` (system prompt, compiled `ProfilePolicy` rules, skill headers, tool schemas) | Eliminates per-turn duplication and distinguishes immutable pinned instructions from conversation turns |
| **`turn_message`** | Append-only per-turn objects (`user`, `assistant`, `reasoning`) keyed by sequence number and `sha256` | Preserves raw conversational state without rewriting history in place |
| **`tool_output`** | Individual content-addressed objects (`sha256`, byte size, compact preview) separate from chat messages | Lets replay, audits, and future demand paging address large tool or MCP payloads directly |
| **`compaction_derivation`** | Explicit summary object citing `source_seqs` (`from_seq..to_seq`) or `source_hashes` | Keeps compaction additive and reversible instead of overwriting raw turns |
| **`context_view`** (per `model_called`) | Lightweight ordered list of segment hashes (`[{"kind": ..., "sha256": ...}]`) assembled for that call | Shows the exact working set sent to the model and lets tools measure KV-cache prefix stability directly by comparing leading hashes across turns |

For autonomous CLI harnesses (`claude -p`, `codex`) that compact internally, the host LLM proxy decomposes each observed upstream request into these same segment hashes outside the sandbox. Any outer evaluator, retry loop, or future context manager can read raw uncompressed segments (read-only) rather than lossy scalar summaries.

To keep trace storage swappable across SQLite, Postgres, and remote HTTP evidence sinks, `provevi` will also lift cross-run query methods (`runs_reading()`, `runs_of_session()`, `runs_of_app()`, `runs_of_experiment()`, and assessment queries) off concrete `SqliteStore` onto a `QueryableEvidenceStore` interface extending `EvidenceStore`.

## 6. Unified `mcp.yaml` catalog manifest contract

External, Agent-as-MCP, and built-in MCP services all register as 4-segment `mcp://org/domain/env/name` folders with an `mcp.yaml` file (`api_version: provcat.mcp/v1`) differentiated by `kind` (`external_mcp`, `agent_mcp`, or `builtin_mcp`). Below is the `external_mcp` form (see [Spec 1](code-and-meta-harness-execution-spec.md) Section 7.2 for the `agent_mcp` fields):

```yaml
api_version: provcat.mcp/v1
kind: external_mcp            # external_mcp | agent_mcp | builtin_mcp
name: github-readonly
description: Read-only GitHub repository metadata and commit history MCP
transport: streamable_http
url: https://mcp-internal.acme.example/github/mcp
auth:
  credential_ref: local-vault:github_ro_token
  header: Authorization
  prefix: "Bearer "
policy:
  read_only: true
  allowed_tools:
    - list_repos
    - list_commits
    - read_file
  allowed_callers:
    - "project://acme/*"
  max_rows: null              # optional SQL/table row cap
  max_response_bytes: 262144
  rate_limit_rpm: 120
  timeout_seconds: 30
propagate_provenance: false   # true for agent_mcp services
```

## 7. Interface contracts and leak remediation

Before building the lock-free node cache, Broker Gateway, and swappable trace backends, fix four concrete interface leaks identified in [Interface-to-implementation audit](interface-audit.md).

1. **`QueryableEvidenceStore(EvidenceStore)` and raw SQL removal (`provevi`, `provrun`, `provui`).** Promote cross-run query, assessment, Elo, lineage, and span lookup methods off concrete `SqliteStore` onto `QueryableEvidenceStore`. Remove negative `isinstance(store, FileStore)` and `hasattr(store, "run")` guards across `provevi`, `provrun`, and `provui`. Eliminate direct raw SQL and `.path` leaks in `provui/catalog_api.py:3224` (`store._query(...)`), `provui/eval_api.py:541,558,568` (`SqliteStore(ro.path)` and `sqlite_connect(store.path)`), and `provui/evidence_api.py:1041,1103` (`store.path`). Relax `provrun/evidence.py:313-316` so `EvidenceRecorder.close()` does not require local disk `events.jsonl` and `manifest.json` files when backed by an HTTP or Postgres store.
2. **`PayloadStore(ABC)` (`provevi/store.py`).** Extract a `PayloadStore` ABC (`put`, `get`, `names`) so `provui/evidence_api.py:295-306` reads payload bytes through the store interface instead of walking local `<run>/evidence/payloads/` paths.
3. **`Cache(ABC)` (`provcat/cache.py`, `provcat/stores/__init__.py`).** Extract a `Cache` ABC from `LocalCache` so `Store` signatures no longer hard-code `LocalCache` and host `fcntl.flock` locks. That abstraction lets the lock-free content-addressed node blob cache and `RemoteStagingTransport` plug directly into `Catalog`.
4. **`Broker(ABC)` authorization methods (`provrun/access.py`, `provrun/runner.py`).** Lift `authorize_tool()`, `authorize_model()`, and `authorize_mcp()` onto `Broker(ABC)` so `runner.py` and `WorkflowBackend` stop checking `isinstance(broker, ResourceBroker)` or mutating `.allow` and `.profile` directly.

## 8. Phased implementation plan

1. **Step 1 (Interface leak fixes, uniform sandbox layout, and node blob cache; implemented).**
   - Step 1A (done): Fixed the Section 7 leaks for `Cache(ABC)`, `PayloadStore(ABC)`, `Broker(ABC)`, and `QueryableEvidenceStore` (removing raw SQL in `provui` and local-file checks in `provrun/evidence.py`).
   - Step 1B (done): Implemented lock-free content-addressed `NodeBlobCache` (`blobs/sha256/` and `trees/<kind>/<digest>/<name>`) and CoW staging with hardlink rejection (`project_readonly`, `project_writable`, `assert_distinct_inodes`). Wired uniform `/input`, `/paged`, `/skills`, `/context/packs`, `/workspace`, `/output`, and `/scratch` mounts across `LocalBindStager`, `PydanticAIBackend`, `WorkflowContext`, `bwrap`, `sandbox-exec`, and Docker, plus credential-free `StagingManifest` / `RemoteStagingTransport` over `Catalog.issue_presigned_read()`.
2. **Step 2 (`mcp.yaml` catalog manifest and Broker Gateway core; implemented).**
   - Added unified `mcp://` manifest schema, validation, CRUD, and discovery (`external_mcp`, `agent_mcp`, `builtin_mcp`) in `provcat.mcp`.
   - Implemented the host `BrokerGateway` and `BrokerGatewayServer` (`Streamable HTTP` / WebMCP in `provrun.mcp_gateway`) with per-run bearer auth, `ResourceBroker` and `ProfilePolicy` checks, `SecretsManager` host-side credential injection, `max_rows`/`max_response_bytes`/`rate_limit_rpm` caps, HMAC-SHA256 provenance header signing/verification, and `observed` `provevi` logging.
   - Added Unix domain socket binding (`/run/mahacata/broker.sock`), `TcpToUdsRelay` for loopback/sidecar forwarding, and the read-only `/tools/bin/mcp-call` CLI helper (`provrun.mcp_cli`) wired across `bwrap`, `sandbox-exec`, and Docker. `run_sandboxed_worker` and `LocalDockerOrchestrator` wire `RunSpec` mounts and environment variables without yet auto-launching `TcpToUdsRelay` or a Docker sidecar container.
3. **Step 3 (Built-in read-only `provcat` WebMCP for `list`, `stat`, `read_range`, `grep`, and `stage`; implemented).**
   - Added `provrun.provcat_mcp` (`ProvcatReadOnlyMcp`, `default_provcat_ro_manifest`, `PROVCAT_RO_BUILTIN_NAME`, `PROVCAT_RO_TOOLS`) exposing `provcat.list`, `provcat.stat`, `provcat.read_range`, `provcat.grep`, and `provcat.stage` through `BrokerGateway`, projecting pinned artifacts read-only into `/paged/<digest>` without hardlinks and recording `observed` `input_staged` (`role: "paged"`) edges indexed by `SqliteStore.runs_reading()`.
   - Updated `SqliteStore.inputs()` to expose `role`, and updated `build_rerun_spec()` and `_find_existing_cell_run()` to skip `role == "paged"` (and `paged:` / `/paged/` paths) so reruns and sweep gap-fill compare only upfront declared inputs.
4. **Step 4 / Phase 3 (Isolated stratified trace storage and `provevi` backfill).**
   - Keep this step isolated as Phase 3 (after Spec 1 and Spec 2 Steps 1 to 3) so dedicated regression tests guard the trace-storage change.
   - Separate `provevi` trace storage into typed content-addressed segments (`system_frame`, `turn_message`, `tool_output`, `compaction_derivation`) referenced by a per-call `context_view` hash list. Active working-memory compilation stays deferred to a future Context System spec.
   - Add migration and backfill tests covering existing ported financial-analysis traces, Benefits Navigator runs, `provevi.verify_run()`, and `provui` Replay.
