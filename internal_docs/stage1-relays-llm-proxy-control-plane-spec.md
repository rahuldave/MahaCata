# Stage 1 spec: sandbox relays, Host LLM Egress Proxy, and Local Control Plane HTTP API

## Summary

Stage 1 completes the single-machine isolation and control-plane layer needed before durable SQLite checkpointing (Stage 2) and freeform CLI harnesses such as `claude -p`, `codex`, and `agy` (Stage 3). Every component in this specification runs on one local machine with SQLite, `bwrap` or `sandbox-exec`, and local Docker. These components define the same HTTP and filesystem contracts that later scale to remote VMs without changing worker code.

Stage 1 adds four parts to the single-machine runtime:

1. **Air-gapped sandbox relays.** Automatic `TcpToUdsRelay` lifecycle inside `sandbox_uv.py` (`bwrap --unshare-net` and macOS `sandbox-exec`) and an ephemeral proxy sidecar container on `LocalDockerOrchestrator`'s `--internal` Docker network (`mahacata-net-*`).
2. **Host LLM Egress Proxy and OTLP ingest.** Authenticated `/api/v1/broker/{execution_id}/llm/{anthropic,openai,codex}` and `/api/v1/broker/{execution_id}/otel/v1/traces` routes on `BrokerGateway`, backed by host `SecretsManager` with streaming SSE passthrough and live `observed` `model_called` logging in `provevi`.
3. **Local Control Plane HTTP API.** Guarded `/api/v1/internal/executions/*` routes and a narrow `HttpExecutionClient` (`ExecutionReporter`) backed by `SqliteExecutionStore` locally, using per-execution scoped tokens given only to trusted host or VM execution shims so they never touch SQLite directly.
4. **Writable `/workspace` CoW projection and hardened host `/output` sealing.** Wire `workspace_uri`, `workspace_mode`, and `workspace_export_patch` through `provcat.project_writable()` and `LocalBindStager.stage_workspace()`, and harden `collect_worker_output()` and `Outputter.collect()` with `O_NOFOLLOW`, `S_ISREG`, and `st_nlink == 1` checks outside the sandbox.

## 1. Security and evidentiary invariants

All Stage 1 components enforce four security and evidence rules:

- **Zero credentials inside sandboxes.** Untrusted workers never receive LLM API keys, cloud storage keys, catalog write tokens, Control Plane status tokens, or server auth secrets (`PROVUI_*`, `PROVCAT_*`, `AWS_*`, `OPENAI_*`, `ANTHROPIC_*`, `GEMINI_*`). Workers hold only a short-lived, per-execution `BrokerGateway` token read from a `0o400` file (never passed on CLI argv) and scoped to one `execution_id`.
- **Zero direct SQLite, status, or catalog writes from untrusted workers.** Untrusted sandboxed or containerized workers never call `/api/v1/internal/executions/{execution_id}/status` or `/runs` and never touch `executions.db`. They emit trace lines to `PROVRUN_EVENTS_OUT` and write regular files to `/output`. Only the trusted host or VM execution shim validates `/output` with `O_NOFOLLOW`, hashes every byte into `provevi`, seals the `run://` bundle, commits to `provcat`, and reports terminal execution status to the Control Plane HTTP API.
- **No direct internet egress from air-gapped sandboxes.** `bwrap --unshare-net`, Seatbelt `sandbox-exec`, and Docker `--network=<internal-bridge>` (or `--network=none` when no relay is needed) permit zero direct TCP/UDP egress. All approved LLM, MCP, and OTLP traffic crosses a per-run Unix domain socket or an isolated internal bridge sidecar.
- **No host secret leakage in errors or streams.** Upstream HTTP error bodies, `Authorization` headers, `x-api-key` headers, and cookies never enter worker responses, logs, or `provevi` payloads unless telemetry tier `bodies` explicitly permits them (with auth headers always stripped).

## 2. Air-gapped sandbox relays

### 2.1 Linux `bwrap --unshare-net` and macOS `sandbox-exec` (`sandbox_uv.py`)

`provrun.mcp_gateway.TcpToUdsRelay` already exists and `run_sandboxed_worker()` bind-mounts `/run/mahacata/broker.sock`. But the caller must start a loopback TCP relay manually for tools or SDKs that cannot use Unix domain sockets directly, such as Python `httpx`/`anthropic`/`openai` clients and CLI harnesses.

In Stage 1, `run_sandboxed_worker()` starts the relay automatically when `broker_socket_path` is set and `enable_loopback_relay=True` (enabled automatically whenever LLM egress proxy or OTLP ingest is active):

- **Linux (`bwrap --unshare-net`).** Because `--unshare-net` creates an isolated network namespace with its own `127.0.0.1`, a relay listening on host `127.0.0.1` is unreachable inside the sandbox. Instead, `run_sandboxed_worker()` passes a small read-only wrapper script (`/tools/bin/provrun-relay-exec`, stdlib-only Python) as the outer PID-1 entrypoint inside `bwrap`:
  1. The host bind-mounts the per-run `0o700` Unix socket directory at `/run/mahacata` (`broker.sock` with mode `0o600` and `broker.token` with mode `0o400` inside). The token never appears in `bwrap --setenv` CLI arguments.
  2. Inside the sandbox namespace, `provrun-relay-exec` binds `127.0.0.1:0` and starts a `TcpToUdsRelay` thread forwarding to `/run/mahacata/broker.sock` with configurable `idle_timeout` (default `300.0`s for LLM streams). It reads `/run/mahacata/broker.token` (`PROVRUN_BROKER_TOKEN_FILE`), sets `PROVRUN_BROKER_URL=http://127.0.0.1:<port>` plus provider base URLs and proxy session tokens (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`) in the child's environment, and starts the real worker entrypoint. It forwards `SIGTERM` and `SIGINT` and stops the relay before returning the child exit code.
  3. Because the sandbox has `--unshare-net`, `127.0.0.1:<port>` is visible only to processes inside that single sandbox namespace.
- **macOS (`sandbox-exec`).** Seatbelt shares the host loopback interface, so `run_sandboxed_worker()` starts `TcpToUdsRelay(broker_socket_path, host="127.0.0.1", port=0, idle_timeout=...)` on the host and adds `(allow network-outbound (remote tcp "localhost:<port>"))` (exact port only, never wildcard localhost) to the generated Seatbelt profile. `build_sandbox_exec_command()` removes `PROVRUN_BROKER_TOKEN` from `spawn_env`, passes `PROVRUN_BROKER_URL=http://127.0.0.1:<port>` and `PROVRUN_BROKER_TOKEN_FILE` (`0o400`), and adds a Seatbelt `(allow file-read-data (literal "<token_file>"))` rule. Because Seatbelt has no mount namespace, it wraps the worker entrypoint with the staged host path `tools_bin_dir / "provrun-relay-exec"` in external-relay mode (skipping in-sandbox TCP listening when `PROVRUN_BROKER_URL` is set). The wrapper populates `ANTHROPIC_BASE_URL`, `OPENAI_BASE_URL`, `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, and `PROVRUN_BROKER_TOKEN` in-process, and the host closes the relay in `finally:`.
- **Socket permissions and cleanup.** For `bwrap` and `sandbox-exec`, the host runs under the same UID and creates the per-run socket directory with mode `0o700` and `broker.sock` with mode `0o600`. It checks for symlinks with `O_NOFOLLOW` and removes the directory in `finally:`.

### 2.2 Docker proxy sidecar on `--internal` bridge (`docker_orchestrator.py`)

`LocalDockerOrchestrator` already creates per-execution `--internal` Docker networks (`_create_internal_network()`, named `mahacata-net-<hex12>`) with zero external routing, and `build_docker_run_command()` supports `--network <net>`. Stage 1 adds an automatic per-execution proxy sidecar container whenever a `single_container` run requires `BrokerGateway` (MCP, `provcat-ro`, Host LLM Proxy, or OTLP):

- **Topology.**
  1. The host creates a per-execution `--internal` bridge network (`mahacata-net-<hex12>`, labeled `com.mahacata.managed=true` and `com.mahacata.execution_id=<execution_id>`).
  2. The host starts a hardened sidecar container (`mahacata-sidecar-<exec_id_short>`) attached to the internal network under alias `broker`. It runs a pinned `image://` or local stdlib Python image with `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, and labels `com.mahacata.managed=true`, `com.mahacata.execution_id=<execution_id>`, and `com.mahacata.role=sidecar`. It runs with `--user <host_uid>:<host_gid>` matching the host owner of the `0o700` directory and `0o600` socket (or a shared group-owned `0o750` directory and `0o660` socket for mapped GIDs) so non-root sidecars never hit `EACCES`.
  3. Only the sidecar receives the host-mounted `/run/mahacata/broker.sock`. It runs `TcpToUdsRelay(socket_path, host="0.0.0.0", port=8080, idle_timeout=300.0)` inside the `--internal`-only network namespace so the worker container reaches it at `broker:8080`, forwarding raw TCP streams unchanged to `/run/mahacata/broker.sock`. The sidecar holds zero secrets and zero catalog mounts.
  4. The worker container attaches to the same `--internal` network (no host socket mount needed because `/tools/bin/mcp-call` and SDK clients use TCP `PROVRUN_BROKER_URL=http://broker:8080`). The host removes `-e PROVRUN_BROKER_TOKEN` (`pass_broker_token_env`) and mounts only a per-run token file read-only at `/run/mahacata/broker.token`, passing the non-secret path `PROVRUN_BROKER_TOKEN_FILE=/run/mahacata/broker.token`. Neither `-e K=V` nor `--env-file` is used for tokens, because both persist values in `docker inspect Config.Env`. On rootful Docker, the host keeps the parent directory at `0o700` with a `0o400` file (or `0o444` inside the `0o700` parent when `uid_differs`, matching `docker_orchestrator.py`'s `events_dir` pattern so other host users cannot traverse into `/tmp`). If an unprivileged rootless runtime requires `0o711` traversal, the host randomizes the host filename (`broker-<32hex>.token`), bind-mounts it at `/run/mahacata/broker.token`, and unlinks it in `finally:`. `docker_orchestrator.py` stages `/tools/bin` whenever `BrokerGateway` is active and wraps the worker entrypoint with `/tools/bin/provrun-relay-exec` in external-relay mode. The wrapper reads `PROVRUN_BROKER_TOKEN_FILE` and sets `ANTHROPIC_BASE_URL`, `OPENAI_BASE_URL`, `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, and `PROVRUN_BROKER_TOKEN` in-process while keeping zero external internet route.
  5. When a run needs neither MCP nor LLM proxy nor OTLP (pure offline deterministic worker), `LocalDockerOrchestrator` keeps `--network=none` and skips both the internal network and sidecar.
- **Lifecycle and crash cleanup.** Both the worker container and the sidecar carry labels `com.mahacata.managed=true` and `com.mahacata.execution_id=<execution_id>`, while the sidecar also carries `com.mahacata.role=sidecar`. `_list_live_container_eids()` filters out `com.mahacata.role=sidecar` so a lingering sidecar never causes `reconcile()` to treat a dead worker as still running. `run_container_worker()` tears down worker, sidecar, and internal network in `finally:`. `LocalDockerOrchestrator.cancel()` and `reconcile()` stop and remove all labeled worker and sidecar containers plus orphan `mahacata-net-*` networks.

## 3. Host LLM Egress Proxy and OTLP ingest on `BrokerGateway`

### 3.1 Routes and authentication

Extend `BrokerGateway` and `_make_gateway_handler()` (`packages/provrun/src/provrun/mcp_gateway.py`) with two new route families under the existing per-run bearer token (`Authorization: Bearer <token>` or provider key header mapped to the session token):

| Route | Method | Allowed upstream paths |
|---|---|---|
| `/api/v1/broker/{execution_id}/llm/anthropic/v1/messages` | `POST` | Anthropic Messages API (`/v1/messages`, streaming SSE or JSON) |
| `/api/v1/broker/{execution_id}/llm/openai/v1/chat/completions` | `POST` | OpenAI Chat Completions API (`/v1/chat/completions`) |
| `/api/v1/broker/{execution_id}/llm/openai/v1/responses` | `POST` | OpenAI Responses API (`/v1/responses`) |
| `/api/v1/broker/{execution_id}/llm/codex/v1/responses` | `POST` | Codex-compatible route alias for OpenAI Responses (`/v1/responses`, authorized against `provider: openai` manifests) |
| `/api/v1/broker/{execution_id}/otel/v1/traces` | `POST` | Ingest OTLP/HTTP JSON (and protobuf-optional) spans into the run's `provevi` evidence |

The gateway enforces this exact per-provider path allowlist and rejects any other path (such as admin, files, batches, or API-key management endpoints), `..` segments, or query smuggling with HTTP `403`.

Off-the-shelf SDKs and CLIs (`anthropic`, `openai`, `claude -p`, `codex`) send their API key in `x-api-key` or `Authorization: Bearer <key>`. Inside the sandbox, `/tools/bin/provrun-relay-exec` reads the short-lived per-run gateway token from `/run/mahacata/broker.token` (never the real key and never via CLI argv) and exports `ANTHROPIC_API_KEY=<session_token>` and `OPENAI_API_KEY=<session_token>`. It also sets `ANTHROPIC_BASE_URL=$PROVRUN_BROKER_URL/api/v1/broker/<exec_id>/llm/anthropic` and `OPENAI_BASE_URL=$PROVRUN_BROKER_URL/api/v1/broker/<exec_id>/llm/openai/v1` (with `/v1` included so official `openai` and `codex` SDKs append `/chat/completions` and `/responses` cleanly; the gateway normalizes any trailing `/v1` on upstream `endpoint.base_url` to avoid duplicate `/v1/v1` paths).

To let `code+pkg://` workers declare cataloged models without conflicting with `agent.model` (which names `code+pkg://`), Stage 1 adds an optional `llm_models: list[str]` field (`model://` URIs) on `AgentSpec` (`agent.llm_models` in run YAML), `AgentManifest` (`agent.yaml`), `SweepSetup`, `build_rerun_spec()`, and `CodeManifest` (`code.yaml`). Stage 1 also adds web broker and confinement checks for `llm_models` in `provui/jobs_api.py`, `provui/eval_api.py`, and `provui/worker.py:_assert_run_file_confined()`.

Preflight (`preflight_isolated_run()`) validates `llm_models` URIs against `ProfilePolicy` and returns their `credential_ref` names without leasing credentials or constructing `BrokerGatewaySession`. When `_run_agent()` starts, `use_resource_broker`, `default_allow`, and `upgraded_allow` (for `app://`-inherited profiles) include `llm_models` and OTLP ingest so `ResourceBroker` authorizes each manifest instead of falling back to `StubBroker`. `ModelResolver` resolves each manifest without placing leased keys into `run.env`. `_steps()` then starts `BrokerGatewayServer` and attaches an immutable `allowed_model_manifests` table (model ID -> `ModelManifest`, `endpoint.base_url`, `endpoint.credential_ref`, `allowed_envs`, pricing) onto `BrokerGatewaySession`. On each request, the gateway checks:

1. The token matches an active `BrokerGatewaySession` whose `execution_id` equals the `{execution_id}` path segment, compared in constant time with `hmac.compare_digest` to block cross-run access.
2. The request path matches the explicit per-provider inference allowlist above, and the JSON `"model"` field maps to a pre-authorized `ModelManifest` in `session.allowed_model_manifests` (matching `ModelManifest.allowed_envs`, with `/llm/codex/v1/responses` authorizing `provider == "openai"` manifests). The session's `ProfilePolicy` (`allowed_models`, `denied_models`, `network_mode`, plus Stage 1 `llm_proxy_enabled` and `llm_proxy_allowed_hosts`) must also permit the request.
3. The request body size (including `Transfer-Encoding: chunked` streams supported in `_Handler.do_POST`) does not exceed `max_llm_request_bytes` (default 16 MiB), and the request rate does not exceed `rate_limit_rpm`.
4. The upstream URL comes only from `ModelManifest.endpoint.base_url` or, when `endpoint.kind == "direct"` and `base_url` is `None`, from a fixed built-in provider map matching `models.py:_VALID_PROVIDERS` (`anthropic -> https://api.anthropic.com`, `openai -> https://api.openai.com`, used by both `/llm/openai/...` and the `/llm/codex/...` alias). Stage 1 hardens `_is_forbidden_upstream_ip()` in `mcp_gateway.py` to block `ip_obj.is_private` (RFC 1918), `ip_obj.is_loopback`, `ip_obj.is_link_local` (including cloud IMDS `169.254.169.254`), `ip_obj.is_multicast`, and `ip_obj.is_unspecified`. `allow_http_loopback=True` exempts only `ip_obj.is_loopback` when the URL host is an explicit loopback literal (`127.0.0.1`, `::1`, `localhost`), never DNS-rebound hostnames, link-local IMDS, or arbitrary RFC 1918 IPs; intentional enterprise private/VPC HTTPS endpoints must be explicitly allowlisted in `ProfilePolicy.llm_proxy_allowed_hosts`. The outbound client pins the resolved IP (preserving `Host` and TLS SNI) to prevent DNS-rebinding TOCTOU, and `_RejectRedirectHandler` disables redirects.

### 3.2 Credential substitution and streaming `observed` capture

For each approved LLM request:

1. **Host lease and headers.** The gateway resolves the real upstream API key from `SecretsManager` (`env:`, `local-vault:`, `azure-kv:`, `auth-file:`). It strips the sandbox session token from `x-api-key` and `Authorization`, forces `Accept-Encoding: identity` upstream so SSE token parsing never sees gzipped chunks, injects the real upstream credential on the outbound request only, and revokes ephemeral leases in `finally:`.
2. **Streaming SSE passthrough and timeouts.** `_make_gateway_handler()` uses a dedicated `llm_request_timeout` (default `300.0`s, separate from the 30s MCP `request_timeout`) paired with `TcpToUdsRelay.idle_timeout`. When the request sets `"stream": true`, the gateway streams upstream SSE chunks immediately to the worker without buffering the full body in RAM. It parses token usage, stop reason, tool-call IDs, and response hash incrementally up to `max_llm_response_bytes` (default 32 MiB).
3. **Host `observed` `model_called` accounting.** On stream completion, error, or mid-stream disconnect, the gateway records a standard `provevi` `model_called` event with `confidence="observed"` and `source="llm_proxy"`. Its `data` holds `provider`, `model`, `status_code`, `input_tokens`, `output_tokens`, `cached_tokens`, `latency_ms`, `cost_usd` (from `ModelManifest` pricing when available), request and response SHA-256 digests, and `truncated`/`disconnected` flags. Emitting `model_called` keeps `SqliteStore.model_usage()`, `SqliteStore.summary()`, `provevi.evals`, and `mlflow_copy` accurate automatically, and stores request/response payloads only when telemetry tier is `bodies` (with auth headers stripped). Even if a sandbox hangs or dies mid-turn, the host keeps the request digest and partial stream already received.

### 3.3 OTLP trace ingest (`/api/v1/broker/{execution_id}/otel/v1/traces`)

The `/api/v1/broker/{execution_id}/otel/v1/traces` route accepts OTLP/HTTP JSON (`application/json`) span batches from any SDK or CLI configured with `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=$PROVRUN_BROKER_URL/api/v1/broker/<exec_id>/otel/v1/traces`:

- Validates bearer token and `execution_id` scope, enforces payload byte cap (default 4 MiB) and max spans per batch (default 512).
- Scrubs secret-like attribute keys (`authorization`, `api_key`, `token`, `cookie`, `secret`, `password`) before writing.
- Records spans into `provevi` tagged with `confidence="parsed"` (distinct from gateway `observed` events) and respects the run's `TelemetryPolicy` visibility tier (`names`, `usage`, or `bodies`).

## 4. Local Control Plane HTTP API and `HttpExecutionClient`

### 4.1 Why build it locally in Stage 1 (and the trust boundary)

In current `provui` (`provui/worker.py`) and `provrun` (`orchestrator_worker.py`), host worker subprocesses open `executions.db` (SQLite) directly by file path and write server-local `stream_path` and `result_path` files. Direct file access breaks when execution shims run without shared SQLite mounts or on remote VMs. Adding the Control Plane HTTP endpoints locally in Stage 1 lets trusted local shims and future Stage 5 remote VM shims use one SQLite-free interface.

Crucially, these endpoints are strictly for **trusted host or VM execution shims** (`provui/worker.py`, `orchestrator_worker.py`, and future remote VM shims), **never** for untrusted sandboxed or containerized agent workers. Giving an untrusted container permission to call `POST .../status` or `POST .../runs` would let a compromised worker pre-empt `SqliteExecutionStore.transition_status(..., allow_from_terminal=False)` with `status="completed"` before host `/output` verification runs, or attach foreign `run_id`s.

### 4.2 Internal endpoints (`provui/internal_executions_api.py`)

Every route sits under `/api/v1/internal/executions/{execution_id}/...` and authenticates with a per-execution scoped shim token (`Authorization: Bearer <shim_token>`). Both `Orchestrator.submit()` and `Orchestrator.launch_claimed()` (used by `provui.JobSupervisor` after `execution_store.upsert()`) mint the token and store only its SHA-256 hash on the execution record. A shim token grants access only to its own `{execution_id}` and cannot list, read, cancel, or mutate any other execution or any user-facing `/api/v1/*` route:

| Endpoint | Method | Purpose |
|---|---|---|
| `/api/v1/internal/executions/{execution_id}` | `GET` | Read the execution handle's current `status`, `cancel_requested` flag, and `fencing_epoch` (`0` in Stage 1; epoch leasing arrives in Stage 2) |
| `/api/v1/internal/executions/{execution_id}/heartbeat` | `POST` | Update shim `heartbeat_at` liveness timestamp and optional `external_ref` (rejects with `409 Conflict` if `cancel_requested` is true or execution is already terminal) |
| `/api/v1/internal/executions/{execution_id}/events` | `POST` | Append one or a batch of bounded NDJSON progress events (`seq`, `type`, `payload`) to `stream.jsonl`, deduplicated by `(execution_id, seq)` |
| `/api/v1/internal/executions/{execution_id}/runs` | `POST` | Attach child `run_id` values minted by this trusted shim during a coordinator/sweep execution (validated against run format and non-duplicate ownership) |
| `/api/v1/internal/executions/{execution_id}/status` | `POST` | Report terminal execution outcome (`completed`, `failed`, `exit_code`, `error_summary`, optional structured `result_payload`) strictly after host `/output` verification and `provevi` sealing succeed |

In `provui` server mode, these routes mount on a dedicated FastAPI router guarded by `@require_worker_token`. Stage 1 updates `packages/provui/src/provui/guard.py` (`GuardedAPIRoute` and `verify_route_guards()`) to recognize `_provui_worker_token_auth = True` on `/api/v1/internal/executions/*` so startup guard verification passes while rejecting `@require` user session cookies and browser CORS on those routes.

To deliver credentials to trusted local shims (`provui/worker.py`, `orchestrator_worker.py`), `JobSupervisor` and `Orchestrator.launch_claimed()` write the minted shim token to a host-only `0o600` file and pass its path (`PROVRUN_CONTROL_TOKEN_FILE`) plus `PROVRUN_CONTROL_URL` strictly to the trusted host shim. Both env keys are added to `_BLOCKED_EXTRA_ENV`, `_NEVER_FORWARD_ENV_KEYS`, and `_RESERVED_CONTAINER_ENV` so they never cross into sandboxes or containers. When `provui` runs without a listening TCP port (such as `ASGITransport` tests), for in-process `LocalDockerOrchestrator.submit()` callables, or in standalone CLI mode (`provr run --isolated`), the host shim uses `SqliteExecutionReporter(SqliteExecutionStore)` directly. An optional host-only control Unix socket owned by the parent `provr` process is also permitted, provided it is never mounted into any sandbox or container. Control Plane `/api/v1/internal/executions/*` routes are never mounted on `BrokerGatewayServer`'s sandbox-facing `/run/mahacata/broker.sock`.

### 4.3 `ExecutionReporter` and `HttpExecutionClient` (`packages/provrun/src/provrun/http_execution_client.py`)

Because `ExecutionStore(ABC)` exposes 12 store-wide control-plane methods (`list`, `claim_next_queued`, `find_by_run_id`, `list_reconcilable`, `count_running`, `upsert`, `mark_cancel_requested`, `read_events`, plus per-execution updates), a per-execution shim token cannot safely back the full 12-method interface. Instead, Stage 1 introduces a narrow `ExecutionReporter` protocol with two implementations (`SqliteExecutionReporter` wrapping `SqliteExecutionStore`, and `HttpExecutionClient` over `httpx`) covering only the five per-execution operations (`get`, `heartbeat`, `append_events`, `attach_run_id`, `transition_status`):

- `provui/worker.py` and `orchestrator_worker.py` depend only on `ExecutionReporter` when updating execution status, streaming events, and returning final result payloads, eliminating direct SQLite access and server-local `stream_path`/`result_path` file writes from remote shims.
- `HttpExecutionClient` supports bounded retry with jitter on transient `502`/`503`/`504` network errors, using idempotent `(execution_id, seq)` event deduplication on the server.
- It surfaces `409 Conflict` cancellation or terminal-state fencing errors as a typed `ExecutionFencedError(ProvrunError)` so a stale or cancelled shim stops instead of overwriting state. Full `fencing_epoch` worker leases (`provrun_worker_leases`) arrive in Stage 2.
- `SqliteExecutionStore` remains the full 12-method control-plane store. In Stage 1 it adds `heartbeat_at` and `shim_token_sha256` columns on executions, a `heartbeat()` method, `verify_worker_token(execution_id, token)`, and a lightweight `provrun_execution_event_seqs(execution_id, seq PRIMARY KEY)` table in `executions.db` to deduplicate `stream.jsonl` appends until Stage 2 adds the full `provrun_execution_events` journal.

## 5. Writable `/workspace` CoW projection and host `/output` collection

### 5.1 Writable `/workspace` through `provcat.project_writable()`

`provcat.node_cache` already provides module-level `project_writable()` (CoW `FICLONE` / reflink or full copy fallback, never hardlinks, verified by `assert_distinct_inodes()`), and `LocalBindStager.stage_workspace()` plus `bwrap`, `sandbox-exec`, and Docker already mount `run.workspace_dir` at `:rw /workspace`. Stage 1 wires end-to-end catalog workspace configuration in `AgentSpec`, `RunFile`, and `runner.py`:

- When a run or `code+pkg://` declares `workspace_uri` (or `workspace_mode: "writable"`), the host authorizes `workspace_uri` through `ResourceBroker`, resolves and pins it in `NodeBlobCache`, projects the tree into `<run_staging>/workspace` through `provcat.project_writable()`, and asserts distinct inodes against cache blobs. `LocalBindStager.stage_workspace()` then mounts that folder `:rw` at `/workspace` (Linux `bwrap` and Docker) or grants targeted Seatbelt write access on macOS `sandbox-exec`.
- `/code`, `/input`, `/paged`, `/skills`, `/context/packs`, and `/tools/bin` remain `:ro`.
- Inside `/workspace`, agents can create `.venv`, `.git`, build caches, and symlinks without modifying cache blobs or read-only catalog inputs.

### 5.2 Host-validated `/output` collection and evidence sealing

Because workers hold zero catalog or evidence credentials, every durable output crosses the `/output` boundary:

1. Workers write final deliverables (such as `response.json`, patches, reports, or exported artifacts) into `/output` as regular files (no symlinks or hardlinks).
2. After the worker exits (or pauses at a Stage 2 checkpoint), both `collect_worker_output()` (`packages/provrun/src/provrun/worker_protocol.py`) and `Outputter.collect()` (`packages/provrun/src/provrun/outputs.py`) walk `/output` with `os.open(..., O_NOFOLLOW)` and path-containment checks (`resolve().is_relative_to(output_dir)`). Both reject any symlink, hardlink (`st_nlink != 1`), special file (non-`S_ISREG` such as FIFO, socket, or device), or path traversal before reading or hashing any bytes.
3. The host computes SHA-256 digests of every collected artifact, writes `output_artifact_created` events into `provevi`, imports `PROVRUN_EVENTS_OUT` (`confidence="parsed"`), and merges host `observed` events from `BrokerGateway`. It then seals the immutable `run://` bundle, commits both outputs and evidence to `provcat` with host credentials, and only then reports terminal completion through `ExecutionReporter`.
4. The host discards any scratch writes in `/workspace` or `/scratch` that the worker did not export to `/output`. If an operator sets `workspace_export_patch: true`, the host generates a unified diff into `/output/workspace.patch` before sealing using `follow_symlinks=False`, `O_NOFOLLOW`, `S_ISREG`, and `st_nlink == 1` checks. Any symlink, hardlink, or special file created inside `/workspace` is never dereferenced (it is omitted with a warning or recorded only as its literal link target string, never reading host target bytes) so a worker-planted symlink cannot exfiltrate host files.

## 6. Phased implementation plan (3 PRs)

The implementation splits into three independently testable PRs:

1. **PR 1A (Sandbox relays and `:rw /workspace` projection):**
   - Implement `provrun-relay-exec` supporting both in-namespace relay mode (`bwrap` at `/tools/bin/provrun-relay-exec`) and external-relay env-injection mode (`sandbox-exec` at staged host `tools_bin_dir / "provrun-relay-exec"`, Docker at `/tools/bin/provrun-relay-exec`), reading `PROVRUN_BROKER_TOKEN_FILE` (never CLI argv). Add automatic `TcpToUdsRelay` startup with configurable `host` and `idle_timeout` in `sandbox_uv.py`, and update `build_sandbox_exec_command()` to replace env `PROVRUN_BROKER_TOKEN` with `PROVRUN_BROKER_TOKEN_FILE` plus Seatbelt literal read and exact-port localhost rules.
   - Add the hardened proxy sidecar container (`0.0.0.0:8080`, matched UID/GID socket access, `com.mahacata.role=sidecar` excluded from `_list_live_container_eids()`) on `--internal` bridge networks (`mahacata-net-*`) in `docker_orchestrator.py`. Drop `-e PROVRUN_BROKER_TOKEN`, stage `/tools/bin` whenever `BrokerGateway` is active, wrap Docker workers with `/tools/bin/provrun-relay-exec`, and clean up sidecars and networks in `cancel()` and `reconcile()`.
   - Wire `workspace_uri`, `workspace_mode`, and `workspace_export_patch` through `provcat.project_writable()` and `LocalBindStager.stage_workspace()` across `bwrap`, `sandbox-exec`, and Docker. Harden `collect_worker_output()`, `Outputter.collect()`, and host `workspace.patch` generation with `O_NOFOLLOW`, `S_ISREG`, and `st_nlink == 1` checks.
   - Add integration tests verifying that air-gapped `bwrap` and `--internal` Docker workers reach `BrokerGateway` over `PROVRUN_BROKER_URL` while direct external TCP fails, that `/workspace` writes never mutate `NodeBlobCache` blobs, and that `/workspace` or `/output` symlinks and hardlinks cannot exfiltrate host files.
2. **PR 1B (Host LLM Egress Proxy and `/api/v1/broker/{execution_id}/otel/v1/traces` on `BrokerGateway`):**
   - Add `llm_models: list[str]` across `AgentSpec` (`agent.llm_models` in run YAML), `AgentManifest` (`agent.yaml`), `SweepSetup`, `build_rerun_spec()`, `CodeManifest` (`code.yaml`), `provui/jobs_api.py`, `provui/eval_api.py`, and `provui/worker.py:_assert_run_file_confined()`. Validate in `preflight_isolated_run()`, include `llm_models` and OTLP ingest in `runner.py` `use_resource_broker`, `default_allow`, `upgraded_allow`, and `BrokerGatewayServer` activation, and attach pre-authorized `allowed_model_manifests` onto `BrokerGatewaySession` inside `_steps()`.
   - Add allowlisted `/api/v1/broker/{execution_id}/llm/{anthropic,openai,codex}/v1/...` routes (with built-in direct provider URL defaults for `anthropic` and `openai`, `/llm/codex/v1/responses` aliasing `provider: openai`, `OPENAI_BASE_URL` `/v1` normalization, and strict path allowlisting) plus `/api/v1/broker/{execution_id}/otel/v1/traces` to `BrokerGateway` and `BrokerGatewayServer`.
   - Harden `_is_forbidden_upstream_ip()` (RFC 1918, loopback, link-local/IMDS, and IP pinning against DNS rebinding, with `allow_http_loopback=True` strictly limited to explicit loopback literals). Support chunked request bodies and `Accept-Encoding: identity`, wire `SecretsManager` substitution, streaming SSE passthrough (`llm_request_timeout`), `observed` `model_called` recording (`source="llm_proxy"`), and OTLP span ingestion with secret scrubbing.
   - Add end-to-end tests with a local mock LLM server (`allow_http_loopback=True` in test mode). Verify streaming SSE passthrough, mid-stream disconnect capture, `SqliteStore.model_usage()` spend accounting, zero API key exposure in worker env/argv/`docker inspect`/headers, and `verify_run()` on sealed bundles.
3. **PR 1C (Local Control Plane HTTP API, `HttpExecutionClient`, and docs):**
   - Add `heartbeat_at`, `shim_token_sha256`, `heartbeat()`, `verify_worker_token()`, and `provrun_execution_event_seqs` deduplication to `SqliteExecutionStore`, minting hashed shim tokens in both `Orchestrator.submit()` and `Orchestrator.launch_claimed()`.
   - Mount `/api/v1/internal/executions/*` (`GET`, `/heartbeat`, `/events`, `/runs`, `/status`) on `provui` (with `@require_worker_token` recognized by `guard.py:verify_route_guards()`), never on `BrokerGatewayServer`'s sandbox-facing Unix socket.
   - Deliver `PROVRUN_CONTROL_TOKEN_FILE` (`0o600`) and `PROVRUN_CONTROL_URL` strictly to trusted host shims (scrubbing both from `_BLOCKED_EXTRA_ENV`, `_NEVER_FORWARD_ENV_KEYS`, and `_RESERVED_CONTAINER_ENV`), implement `ExecutionReporter` (`SqliteExecutionReporter` fallback and `HttpExecutionClient`), and verify untrusted workers never receive shim tokens.
   - Update `docs/provrun.md`, `docs/provui.md`, `docs/reference.md`, and `docs/api/index.md` with real command output.

## 7. Acceptance criteria

- An air-gapped `bwrap --unshare-net` worker and an `--internal` Docker worker call a mock LLM and an MCP tool only through `PROVRUN_BROKER_URL` with zero direct internet access and zero API keys in worker env, `/proc/<pid>/cmdline`, or `docker inspect`.
- Streaming SSE LLM calls record `observed` `model_called` events (request/response hashes, token counts, and `cost_usd`) reflected in `SqliteStore.model_usage()`. When the worker terminates mid-stream, the host still captures the partial stream.
- OTLP spans posted to `/api/v1/broker/{execution_id}/otel/v1/traces` land in `provevi` (`confidence="parsed"`) with auth headers and secret-like attributes scrubbed.
- A trusted execution shim with zero SQLite file mounts reports heartbeats, progress events, child runs, and post-seal completion status through `HttpExecutionClient` and `/api/v1/internal/executions/*`. It cannot access or mutate another `execution_id` (HTTP `403`), and untrusted agent workers never receive the shim token.
- Writes inside `:rw /workspace` never mutate `NodeBlobCache` blobs (`assert_distinct_inodes`), and host collection and `workspace.patch` generation reject or refuse to follow symlinks, hardlinks, special files, or path escapes before sealing.
- `just check`, `smalldocs render docs --strict`, and `smalldocs check docs` exit 0.
