# Stage 1.5 spec: Code Mode, RLM, and extensible LLM proxy

## Summary

Stage 1.5 adds Code Mode tool execution, Recursive Language Model (RLM) sub-calls, an extensible provider proxy on `BrokerGateway`, and visible runtime tool inventories to MahaCata. Every part runs on one local machine with `bwrap`, `sandbox-exec`, or local Docker. It reuses the zero-credential sandbox relays and Host LLM Egress Proxy built in Stage 1. Because this work lands before Stage 2 (SQLite durability and human-in-the-loop waits), Stage 2 checkpoints and effect logs cover Code Mode turns, `/scratch` state, and recursive model calls from the start.

The work ships as three pull requests:

1. **PR 1.5A (Broker, `/tools` bus, RLM policy caps, and runtime inventory).** Replace the fixed LLM provider table in `BrokerGateway` with a per-instance host-registered provider proxy registry. Add a normalized `/llm/complete` route over `BrokerGateway`'s pinned-IP HTTP transport with `ProfilePolicy` RLM limits. Project a polyglot `/tools` tree into sandboxes, record `runtime_inventory.json` in `provevi`, and update the docs.
2. **PR 1.5B (Code Mode runtime, examples, and docs).** Add a persistent `CodeSandboxSession`, a `CodeModeToolset` (`search_tools` and `run_code`) on `PydanticAIBackend`, and `ProfilePolicy` Code Mode limits. Emit `code_executed` evidence events, and ship runnable SQL composition and RLM examples with site documentation.
3. **PR 1.5C (`provui` Evidence tab viewer).** Render `runtime_inventory.json` and `code_executed` turns linked to their `observed` MCP and LLM calls inside `provui` in a focused follow-up PR.

## 1. Motivation and workflow meta-patterns

Direct tool calling breaks down on multi-step data and coding workflows for two reasons. First, `broker_gateway_toolset()` loads every allowed Model Context Protocol (MCP) tool schema into the prompt before turn 1. When an agent connects to many servers, those schemas consume context window tokens. Second, every intermediate tool result returns inline to the model's message history. A 5,000-row SQL query returning 200 KiB of compact JSON fits inside `BrokerGateway`'s default `max_response_bytes` limit (`262_144` bytes). Yet dumping it into an LLM prompt spends roughly 50,000 tokens before the model can filter those rows to 20 IDs for query 2.

Code Mode keeps `BrokerGateway`'s `max_response_bytes` and `ProfilePolicy.max_rows` caps intact while separating the sandbox data ceiling from the LLM context ceiling. Instead of calling tools one by one through the prompt, the model calls `run_code` with a short script. The script runs inside the run's zero-credential sandbox and calls `mcp.call("sql", "query", ...)` through host `BrokerGateway`. It filters the 5,000 rows in sandbox RAM or `/scratch`, chains the filtered IDs into the second SQL call, and prints a 10-line summary. Only that small summary enters the model's context window (capped at 4 KiB inline by default), while host `BrokerGateway` still authorizes and records both SQL calls. Analytical `mcp.yaml` manifests that need larger query payloads can raise `max_response_bytes` explicitly under policy review.

MahaCata combines one host `BrokerGateway` capability bus with one sandbox filesystem hierarchy (`:ro /input /paged /skills /context/packs /tools` and `:rw /scratch /workspace /output`). That single core supports six workflow meta-patterns without separate frameworks:

| Meta-pattern | How it runs on the MahaCata core | Status after Stage 1.5 |
|---|---|---|
| Direct tool agent | `tool_mode: direct` with `broker_gateway_toolset()` | Built |
| Code Mode agent | `tool_mode: code` with `search_tools` and `run_code` chaining MCP calls and `/workspace` edits | Built in PR 1.5B |
| Recursive Language Model (RLM) | Large files stay in `/input` or `/scratch`; sandbox code slices them and calls `llm.query()` | Built in PR 1.5B |
| Orchestrator with polyglot subagents | Parent Code Mode script invokes child agents through `agents.spawn()` on `BrokerGateway` | Stage 3 |
| Deterministic sandboxed DAG | `WorkflowBackend` or Compose runs sandboxed process and agent nodes; any agent node can use Code Mode | Local built; Compose per-node in Stage 5 |
| Human-in-the-loop (HITL) workflow | `BrokerGateway` pauses gated calls (`202 waiting_human`) and resumes from `/scratch` and `provrun_effects` | Stage 2 |

Building Stage 1.5 before Stage 2 avoids a retrofit later. Stage 2 defines `provrun_checkpoints`, `provrun_effects`, and `provrun_waits`. With Code Mode turns, `/scratch` turn files, and `llm.query()` sub-calls already in place, Stage 2 can test pause, effect replay, and resume against real Code Mode and RLM runs.

## 2. Security and evidentiary invariants

Stage 1.5 preserves the Stage 1 isolation invariants and adds Code Mode provenance and engine rules:

- **Zero credentials inside sandboxes.** Sandboxed scripts never receive LLM API keys, cloud keys, catalog write tokens, or Control Plane status tokens. They receive only the per-execution `BrokerGateway` token read from `/run/mahacata/broker.token`. Local `bwrap` and `sandbox-exec` write `broker.token` (`0o400`) inside a `0o700` host directory (`sandbox_uv.py`). Docker writes a randomized filename inside a `0o700` host directory (`0o400`, or `0o444` when `uid_differs`, as in `docker_orchestrator.py`). Tokens never appear on CLI argv, in `docker inspect Config.Env`, or in persistent container PID-1 `/proc/1/environ`.
- **Zero direct internet egress and zero runtime package installs.** `bwrap --unshare-net`, Seatbelt `sandbox-exec` (exact loopback port only), and Docker `--internal` networks permit zero direct external traffic. Models cannot run `pip install` or `npm install` mid-run.
- **Every external capability crosses host `BrokerGateway`.** All `mcp` and `llm` calls route through host `BrokerGateway`, which enforces `ProfilePolicy`, atomic rate and spend limits, pinned-IP transport, credential injection, and `observed` `provevi` logging.
- **Explicit opt-in with install provenance.** `tool_mode` defaults to `"direct"`, which starts no sandbox and leaves existing agents unchanged. Setting `tool_mode` to `"code"` or `"hybrid"` requires an attached profile with `ProfilePolicy.allow_code_mode = True`, and fails closed when `profile is None` in both `strict` and `lenient` modes. Those runs also record visible runtime and container install provenance in `runtime_inventory.json`.
- **Single primary sandbox engine behind `CodeRunner`.** The runtime uses MahaCata's existing `bwrap`, `sandbox-exec`, and Docker isolation as the sole primary execution engine. Restricted in-process interpreters (for example Pydantic Monty) stay deferred behind the `CodeRunner` protocol.

## 3. Extensible Host LLM Egress Proxy and `/llm/complete` (PR 1.5A)

### 3.1 Host-registered `LlmProviderDialect` hierarchy and pass-through routes

Stage 1 hardcoded `_DIRECT_LLM_PROVIDER_BASE_URLS`, `_ALLOWED_LLM_ROUTES`, and scattered `if provider == "anthropic"` branches in `packages/provrun/src/provrun/mcp_gateway.py`. PR 1.5A replaces those special-case branches with a per-instance provider registry (`BrokerGateway.register_llm_provider_dialect()`) backed by a small `LlmProviderDialect` base class. Each gateway instance seeds its registry from immutable built-in defaults so separate instances stay isolated. `BrokerGateway` keeps all security enforcement centralized (token checks, SSRF and IP pinning, disabled redirects, atomic budget locks, and `observed` `provevi` logging) so no derived dialect can bypass them.

**Trust boundary and validation.** `register_llm_provider_dialect()` is strictly a trusted host startup and operator API. Tenant-writable catalog YAML, `agent.yaml`, and sandbox inputs cannot register dialects. Route slugs must match `^[a-z0-9][a-z0-9_-]{0,31}\Z` after lowercasing, duplicates raise `ValueError`, overrides of built-in slugs (`anthropic`, `openai`, `codex`, `gemini`, `openrouter`) are rejected, and `"complete"` is reserved case-insensitively. Registration validates non-empty tuples, exact or single-segment template `allowed_paths` (rejecting open wildcards, `..`, and `//`), valid `auth_scheme` values, and HTTPS-only `default_base_url` values with no userinfo, query, or fragment.

**`LlmProviderDialect` base class and derived dialects.** The base constructor accepts the shared configuration (`route_slug`, `provider_names`, `endpoint_kinds`, `allowed_paths`, `auth_scheme`, `default_base_url`, plus dialect-specific constructor options) and defines five hooks:

| Hook or field | Role in `LlmProviderDialect` |
|---|---|
| `route_slug`, `provider_names`, `endpoint_kinds`, `allowed_paths`, `auth_scheme`, `default_base_url` | Shared route matching, inbound and outbound header mapping (`bearer`, `x-api-key`, `x-goog-api-key`, or `none`), and direct default HTTPS base URL |
| `extract_model(path, body)` | Reads JSON `"model"` by default and injects `pinned_model_id`; overridden by path-bound dialects such as Gemini to extract `{model}` from the URL path without touching body JSON |
| `inspect_and_clamp_limits(path, body, *, default_cap, manifest_max_output)` | Validates that endpoint's native cap and candidate-count fields, rejects invalid types or disallowed aliases, injects the defaulted cap when omitted under budget enforcement, and returns worst-case reserved output tokens |
| `parse_json_usage(payload)` and `make_sse_accumulator()` | Returns normalized `(input_tokens, output_tokens, cached_tokens, reasoning_tokens, finish_reason)` from each provider's JSON or SSE schema |
| `build_complete_request(...)` and `parse_complete_response(...)` | Translates normalized `/llm/complete` payloads to and from that dialect's wire format over `BrokerGateway`'s pinned-IP HTTP transport |

Four small built-in derived classes cover the provider ecosystem without adding `if provider == ...` branches to gateway core code:

- **`OpenAICompatibleDialect(LlmProviderDialect)`.** Handles `/v1/chat/completions`, `bearer` auth, `max_tokens` or `max_completion_tokens` (rejecting both together), `n`, and `completion_tokens_details.reasoning_tokens`. Used directly for `openrouter` (`https://openrouter.ai/api/v1`) and for any operator-registered OpenAI-compatible or local server (for example DeepSeek at `https://api.deepseek.com`, `vllm`, `ollama`, or `fastllm`). Operators register custom servers through one constructor call or a minimal subclass that overrides dialect-specific fields.
- **`OpenAIDialect(OpenAICompatibleDialect)`.** Extends `OpenAICompatibleDialect` with `/v1/responses` (`max_output_tokens`, `output_tokens_details.reasoning_tokens`) for `openai` and the `codex` alias. It rejects `max_tokens` and `max_completion_tokens` on `/v1/responses`.
- **`AnthropicDialect(LlmProviderDialect)`.** Handles `/v1/messages`, `x-api-key` auth, `max_tokens`, `thinking` object validation with positive-integer `thinking.budget_tokens`, and `cache_creation_input_tokens`.
- **`GeminiDialect(LlmProviderDialect)`.** Handles `provider="google"` on `/v1beta/models/{model}:generateContent` (no query string) and `/v1beta/models/{model}:streamGenerateContent` (requiring exact `?alt=sse` so Gemini always streams SSE rather than a JSON array), `x-goog-api-key` auth, and `https://generativelanguage.googleapis.com`. Its `extract_model()` binds `{model}` from the path template strictly to `ModelManifest.pinned_model_id` without injecting JSON `"model"`. Its `inspect_and_clamp_limits()` validates `generationConfig` as an object, checks `generationConfig.maxOutputTokens` and `generationConfig.candidateCount`, and rejects `snake_case` aliases (`generation_config`, `candidate_count`, `max_output_tokens`) strictly on Gemini routes. Its usage parser normalizes `output_tokens = (candidatesTokenCount or 0) + (thoughtsTokenCount or 0)` only when `candidatesTokenCount is not None or thoughtsTokenCount is not None` (returning `None` otherwise so aborted streams retain their worst-case reservation).

Shared provider and gateway contract updates in PR 1.5A:

- **Provider naming (`models.py` and `profiles.py`).** Expand `_VALID_PROVIDERS` and the `ModelManifest.provider` docstring in `packages/provrun/src/provrun/models.py` to add `"google"` and `"openrouter"` alongside `"anthropic"`, `"openai"`, `"azure-foundry"`, `"aws-bedrock"`, `"gcp-vertex"`, and `"local"`. Using `"google"` matches `pydantic_ai`'s `GoogleProvider` (`backends/pydantic_ai.py`) and `backends/litellm.py`, so `ModelManifest.backend_model_id("pydantic-ai")` returns `"google:<pinned_model_id>"`. Update both `backend_model_id("pydantic-ai")` and `backend_model_id("litellm")` so OpenRouter IDs containing `/` and `:` (for example `meta-llama/llama-3.3-70b:free`) keep the `"openrouter:"` or `"openrouter/"` prefix without double-prefixing if already prefixed. Update `profiles.py:_model_matches_entry()` to normalize only the leading provider separator (`provider:id` vs `provider/id`) instead of `.replace(":", "/", 1)` across the full string so OpenRouter `:free` models match `allowed_models`, `denied_models`, and `rlm_allowed_models`.
- **URL normalization, auth headers, and case-sensitive keys.** `_parse_route()` rejects `..`, `%2f`, `//`, `#`, empty `?`, duplicate keys, and query case variants such as `?alt=SSE`. `_normalize_llm_upstream_url()` splits `upstream_path` on `?` so validated `?alt=sse` stays in `parsed_up.query` (preserved on outbound `up_target_path`), and strips matching trailing version segments (`/v1` and `/v1beta`) so `endpoint.base_url` values with `/v1beta` never double the path. `do_POST()` and `authenticate_headers()` derive accepted inbound auth headers from `dialect.auth_scheme` (accepting `x-goog-api-key` for `gemini` with duplicate-header rejection and stripping it before outbound dispatch). `proxy_llm_request()` extends its exact-lowercase top-level key check beyond `("model", "stream")` to cap, candidate, and thinking keys to block case-insensitive proxy differentials. `auth_scheme="none"` is permitted only when `manifest.endpoint.credential_ref is None`. If a `credential_ref` is set, the gateway rejects `auth_scheme="none"` with `403`.

Every registered dialect inherits all Stage 1 protections. Those checks cover constant-time bearer tokens scoped to `{execution_id}`, `ModelManifest` authorization against `session.allowed_model_manifests`, strict RFC 9112 chunked parsing, and request and response byte caps. They also enforce `_resolve_and_validate_upstream_url(..., require_dns=True)`, `_PinnedHTTPConnection` / `_PinnedHTTPSConnection` IP pinning, disabled HTTP redirects, and `_is_forbidden_upstream_ip()`. Private or VPC HTTPS endpoints require explicit listing in `ProfilePolicy.llm_proxy_allowed_hosts`. Loopback endpoints require `allow_http_loopback=True` with an explicit loopback host (`127.0.0.1`, `::1`, or `localhost`, as in `mcp_gateway.py`).

### 3.2 Normalized completion route (`POST /api/v1/broker/{execution_id}/llm/complete`)

Provider pass-through routes serve native SDKs and Stage 3 CLI harnesses. RLM scripts inside sandboxes need one uniform JSON endpoint across Google Gemini, Anthropic, OpenAI, OpenRouter, and local servers without installing provider SDKs inside containers. `_parse_route()` matches exact `POST /api/v1/broker/{execution_id}/llm/complete` before checking `len(tail_raw) >= 3` for `/llm/<provider>/<path...>`. The route check case-folds `"complete"` and rejects query strings and trailing segments such as `/llm/complete/*`.

**Pinned transport through `LlmProviderDialect`.** Calling `litellm` directly inside `BrokerGateway` would bypass `_PinnedHTTPSConnection`, follow HTTP redirects with leased headers, require an optional extra (`provrun[litellm]`), and risk ambient env-var or GitHub cost-map fetches. Instead, `/llm/complete` delegates request and response translation to the resolved manifest's registered `LlmProviderDialect` (`build_complete_request()` and `parse_complete_response()`) and dispatches over `BrokerGateway`'s own pinned-IP, no-redirect HTTP transport.

Request JSON contract and validation:

- `prompt` (non-empty string) or `messages` (non-empty list of `{"role": "system"|"user"|"assistant", "content": "<str>"}`). The two fields are mutually exclusive, and invalid shapes return HTTP `400`.
- `model` (optional string): a pre-authorized `model://` URI or pinned model ID from `session.allowed_model_manifests`. When omitted, the gateway uses the session's `rlm_default_model` if configured, or returns HTTP `400`.
- `system` (optional string): prepended system instruction.
- `max_tokens` (optional positive integer, clamped to `ModelManifest.limits` or a default ceiling of `4096` when token or cost caps are active) and `temperature` (optional finite float in `[0.0, 2.0]`).
- `json_schema` (optional mapping): translated into native structured-output parameters when the target adapter supports it. Unsupported adapters return HTTP `400`.

**`ProfilePolicy` RLM limits (wired in PR 1.5A).** Five RLM limit fields under `execution:` in `packages/provevi/src/provevi/profiles.py` wire into `cap_paths`, `default_cap_rules` (enforcing omitted parent defaults as strict ceilings in `_check_control_loosening()`, `_deep_merge_section()`, and `resolve_profile()`), `allowlist_paths`, `compile_profile_policy()`, and `as_dict()`:

| YAML path under `execution:` | `ProfilePolicy` attribute | Default | Monotonic rule across profiles |
|---|---|---|---|
| `execution.rlm_allowed_models` | `rlm_allowed_models` | `()` | Empty `()` means no extra RLM restriction beyond `allowed_models` and `denied_models`; non-empty narrows using `_model_matches_entry()`. Layered `effective_profiles()` evaluate each profile independently so disjoint non-empty lists fail closed and never collapse to `()` |
| `execution.rlm_max_calls` | `rlm_max_calls` | `64` | `cap_paths` and `default_cap_rules`: child may only lower (`<=` parent or default `64` in `strict` mode); layered profiles take `min()` |
| `execution.rlm_max_concurrency` | `rlm_max_concurrency` | `4` | `cap_paths` and `default_cap_rules`: child may only lower (`<=` parent or default `4` in `strict` mode); layered profiles take `min()` |
| `execution.rlm_max_total_tokens` | `rlm_max_total_tokens` | `None` | `cap_paths`: `None` -> positive int narrows; raising or clearing is a loosening; layered profiles take `min()` |
| `execution.rlm_max_cost_usd` | `rlm_max_cost_usd` | `None` | `cap_paths`: `None` -> positive finite float narrows; raising or clearing is a loosening; layered profiles take `min()` |

`compile_profile_policy()` rejects `bool`, `NaN`, `Inf`, explicit `null` on non-nullable caps (`rlm_max_calls`, `rlm_max_concurrency`), non-positive numbers, and blank strings in `rlm_allowed_models`. `default_cap_rules` guards numeric checks with `isinstance(v, (int, float)) and not isinstance(v, bool)`.

**Atomic budget, concurrency, outbound clamping, and fail-closed pricing.** `BrokerGatewaySession` exposes an explicit `enforce_rlm_caps_on_passthrough: bool = False` option, which PR 1.5B sets to `True` for Code Mode runs so scripts cannot bypass spend caps through raw `/llm/*` routes. Each session guards calls with a `threading.Lock` and a host-side `threading.BoundedSemaphore(rlm_max_concurrency)`:

1. Validate bearer token, `{execution_id}`, `ProfilePolicy.llm_proxy_enabled`, and model policy (checking each profile's `allowed_models`, `denied_models`, and non-empty `rlm_allowed_models` independently). Acquire the host concurrency semaphore (returning HTTP `429` if saturated).
2. Under the session lock, read `active_code_turn_id` and reserve 1 call against `rlm_max_calls` (upstream failures still count so broken loops cannot spin).
3. When `rlm_max_total_tokens` or `rlm_max_cost_usd` is active, call `dialect.inspect_and_clamp_limits(path, body, default_cap=4096, manifest_max_output=...)` (ignoring `ModelManifest.limits.max_output_tokens == 0` when deriving positive caps). The dialect enforces strict positive-integer validation (`bool`, non-int, and `<= 0` return HTTP `400`). It returns HTTP `400` for disallowed per-endpoint aliases, conflicting cap keys, `n > 1` or `candidateCount > 1`, and caller-supplied caps above positive `ModelManifest.limits`. If the caller omits the cap, the dialect injects the defaulted cap into the outbound JSON body. Compute a conservative worst-case input estimate from request UTF-8 byte length plus the dialect's reserved output tokens and reject with HTTP `429` if reservation exceeds `rlm_max_total_tokens`.
4. If `rlm_max_cost_usd` is set and neither `ModelManifest.pricing_usd_per_1m` nor `cost.lookup_model_prices()` supplies pricing for the model, fail closed with HTTP `403` before dispatch. Reserve worst-case USD spend using `max(output_rate, reasoning_rate)` (and the canonical `cache_write` key in `pricing_usd_per_1m` when priced for Anthropic `cache_creation_input_tokens`) so reasoning-priced models cannot overrun the cap.
5. Lease the upstream credential from host `SecretsManager` (revoked in `finally`), dispatch over the pinned-IP transport, and reconcile actual usage under the lock in `finally`. Pass `output_tokens=max(out_tokens or 0, reasoning_tokens or 0)` and `reasoning_tokens=reasoning_tokens` into `cost.estimate_call_cost()` whenever any token count is present. Retain the worst-case reservation for any missing component (`in_tokens is None`, or both `out_tokens is None` and `reasoning_tokens is None`).
6. Record an `observed` `model_called` event in `provevi` (`source="llm_complete"`, stamped with the `code_turn_id` captured at step 2 and recording `ev_data["reasoning_tokens"]` when not `None`). Return `{text, parsed, model, provider, usage, cost_usd, finish_reason}` (`cost_usd` is `null` when unpriced and `rlm_max_cost_usd` is unset). Sanitize all upstream HTTP errors so host secrets never leak to the sandbox.

## 4. In-sandbox `/tools` projection and capability bus (PR 1.5A)

For backwards compatibility with existing callers, `stage_tools_bin()` stays flat while PR 1.5A introduces `stage_tools_root()` (`packages/provrun/src/provrun/mcp_cli.py`), `RunSpec.tools_dir` (`packages/provrun/src/provrun/spec.py`), and `LocalBindStager.stage_tools_root()` (`packages/provrun/src/provrun/stagers.py`). In `Stager.mount_specs()`, `build_bwrap_command()`, `build_sandbox_exec_command()`, `_build_unisolated_command()`, `build_docker_run_command()`, and `build_docker_sidecar_command()`, `tools_dir` supersedes `tools_bin_dir` for mounting so `/tools` and `/tools/bin` never double-mount or overlap. All relay path lookups use `<tools_dir>/bin/provrun-relay-exec` when `tools_dir` is set.

The builders keep `/tools/bin` on `PATH` and `PROVRUN_TOOLS_BIN_DIR=/tools/bin` alongside `PROVRUN_TOOLS_DIR=/tools` for Stage 1 compatibility. Whenever `tools_dir` is mounted, they also include `/tools/py` (or `<tools_dir>/py` on macOS `sandbox-exec`) on `PYTHONPATH`, even when `host_code is None`. Temp-fallback guards (`sandbox_uv.py`, `docker_orchestrator.py`) are updated, and `PROVRUN_TOOLS_DIR` joins `_BLOCKED_EXTRA_ENV` and `_RESERVED_CONTAINER_ENV`. In `sandbox_uv.py`, `_validate_sandbox_mount_target()` rejects custom user mounts targeting `/tools` or `/run/mahacata`. Its built-in exemptions apply strictly to canonical internal parameters (`agent_tools_dir="/tools"`, `agent_tools_bin="/tools/bin"`, `agent_broker_socket="/run/mahacata/broker.sock"`, and `sock_parent="/run/mahacata"` only for that exact socket).

```
/tools/                           # mounted :ro inside sandbox, staged by host with O_NOFOLLOW
  index.json                      # policy-filtered catalog of allowed MCP servers, tools, and schemas (0o444)
  manifest.sha256.json            # deterministic SHA-256 manifest of all other files under /tools (0o444)
  bin/
    provrun-relay-exec            # existing Stage 1 loopback relay and token-file env wrapper (0o555)
    provrun-pid1-wait             # minimal PID-1 signal and SIGCHLD zombie reaper for persistent Docker (0o555)
    provrun-turn-exec             # per-turn process-group timeout and cleanup supervisor (0o555)
    mcp-call                      # existing MCP CLI helper, extended with --save and bounded read (0o555)
    llm-query                     # zero-dependency CLI helper calling /llm/complete (0o555)
    <server>/
      <tool>                      # ANSI-style executable wrapper delegating to mcp-call (0o555)
  py/
    provrun_tools.py              # zero-dependency stdlib Python SDK on PYTHONPATH (0o444)
```

The diagram above shows the read-only `/tools` directory layout projected into every brokered sandbox. Host staging creates executable files with mode `0o555` and data or Python files with mode `0o444`. It excludes `manifest.sha256.json` from its own hash map and rejects any symlink inside the staging tree with `O_NOFOLLOW`.

Key contracts of `/tools`:

- **Tool index staging order (`/tools/index.json`).** In `runner.py`, `stage_tools_root()` runs **after** `gw.register_session()` when `needs_gateway` is `True`. Host staging populates `/tools/index.json` using an internal host-side catalog snapshot (never charging `rate_limit_rpm` and never breaking `direct`-mode runs when no sandbox `/tools` tree is needed). Unauthorized servers and host upstream URLs never appear in `/tools/index.json`.
- **ANSI-style CLI wrappers (`/tools/bin/<server>/<tool>`).** Both `<server>` and `<tool>` slugs validate against `^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z` (matching `provcat/mcp.py`'s 128-character server name limit). Host staging groups NFC plus casefold keys across every `(server,)` and `(server, tool)` tuple (not stopping at the first pair) so every colliding pair skips wrapper generation on macOS APFS. Any slug matching a reserved name (`mcp-call`, `llm-query`, `provrun-relay-exec`, `provrun-pid1-wait`, `provrun-turn-exec`, `bin`, `py`, `human`, `agents`, `index.json`, `manifest.sha256.json`) is rejected. Wrappers pass the canonical `server_uri` and tool name as literal argv arguments to `mcp-call` (never shell interpolation) so ambiguous cross-environment names route accurately. Any entry failing validation or colliding skips wrapper generation and stays callable through `mcp-call`.
- **Bounded reads and unified transport precedence (`mcp-call` and `llm-query`).** Keep `broker_http_request()` strict so it still rejects passing both `socket_path` and `broker_url` together and preserves existing tests. Env-reading helpers (`_broker_request()`, `mcp-call`, `llm-query`, and `provrun_tools.py`) check `PROVRUN_BROKER_URL` first, fall back to `PROVRUN_BROKER_SOCKET`, and read the token on demand from `PROVRUN_BROKER_TOKEN_FILE`. Both CLI helpers enforce a bounded response read cap from `PROVRUN_BROKER_MAX_RESPONSE_BYTES` (default `4_194_304` bytes, or higher when an analytical `mcp.yaml` raises `max_response_bytes`). `mcp-call --save` applies the same `O_DIRECTORY | O_NOFOLLOW` and `O_CREAT | O_EXCL | O_NOFOLLOW` guards as `provrun_tools.py`. `llm-query` defaults its HTTP timeout to `300.0`s (matching `DEFAULT_LLM_REQUEST_TIMEOUT` for reasoning models) and accepts `--model`, `--system`, `--max-tokens`, `--temperature`, `--json-schema`, and prompt text through stdin or `--prompt`.
- **Python SDK (`/tools/py/provrun_tools.py`).** Uses only the Python standard library and connects over `PROVRUN_BROKER_URL` or `PROVRUN_BROKER_SOCKET`. It resolves scratch, output, and tools roots from `PROVRUN_SCRATCH_DIR`, `PROVRUN_OUTPUT_DIR`, and `PROVRUN_TOOLS_DIR` (falling back to `/scratch`, `/output`, and `/tools` so Linux `bwrap`, Docker, and macOS `sandbox-exec` work identically):
  - `mcp.list_tools(server=None)` and `mcp.search_tools(query, server=None)` read `<tools_dir>/index.json` locally.
  - `mcp.call(server, tool, arguments=None, *, save_to=None, auto_spill_bytes=None)` and `mcp["server"]["tool"](**kwargs)` are the canonical call forms (supporting `-` and `.` in server names such as `provcat-ro`). Attribute sugar (`mcp.sql.query(...)`) is exposed only when server and tool names are valid, non-colliding Python identifiers.
  - **Safe `save_to` and `auto_spill_bytes`.** Relative `save_to` paths resolve against `<scratch_dir>`. The helper validates parent directories with `O_DIRECTORY | O_NOFOLLOW` strictly inside `<scratch_dir>` or `<output_dir>` and rejects `..` and symlinks. It writes the payload with `O_CREAT | O_EXCL | O_NOFOLLOW` regular-file semantics. Host `Outputter.collect()` remains the authoritative trust boundary for `/output`. When `save_to` is `None` and the response exceeds `auto_spill_bytes`, the helper creates `<scratch_dir>/results` safely (`O_DIRECTORY | O_NOFOLLOW`), writes `<scratch_dir>/results/<call_id>.json` with `O_CREAT | O_EXCL | O_NOFOLLOW`, and returns `ScratchHandle(path, bytes, sha256, preview)`.
  - `llm.query(prompt, *, model=None, system=None, max_tokens=None, temperature=None, json_schema=None)` and `llm.query_batch(items, *, max_concurrency=4)` call `/llm/complete` (host `BrokerGateway` enforces the real concurrency ceiling regardless of client `max_concurrency`).
  - Reserved namespaces `human` and `agents` raise `NotImplementedError` naming Stage 2 (`human.ask`) and Stage 3 (`agents.spawn`).

## 5. Visible runtime and container tool inventory (PR 1.5A)

Auditors and developers need to see the exact tools and packages installed inside an isolated runtime or container alongside its SHA-256 digest. The new `packages/provrun/src/provrun/runtime_inventory.py` module attaches the human-readable `runtime_inventory.json` mapping as `payload=inventory_dict` on the `sandbox_started` event and records `runtime_inventory_sha256` on `sandbox_started.data`. The host attaches this inventory for every Docker and `code+pkg://` run, and for every Code Mode run once PR 1.5B lands.

To keep `sandbox_started` ordering consistent across every execution path, `runner.py` resolves every Docker image before calling `backend.run()`. Image resolution covers raw OCI refs, workflow images, and PR 1.5B's `code_runtime_image` through `ctx.broker.authorize_container_image()` and `ImageResolver.ensure_image()`. The runner builds the inventory payload upfront and passes it on `RunSpec` for `InProcessBackend._supervise()` to emit on `sandbox_started` (direct `run_container_worker()` calls outside `runner.py` emit it after resolution). Because the inventory passes through `EvidenceRecorder.emit("sandbox_started", data=..., payload=inventory_dict)`, both `FileStore` and `SqliteRunWriter` persist it in `provevi_payloads` or `evidence/payloads/<sha256>`. `RunContext._write_bundle()` uploads it, `provevi.verify_run()` re-hashes `sandbox_started.payload`, and PR 1.5C's `provui` viewer locates it directly from `sandbox_started`. When `needs_gateway` is `False` and no `/tools` tree is staged, `tools_manifest` is `null`.

**Cache separation and hardening.** Only immutable container inspection facts are cached on disk, under `<cache_root>/inventory/docker/<image_id_hex>.json`, where `<cache_root>` resolves from `provcat.cache.default_root()` (disjoint from `NodeBlobCache`'s `.provcat-node/` tree). The cache key uses the resolved immutable `image_id` validated strictly against `^sha256:[0-9a-f]{64}\Z`. Keying on `image_id` avoids multi-arch index digest collisions across architectures. Per-run fields (`image_uri`, `ImageManifest.lineage`, and `tools_manifest`) are never cached. The host merges them fresh on every run.

On a cache miss, the host runs one offline inspection command against the resolved immutable `image_id` (never a mutable tag):

```
docker run --rm --pull=never --network=none --read-only \
  --entrypoint /bin/sh --tmpfs /tmp:rw,noexec,nosuid,size=16m \
  --cap-drop=ALL --security-opt=no-new-privileges:true \
  --pids-limit=64 --memory=256m --user=<uid:gid> <image_id> -c '...'
```

The command enforces a 15-second timeout, a 2 MiB streaming stdout/stderr cap, and a non-root `--user=<uid:gid>` default (`ImageManifest.user` or host UID/GID). In `strict` mode, it rejects `0:0`. Cache reads and writes validate `O_NOFOLLOW` regular files and use atomic temp-file renames (`0o600`).

**Frozen JSON schema (`runtime_inventory.json`, `schema_version: 1`):**

```json
{
  "schema_version": 1,
  "runtime_kind": "docker | bwrap | sandbox_exec | none",
  "image": {
    "uri": "image://...",
    "digest": "sha256:... | null",
    "image_id": "sha256:... | null",
    "lineage": {
      "source_code": "code+pkg://... | null",
      "dockerfile": "Dockerfile | null",
      "lockfile_sha256": "sha256:... | null",
      "base_image": "image://... | null"
    }
  },
  "code_pkg": {
    "uri": "code+pkg://... | null",
    "sha256": "... | null",
    "lockfile": "uv.lock | package-lock.json | null"
  },
  "os": "linux",
  "arch": "x86_64",
  "interpreters": {"python3": "3.12.x", "bash": "5.2.x", "node": null},
  "packages": [{"ecosystem": "python", "name": "duckdb", "version": "1.x.x"}],
  "path_executables": ["bash", "jq", "python3"],
  "tools_manifest": {
    "sha256": "...",
    "servers": ["sql", "provcat-ro"],
    "wrappers": ["sql/query", "provcat-ro/read_file"]
  },
  "scanners": []
}
```

The `scanners` array remains empty in Stage 1.5 and receives Stage 4 Trivy, Grype, and SBOM records without a schema break.

## 6. Persistent `CodeSandboxSession` and `CodeModeToolset` (PR 1.5B)

### 6.1 Configuration, conflict rules, and `ProfilePolicy`

Five opt-in fields are added across `AgentSpec` (`spec.py`), `AgentManifest` (`models.py`), `SweepSetup` (`sweep.py`, including `allowed_keys` and `lint_sweep_spec()`), and `build_rerun_spec()`. They also wire into `executors.py` (including `DagRunExecutor`), `cli.py` (`_run_file_to_payload_dict()`, `need_run_sm`, `need_sweep_sm`, `j_is_offline_mock`), and `provui` confinement checks (`jobs_api.py`, `eval_api.py`, `worker.py`):

- `tool_mode: str = "direct"`: one of `"direct"`, `"code"`, or `"hybrid"`. Invalid values raise `RunSettingError` or `ValueError`.
- `code_runtime_image: str | None = None`: optional `image://` URI for Docker-backed Code Mode runs.
- `code_pkg_uri: str | None = None`: optional `code+pkg://` URI for `bwrap` or `sandbox-exec` Code Mode runs (must declare `runtime.local_uv` in `code.yaml` and satisfy `strict` `profile.allowed_runtimes`).
- `rlm_default_model: str | None = None`: optional default `model://` URI or pinned model ID for `/llm/complete` calls that omit `model`. If `rlm_default_model` starts with `model://`, it is included in `models.collect_model_credential_refs()`, auto-merged into `eff_llm_model_uris`, and authorized through `ResourceBroker` and `ProfilePolicy`. If it is a bare pinned model ID, it is validated against the run's pre-authorized `llm_model_manifests` (never passed as a URI into `eff_llm_model_uris`).
- `direct_mcp_tools: list[str] = []`: optional list of `"<server>/<tool>"` or canonical `"mcp://.../<tool>"` entries exposed as direct native tools alongside `CodeModeToolset` when `tool_mode == "hybrid"`. Entries are rejected when `tool_mode != "hybrid"`, and ambiguous short server names across environments raise `RunSettingError`.

**Conflict, authorization, and confinement rules:**

- Setting `tool_mode in ("code", "hybrid")` on `LiteLLMBackend` or `WorkflowBackend` raises `RunSettingError`. Code Mode runs on `PydanticAIBackend`, while polyglot `code+pkg://` workers already execute inside sandboxes and call `/tools` directly.
- Setting `code_runtime_image` or `code_pkg_uri` when `tool_mode == "direct"` raises `RunSettingError`. The runner also raises `RunSettingError` when a config sets both `code_runtime_image` and `code_pkg_uri`, sets `code_pkg_uri` alongside `settings["code_pkg"]`, or sets `code_pkg_uri` while `agent.model` is a `code+pkg://` URI.
- In `tool_mode == "code"`, in-process `agent.tools` raise `RunSettingError`. Use `tool_mode == "hybrid"` to combine `CodeModeToolset` with direct Python tools or `direct_mcp_tools`.
- When `tool_mode in ("code", "hybrid")` and neither `code_runtime_image` nor `code_pkg_uri` is set, the run uses `bwrap` (Linux) or `sandbox-exec` (macOS) with the host's pinned Python environment (recording its `importlib.metadata` freeze in `runtime_inventory.json`). If neither `bwrap` nor `sandbox-exec` nor Docker is available, the run fails closed with `RunSettingError`.
- `code_runtime_image` passes the full `image://` security pipeline. That covers `default_allow`/`upgraded_allow`, `_decide_early_uri(..., "image")`, `ProfilePolicy.check_uri_scheme("image")` and `check_image()`, `ctx.broker.authorize_container_image()`, `ImageResolver.ensure_image()`, and `strict`-mode digest pinning plus non-root `user` validation. It also records `run_created` `image_uri` and `image_digest` so `runs_of_image()` finds Docker Code Mode runs. `runner.py` relaxes its `resolved_image` single-container-only guard when `agent.code_runtime_image` is set, and passes the verified `resolved_image` into `CodeSandboxSession`.
- `provui/jobs_api.py`, `provui/eval_api.py`, and `executors.py` reject `mock_response` when `tool_mode != "direct"` or `rlm_default_model` is set. `jobs_api.py`, `eval_api.py`, and `worker.py` (`_expand_agent_manifest_uris` with `has_*_override` flags, `_expand_code_pkg_uris` on `code_pkg_uri`, `image.yaml` and `model.yaml` expansion, `_assert_run_file_confined`, `_assert_sweep_confined`) enforce broker `catalog.read` and confinement checks for all new URI fields.
- `runner.py` updates `preflight_isolated_run()` (including `check_uri_scheme("model")` on `rlm_default_model` when it starts with `model://`), `preflight_isolated_sweep()`, `all_q_mock`, `_agent_uses_offline_mock()`, `default_allow` / `upgraded_allow` / `use_resource_broker`, and `eff_llm_model_uris`. It also updates `needs_gateway` to start `BrokerGateway` with `enforce_rlm_caps_on_passthrough=True` whenever `tool_mode in ("code", "hybrid")`, and to start `BrokerGateway` whenever `rlm_default_model` is set. When `profile is None`, `tool_mode in ("code", "hybrid")` fails closed in both `strict` and `lenient` modes.

**`ProfilePolicy` Code Mode limits (wired in PR 1.5B under `execution:` in `packages/provevi/src/provevi/profiles.py`):**

| YAML path under `execution:` | `ProfilePolicy` attribute | Default | Monotonic rule across profiles |
|---|---|---|---|
| `execution.allow_code_mode` | `allow_code_mode` | `False` | Added to `bool_rules` (`looser_val=True`), `optin_bool_path`, and both omitted-key `strict` guards in `_deep_merge_section()` and `resolve_profile()` |
| `execution.code_mode_max_turns` | `code_mode_max_turns` | `16` | `cap_paths` and `default_cap_rules`: child may only lower (`<=` parent or default `16` in `strict` mode) |
| `execution.code_mode_turn_timeout_s` | `code_mode_turn_timeout_s` | `60.0` | `cap_paths` and `default_cap_rules`: child may only lower (`<=` parent or default `60.0` in `strict` mode) |
| `execution.code_mode_inline_stdout_bytes` | `code_mode_inline_stdout_bytes` | `4096` | `cap_paths` and `default_cap_rules`: child may only lower (`<=` parent or default `4096` in `strict` mode) |
| `execution.code_mode_max_turn_output_bytes` | `code_mode_max_turn_output_bytes` | `16777216` | `cap_paths` and `default_cap_rules`: child may only lower (`<=` parent or default `16777216` in `strict` mode) |

`compile_profile_policy()` rejects `bool`, `NaN`, `Inf`, explicit `null` (including on `execution.allow_code_mode`), and non-positive numbers on all Code Mode caps. Preflight and runtime checks bind `code_pkg_uri` to `ProfilePolicy.check_uri_scheme("code+pkg")` and `ProfilePolicy.check_code_pkg()`.

### 6.2 `CodeRunner` protocol and `CodeSandboxSession` lifecycle

The new `packages/provrun/src/provrun/code_sandbox.py` module defines a narrow `CodeRunner` protocol (`start()`, `execute(turn_id, code, lang, timeout_s) -> CodeTurnResult`, `close()`) implemented by `CodeSandboxSession`. `execute()` is serialized behind an `asyncio.Lock` so concurrent model tool calls never race on `/scratch`, `/workspace`, or host turn tracking. `InProcessBackend._supervise()` applies its 2-second grace margin for Code Mode runs as well as `code_manifest` runs.

- **Docker mode.** `start()` creates one `--internal` bridge network, starts the Stage 1 proxy sidecar (`broker:8080`), and starts one hardened container with labels `DOCKER_LABEL_MANAGED`, `DOCKER_LABEL_EXECUTION_ID`, `DOCKER_LABEL_RUN_ID`, and `DOCKER_LABEL_ROLE=DOCKER_ROLE_WORKER` so `LocalDockerOrchestrator.reconcile()` and `cancel()` track and clean it up. The container runs with `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--pids-limit`, `--memory`, `--user=<uid:gid>`, `--tmpfs /tmp:rw,noexec,nosuid,size=64m`, and `--tmpfs /run/mahacata:rw,noexec,nosuid,size=4m`. It mounts `:ro /input /paged /skills /context/packs /tools /run/mahacata/broker.token /run/provrun-turns` and `:rw /scratch /workspace /output` (making `events_file` optional on `build_docker_run_command()` or using a dedicated persistent-session builder so no unused writable `events.ndjson` is mounted, and applying `docker_orchestrator.py`'s `uid_differs` chmod and restore logic). The pre-mounted `/run/provrun-turns` directory uses mode `0o555` inside a `0o700` host parent directory when `uid_differs`, and `start()` pre-creates `<scratch_dir>/turns/`. PID 1 runs `/tools/bin/provrun-pid1-wait` (single Python process with `SIGTERM`/`SIGINT` clean exit and `SIGCHLD` `os.waitpid(-1, os.WNOHANG)` zombie reaping) with zero broker tokens in `Config.Env` (so `/proc/1/environ` contains no secrets).
- **Per-turn `docker exec` and out-of-band PID sweep.** Before each turn, the host writes the script into `/run/provrun-turns/<turn_id>.{py,sh}` (`os.fchmod(fd, 0o444)` when `uid_differs`, `0o400` otherwise). `execute()` runs `docker exec` with non-secret env vars (`PROVRUN_BROKER_URL=http://broker:8080`, `PROVRUN_BROKER_TOKEN_FILE=/run/mahacata/broker.token`, `PROVRUN_EXECUTION_ID`, `PROVRUN_TOOLS_DIR=/tools`, `PROVRUN_TOOLS_BIN_DIR=/tools/bin`, `PROVRUN_SCRATCH_DIR=/scratch`, `PROVRUN_OUTPUT_DIR=/output`, `PROVRUN_INPUT_DIR=/input`, `PYTHONPATH=/tools/py`, `PATH=/tools/bin:...`) to invoke `/tools/bin/provrun-turn-exec --timeout <timeout_s> -- <interpreter> /run/provrun-turns/<turn_id>.{py,sh}`. `provrun-turn-exec` places the turn in its own process group (`os.setsid`) and sends `SIGTERM` then `SIGKILL` to `-pgid` on exit or timeout. After `docker exec` returns, the host runs out-of-band `docker top <container> -o pid` expecting strictly 1 PID row after the `PID` header. On any timeout, abnormal exit, or extra PID row (catching `os.setsid()` escapes), `CodeSandboxSession` removes the container before returning. It starts a fresh container with a bumped generation suffix (`-g<n>`) on the same `--internal` network, proxy sidecar, and host `/scratch` and `/workspace` mounts. `close()` tears down container, sidecar, and internal network in `finally`.
- **`bwrap` and `sandbox-exec` mode.** `start()` stages `:ro /input /paged /skills /context/packs /tools /run/provrun-turns` and `:rw /scratch /workspace /output` and keeps host `BrokerGateway` (plus Seatbelt loopback relay on macOS) alive for the run. On macOS `sandbox-exec`, turn scripts stage into a host temp directory granted a Seatbelt `(subpath ...)` read rule. Each `execute()` call spawns a fresh sandboxed subprocess (~10 ms on Linux `bwrap`) that reads the host-owned read-only turn script file through `/tools/bin/provrun-turn-exec`, so child commands cannot consume `bash` stdin. Linux `bwrap` runs with `--unshare-pid`, which tears down every descendant at exit. On macOS, `sandbox-exec` lacks a PID namespace, so the host kills the subprocess process group directly (with residual `os.setsid()` escape noted as a macOS Seatbelt limitation), and `code+pkg://` `uv` environments run Python turns with the cached `uv` virtualenv (`ensure_uv_venv()`).
- **Tamper-isolated hashing and safe `/scratch/turns/`.** Before execution, the host hashes the script bytes (`script_sha256`). During execution, the host streams stdout and stderr pipes in bounded chunks up to `code_mode_max_turn_output_bytes` (draining or closing pipes past the cap to prevent subprocess pipe deadlocks and host RAM OOM) and hashes the captured bytes. It writes `<scratch_dir>/turns/<turn_id>_stdout.txt` and `<turn_id>_stderr.txt` by opening `<scratch_dir>` and `turns/` with `O_DIRECTORY | O_NOFOLLOW` and creating files with `O_CREAT | O_EXCL | O_NOFOLLOW`, followed by `os.fchmod(fd, 0o444)` when Docker `uid_differs` (`0o600` otherwise, unaffected by host `umask`, with `S_ISREG` and `st_nlink == 1` verified). If a sandbox process pre-created a symlink or FIFO at the target path, the host refuses to write through it, logs a warning, and still preserves the hashed output in `provevi`.
- **`/output/response.txt` symlink hardening.** Because Code Mode turns have `:rw` access to `/output`, PR 1.5B replaces `backends/pydantic_ai.py`'s `if not response.exists(): response.write_text(output)` with `os.lstat` (rejecting symlinks, non-regular files, and `st_nlink != 1`) plus `outputs.write_regular_file_nofollow()` (`O_CREAT | O_EXCL | O_NOFOLLOW`). A dangling symlink at `/output/response.txt` therefore cannot cause an arbitrary host file write.
- **Inline cap and file links.** When combined stdout and stderr is at most `code_mode_inline_stdout_bytes` (default 4,096 bytes), `run_code` returns the output inline. Above that cap, `run_code` returns a bounded head and tail preview, total byte and line counts, the exit code, and the `<scratch_dir>/turns/<turn_id>_stdout.txt` and `stderr` paths. The model can inspect slices on the next turn without filling its context window.
- **State across turns.** Fresh subprocesses per turn with persistent `/scratch`, `/workspace`, and `/output` files stay crash-safe, polyglot, and Stage 2 compatible. Persistent in-memory Python REPLs stay out of scope for Stage 1.5 and can later implement `CodeRunner` if RLM workloads need them.

### 6.3 `CodeModeToolset` on `PydanticAIBackend`

`packages/provrun/src/provrun/backends/pydantic_ai.py` wires `tool_mode` as follows:

- **`tool_mode == "direct"` (default).** Unchanged `broker_gateway_toolset()` and existing tool behavior.
- **`tool_mode == "code"`.** Does **not** attach host-side in-process `FileSystemToolset` (all file reads and writes happen inside the zero-credential sandbox). Attaches `CodeModeToolset(sandbox_session, tool_index, policy)` exposing two tools:
  - `search_tools(query: str = "", server: str | None = None)`: searches the policy-filtered tool index and returns matching signatures and JSON schemas on demand.
  - `run_code(code: str, lang: str = "python")`: validates `lang` in `{"python", "bash"}`, enforces `code_mode_max_turns`, and runs inside `CodeSandboxSession`'s serialized lock while setting host `active_code_turn_id` on `BrokerGatewaySession`. It emits one `code_executed` event directly through `ctx.recorder.emit("code_executed", ...)` (not `step()`, so script errors record `code_executed` rather than `step_failed`) and returns bounded output plus `<scratch_dir>/turns/` paths.
  - System instructions include a concise capability summary (authorized MCP server names, `llm.query()` availability, and sandbox directory paths) instead of full tool schemas.
  - `CodeModeToolset`'s `run_code` tool sets a sentinel (matching `_BrokerGatewayToolsetTool`) so `evidence_capability.wrap_tool_execute()` suppresses duplicate `tool_called` events and makes `code_executed` the single authoritative turn event.
- **`tool_mode == "hybrid"`.** Also omits host-side in-process `FileSystemToolset` (leaving `RunDeps(sandbox, ctx)` intact for declared `agent.tools`), and attaches `CodeModeToolset` plus explicitly listed `direct_mcp_tools` (failing closed on unknown or unauthorized entries) and declared `agent.tools`. Host-side `direct_mcp_tools` execute strictly through in-process `BrokerGateway.call_tool(session, ..., stamp_code_turn=False)` (adding `stamp_code_turn: bool = True` on `BrokerGateway.call_tool()`) or a separate host-only bearer token never mounted into the sandbox. Direct calls therefore cannot collide with or spoof `active_code_turn_id`.

Polyglot agents running directly inside `code+pkg://` or `image://` containers (for example TypeScript, Go, or Rust workers) use the same `/tools` tree and `BrokerGateway` routes without depending on `PydanticAIBackend`.

## 7. Evidence schema and Stage 2 and Stage 3 forward compatibility

PR 1.5B registers `"code_executed"` across all evidence and telemetry touchpoints:

- `packages/provrun/src/provrun/evidence.py`: add `"code_executed"` to `EVENT_TYPES`.
- `packages/provrun/src/provrun/otel.py`: map `"code_executed"` to `"execute_code"` in `_OPERATION`.
- `packages/provevi/src/provevi/_cli_ops.py` and `packages/provevi/src/provevi/mlflow_copy.py`: register `"code_executed"` (`"execute_code"` span operation).
- `packages/provevi/src/provevi/live.py`: add explicit `_shown_data()` rules matching `live.py` and `telemetry.py` redaction invariants:
  - Add `"code_turn_id"` to `_NAME_KEYS` so `tool_called` and `model_called` correlate to turns at `names` and `usage`.
  - Expose `runtime_inventory_sha256` on `sandbox_started` at `usage` (validated with `_SHA256.fullmatch()`).
  - **`code_executed` at `names`.** Add an explicit allowlist permitting `turn_index` and `exit_code` (`isinstance(v, int) and not isinstance(v, bool)`, allowing negative signal exit codes such as `-9`), `code_turn_id` (str), `lang` (str), and `timed_out` (bool) without `_NAME_KEYS` dropping ints or bools.
  - **`code_executed` at `usage`.** Add `duration_ms`, `stdout_bytes`, `stderr_bytes`, explicit bool `truncated_inline`, and explicit SHA-256 hex digest keys (`script_sha256`, `stdout_sha256`, `stderr_sha256`, each checked with `_SHA256.fullmatch()` and kept out of `names`). Leading-slash filesystem paths never appear at `usage`.
  - **`code_executed` at `bodies`.** Add `<scratch_dir>/turns/...` paths and the single `event.payload` JSON envelope (`{"script": ..., "stdout": ..., "stderr": ...}`), stored in `provevi_payloads` or `evidence/payloads/<sha256>` and hash-verified by `provevi.verify_run()`.

**Host-authoritative `code_turn_id` correlation.** `CodeSandboxSession.execute()` runs under its serialization lock and sets `active_code_turn_id` (`turn_1`, `turn_2`, and so on) directly on host `BrokerGatewaySession` inside `try ... finally: session.set_active_code_turn(None)`. Host `BrokerGateway` reads `active_code_turn_id` under its session `threading.Lock` at request entry, before upstream I/O. It stamps `code_turn_id` purely from trusted host state onto every sandbox-originated `observed` `tool_called` and `model_called` event. Client-supplied headers are never trusted for `observed` turn attribution.

Two seams keep Stage 2 and Stage 3 additive:

- **Stage 2 durability and HITL.** Fresh subprocesses, persistent `/scratch` files, and host-stamped `code_turn_id` events fit Stage 2's `provrun_checkpoints`, `provrun_effects`, and `202 waiting_human` pauses without OS heap serialization. `/tools/py/provrun_tools.py` reserves `human.ask()`.
- **Stage 3 child agents.** `/tools/py/provrun_tools.py` and `/tools/bin/` reserve `agents.spawn()` so Stage 3's `provrun.spawn_run`, `provrun.await_runs`, `provrun.cancel_run`, and `provrun.get_run_output` share the same `BrokerGateway` bus as `mcp` and `llm.query()`.

## 8. Delivery plan and verification criteria

The implementation delivers across three independent pull requests:

1. **PR 1.5A (Broker proxy registry, `/llm/complete`, RLM `ProfilePolicy` caps, `/tools` bus, `runtime_inventory.json`, and docs).**
   - Scope: `mcp_gateway.py`, `models.py`, `profiles.py` (five `rlm_*` fields + `default_cap_rules`), `spec.py` (`tools_dir`), `mcp_cli.py` (`stage_tools_root`, `provrun-pid1-wait`, `provrun-turn-exec`, `llm-query`, bounded reads), `stagers.py`, `sandbox_uv.py`, `docker_orchestrator.py`, `backends/__init__.py`, `runner.py`, new `runtime_inventory.py`, and docs updates (`docs/provrun.md`, `docs/reference.md`, `docs/api/index.md`). Zero dependency on PR 1.5B fields (`tool_mode`, `code_executed`).
   - Verification: Unit tests for per-instance host-only provider route registration, built-in and `"complete"` reservation, Gemini path-model binding, `?alt=sse` restriction, and `"google"` plus OpenAI reasoning-token usage and cost accounting. Test pinned-IP SSRF and no-redirect checks across all three `/llm/complete` adapters, outbound output-cap injection, and atomic RLM concurrency and spend or token reservation (including fail-closed unpriced models and disjoint `rlm_allowed_models` intersections). Also test `/tools` staging (`O_NOFOLLOW`, `find_twins` 128-char collision checks, `mcp-call --save`, `llm-query`, `provrun_tools.py` auto-spill, macOS `PROVRUN_*_DIR`), `sandbox_started.payload` `runtime_inventory.json` on `FileStore` and `SqliteStore`, and `smalldocs render --strict` plus `smalldocs check`.
2. **PR 1.5B (`CodeSandboxSession`, `CodeModeToolset`, `code_executed` evidence, examples, and docs).**
   - Scope: new `code_sandbox.py` (`CodeRunner` and `CodeSandboxSession`), `backends/pydantic_ai.py` (`CodeModeToolset`, sentinel dedup, no host `FileSystemToolset` in `code` mode), `spec.py`, `models.py`, `sweep.py`, `executors.py`, `cli.py`, and `runner.py`. Also `profiles.py` (`allow_code_mode` + `code_mode_*` in `bool_rules`, `optin_bool_path`, `cap_paths`, `default_cap_rules`, and `strict` omitted-key guards), `evidence.py`, `otel.py`, `provevi/_cli_ops.py`, `provevi/mlflow_copy.py`, `provevi/live.py`, and `provui` confinement checks (`jobs_api.py`, `eval_api.py`, `worker.py`).
   - Examples and docs: Runnable two-SQL-query Code Mode composition example (filtering thousands of rows in sandbox Python under `max_response_bytes` while returning a 10-line summary to the LLM) and an RLM `llm.query()` map-reduce example over large `/input` documents. Each example ships with an explicit `profile.yaml` setting `execution.allow_code_mode: true`. Update `docs/provrun.md`, `docs/provrun-features.md`, `docs/reference.md`, and `docs/api/index.md` with `smalldocs render --strict` and `smalldocs check` passing.
   - Verification: End-to-end tests on `bwrap` (and Docker when available) checking zero credentials in `Config.Env` and `/proc/1/environ`, zero direct internet egress, `provrun-pid1-wait` clean `SIGTERM` stop, and host `docker top` `setsid`-escape detection and container recycle. Test `O_NOFOLLOW` protection on `/output/response.txt` against dangling symlinks, plus `O_NOFOLLOW` tamper resistance and `uid_differs` readability on `/scratch/turns/`. Also verify `profile=None` fail-closed rejection, serialized `run_code` plus `hybrid` `direct_mcp_tools` turn attribution isolation, inline output truncation with file links, `shown_at()` visibility tiers, and `verify_run()` bundle verification on `FileStore` and `SqliteStore`.
3. **PR 1.5C (`provui` follow-up).**
   - Scope: `provui` Evidence API and React Evidence tab displaying `runtime_inventory.json` (from `sandbox_started.payload`) plus expandable `code_executed` turns linked to their `observed` MCP and LLM calls.
   - Verification: Backend API tests, frontend build and tests, and a browser spot check of a recorded Code Mode run in `provui`.
