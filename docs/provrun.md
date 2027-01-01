# provrun

provrun runs agents and model calls on data that provcat resolves, and records the evidence of each run. provrun is the caller of record, which is the process that owns a run and records its evidence. It makes the run ID, asks the broker for each input, makes read-only snapshots of the inputs through provcat and runs the agent. Then it writes the evidence and the outputs as one bundle.

[provrun-plan.md](provrun-plan.md) has the design and the reasons for it. [What provrun does](provrun-features.md) shows each feature with real output, and [the tour](provrun-tour.md) runs the same commands from a script, `tours/provrun/run.sh`.

## Terms

| Term | Meaning |
|---|---|
| run | One execution of one agent or one model call, with one run ID. |
| agent spec | The portable description of an agent: model, instructions, prompt, inputs and tools. |
| broker | The part that decides whether a run may use a URI, tool or model. provrun provides `StubBroker` and profile-aware `ResourceBroker`. |
| grant | The answer of the broker to one request. |
| snapshot | A read-only copy of one pinned version of a file or a folder, in a folder named by its SHA-256. |
| stager | The part that makes staged input and skill snapshots visible read-only to the agent (`LocalBindStager`). |
| backend | The part that runs an agent spec, for example a LiteLLM call, a PydanticAI agent or a deterministic `WorkflowBackend`. |
| evidence event | One line in the evidence of a run, for example `model_called`. |
| bundle | The evidence and the outputs of a run. |

## Run an example

The examples `file-run.yaml` and `lakefs-run.yaml` use the LiteLLM setting `mock_response`, so they call no model and need no key.

1. Make the input file.

   ```
   mkdir -p /tmp/provrun-example && echo "Revenue in 2025 was 42 million." > /tmp/provrun-example/report.txt
   ```

2. Run the example.

   ```
   uv run provr run packages/provrun/examples/file-run.yaml
   ```

   The command prints the run ID, the status and the run folder as JSON.

3. Show the events, and check them.

   ```
   uv run provr show <run ID>
   uv run provr verify <run ID>
   ```

`packages/provrun/examples/lakefs-run.yaml` reads `lakefs://quickstart/main/README.md`. It needs the local lakeFS that [setup.md](setup.md) describes, and the example provcat configuration:

```
uv run provr run packages/provrun/examples/lakefs-run.yaml --config packages/provcat/config/provcat.example.yaml
```

Two examples call a real model, `claude-haiku-5-5`. They read the same input file as `file-run.yaml`, so make it first, as in step 1. They need `ANTHROPIC_API_KEY` in the environment.

- `packages/provrun/examples/claude-run.yaml` makes one LiteLLM call.
- `packages/provrun/examples/claude-agent.yaml` runs a PydanticAI agent. The agent searches the input with `grep_file` and records its source with `add_note`. The instructions ask it to write `/output/answer.txt`. The final answer is always in `/output/response.txt` as well.

```
uv run provr run packages/provrun/examples/claude-agent.yaml
```

`grep_file` needs ripgrep, the `rg` command. Without it, the tool tells the agent that ripgrep is not installed.

To call another model, change `model` in the run file, and set the key of its provider, for example `OPENAI_API_KEY`. The evidence holds the prompts and the responses, but not the key. An agent spec refuses a setting that can carry a key, such as `api_key` or `extra_headers`, because the spec goes into the evidence.

## The command `provr`

| Command | What it does |
|---|---|
| `provr run RUNFILE` | Runs the agent in a run file through `LocalProcessOrchestrator`, or validates and prints resolved pins with `--dry-run`, as JSON. |
| `provr sweep SWEEPFILE` | Runs a cartesian setups, models and `depends_on` question DAG sweep through `LocalProcessOrchestrator`, reusing matching completed runs in SQLite by default. |
| `provr executions list\|show\|cancel\|reconcile` | Lists, inspects, cancels or reconciles execution handles persisted in sibling `executions.db`. |
| `provr waits list\|show\|answer` | Lists, inspects or resolves human-in-the-loop (HITL) waits locally against `executions.db` or remotely against a `provui` server (`--server`, `--token`). |
| `provr steer EXEC_ID [MESSAGE]` | Lists (`--list`) or enqueues durable steering messages for a non-terminal execution (`--idempotency-key`, `--server`, `--token`). |
| `provr attach EXEC_ID` | Tails semantic execution events and live wait notices (`wait_opened`, `wait_resolved`, `wait_expired`) and exits 0 when parked or finished. |
| `provr lint SWEEPFILE` | Validates a sweep file's YAML syntax, question DAG and optional catalog references without calling any model (`--config`, `--tenant`, `--json`). |
| `provr dag SWEEPFILE` | Renders a sweep file's question dependency graph as Mermaid (default), numbered text or JSON (`--format mermaid\|text\|json`). |
| `provr rerun-spec RUN_ID` | Reconstructs a validated runnable `run.yaml` (or JSON with `--json`) from a recorded leaf run's `run_created` event and staged inputs. |
| `provr model list\|show\|write` | Lists, inspects, validates and commits cataloged `model://` manifests (`--config`, `--tenant`, `--file`, `-m`, `--provider`, `--pinned-model-id`, `--backend`, `--endpoint-kind`, `--base-url`, `--credential-ref`, `--allowed-env`, `--json`). |
| `provr agent list\|show\|write` | Lists, inspects, validates and commits cataloged `agent://` manifests (`--config`, `--tenant`, `--file`, `-m`, `--model`, `--system-prompt`, `--skill`, `--tool`, `--json`). |
| `provr images list\|show\|register\|import\|refresh\|uri` | Lists, inspects, registers (`--from-registry` or `--from-local`), imports (`ext/...`), refreshes and canonicalizes cataloged `image://` container manifests. See [Cataloged container images](images.md). |
| `provr judge [RUN ...]` | Scores completed runs with `code`, `rubric`, `reference`, `agentic` or `elo` judges and writes assessments or Elo votes to SQLite. |
| `provr show RUN` | Prints the events of a run, one line for each, as `prove show` does. |
| `provr verify RUN` | Checks the evidence, the outputs, the committed bundle and the experiment of a run. It calls the same code as `prove verify`. |

These options go before the command name (and `run`, `sweep`, `rerun-spec` and `judge` also accept them after the subcommand):

| Option | Meaning |
|---|---|
| `--runs FOLDER` | The runs root. The default is `PROVRUN_RUNS`, or else `$XDG_DATA_HOME/provrun/runs`, or else `~/.local/share/provrun/runs`. |
| `--store URI` | The evidence store, `file` or `sqlite:///path`. Resolution order is `--store`, the run or sweep file's `store` (for `run` and `sweep`), and then `PROVEVI_STORE`. Without any of these, provrun uses the `file` store. |

`provr run` also takes these options, after the run file:

| Option | Meaning |
|---|---|
| `--config SOURCE` | The provcat configuration, a YAML file or `etcd://host:port/prefix`. The default is provcat's, which [the reference](reference.md#configuration) gives. |
| `--tenant NAME` | The provcat tenant. |
| `--mode strict` or `--mode lenient` | The evidence mode. The default is `lenient` in `dev` and `strict` in every other environment. [What the evidence holds](#what-the-evidence-holds) says what each mode does. |
| `--bundle-scheme SCHEME` | The provcat scheme that holds run bundles, such as `run`. It takes the place of the run file's `bundle_scheme`. [The bundle](#the-bundle) says more. |
| `--policy FILE` | The operator's telemetry policy file. The default is the file that `PROVRUN_TELEMETRY_POLICY` names, or else a policy that approves nothing. |
| `--project URI` | The cataloged project URI (`project://org/domain/env/name`) this run belongs to. |
| `--app URI` | A 5-segment user-facing app URI (`app://org/domain/env/proj/app_name`). When `--project` is omitted, provrun derives the parent `project://org/domain/env/proj`, reads the app from provcat configuration when registered, validates both in the catalog and records them. |
| `--profile-pin URI` | A resolved governance profile URI (`profile://org/domain/env/name?at=commit:...`) recorded on the run. |
| `--parent-run RUN_ID` | The run that started this one. It must be in the same evidence store, and `run_created` records it. |
| `--mock-response TEXT` | Injects `mock_response` into the agent's `settings` for offline deterministic runs without editing the run file. |
| `--dry-run` | Validates the run file, backend, model, `prompt://` assets, inputs, skills, project, app, experiment, profile pins, `--surface`, `--external-facing`, runtime and MCP manifests through `preflight_isolated_run()` without running the model or making a run folder, and prints the resolved summary as JSON. |
| `--executions-db PATH` | Path to the sibling `executions.db` registry. Defaults to `PROVEVI_EXECUTIONS_DB`, alongside the SQLite evidence store, or under the runs root. |
| `--isolated` | Runs the execution in an isolated subprocess worker with an allowlisted environment that strips ambient credentials. |
| `--code-dir DIR` | Dev-only local directory override for a `code+pkg://` worker. Marks the run `code_dirty: true`, records `code_tree_sha256`, and fails in `strict` mode. |
| `--runtime NAME` | Selects the execution runtime: `bwrap`, `sandbox_exec`, `none`, `single_container`, or `docker` (alias for `single_container`). |
| `--container-image REF` | Overrides `runtime.container.image` in `code.yaml` with a cataloged `image://` URI or OCI reference on `single_container` runs. |
| `--surface NAME` | App access surface label checked against `surfaces.allowed_surface_types` on the governing profile, for example `cli`, `api` or `react_app`. |
| `--external-facing` | Marks the invocation as externally facing and checks `surfaces.external_facing_allowed` on the governing profile. |
| `--session-id ID` | Links the run to an interaction session identifier recorded in SQLite. |
| `--node-cache DIR` | Lock-free `NodeBlobCache` root directory used in place of the legacy catalog cache. |
| `--allow-loopback-mcp` | Permits `http://127.0.0.1` MCP upstreams inside `BrokerGateway` for local development or offline demos. |
| `--tools-dir DIR` | Folder of Python tool modules (each exporting `TOOLS`) loaded into `ToolRegistry` for `pydantic-ai` runs. |

`provr sweep` takes `--config`, `--tenant`, `--mode`, `--bundle-scheme`, `--policy`, `--project`, `--app`, `--profile-pin`, `--surface`, `--external-facing`, `--runtime`, `--code-dir`, `--session-id`, `--node-cache`, `--allow-loopback-mcp`, `--tools-dir DIR`, `--no-skip-existing`, `--max-parallel N`, `--executions-db PATH` and `--isolated` after the sweep file. Each setup in `sweep.yaml` (and each cataloged `agent.yaml` manifest) can also set `mcp_servers` and `provcat_ro_prefixes`, and a sweep setup can set `runtime`. When `--isolated` is set, `provr sweep` runs `preflight_isolated_sweep()` across every setup and materializes any `single_container` images on the host before leasing secrets or spawning a worker. `--max-parallel` bounds concurrent cells inside each topological wavefront (default `1`).

`--profile-pin`, `--surface` and `--session-id` are recorded on both the coordinator run and every cell run. A 5-segment `--app` URI auto-resolves its parent project the same way as `provr run`. The command prints the sweep summary JSON (`total_cells`, `completed`, `executed`, `skipped`, `failed`, `skipped_dependency`, `total_cost_usd`, `cells`) and exits 0 when every cell completes (or 1 if any cell fails or is skipped due to a failed dependency).

`provr executions list`, `show EXEC_ID`, `cancel EXEC_ID` and `reconcile` inspect and manage handles recorded in `executions.db`. Each subcommand accepts `--executions-db`, `--store`, `--runs` and `--json`. `list` also accepts `--status`, `--kind` and `--limit`. `reconcile` uses fenced compare-and-swap (CAS) leases to recover both orphaned local and Docker handles whose worker exited and unfinished recoveries from an earlier epoch. It reconciles `started` effects, writes recovery journal records, seals unsealed `provevi` runs, and marks each handle `cancelled` when `cancel_requested` is set or `failed` otherwise. It skips parked rows and `queued_for_dispatch` rows that are not mid-recovery, and fences unleased rows with `require_no_lease`.

`provr waits list`, `show WAIT_ID`, and `answer WAIT_ID` inspect and resolve HITL waits locally against `executions.db` or remotely against a `provui` server. All `waits`, `steer`, and `attach` commands share `--executions-db`, `--store`, `--runs`, `--server` (or `PROVUI_URL`), `--token` (or `PROVUI_TOKEN`), and `--json`. An explicit `--executions-db`, `--store`, or `--runs` selects local mode and overrides `PROVUI_URL`. If you pass `--server` with any explicit local flag, the command fails with exit 1.

`waits list` filters by `--status`, `--execution-id`, `--session-id`, `--kind`, `--required-role`, and `--limit` (default `100`). Text output across `waits`, `steer`, and `attach` converts CRLF to LF. It also strips ANSI CSI, OSC, DCS/SOS/PM/APC, lone or two-byte ESC, C0/C1 control characters (including carriage returns), and bidirectional override characters.

`waits answer` prompts field by field from `response_schema` and `ui_doc_ast`, or accepts `--approve`, `--reject`, `--cancel`, `--comment`, `--decision`, `--response-json`, `--response-file`, and `--no-resume`. In local mode, `--actor`, `--principal-id`, and repeatable `--role` values run `required_roles` checks and, except on `cancelled`, case-insensitive `forbid_self_approval` checks. `waits answer` then resolves the wait with compare-and-swap and resumes automatically, but skips resume for `--no-resume` or `cancelled`. When a wait is already settled or loses a concurrent race, `waits answer` prints the conflict receipt and exits 1.

`provr steer EXEC_ID [MESSAGE]` lists unconsumed steering rows (`--list`) or enqueues a durable steering message up to 16 KiB UTF-8 with optional `--idempotency-key` and local `--actor` and `--principal-id`. It exits 1 on empty, NUL, or invalid UTF-8 messages, on messages over 16 KiB, and on terminal executions. It replays a matching `--idempotency-key` with exit 0, and prints the conflict receipt with exit 1 on a key mismatch.

`provr attach EXEC_ID` tails semantic execution events and wait notices. It accepts `--after` (default `0`), `--level` (`names`, `usage`, or `bodies`, default `bodies`), `--once`, `--poll-interval` (default `0.2`s, local floor `0.02`s), and `--timeout`. In remote mode with `--once`, it passes `once=true` to both wait and execution SSE streams. It exits 0 on `done`, `paused`, `waiting_human`, `--once`, or `--timeout`. In text mode, if `waiting_human` has a `wait_id`, it prints a `provr waits answer WAIT_ID` hint.

`provr lint` checks YAML syntax and DAG acyclicity on disk, and checks catalog references when `--config` or `--tenant` is passed. It exits 0 when no errors are found and 1 otherwise. `provr rerun-spec` refuses `run_kind="dag"` coordinator runs and validates the emitted `run.yaml` through `RunFile.from_dict()`. In `dev`, reconstructed inputs keep their pinned URIs when recorded, while other environments keep logical URIs.

`provr judge` requires a SQLite store (from `--store` or `PROVEVI_STORE`) and at least one target `RUN` or `--experiment URI`. Pass `--kind` (`code`, `rubric`, `reference`, `agentic` or `elo`), or omit it to infer the kind from the evaluator flags. All non-`elo` kinds require `--metric NAME`, and all kinds accept `--rubric`, `--actor`, `--scale-min`, `--scale-max`, `--backend`, `--instructions`, `--mock-response`, `--config`, `--tenant`, `--mode`, `--bundle-scheme`, `--policy`, `--project`, `--app`, `--profile-pin`, `--surface`, `--external-facing`, `--runtime`, `--session-id`, `--node-cache`, `--allow-loopback-mcp` and `--executions-db`. Each judge pass is recorded as a `judge_pass` handle in `executions.db`.

- **`code`:** takes one of `--contains SUBSTRING`, `--regex PATTERN` or `--code-file PATH`. A `--code-file` Python file defines either `judge(...)` (receiving only the keyword parameters its signature accepts from response, question, file, context, reference_answer, trace, eval_criteria and config) or `evaluate(text, row)`. With `--code-file`, optional `--reference-text`, `--reference-uri` or `--answers-prefix` loads the reference answer.
- **`rubric`:** grades each run against `--rubric` using `--model`.
- **`reference`:** requires one of `--answers-prefix URI` (matching each run to its reference file by question ID, input filename stem or run ID), `--reference-uri URI` or `--reference-text TEXT`, with optional `--model` for LLM grading.
- **`agentic`:** requires `--model`, accepts `--tools` (repeatable or comma-separated; defaults `--backend` to `pydantic-ai` when tools are set) and stages the candidate's `pinned_bundle` at `/input/candidate` unless `--no-stage-bundle` is given.
- **`elo`:** runs blind pairwise matches under `--question` (falling back to `--metric`) using `--model`, a `--code-file` defining `compare(a, b, row_a, row_b)` or `comparator`, or a deterministic length tie-breaker when neither is set. It prints JSON with `kind`, `question`, `count`, `votes` and `ratings`.

`provr verify` takes `--config`, `--tenant`, `--bundle URI`, `--require-bundle` and `--node-cache DIR` after the run, as `prove verify` does. [provevi's page](provevi.md#the-command-prove) says what each one does.

`RUN` is a run ID under the runs root, or the path of a run folder.

| Exit code | Meaning |
|---|---|
| 0 | The run completed, or the events were printed, or the run verifies. |
| 1 | The run failed, or it does not verify. Also a run file, a run ID, a store or a configuration that provrun, provevi or provcat refuses. |
| 2 | A run could not seal its evidence. Also a strict run that lost an event or could not write its bundle, and a `show` that cannot read the events. Also a command line that argparse rejects. |

## Code packages, workflows, structured outputs and sessions

Custom workflows and coded agents ship as cataloged `code+pkg://org/domain/env/name` packages instead of host Python entry points. Each package folder commits a `code.yaml` manifest (`api_version: provrun.code/v1`) that pins a source commit, lockfile digest, and runtime (`local_uv` for local `bwrap` / `sandbox-exec` isolation or `container` for OCI images).

When `agent.model` or `agent.settings["code_pkg"]` names a `code+pkg://` URI, `WorkflowBackend` (`backend: workflow`) runs the worker over the language-agnostic `provrun-worker-v1` contract:

- `ensure_uv_venv()` caches dependencies per `<python_abi>-<lockfile_sha256>` with `uv sync --frozen --no-install-project` so two commits sharing one lockfile never collide. `build_bwrap_command()` sets `PYTHONPATH=/code/src:/code` when `code_dir/src` exists, or `PYTHONPATH=/code` otherwise. `build_sandbox_exec_command()` sets the matching host paths, `PYTHONPATH=<code_dir>/src:<code_dir>` or `PYTHONPATH=<code_dir>`.
- On Linux, `probe_bwrap()` checks unprivileged namespaces before `bwrap` mounts `/code`, `/input`, `/paged`, `/skills`, `/context/packs`, and `/tools/bin` read-only, mounts `/workspace`, `/output`, and `/scratch` read-write, and runs with `--unshare-user --unshare-net --unshare-pid --die-with-parent --clearenv`. When `BrokerGateway` is active (`broker_socket_path` set), `run_sandboxed_worker()` wraps the entrypoint with `/tools/bin/provrun-relay-exec`. That stdlib wrapper runs a loopback TCP-to-Unix relay (`127.0.0.1:<port>`) inside the isolated namespace, reads the `0o400` token from `/run/mahacata/broker.token`, and exports `PROVRUN_BROKER_URL` plus provider base URLs without passing tokens in `bwrap` CLI arguments.
- On macOS, `probe_sandbox_exec()` checks Seatbelt before start. `sandbox-exec` denies network access except an optional literal host Broker Gateway Unix socket or the exact ephemeral `localhost:<port>` bound by a host `TcpToUdsRelay` when `run_sandboxed_worker()` starts one automatically. It reads the broker token from a `0o400` file via `PROVRUN_BROKER_TOKEN_FILE` (never from `spawn_env`), adds a Seatbelt literal read rule for that file, and runs the staged `provrun-relay-exec` wrapper in external-relay or `--env-only` mode. It allows reads only from system paths, the worker Python prefix, the worker folders (including optional `/paged`, `/skills`, `/context/packs`, and `/tools/bin`), `events.ndjson`, and the token file, and allows writes only to `workspace`, `output`, `scratch`, `/dev/null`, and data appends to `events.ndjson`.
- For hardened OCI containers (`--runtime docker` or `runtime="single_container"`), `ImageResolver` resolves cataloged `image://` URIs on the host, pulls missing digests through an ephemeral per-call `DOCKER_CONFIG` (with registry mirrors and host `SecretsManager` auth), and verifies the local digest before launch. `LocalDockerOrchestrator` and `run_container_worker()` then launch each worker with `--pull=never` for host-resolved or policy-restricted images (including cataloged `image://`, pre-resolved `resolved_image`, `strict` sidecars, and profiles with `ambient_credentials_allowed=False`), alongside `--rm`, `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--pids-limit`, and a numeric non-root `--user`. Offline workers stay on `--network=none`. When `BrokerGateway` is active, `run_container_worker()` creates an ephemeral `--internal` bridge network (`mahacata-net-*`, zero internet routing) and starts a hardened proxy sidecar container (`com.mahacata.role=sidecar`, alias `broker:8080`, running as the host UID:GID) that alone mounts `/run/mahacata/broker.sock`. For broker access, the worker container (`com.mahacata.role=worker`) mounts `/tools/bin:ro` and a read-only `/run/mahacata/broker.token` file (never `-e PROVRUN_BROKER_TOKEN` or `--env-file`) and runs under `/tools/bin/provrun-relay-exec` pointing at `http://broker:8080`. Labels (`com.mahacata.managed=true`, `com.mahacata.execution_id`, `com.mahacata.run_id`, `com.mahacata.role`) drive `cancel()` and `reconcile()`, which exclude sidecars from live worker checks and remove lingering sidecars and orphan `mahacata-net-*` networks. In `strict` mode, the container image must be digest-pinned (`image@sha256:...` or a pinned `image://` URI) and pass `mounted_source`, `cosign`, or `slsa` attestation verification. See [Cataloged container images](images.md).
- `LocalBindStager` projects snapshots through `provcat.project_readonly` and `provcat.project_writable`, rejecting hardlinks so no run shares an inode with the cache or another run. Setting `workspace_uri` (or `workspace_mode: "writable"`) on `AgentSpec`, `CodeManifest`, or `SweepSetup` authorizes the catalog folder through `ResourceBroker` and CoW-projects it writable at `/workspace` without mutating cache blobs. A package-declared `workspace_uri` requires explicit caller `allow` or `agent.workspace_uri`. When `workspace_export_patch: true` is set, the host writes `/output/workspace.patch` before sealing without running `git` or dereferencing symlinks, hardlinks, or special files.
- For worker nodes without store credentials, `build_staging_manifest()` pins catalog URIs on the host and issues short-lived presigned read URLs (`Catalog.issue_presigned_read()`). `RemoteStagingTransport` checks `NodeBlobCache` first, downloads missing blobs over validated HTTPS, verifies byte lengths, SHA-256 digests, and folder `tree_digest` before atomic install, and redacts query credentials via `StagingManifest.redacted_dict()`.
- `BrokerGateway` and `BrokerGatewayServer` serve Streamable HTTP endpoints over a per-run Unix socket (`/run/mahacata/broker.sock`). `TcpToUdsRelay` and `/tools/bin/provrun-relay-exec` bridge that socket into air-gapped `bwrap`, `sandbox-exec`, and Docker `--internal` sandboxes. MCP routes (`/api/v1/broker/{execution_id}/tools` and `/mcp`) expose only servers approved by `ResourceBroker`, `ProfilePolicy`, and `mcp.yaml` `allowed_callers`. They inject upstream auth via host `SecretsManager`, enforce `allowed_tools`, `max_rows`, `max_response_bytes`, and `rate_limit_rpm`, sign MahaCata provenance headers when `propagate_provenance` is enabled, and log calls into `provevi` with `confidence="observed"`.
- For zero-credential LLM calls from air-gapped workers, `BrokerGateway` exposes four exact allowlisted inference routes (`/api/v1/broker/{execution_id}/llm/anthropic/v1/messages`, `/llm/openai/v1/chat/completions`, `/llm/openai/v1/responses`, and `/llm/codex/v1/responses` authorized against `provider: openai` manifests). Declare cataloged `model://` URIs in `llm_models` on `AgentSpec`, `AgentManifest`, `SweepSetup`, or `CodeManifest` (`code.yaml`). `provrun-relay-exec` sets `ANTHROPIC_BASE_URL`, `OPENAI_BASE_URL`, `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` (`http/json`), and `OTEL_EXPORTER_OTLP_TRACES_HEADERS` using only the short-lived per-run gateway token. The host resolves upstream credentials through `SecretsManager` and pins resolved upstream IPs against DNS-rebinding and SSRF. It blocks RFC 1918, loopback, and link-local/IMDS addresses unless explicitly allowlisted in `ProfilePolicy.llm_proxy_allowed_hosts` (`execution.llm_proxy_allowed_hosts` in profile YAML) over HTTPS (or `allow_http_loopback=True` for explicit loopback literals). It supports `Transfer-Encoding: chunked` request bodies and streaming SSE passthrough (`llm_request_timeout=300.0`s), and records `observed` `model_called` events (`component="llm_proxy"`, `source="llm_proxy"`), even on mid-stream worker disconnect, so `SqliteStore.model_usage()` tracks spend and tokens accurately.
- Whenever `BrokerGatewayServer` runs, `/api/v1/broker/{execution_id}/otel/v1/traces` accepts OTLP/HTTP JSON span batches (up to `MAX_OTLP_REQUEST_BYTES` and `MAX_OTLP_SPANS_PER_BATCH`). Set `otel_ingest: true` on `AgentSpec`, `SweepSetup`, or `CodeManifest` to start the gateway even without MCP servers or `llm_models`. The ingest route scrubs secret-like attributes while preserving `gen_ai.usage.*` token counts, applies the run's `TelemetryPolicy` tier (`names`, `usage`, or `bodies`), and records `span_recorded` events with `confidence="parsed"`.
- `stage_tools_bin()` stages read-only standalone `mcp-call` and `provrun-relay-exec` executables under `<run>/tools_bin` (mode `0o555`). `bwrap` and Docker bind-mount `<run>/tools_bin` at `/tools/bin`, while `sandbox-exec` allows read-only access to the host `<run>/tools_bin` folder and prepends it to `PATH`. Agents can then query brokered MCP tools and pipe JSON output to `jq` or `grep` without external network access.
- For large corpora that should not be copied into `/input` upfront, `ProvcatReadOnlyMcp` (with `default_provcat_ro_manifest()`) exposes a built-in read-only `provcat-ro` WebMCP service inside `BrokerGateway`. Pair it with `ResourceBroker` so immutable `?at=commit:` and `?at=version:` pins authorize cleanly. Its five tools (`provcat.list`, `provcat.stat`, `provcat.read_range`, `provcat.grep`, and `provcat.stage`) enforce `ResourceBroker`, `ProfilePolicy`, and optional `allowed_uri_prefixes`. `provcat.stage` projects pinned files or folders read-only into `/paged/<digest>` without hardlinks. Every non-empty `read_range`, `grep` match, and `stage` records an `observed` `input_staged` event with `role="paged"` so `SqliteStore.runs_reading()` tracks lazy reads alongside upfront inputs, while `build_rerun_spec()` and sweep gap-fill skip `role="paged"` entries.
- `write_worker_request()` writes `/input/_request.json` read-only before launch. `TraceImporter` tails `PROVRUN_EVENTS_OUT` live, authorizes each reported tool step through the run broker and `ProfilePolicy`, and records imported events with `confidence="parsed"`.
- Both `collect_worker_output()` and `Outputter.collect()` walk `/output` with `O_NOFOLLOW`, `S_ISREG`, and `st_nlink == 1` checks before reading or hashing bytes. They reject symlinks, hardlinks, special files (such as FIFOs or sockets), and path escapes, enforce strict JSON (no `NaN` or `Infinity`), and validate `agent.output_schema` before sealing the run bundle.
- Trusted host and remote execution shims (`provrun.orchestrator_worker` and `provui.worker`) report liveness, progress events, child run IDs, and post-seal status through `ExecutionReporter` (`provrun.http_execution_client`), a five-method interface. `provrun.orchestrator_worker` also reports `paused` and `waiting_human` outcomes and exits `0`. It promotes `paused` to `waiting_human` when `active_wait_id` is set. When `PROVRUN_CONTROL_URL` and `PROVRUN_CONTROL_TOKEN_FILE` (`0o600`, read with `O_NOFOLLOW`) are set, `build_execution_reporter()` selects `HttpExecutionClient`. Otherwise it falls back to `SqliteExecutionReporter(SqliteExecutionStore)`. Both clients accept optional `PROVRUN_FENCING_EPOCH` (`FENCING_EPOCH_ENV`) and per-call `fencing_epoch` overrides. `HttpExecutionClient` adds bounded jittered retries on `502`/`503`/`504` and idempotent `(execution_id, fencing_epoch, seq)` event deduplication. It also adds `record_checkpoint()`, `upsert_effect()`, and `open_wait()` helpers. It maps HTTP `409 Conflict` to `ExecutionFencedError` when an execution is cancelled, terminal, parked, or fenced by epoch. It also maps HTTP `409 Conflict` for active waits, blocking effects, unfinished recovery, or a foreign `run_id` collision. `LocalProcessOrchestrator.submit()` (subprocess topology) and `launch_claimed()` mint SHA-256 hashed per-execution tokens in `SqliteExecutionStore` (`heartbeat_at`, `shim_token_sha256`, `provrun_execution_event_seqs`). They pass `PROVRUN_CONTROL_TOKEN_FILE` only to trusted host shims and unlink token files on worker exit. Orchestrator and sandbox builders scrub control-plane env keys from `_NEVER_FORWARD_ENV_KEYS`, `_BLOCKED_EXTRA_ENV` (all `PROVRUN_CONTROL_*` keys and `PROVRUN_FENCING_EPOCH`), and `_RESERVED_CONTAINER_ENV`. As a result, untrusted sandboxes and containers never see them.

Both `examples/benefits_navigator/` and `examples/financial_analysis/` include `code.yaml` manifests and non-root `Dockerfile` definitions runnable under either `bwrap` or `--runtime docker`. Running the seeded `benefits-v1` package from `examples/benefits_navigator/` inside `bwrap` prints:

```json
{
  "run_id": "run-20261212T230013Z-4a2e4b49",
  "status": "completed",
  "folder": "/tmp/demo/runs/run-20261212T230013Z-4a2e4b49",
  "bundle": "run://acme/benefits/staging/navigator/online-staging/run-20261212T230013Z-4a2e4b49",
  "pinned": "local:///runs/acme/benefits/staging/navigator/online-staging/run-20261212T230013Z-4a2e4b49?at=commit:2e535f3b08288a0385dc60b927322b9b90098da943b691f81e97574666575638",
  "note": "",
  "error": null
}
```

In `dev` (`lenient` mode), pass `--code-dir PATH` to iterate on an uncommitted working tree; `provrun` records `code_dirty: true` and `code_tree_sha256` on `run_created` and refuses `--code-dir` in `strict` mode. Explicit in-memory registries passed to `WorkflowBackend(workflows=...)` remain available for unit tests.

Both `WorkflowBackend` and `LiteLLMBackend` write structured JSON to `/output/response.json` alongside `/output/response.txt` when structured data or a validated `output_schema` result is produced. Programmatic callers can pass `session_id` to `run_agent()` to link multi-turn interactions in `run_created` and `provevi`'s `SqliteStore`.

## Use provrun from a program

An orchestrator, or any other program, can do all that `provr run` and `provr show` do by calling provrun. `provr` only reads its arguments, calls these functions and prints. The library prints nothing, and it takes its catalog, runs root and settings as arguments. Use `RunFile.load()` for a file on disk, or `RunFile.from_dict()` and `RunFile.from_yaml()` to validate an in-memory run mapping or YAML string without writing a temporary file.

```python
from provcat import Catalog
from provrun import RunFile, find_run, run_file_sync

rf = RunFile.load("packages/provrun/examples/file-run.yaml")
outcome = run_file_sync(rf, catalog=Catalog.open())
print(outcome.status, outcome.run_id)
print(find_run(outcome.run_id))
```

`Catalog.open()` reads the provcat configuration as `provr run` does. With the input file of step 1 above and `PROVRUN_RUNS=/tmp/provrun-example/runs`, it prints:

```
completed run-20261031T173013Z-38c86007
/private/tmp/provrun-example/runs/run-20261031T173013Z-38c86007
```

On macOS `/tmp` is a link to `/private/tmp`, and `find_run` gives the real path.

| Function | What it does |
|---|---|
| `RunFile.load(path)` | Reads and checks a run file. A missing or bad part raises `RunFileError`. |
| `run_file(rf, catalog=..., runs_root=..., mode=..., bundle_scheme=...)` | Runs it, as a coroutine. It also takes `broker`, `resolver`, `stager`, `backend` and `store`, which replace the defaults, and `policy`, the telemetry policy or its file. Without `store`, it opens the run file's store. `bundle_scheme=False` writes no bundle through the catalog, even if the run file sets a scheme. |
| `run_file_sync(rf, ...)` | The same, for a program with no event loop running. |
| `outcome.to_dict()` | The summary that `provr run` prints. It has `mlflow` only when the policy approves an MLflow place, as [below](#copy-a-sealed-run-into-mlflow). |
| `find_run(run, root, ids_only=False)` | The absolute folder of a run, from its ID or its path. A run ID under `root` comes before a folder in the working directory. With `ids_only=True`, only a run ID is taken, so a name from a user cannot reach another folder. A missing run raises `RunNotFound`. |
| `read_events(folder)` | The events in the evidence folder of a run, as `provr show` prints them. |
| `run_agent(agent, catalog=..., org=..., ...)` | Runs an agent spec with the run settings given one by one. `AgentSpec` accepts optional `output_schema` and records offline `cost_usd`, `saved_cache_cost_usd`, `cached_tokens` and `reasoning_tokens` in `model_called` events. |
| `run_sweep(spec, catalog=..., store=...)` | Executes a cartesian setups (inline or registered `agent://` manifests) and `depends_on` question DAG sweep with provenance-native idempotent gap-fill. `run_sweep_sync` wraps it for synchronous callers. |
| `parse_model_manifest` / `parse_agent_manifest` / `write_model` / `write_agent` | Parses, validates and commits versioned `model://` and `agent://` YAML manifests without requiring an active run environment. |
| `run_judge_pass(store, run_ids=..., ...)` | Scores a batch of runs with a deterministic Python evaluator or an LLM judge run and writes rows to `provevi_assessments`. |

`run_file` can run inside a server's event loop, such as FastAPI's, and several runs can go at once. A run does its slow plain-Python steps in threads, so the server goes on answering other requests while they run. These steps do the following:

- scan the libraries for patches at the start and at the end, which takes a few hundred milliseconds for each scan;
- open the run, fetch and stage the inputs, and check them;
- collect the outputs and seal the run;
- send the last spans, and copy the run into MLflow.

A cancel waits for the step in hand to end. Then the run ends with `run_failed`, whose error is `CancelledError`, and the cancel goes on to the caller. A cancel that comes while the run is being sealed waits for the seal. That run keeps the `run_completed` or `run_failed` it was given, and then the cancel goes on to the caller.

A run checks its settings before it makes the run folder. Each of these raises `RunSettingError` and leaves no folder behind:

- a mode that is not `strict` or `lenient`;
- an org, domain or environment that is not one part of a URI;
- a bundle scheme that is not a plain scheme name, or that names a store;
- a telemetry policy file that cannot be read, or a run file's `telemetry` section that would widen the policy;
- in strict mode, a telemetry problem, which "Control of library telemetry" below lists;
- an unknown backend;
- an experiment that the broker cannot decide, that cannot be pinned, as in a store with no commits, or that the catalog refuses;
- an input whose mode is `pinned_read`;
- a `parent_run` that is not a run ID, or that names no run in the run's evidence store;
- an `execution_id` that is not a string.

An error after that fails the run. The outcome holds the error, and the evidence records it. An experiment that the broker refuses fails the run in this way too. Three errors are raised instead, as the run ends:

- `EvidenceError`, when the evidence cannot be sealed, in either mode. In the strict mode, also when an event or the bundle cannot be written.
- `CancelledError`, for a cancel.
- Any other exception that is not an `Exception`.

An error while the run opens, after its folder is made, is raised too. An example is a store that cannot open the run. The folder is left behind, and there is no outcome.

A cancel before the run opens leaves no run folder and no `run_failed`. The run opens after it sets up the telemetry, has the broker decide on the experiment, pins the experiment and checks the parent run. A later cancel, or another exception that is not an `Exception`, is raised once the run is sealed with `run_failed`. An exception class of a program's own is recorded as itself. A `KeyboardInterrupt` or `SystemExit` raised in the agent reaches the run as a cancel. So its `run_failed` records `CancelledError`, and the caller gets the `KeyboardInterrupt` or `SystemExit`.

Every error that provrun raises on purpose is a `ProvrunError`, so a program can catch them in one place. An error from the system, such as a runs root that cannot be written, comes through as it is. The checks behind `provr verify` are in provevi's library, and [provevi's page](provevi.md) shows how a program calls them.

These settings in provrun affect the whole process:

- During a run, provrun sets a few environment variables, as "Control of library telemetry" below says. It puts them back when the last run that is going on ends.
- The first run sets OpenTelemetry's global tracer, meter and logger providers to provrun's own. They stay for the rest of the process.
- When the LiteLLM backend first calls LiteLLM, it sets `litellm.suppress_debug_info`, so LiteLLM prints nothing on stdout. This also applies to the program's own LiteLLM calls.
- Before each LiteLLM call, the backend sets the environment variable `USE_OTEL_LITELLM_REQUEST_SPAN` to `true`, so that LiteLLM's tracing does not write onto provrun's span. A value that is already set is kept, and the backend warns if that value is not `true`.

### Watch a run as it goes

A program that shows a run as it goes, such as a web server, starts it with `start_run` and follows its live feed:

```python
from provcat import Catalog
from provrun import RunFile, start_run

live = start_run(RunFile.load("run.yaml"), catalog=Catalog.open())  # in a running event loop
async for item in live.follow():
    ...  # send each item on, such as to a browser
outcome = await live.result()
```

`start_run` takes the same arguments as `run_file`. It starts the run as a task, and returns at once. The feed gives numbered items in the order the run made them:

- `{"n": 1, "type": "event", "run_id": ..., "seq": 0, "time": ..., "event": "run_created", "data": {...}}` for each evidence event, as provevi's `shown_at` cuts it;
- `{"n": 8, "type": "text", "text": "Revenue "}` at the `bodies` level only, for each piece of a streamed reply, or once for the whole of a reply that does not stream;
- `{"n": 14, "type": "done", "status": "completed", "run_id": ...}` last. The status is `completed`, `paused`, `failed` or `cancelled`, as the run's last event says. A run that ended before it opened has no events, so its status is that of its task, and its run ID is `null`.

The level comes from the run's telemetry policy. It is the level of the policy's destination of kind `live`. A run file's `telemetry` section can lower it, or leave the viewer out. A policy with no live viewer shows nothing but the `done` item. [provevi's page](provevi.md#show-a-run-to-a-live-viewer) says what each level shows:

- At `names`, an event shows its data under keys that hold names, such as `model`, `status` and `parent_run`, when each value is a plain name. Its `experiment` and `experiment_pin` show when each is an experiment's URI of plain parts, perhaps pinned to a commit. Its component and actor show when they are plain names.
- `usage` adds the counts and timings, such as the tokens in and out.
- `bodies` adds all the data, the refs, the payload and the text of each reply. Only `bodies` gets `text` items.

The feed keeps every item as long as the program runs. At `bodies` it keeps only the name of each payload, and reads the payload from the run's evidence each time it gives the item to a viewer. So a large payload is not held in memory. The feed does keep the pieces of each streamed reply, and each event's data.

The event items are those that provevi's `replay` gives from the evidence once the run has ended. So a viewer that comes after the end can read them from the evidence instead, with the same numbers below `bodies`. At `bodies`, both give a reply that does not stream as one `text` item after its `model_called` event, so the two feeds are the same. A streamed reply differs. The live feed gives its pieces as they come, and `replay` gives it as one `text` item.

`run_created` records the live viewer under `telemetry.live`, with its destination and its level. Its `feed` says whether the run had a feed. [Step 14 of the tour](provrun-tour.md#step-14-ask-for-the-reply-in-pieces) follows a run.

Each viewer gets the items from the first, unless it is dropped. `follow(after=n)` starts after item `n`, so a viewer that comes back gets what it missed. A viewer that stops following only stops. The run goes on, and its evidence is sealed as always.

A viewer that falls behind by more than 1000 items is dropped. It gets each item it was given, then `{"type": "dropped"}`, so `follow(after=n)`, with `n` the last item it got, goes on with no gap. The run never waits for a viewer, and an error in the feed never fails a run.

`live.cancel()` cancels the run. A run that has opened ends with `run_failed`, unless it was being sealed. A run being sealed ends as it was sealed, and its `done` item says so, as `replay` does. `live.result()` then raises `CancelledError`. A run cancelled before it opened leaves no run folder and no evidence.

The feed lasts only as long as the program. The evidence is the lasting record.

`packages/provrun/examples/live_server.py` is a small FastAPI server that sends a run's feed to a browser, as server-sent events. The server runs only the run file it was started with, so a browser cannot name a file on the server:

```
PROVRUN_TELEMETRY_POLICY=packages/provrun/examples/live-policy.yaml \
PROVRUN_LIVE_RUN_FILE=packages/provrun/examples/file-run.yaml \
    uv run uvicorn --app-dir packages/provrun/examples live_server:app --port 8001
```

`live-policy.yaml` names one viewer, `browser`, that receives `names`, and sends nothing anywhere else. Without a policy that names a viewer, the browser sees only the end.

Open `http://127.0.0.1:8001/` and press Start, or use its three routes:

| Route | What it does |
|---|---|
| `POST /runs` | Starts a run, and gives `{"key": ...}`. |
| `GET /runs/{key}/events` | The run's feed, one server-sent event per item. Each event's ID is the item's number, so a browser that reconnects sends `Last-Event-ID` and goes on after it. |
| `DELETE /runs/{key}` | Cancels the run. |

`file-run.yaml` does not stream. Add `stream: true` to its agent spec to stream, as Step 14 of the tour does. With such a run file, the feed began like this, and ended with the `done` item:

```
$ curl -s -X POST http://127.0.0.1:8001/runs
{"key":"1e48a476bcac4f49a1cffa073203b22c"}
$ curl -s -N http://127.0.0.1:8001/runs/1e48a476bcac4f49a1cffa073203b22c/events
id: 1
data: {"n": 1, "type": "event", "run_id": "run-20261110T013118Z-e2530b45", "seq": 0, "time": "2026-11-10T01:31:18.331972Z", "event": "run_created", "component": "RunContext", "actor": "you@example.com", "data": {"agent": "revenue-question", "backend": "litellm", "domain": "demo", "env": "dev", "mode": "lenient", "org": "acme", "span_id": "e9baa139f1665c25", "trace_id": "9ea1570d895302e475420b61fa664e2c"}}

id: 2
data: {"n": 2, "type": "event", "run_id": "run-20261110T013118Z-e2530b45", "seq": 1, "time": "2026-11-10T01:31:18.332674Z", "event": "access_requested", "component": "StubBroker", "actor": "you@example.com", "data": {"mode": "mounted_snapshot"}}
```

The page closes its event source on the `done` item. A client that does not close it reconnects after the end, and gets an empty stream each time.

The server is an example, not a service to put on a network as it is. Any client can start a run, and each run with a real model costs money. It keeps every run and all its items in memory until the process ends. It keeps them in one process, so a server with several worker processes would need each browser to reach the process that holds its run. A real server needs a sign-in, a limit on runs and a way to forget old ones.

## The run file

A run file has two required sections, and four optional ones:

- **`run`** names the org, the domain, the environment and the actor of the run. It can also hold `allow`, a list of more URIs that the stub broker allows, `bundle_scheme`, `store` (such as `sqlite:///evidence.db`) and `profile_pin` (a `profile://` URI). [provevi's page](provevi.md) describes the stores. Any other key is refused. The org, the domain and the environment become parts of the run URI. So each must be one part, with no `/`, `?`, `#` or space. Each entry of `allow` must be a URI.
- **`agent`** is an agent spec.
- **`telemetry`**, which is optional, narrows the operator's telemetry policy for this run. "Control of library telemetry" below describes it.
- **`experiment`**, which is optional, is the URI of the experiment that the run belongs to, such as `experiment://acme/risk/dev/credit/revenue`. "Name the experiment" below describes it.
- **`project`**, which is optional, is the URI of the cataloged project that the run belongs to, such as `project://acme/risk/prod/revenue-assistant`. When a run names `project` with no `experiment` and the project sets `default_experiment`, provrun attaches that experiment.
- **`app`**, which is optional, names a 5-segment user-facing `app://org/domain/env/proj/app_name` instantiation. When `project` is omitted, provrun derives the parent `project://` URI automatically.

| Key of the agent spec | Meaning |
|---|---|
| `name` | The name of the agent. |
| `backend` | `litellm` for one model call, `pydantic-ai` for an agent with tools, or `workflow` for an isolated cataloged `code+pkg://` worker. |
| `model` | The model or package target. LiteLLM takes `provider/model` (for example `openai/gpt-4o-mini`), PydanticAI takes `provider:model` (for example `openai:gpt-4o-mini`), both accept a cataloged `model://org/domain/env/provider/name` URI, and `workflow` takes a `code+pkg://org/domain/env/name` URI. |
| `instructions` | The system instructions. |
| `prompt` | The task. |
| `inputs` | URIs, or objects with `uri` and `name`. Each input is staged at `/input/<name>`. An input must be pinnable: a file or folder in lakeFS or GitHub, a file in a versioned bucket, a bucket folder with a provcat commit, or a local file or folder. An input in a bucket without versioning fails, because provcat cannot pin it. |
| `tools` | Tool names, for the `pydantic-ai` backend. `grep_file` and `add_note` are built in. |
| `settings` | Model settings, for example `temperature`. |
| `limits` | `timeout` in seconds, `request_limit` and `retries`. |
| `stream` | `true` asks the model for its reply in pieces, as "Streamed replies" below says. The default is `false`. |
| `output_schema` | Optional JSON Schema mapping for structured output on `litellm` and `workflow`. LiteLLM passes `response_format` when unset, validates the parsed JSON and records `output_schema_valid`. `workflow` enforces strict JSON and validates `/output/response.json` against the schema (raising on validation failure). |
| `skills` | Optional list of `skill://` catalog URIs staged read-only at `/skills/<name>`. |
| `mcp_servers` | Optional list of 4-segment `mcp://org/domain/env/name` catalog URIs served through `BrokerGateway`. `PydanticAIBackend` exposes them as native PydanticAI tools (`broker_gateway_toolset`), `WorkflowBackend` exposes them via `/tools/bin/mcp-call`, and `LiteLLMBackend` fails fast with `RunSettingError`. |
| `provcat_ro_prefixes` | Optional list of selector-free catalog URI prefixes (such as `data://acme/demo/dev/plans`) exposed read-only through built-in `provcat-ro` into `/paged/<digest>` (supported by `PydanticAIBackend` and `WorkflowBackend`; `LiteLLMBackend` fails fast with `RunSettingError`). |
| `llm_models` | Optional list of cataloged `model://` URIs authorized for the Host LLM Egress Proxy on `BrokerGateway` without leaking provider API keys into sandboxes. |
| `otel_ingest` | Optional boolean (`false` by default). Set `true` to start `BrokerGatewayServer` for `/otel/v1/traces` OTLP/HTTP JSON ingest even when `mcp_servers`, `provcat_ro_prefixes`, and `llm_models` are empty. |

### Orchestrator and SecretsManager

`Orchestrator` in `provrun.orchestrator` is the shared control plane for submitting, tracking, streaming, parking, resuming, cancelling and reconciling executions. It exposes `submit()`, `status()`, `list_executions()`, `stream_events()`, `cancel()`, `wait()`, `park()`, `resume()`, `reconcile(predicate=..., skip_ids=...)`, `launch_claimed()`, `release_leases()` and `storage_roots()` so `provui` and other callers work against any orchestrator without binding to a concrete driver. `LocalProcessOrchestrator` implements two local topologies:

- `in_process` runs an async callable in the current event loop and records its lifecycle in an `ExecutionStore` (`SqliteExecutionStore` backed by `executions.db` by default).
- `subprocess` serializes an `ExecutionPlan` payload and spawns `python -m provrun.orchestrator_worker` in a clean process group built by `build_worker_env()`. Ambient host secrets such as `OPENAI_API_KEY` are stripped unless leased explicitly through `RuntimeConfig.credential_refs` or listed in `RuntimeConfig.env_allowlist`. Server authentication secrets (`PROVUI_SESSION_SECRET`, `PROVUI_USERS_FILE` and `PROVRUN_LEASED_REFS`) and control-plane keys (`PROVRUN_CONTROL_*` and `PROVRUN_FENCING_EPOCH`) are never forwarded even when named in an allowlist. `Orchestrator.launch_claimed()` lets `provui` spawn claimed workers through the same lease-resolution and clean-environment boundary, and `release_leases()` revokes active leases on exit or cancel.

Mutable execution state lives behind the `ExecutionStore` abstract interface, separate from immutable `provevi` evidence (`evidence.db`). `SqliteExecutionStore` stores `ExecutionHandle` rows, `(execution_id, fencing_epoch, seq)` event deduplication keys, and eight coordination tables in `executions.db` with `PRAGMA foreign_keys=ON`. On open, it migrates Stage 1 event deduplication rows with `fencing_epoch = 0`. Those tables store worker leases, thin checkpoint pointers, effect barriers, waits, numbered wait events, steering messages, session pointers, and `provrun_journal_outbox`. `default_executions_db()` resolves `PROVEVI_EXECUTIONS_DB`, then places `executions.db` beside `PROVEVI_STORE`, and otherwise falls back to the runs root.

Stage 2 durability splits live commits, archive export, and attempt sealing across three parts. First, `ExecutionStore` is the single ACID commit point. `park_execution()` moves a `running` execution into `waiting_human` when an active wait exists, or into `paused` otherwise. If `cancel_requested` is set, `park_execution()` commits `cancelled` and raises `ExecutionFencedError`. `transition_status()` rejects direct moves into `waiting_human` or `paused`. A `transition_status()` call can leave a parked row only with `allow_from_parked=True` and a target of `failed` or `cancelled`.

`prepare_resume()` rotates `shim_token_sha256`, bumps `attempt_index` and `fencing_epoch`, and requeues a parked execution or a `failed` execution marked `recoverable`. `report_execution_status()` applies the same gate to shim-reported parked and terminal updates, and ignores protected metadata keys in incoming updates. Active waits, `ambiguous` effects, `started` `unsafe_to_retry` effects, and unfinished recovery (`recovered_from_epoch != fencing_epoch`) block `prepare_resume()` and `completed` transitions. Unfinished recovery also blocks `park_execution()`, `mint_worker_token()`, `claim_next_queued()`, `report_execution_status()`, and `transition_status()` without `allow_recovering=True`. When active waits or blocking effects exist, `failed` and `cancelled` transitions stay allowed under `fencing_epoch` checks and cancel any active waits in the same transaction. Transitions to `cancelled` also enqueue `execution_cancelled` in `provrun_journal_outbox` when a worker lease row exists.

Second, `JournalBackend` (`LocalFileJournalBackend` in `provrun.journal`) is an idempotent archive sink drained from `provrun_journal_outbox` through `flush_journal_outbox()`. It writes immutable `0o600` NDJSON batches with `O_NOFOLLOW` and `os.fsync()`. Third, `provevi` seals immutable attempt bundles on pause (`run_paused`) or completion, linked across attempts by `execution_id`.

`LocalProcessOrchestrator` and `LocalDockerOrchestrator` connect these three parts on every execution. Both acquire a worker lease on `submit()` when the store supports leases, and stop `stream_events()` and return from `wait()` when an execution parks. `LocalProcessOrchestrator` also acquires a lease in `launch_claimed()` and passes `PROVRUN_FENCING_EPOCH` to trusted host shims in `launch_claimed()` and `subprocess` `submit()`. `LocalDockerOrchestrator` does not implement `launch_claimed()` or control-plane environment forwarding.

`park()` calls `park_execution()`, flushes the journal outbox, emits an idempotent parked event, and stops the worker while the lease stays on the parked epoch. If `park_execution()` commits `cancelled` and raises `ExecutionFencedError`, `park()` flushes the outbox, emits `execution_cancelled` once, and stops the worker before re-raising. `resume()` calls `prepare_resume()` to rotate `shim_token_sha256`, bump `attempt_index` and `fencing_epoch`, and requeue the execution. It then clears cached results, flushes the outbox, and emits `execution_resumed`.

For leased dead workers or unfinished recoveries, `reconcile()` claims a fenced CAS recovery lease and reconciles `started` effects as `failed` or `ambiguous`. It then writes recovery journal records, flushes the outbox, and seals unsealed runs in `run_ids`. It fences unleased rows with `require_no_lease`.

Evidence crash-sealing fails closed (writes no closing events or manifest) if SQLite `provevi_events` contains a corrupt row. For disk-only `events.jsonl`, it decodes raw bytes line by line to recover intact prefixes after torn UTF-8 writes.

Three offline examples run durable execution and HITL waits end to end. `examples/code_mode/sql_hitl_approval.py` uses `profile_hitl.yaml` with a mid-script `provrun_tools.human.ask()` form and a policy approval gate for `export_payouts` in host `BrokerGateway`. `examples/benefits_navigator/` includes a high-value copay override in `worker_v2.py` that resolves across `:8010` and `provui /waits`. `examples/hitl_form_app/` includes `vendor_review.py` (a zero-React start form and keyed `WorkflowContext.step()` memoization) and `crash_and_resume_demo.py` (`SIGKILL` recovery). See [What provrun does](provrun-features.md#pause-for-human-review-and-recover-after-crashes) for real outputs.

`SecretsManager` in `provrun.secrets` resolves credential references strictly on the host into time-bounded `SecretLease` handles whose `repr()` and `redacted_dict()` never expose secret values. Built-in managers implement `env:`, `local-vault:`, `azure-kv:` and `auth-file:`; the schemes `vault:` and `role:` are reserved in `VALID_CREDENTIAL_SCHEMES` for future backends and have no built-in manager yet:

- `LocalEnvSecretsManager` resolves `env:<VAR>` from the host environment and validates `auth-file:<HOST_PATH>[->/container/path]` read-only mounts under explicit `allowed_auth_roots`. `LocalProcessOrchestrator` refuses `auth-file:` mount leases because only container orchestrators bind-mount paths.
- `LocalEncryptedSecretsManager` stores and decrypts `local-vault:<KEY>` secrets in an atomic `0600` file protected with `scrypt`, version- and length-framed Encrypt-then-MAC (`HMAC-SHA256`), sibling `flock` locking, and symlink rejection.
- `AzureKeyVaultSecretsManager` provides the `azure-kv:<VAULT>/<SECRET>` seam backed by Azure Key Vault or an injected client factory.
- `ChainedSecretsManager` and `default_secrets_manager()` route references across configured backends in order. `worker_secrets_manager()` resolves only host pre-leased references and sanitized worker environment variables inside an isolated subprocess.

**Environment and credential notes.** Existing run files, sweep files, tutorials and ported examples (`examples/financial_analysis/` and `examples/custom_executors/`) run unchanged under default in-process execution. Set `PROVEVI_STORE` (or `--store`) for shared SQLite evidence. `provr` reads `PROVEVI_EXECUTIONS_DB` (or `--executions-db`), and `provui` reads `PROVUI_EXECUTIONS_DB` with fallback to `PROVEVI_EXECUTIONS_DB`, so both share one `executions.db` beside `evidence.db`. Under `--isolated` subprocess execution or profiles with `ambient_credentials_allowed: false`, ambient provider keys are stripped, so declare `endpoint.credential_ref` (such as `env:OPENAI_API_KEY` or `local-vault:openai_key`) on `model://` manifests or `RuntimeConfig.credential_refs` for host-side `SecretsManager` leasing.

### ResourceBroker, ProfilePolicy and LocalBindStager

`run_agent()` also starts `BrokerGatewayServer` when `AgentSpec.mcp_servers`, `AgentSpec.provcat_ro_prefixes`, `AgentSpec.llm_models`, `AgentSpec.otel_ingest`, or `CodeManifest.llm_models` / `otel_ingest` is active. It authorizes each `mcp://` and `model://` URI before reading manifests and attaches immutable `allowed_model_manifests` to `BrokerGatewaySession` without putting provider keys in `RunSpec.env`. After registering the session, it snapshots the policy-filtered tool index and stages a read-only `/tools` capability bus (`Stager.stage_tools_root()`) containing `index.json`, `manifest.sha256.json`, `bin/` helpers (`provrun-relay-exec`, `provrun-pid1-wait`, `provrun-turn-exec`, `mcp-call`, `llm-query`, and ANSI-style `bin/<server>/<tool>` wrappers), and `py/provrun_tools.py` on `PYTHONPATH`. It also prepares `/paged` via `Stager.prepare_paged_dir()` when `provcat_ro_prefixes` is set and binds a per-run host Unix socket mounted at `/run/mahacata/broker.sock` in `bwrap` and Docker (or passed via `PROVRUN_BROKER_SOCKET` for `sandbox-exec`).

### Host LLM provider dialects, `/llm/complete` and runtime inventory

`BrokerGateway` routes direct provider traffic through an extensible per-instance `LlmProviderDialect` registry (`provrun.llm_dialects`). Built-in dialects cover `openai`, `anthropic`, `codex`, `gemini` (provider `"google"`), and `openrouter`. Host code can add custom routes (such as DeepSeek or vLLM) with `BrokerGateway.register_llm_provider_dialect(dialect)`. Built-in route names and `"complete"` cannot be overwritten.

Sandboxed code and polyglot workers can also call `POST /api/v1/broker/{execution_id}/llm/complete` directly, via `/tools/bin/llm-query`, or through `provrun_tools.llm.query()` and `llm.query_batch()`. The host translates each JSON request through the authorized model's dialect over pinned-IP, no-redirect HTTP and leases provider credentials strictly on the host. It enforces five monotonic `ProfilePolicy` RLM caps (`execution.rlm_allowed_models`, `execution.rlm_max_calls`, `execution.rlm_max_concurrency`, `execution.rlm_max_total_tokens`, and `execution.rlm_max_cost_usd`) and records one `observed` `model_called` event per call.

Inside a sandbox, `/tools/bin/mcp-call --save PATH` and `provrun_tools.mcp.call(..., save_to=..., auto_spill_bytes=...)` write large tool payloads safely into `PROVRUN_SCRATCH_DIR` or `PROVRUN_OUTPUT_DIR` using `O_DIRECTORY | O_NOFOLLOW` and `O_CREAT | O_EXCL | O_NOFOLLOW` instead of flooding model context. The CLI prints a compact `{saved_to, bytes, sha256}` JSON summary, while `provrun_tools.mcp.call()` returns a `ScratchHandle`. Both CLI helpers and `provrun_tools.py` prefer `PROVRUN_BROKER_URL` over `PROVRUN_BROKER_SOCKET` and bound response size with `PROVRUN_BROKER_MAX_RESPONSE_BYTES` (default 4 MiB).

For Docker, `code+pkg://`, and Code Mode runs, `provrun.runtime_inventory` captures a schema-v1 `runtime_inventory.json` snapshot listing the OS, architecture, interpreters (`python3`, `bash`, `node`), installed Python packages, `PATH` executables, image lineage, `code_pkg` metadata, and staged `/tools` manifest summary. The host attaches that snapshot as `payload` on `sandbox_started` and records `runtime_inventory_sha256` on `sandbox_started.data` so `provevi.verify_run()` checks its digest on both `FileStore` and `SqliteStore`. Immutable Docker container facts are cached on disk under `<cache_root>/inventory/docker/<image_id_hex>.json`, keyed strictly on the resolved immutable `image_id`, while per-run image, code package, and `/tools` fields are merged fresh on every run.

### Code Mode and recursive sub-calls (RLM)

On `backend: pydantic-ai`, an agent can set `tool_mode` to `"direct"` (default), `"code"`, or `"hybrid"` on `AgentSpec`, `AgentManifest` (`agent.yaml`), or `SweepSetup` (`sweep.yaml`):

- **`"code"`** replaces per-tool MCP bindings and in-process `FileSystemToolset` with `code_mode_toolset()`. That toolset gives the model `search_tools` (reads `/tools/index.json` on demand) and `run_code(code, lang="python"|"bash")` (runs scripts inside a zero-credential sandbox).
- **`"hybrid"`** keeps `code_mode_toolset()` alongside explicit in-process `agent.tools` and an explicit allowlist of host-side `direct_mcp_tools` (`"<server>/<tool>"` or `"mcp://.../<tool>"`). Host-side direct calls pass `stamp_code_turn=False` so they are never attributed to a code turn.

Code Mode fails closed without an explicit governing `ProfilePolicy` setting `execution.allow_code_mode: true`. Five monotonic profile fields govern Code Mode. They are `execution.allow_code_mode` (strict default `false`), `execution.code_mode_max_turns` (default `16`), `execution.code_mode_turn_timeout_s` (default `60.0`), `execution.code_mode_inline_stdout_bytes` (default `4096`), and `execution.code_mode_max_turn_output_bytes` (default `16777216`).

`CodeSandboxSession` (`provrun.code_sandbox`, implementing `CodeRunner`) manages the persistent zero-credential sandbox across turns:

- On Docker (`code_runtime_image: image://...`), the host keeps one hardened container alive with `/tools/bin/provrun-pid1-wait` and runs each turn via `docker exec` under `/tools/bin/provrun-turn-exec`. After each turn, the host checks `docker top` out-of-band and recycles the container with a new generation suffix if a background process escapes.
- On Linux `bwrap` and macOS `sandbox-exec` (the default when `code_runtime_image` is unset, or with a `local_uv` `code_pkg_uri`), each turn mounts the same persistent `/scratch`, `/output`, and optional `/workspace` folders. Each turn's script mounts read-only under `/run/provrun-turns`, never on the command line.
- The host serializes turns with an `asyncio.Lock`, stamps `code_turn_id` on `BrokerGatewaySession` only for the duration of the active turn, bounds captured stdout and stderr to `code_mode_max_turn_output_bytes`, and persists full turn logs into `/scratch/turns/` with `O_DIRECTORY | O_NOFOLLOW` and `O_CREAT | O_EXCL | O_NOFOLLOW`.
- Each turn writes one `code_executed` evidence event (mapped to `execute_code` in OpenTelemetry and MLflow). Live viewers at `names` see `turn_index`, `exit_code`, `code_turn_id`, `lang`, and `timed_out`; viewers at `usage` add `duration_ms`, byte counts, `truncated_inline`, and SHA-256 digests (`script_sha256`, `stdout_sha256`, `stderr_sha256`), plus `runtime_inventory_sha256` on `sandbox_started`; paths and bodies appear only at `bodies`.
- Set `rlm_default_model` (a `model://...` URI, `pinned_model_id`, `<provider>/<pinned_model_id>`, or `<provider>:<pinned_model_id>` matching an authorized entry in `llm_models`) to supply a default target for `provrun_tools.llm.query()` and `/tools/bin/llm-query` inside sandboxed turns. Both `examples/code_mode/sql_composition.py` and `examples/code_mode/rlm_map_reduce.py` run offline against local mock MCP and LLM endpoints. Pass `--workspace DIR` to write verified `run://` bundles and SQLite evidence that you can inspect in `provui`.

In `PydanticAIBackend`, `broker_gateway_toolset()` connects to that Unix socket and exposes each policy-allowed MCP tool as `mcp__<server>__<tool>` beside the read-only `/paged` mount. `evidence_capability` skips duplicate recording for gateway tools so `BrokerGateway` writes one `observed` `tool_called` event per call. It injects host-only credentials through `SecretsManager`, records `observed` tool and `model_called` events plus `parsed` OTLP `span_recorded` events and `role="paged"` inputs, and removes the socket and session when the worker exits. Pass `allow_http_loopback=True` (or `--allow-loopback-mcp` on `provr run`) only for local loopback test servers.

Before leasing any credentials or spawning an isolated worker, both `provr run --isolated` and `provui`'s `POST /api/v1/runs` call the shared `preflight_isolated_run()` helper in `provrun.runner`. It compiles the governing `ProfilePolicy`, checks URI schemes, backend, limits, tools, surfaces and strict-mode rules, and validates `code+pkg://`, `--code-dir`, `image://` (`container_image`, `on_image_uri`), `model://` and `mcp://` policies. It returns only the credential references approved for host-side leasing. Multi-setup sweeps use `preflight_isolated_sweep()` and `materialize_isolated_sweep_images()` so every setup's `single_container` image is validated and pulled on the host before any worker starts.

`Broker` in `provrun.access` defines the abstract authorization interface, including `decide()`, `authorize_tool()`, `authorize_model()`, `authorize_mcp()`, `authorize_container_image()`, `allow_uris()`, `with_profile()`, `active_profile` and `secrets_manager`. `ResourceBroker` is the profile-aware implementation that authorizes catalog URIs (`profile://`, `project://`, `app://`, `experiment://`, `agent://`, `model://`, `prompt://`, `skill://`, `mcp://`, `image://` and data inputs), tools, container images and model credentials before catalog reads occur. Every `mcp://` request must use the 4-segment form `mcp://org/domain/env/name` matching the run's `org` and `env` (unless explicitly listed in `ProfilePolicy.allowed_cross_env_mcps` for the same org), and is checked against `ProfilePolicy.allowed_mcp_servers`. When `run_agent()` receives a `profile` (`ProfilePolicy`), a `profile_pin`, a `secrets_manager`, `mcp_servers`, `provcat_ro_prefixes`, or an `app://` whose manifest pins a `profile_pin`, it defaults to `ResourceBroker`. A denied pre-open resource fails the run with `access_denied` without reading that asset from the catalog.

When a run targets a registered `app://` manifest, `run_agent()` enforces app runtime invariants before executing. `paused` and `retired` apps are refused, and `draft` apps run only in `dev`. `app.profile_pin` is inherited automatically, and an explicit mismatch is refused. Strict mode refuses an `app.profile_uri` without a committed `profile_pin`, and an explicit `experiment` must belong to the app's registered experiments. Any supplied `surface` is checked against `app.surfaces` and `ProfilePolicy.check_surface()` before being stamped on `run_created`.

When a resolved `model://` manifest declares `endpoint.credential_ref` and a `SecretsManager` is configured, `ResourceBroker.authorize_model()` leases the credential host-side and records only redacted `lease_id` and `lease_ref` fields on the `Grant`. The runner copies leased env vars into `RunSpec.env` (excluded from `repr()` and never written to evidence or payloads). `LiteLLMBackend` receives per-call `api_key`, `PydanticAIBackend` passes leased credentials directly through a custom `provider_factory` without mutating `os.environ` (falling back to a lock-guarded env overlay only for providers that read `os.environ`), and `run_agent()` revokes the lease when the run finishes. `ExecutionPlan(profile=...)` enforces `ProfilePolicy.check_runtime()` and `ambient_credentials_allowed` in `LocalProcessOrchestrator.submit()`.

`Stager` in `provrun.stagers` defines `stage()`, `stage_skills()`, `stage_context_packs()`, `prepare_paged_dir()`, `stage_workspace()`, `stage_tools_bin()`, `mount_specs()` and `verify_inputs()`. `LocalBindStager` stages read-only `/input`, `/skills`, `/context/packs` and `/tools/bin` mounts (`0555` directories), prepares `/paged` outside `/input` via `prepare_paged_dir()`, prepares writable `/workspace`, `/output` and `/scratch` directories, and reserves the input names `_request.json` and `_paged` for isolated worker runtimes. It returns `(host_path, container_path, read_only)` bind mounts from `mount_specs(run)` and checks staged inputs, staged skills and staged context packs in `verify_inputs()`.

### Executors and catalog asset URIs

Every `provrun` execution flows through a `RunExecutor` subclass in `provrun.executors`:

- `SingleRunExecutor` executes one agent run and records `run_kind="agent"`, including optional `runtime`, `code_pin`, `image_uri` and `image_digest` metadata on `run_created`.
- `DagRunExecutor` opens one coordinator run (`run_kind="dag"`), groups questions into topological wavefronts (`wavefront_questions()`), bounds concurrent cells per wavefront with `max_parallel`, supports cross-setup `depends_on` references (`setup_name:question_id`) and can stage every upstream `/output/` artifact when `stage_all_outputs=True`. When given an `orchestrator`, each wavefront cell submits an `ExecutionPlan` through `Orchestrator.submit()` and awaits `Orchestrator.wait()`. Gap-fill matches on `runtime`, `code_pin` and `image_digest` alongside input and asset digests so runtime, code or image digest changes invalidate stale cells.
- `JudgeExecutor` (`CodeJudge`, `RubricJudge`, `ReferenceJudge`, `AgenticJudge` and `EloJudge`) scores target runs or pairwise matches and writes structured assessments or Elo votes to `provevi`.

`ModelResolver` in `provrun.models` resolves `model://`, `agent://`, `prompt://` and `skill://` URIs from the catalog and applies offline pricing overrides; the runner stages resolved `skill://` folders read-only at `/skills` through `Stager.stage_skills()`. `lint_sweep_spec()` validates a sweep YAML spec before execution without calling any model.

### Sweep files (`provr sweep`)

A sweep file runs a cartesian matrix of `setups` (expanded over `model` or `models`) and `questions` through `DagRunExecutor`. The sweep creates one coordinator run (`run_kind="dag"`) and runs each cell as a child run (`<parent>.<setup_slug>.<question_slug>-<hash>`, where `make_child_run_id()` always appends an 8-hex digest suffix and truncates slugs to stay within 128 characters). Questions may declare `depends_on` to stage an upstream question's sealed `/output/response.txt` via its pinned bundle URI, recording `depends_on_runs`. With a SQLite store and `skip_existing: true` (the default), matching completed cells are reused without re-calling the model.

```yaml
run:
  org: acme
  domain: eval
  env: dev
  actor: alice@example.com
  bundle_scheme: run
  store: sqlite:///evidence.db
setups:
  - name: qa
    backend: litellm
    models: [openai/gpt-4o-mini, anthropic/claude-3-5-haiku]
questions:
  - id: q1
    prompt: Extract Q4 revenue.
  - id: q2
    prompt: Verify the extracted figure.
    depends_on: [q1]
```

### Name the experiment

An experiment is a folder in the catalog that holds `experiment.yaml`, and each commit of the folder is a version. [provevi's page](provevi.md) says how to write one. A run file names it at the top, beside `agent`:

```yaml
experiment: experiment://acme/risk/dev/credit/revenue
agent:
  ...
```

As the run starts, provrun first asks the broker for the experiment, in the mode `pinned_read`. The stub broker allows the run's own experiment, and checks its org and environment as it checks an input's. So a run in `dev` cannot name an experiment whose URI says `prod`.

A refusal is evidence, as an input's is. The run opens, and its first steps after `run_created` are `access_requested` and `access_denied` for the experiment. Then the run fails. Nothing reads the experiment, so `run_created` does not name it, and the run is not one of the experiment's runs.

The two access events name the experiment. `prove show RUN` shows them in any store, and `prove access RUN` shows the refusal in a SQLite store. `prove experiment show`, which needs a SQLite store too, does not count the run among the experiment's runs. A parent run that the store does not hold still stops the run before its folder is made, and then the refusal is not recorded.

A selector other than a commit, such as `?at=branch:prod`, can name another branch, and so another environment. So the stub allows an experiment with such a selector only if the run's `allow` list names it, selector and all.

Some stores take a branch name where a commit goes, so a `commit:` selector needs an entry too, unless its value looks like a commit ID. A commit ID here is 7 to 64 hex digits, in lower case. An experiment with no selector, or pinned to such an ID, needs no entry. A branch named like a commit ID, such as `deadbeef`, still gets past this check. "Known limits" below says more.

The broker decides before the run folder exists, so the run records its decision once it opens. For a grant, `access_requested` and `access_granted` for the experiment are the run's first steps after `run_created`, with the purpose `experiment`. A grant that has expired by then is written as `access_denied`, and the run fails.

A broker that you pass in decides the experiment too, so its allow list must name it. Its `decide` gets a `RunScope` for the experiment, which holds the run's ID, org, domain, environment and actor, and nothing else. A broker that reads anything more stops the run with `RunSettingError`. So does a broker whose grant is for another URI or mode than the experiment's.

Then provrun pins the experiment through the run's catalog, so the catalog's checks and hooks see the read. `run_created` records `experiment`, `experiment_pin` and `experiment_sha256`, plus `experiment_project` and `experiment_type` when `experiment.yaml` sets them. When a run names a `project` or a 5-segment `app`, `run_created` records the project and app fields below:

| Key | Meaning |
|---|---|
| `experiment` | The 5-segment `experiment://org/domain/env/project/exp_name` URI as the run file wrote it, inherited from the app's or project's `default_experiment`, or resolved to the default experiment (`experiment://<org>/<domain>/<env>/default/default`). |
| `experiment_pin` | The URI pinned to the version, with `?at=commit:...`. |
| `experiment_sha256` | The SHA-256 of `experiment.yaml` at that pin. |
| `experiment_project` | Owning 4-segment `project://` URI declared in `experiment.yaml`. |
| `experiment_type` | Optional freeform compatibility `type` declared in `experiment.yaml`. |
| `project` | Optional 4-segment `project://` URI of the cataloged project this run belongs to. |
| `project_sha256` | SHA-256 of the project's canonical manifest in catalog configuration. |
| `app_instance` | Optional 5-segment `app://org/domain/env/project/app_name` URI of a user-facing app. |
| `app_sha256` | SHA-256 of the app's canonical manifest in catalog configuration when `app_instance` is set. |
| `profile_pin` | Optional pinned `profile://org/domain/env/name?at=commit:...` URI that governed the run. |
| `surface` | Optional app access surface label (such as `react_app`, `cli` or `api`) validated against the app and profile. |
| `session_id` | Optional multi-turn interaction session identifier indexed in `provevi` Schema v8+. |
| `execution_id` | Optional orchestrator execution identifier indexed in `provevi` Schema v10. |
| `attempt_index` | Optional positive integer attempt number within `execution_id`. It defaults to `1` when `execution_id` is non-empty. |
| `runtime` | Optional execution runtime (`bwrap`, `sandbox_exec`, `single_container`, `subprocess`, `in_process`, or `none`). |
| `code_pin` | Optional pinned `code+pkg://` commit URI for a workflow worker run. |
| `image_uri` | Optional pinned `image://` URI resolved for a `single_container` run. |
| `image_digest` | Optional OCI image digest (`sha256:...`) verified for a `single_container` run. |

A URI with no `?at=` names the newest version, and one with `?at=commit:...` names that version. `prove verify --config` reads the experiment at the run's pin and checks its hash. `prove experiments` lists the experiments that runs name. An experiment that cannot be pinned stops the run before the run folder is made, with `RunSettingError`.

An unrooted `file` store (or a rooted `file` store with `versioned: false`) has no commits and cannot pin one, while a rooted `file` store (`versioned: true`, the default) commits folders under `.provcat/` and pins them normally. [Step 15 of the tour](provrun-tour.md#step-15-name-the-experiment-a-run-belongs-to) runs one experiment at two versions. See [Nouns and URIs](nouns-and-uris.md) for full precedence rules.

A run that another run starts names its parent. `run_agent(..., parent_run=parent.run_id)`, the same argument to `run_file` or `start_run`, or `provr run run.yaml --parent-run RUN_ID`, records `parent_run` in `run_created`. Without it, `run_created` has no `parent_run`.

The parent must be a run that the child's evidence store holds. For the file store, that is a run under the runs root. For a SQLite store, it is a run in the store's file. Otherwise the run stops with `RunSettingError` before the run folder is made. A store that cannot read runs back cannot be asked, so its runs take any run ID as their parent.

### Streamed replies

With `stream: true`, each backend asks for the reply in pieces. LiteLLM gets chunks, and PydanticAI gets text events, as the model makes them. The run hands each piece to `RunContext.text`, which passes it to `on_text` when one is set. A run's live feed sets it, as "Watch a run as it goes" above says.

The evidence does not record the pieces. It records each whole response once, as `model_called`, with `streamed` set, as for a run that does not stream. When the reply has text, the data also holds `first_token_ms`, the milliseconds from the request to the first piece. A reply with only a tool call has none. LiteLLM sends the token counts in the stream's last chunk, so provrun asks for them with `stream_options`. The outputs, the seal and the MLflow copy wait for the whole reply.

A stream can fail partway, after some pieces were handed on. Then its `step_failed` holds `pieces`, the number handed on, and a payload with the text so far, under `partial_response`. So the evidence holds all that a viewer of the run saw. [Step 14 of the tour](provrun-tour.md#step-14-ask-for-the-reply-in-pieces) streams a run.

## The events that each step of a run writes

Each step writes an evidence event:

1. `RunContext` makes the run ID and the run folder, and writes `run_created`. For a run that names an experiment, the broker writes `access_requested` and `access_granted` for it next, with the mode `pinned_read`. The broker decided it before the run folder was made, as [Name the experiment](#name-the-experiment) says.
2. The broker writes `access_requested`, and then `access_granted` or `access_denied`, for each input.
3. The resolver writes `context_resolved` and `snapshot_materialized`. The snapshot event holds the pinned URI and the SHA-256.
4. The stager copies each snapshot into the input folder of the run, and writes `input_staged`. It hashes each copy, and a copy that differs from its snapshot fails the run before the agent starts.
5. The backend writes `sandbox_started`, `prompt_rendered`, each `model_called`, each `tool_called`, each `code_executed` (in Code Mode) and `sandbox_completed`.
6. The stager hashes the inputs again, and writes `input_verified`. A changed input fails the run.
7. The outputter writes `output_artifact_created` for each file in the output folder. It does so for a failed run too, so the bundle holds no file that the evidence does not name.
8. `RunContext` writes `run_completed`, `run_failed` or `run_paused`, closes the evidence and writes the bundle. To write `run_paused`, pass `status="paused"` and optional `pause_data` (a mapping) to `RunContext.finish()`. Passing `pause_data` with another status or as a non-mapping raises `RunSettingError` and leaves the run open.

provrun reads and writes only through the `Catalog` that it is given. So every lookup, pin, fetch, snapshot, write and commit of a run goes through the hooks of that catalog. An orchestrator passes its hooks to that catalog, as "Hooks from a program" in [the reference](reference.md#hooks-from-a-program) shows.

If a step raises an error, provrun writes `step_failed` with the error, and the run fails. The evidence of a failed run is still complete, and it verifies. `EVENT_TYPES` in `provrun.evidence` also lists `human_approval_requested`, `human_approval_granted`, `human_approval_denied`, `human_wait_opened`, `human_wait_resolved`, `human_steered`, `attempt_recovered`, and `unsafe_effect_ambiguous` for human-in-the-loop (HITL) and durability events. In `provevi.live`, plain `wait_id`, `policy_rule`, `grant_id`, `decision`, and `kind` values show at `names`, along with integer `attempt_index` and `fencing_epoch` values. Valid SHA-256 digests in `response_schema_sha256` and `response_sha256` show at `usage`. Prompt, `ui_doc`, context, response, and actor body fields inside event data appear only at `bodies`.

Built-in HITL response models (`ApprovalResponse`, `QuestionResponse`, and `ChoiceResponse`) live in `provrun.hitl`. The module validates Draft 2020-12 schemas with remote `$ref` disabled and forbids `$id`, `$dynamicRef`, and `$recursiveRef`. Local `$ref` pointers must start with `#/$defs/` or `#/definitions/`, follow the fragment decoding rules in RFC 6901 §6, and pass cycle checks. Schema and response caps are `MAX_SCHEMA_BYTES` (65,536), `MAX_SCHEMA_DEPTH` (16), `MAX_SCHEMA_NODES` (1,024), `MAX_EXPANDED_SCHEMA_NODES` (2,048), `MAX_INT_BITS` (1,024), `MAX_RESPONSE_BYTES` (262,144), and `MAX_RESPONSE_DEPTH` (16). Regex caps are `MAX_PATTERN_LENGTH` (256), `MAX_PATTERN_MATCH_CHARS` (1,024), `MAX_PATTERN_REPEAT` (64), `MAX_PATTERN_FIXED_TOTAL` (256), `MAX_PATTERN_TOP_ALTERNATIONS` (4), `MAX_PATTERN_GROUP_ALTERNATIONS` (2), `MAX_PATTERN_PROPERTIES_PER_OBJECT` (4), and `MAX_REGEX_EVALUATIONS` (256).

The module `provrun.ui_doc` compiles pure-data constrained Markdown and seven tags (`<Callout>`, `<Table>`, `<Artifact>`, `<Diff>`, `<Field>`, `<Choice>`, and `<Confirm>`) into a typed JSON AST. It rejects raw HTML, `on*` event attributes, template expressions outside code spans, image embeds, fenced code blocks, link reference definitions, and unsafe artifact paths. For omitted required schema fields, `compile_ui_doc` appends generated fallback controls. When `text` is `None`, it generates controls for required fields first and then optional fields. Document and table limits are `MAX_UI_DOC_BYTES` (65,536), `MAX_UI_DOC_NODES` (512), `MAX_TABLE_ROWS` (200), `MAX_TABLE_COLUMNS` (32), and `MAX_TABLE_CELL_CHARS` (1,024).

`WorkflowContext.step()` and `async_step()` accept optional `key` and `semantics` parameters routed through a `ContextVar`-scoped `EffectInterpreter` (`provrun.effects`) in `live`, `recovery`, or `historical_replay` mode. Keyed steps hash `(execution_id, key)` and canonical arguments, then save each result as a content-addressed `effect://<effect_key>.<response_sha256>.json` blob (`0o600`) inside a host-only `0o700` folder. Before replay, the interpreter opens the blob with `O_NOFOLLOW`, rejects non-regular files and hardlinks, and checks `response_sha256`. A digest mismatch raises `ProvrunError`. On replay or conflict, the interpreter raises these errors:

- `RunSettingError` for mismatched `tool_name`, `server_uri`, `semantics`, or argument digests, plus unkeyed steps or unrecorded effects in `historical_replay`.
- `UnsafeEffectAmbiguousError` for `ambiguous` effects and interrupted (`started`) or `failed` `unsafe_to_retry` effects.
- `ExecutionFencedError` for foreign executions or retryable effects still in flight.

`WorkflowContext.human_ask()` validates the response schema and `ui_doc`, opens a `provrun_waits` row, and raises `RunPausedSignal` so the runner seals the attempt with `run_paused`. In `historical_replay`, it raises `RunSettingError` for new or active waits. It enforces `human_in_loop` policy floors monotonically (`default_deadline_seconds` and `forbid_self_approval=True`), even when `human_in_loop.enabled` is `false`. On resume, `human_ask()` checks the stored wait against `kind`, the response schema digest, `prompt_text`, `required_roles`, and `forbid_self_approval`. It then returns the validated JSON response value without opening a second wait. These errors stop replay:

- `RunSettingError` for mismatched wait fields or an active wait that weakens `forbid_self_approval`.
- `ExecutionFencedError` for self-approved waits (under `forbid_self_approval=True`), cancelled or timed-out waits, missing payloads, or approval status mismatches.

`BrokerGateway` (`provrun.mcp_gateway`) enforces `ProfilePolicy.human_in_loop` approval rules before it dispatches MCP calls. It also gates non-`read_only` tools when `ProfilePolicy.authority_default_level` (compiled from `authority.default_level`) is `L4_APPROVED_HIGH_IMPACT_ACTION`. When `runner.py` finds an active `EffectInterpreter` for the execution, it passes `execution_store`, `store_execution_id`, `attempt_id`, `fencing_epoch`, `journal`, `requested_by_principal_id`, and `requested_by_actor` to `BrokerGateway.register_session()`. `BrokerGatewaySession.effective_store_execution_id()` returns `store_execution_id` when set, or `execution_id` otherwise. When rules match, the gateway intersects non-empty `required_roles` (disjoint sets return `HTTP 403`) and applies the strictest deadline and `forbid_self_approval`.

When a tool call matches a gate, `BrokerGateway` requires an attached `ExecutionStore` (or returns `HTTP 403`) and writes a `planned` row in `provrun_effects`. It then opens an `approval` wait (`wait_key="policy:<effect_key>"`), emits observed `human_wait_opened` and `human_approval_requested` events, and raises `HumanWaitPending` (`status_code=202`, `rpc_code=-32005`). `handle_jsonrpc()` returns `HTTP 202`, while `broker_gateway_toolset()` and direct host MCP toolsets raise `RunPausedSignal`. If a `waiting_human` reply lacks a non-empty `wait_id`, `broker_gateway_toolset()` raises `McpGatewayError` with status `502`.

On resume, the gateway checks ownership, `kind="approval"`, `grant_id`, `ApprovalResponse` (`approved=True`), monotonic `forbid_self_approval`, and the planned effect tuple `(execution_id, server_uri, tool_name, request_sha256)`. It consumes the grant atomically (`grant_consumed=True`) through `claim_effect_start()` before it calls the upstream server. If a claimed upstream call fails, the gateway marks an `unsafe_to_retry` effect `ambiguous` (and emits `unsafe_effect_ambiguous`), and marks other effects `failed`.

Sandboxed workers and Code Mode turns request non-approval waits (`form`, `clarification`, or `artifact_review`) through `POST /api/v1/broker/{execution_id}/human/ask`, `/tools/bin/mcp-call human ask`, or `provrun_tools.human.ask()`. The route requires bearer authentication (`allow_api_key=False`), rejects `Transfer-Encoding` (`501`), and requires an attached `ExecutionStore` (`501`). It forbids query parameters, path traversal, and `kind="approval"` (`403`). It defaults `clarification` schemas to `QuestionResponse` and adds a host prefix to keys as `worker:<key>` or `worker:auto:<seq>`.

The route validates prompts, schemas, `ui_doc`, context, `required_roles` (max 64), and policy ceilings. It returns `HTTP 202` while the wait is active, `HTTP 200` on replay, and `HTTP 409` on field mismatches or `rejected`, `timed_out`, or `cancelled` waits. On replay, it enforces monotonic `forbid_self_approval`. It returns `HTTP 403` if a caller weakens `True`, an active wait does not enforce `forbid_self_approval` under policy `True`, or a resolved wait was self-approved.

Inside sandboxes, `mcp-call` (for `human ask` and gated MCP calls) and `provrun_tools` (`HumanWaitPaused`) exit with code `75` (`EXIT_CODE_PAUSED`) on `HTTP 202`. `TraceImporter` (`provrun.worker_protocol`) accepts `WORKER_PAUSE_EVENT_KINDS` (`"checkpoint"`, `"paused"`), stores `last_checkpoint` and `last_pause`, and emits `trace_imported` with `confidence="parsed"`. `run_sandboxed_worker()`, `run_container_worker()`, and `CodeSandboxSession` verify exit `75` with `verify_host_pause_exit()` against an active host `provrun_waits` row for `effective_store_execution_id()`. `WorkflowBackend` checks `EffectInterpreter.execution_id` against `effective_store_execution_id()` and forwards `execution_store`, `attempt_id`, and `fencing_epoch` to `code+pkg://` workers.

When `verify_host_pause_exit()` finds that row, `run_sandboxed_worker()` and `run_container_worker()` raise `RunPausedSignal`. `CodeSandboxSession.execute()` sets `CodeTurnResult.paused=True` with `wait_id`, `wait_key`, and `wait_kind`, and `code_mode_toolset()` turns that result into `RunPausedSignal`. If no row matches, the worker helpers raise `ProvrunError`, but `CodeSandboxSession.execute()` returns `CodeTurnResult` with `exit_code=75` and `paused=False` (so `code_mode_toolset()` returns `inline_output`).

Resumed workers receive host-staged `/input/_checkpoint.json` and `/input/_wait_response.json` files (`0o444`) written by `write_worker_resume_files()` (or the `checkpoint` and `wait_response` arguments of `run_sandboxed_worker()` and `run_container_worker()`). The writer rejects symlink `/input` directories, symlink or non-regular target files, and hardlinks. If `/input` is read-only (for example `0o500` or `0o555`), the writer adds owner write permission temporarily and restores the original mode before it returns.

`provrun.checkpoints` stores checkpoint blobs (`checkpoint://<kind>.<sha256>.blob`, mode `0o600`) inside a host-only `0o700` directory outside all sandbox mounts. Here `<kind>` is `messages`, `scratch`, or `workspace`. `write_checkpoint_blob()` writes a new file with `O_CREAT | O_EXCL | O_NOFOLLOW`, checks ownership and `0o700` mode on the blob directory on POSIX, enforces `max_bytes`, and returns `(uri, sha256)`. `read_checkpoint_blob()` checks `O_NOFOLLOW`, regular single-link files, ownership, `0o700`/`0o600` modes, `max_bytes`, optional `expected_kind` and `expected_sha256`, and the SHA-256 digest. Both functions default `max_bytes` to `MAX_CHECKPOINT_MESSAGES_BYTES` (32 MiB).

`snapshot_scratch_turns()` archives regular single-link files under `/scratch/turns/`, and `restore_scratch_turns()` extracts them back. `snapshot_workspace_delta()` archives added, content-modified, and deleted regular single-link files in `/workspace` relative to `baseline_dir` (`WORKSPACE_DELTA_SCHEMA = "provrun-workspace-delta-v1"`). `restore_workspace_delta()` applies those deltas and allows 1 extra entry and 1 MiB for `manifest.json`. Snapshot helpers skip symlinks, hardlinks, and special files.

Restore helpers enforce `MAX_SNAPSHOT_FILES` (4,096), `MAX_SNAPSHOT_UNCOMPRESSED_BYTES` (64 MiB), and `MAX_SNAPSHOT_ARCHIVE_BYTES` (32 MiB), and they bound gzip decompression as they stream it. They reject non-regular tar entries, path traversal, directory deletions, and symlinks or non-regular targets. When a Docker container runs under a different UID or GID than the host, pass `uid_differs=True`. `restore_scratch_turns()` then restores `0o755` for directories and executables and `0o644` for files, while `restore_workspace_delta()` restores `0o777` for directories and executables and `0o666` for files.

`PydanticAIBackend` runs execution through `Agent.iter()`. When an `EffectInterpreter` is active or `ProfilePolicy.human_in_loop.enabled` is `true`, `PydanticAIBackend` also accepts `DeferredToolRequests` as an output type. An interpreter comes from `use_effect_interpreter()` or `PydanticAIBackend(effect_interpreter=...)`, and `use_effect_interpreter()` wins if both are set. Checkpointing and steering run only when an `EffectInterpreter` is active and the mode is not `historical_replay`.

Before each `ModelRequestNode`, the backend peeks `provrun_steer_inbox` with `list_unconsumed_steer()`. It appends `UserPromptPart` entries (`[Human steering #<seq>]: <body_text>`) and `provrun_steer_ids` metadata, then commits a fenced `provrun_checkpoints` row (`backend_kind="pydantic_ai"`). Each checkpoint stores message history plus optional `/scratch/turns/` and `/workspace` delta snapshots (diffed against `RunSpec.workspace_source_dir`). After the commit, the backend calls `mark_steer_consumed()` under `fencing_epoch`, or falls back to `drain_steer_inbox()` when `mark_steer_consumed()` is absent. It then emits `observed` `human_steered` events with `body_text` and author fields in `payload`.

`PydanticAIBackend` also commits checkpoints after later `ModelRequestNode` turns, on `RunPausedSignal`, on `DeferredToolRequests`, and after completion when new messages appear. On `DeferredToolRequests`, it requires an active `EffectInterpreter` and raises `RunSettingError` if none is active. It commits a checkpoint first and opens one batched `provrun_waits` row (`wait_key="deferred:<turn>:<hash>"`), where `<hash>` is the first 16 hex digits of the sorted request SHA-256. The wait uses `kind="approval"` for approvals only and `kind="form"` when deferred calls appear. The backend then emits `human_wait_opened` (and `human_approval_requested` for `kind="approval"`) and raises `RunPausedSignal`.

When a tool raises `RunPausedSignal` (from `broker_gateway_toolset`, hybrid direct MCP tools, or Code Mode exit `75`), the backend records each pausing `tool_call_id` in `provrun_pause` metadata. If message history is not empty, it checkpoints those messages plus `/scratch/turns/` and `/workspace` snapshots before it re-raises `RunPausedSignal`.

On resume, `PydanticAIBackend` restores and verifies the latest `pydantic_ai` checkpoint and reconciles any persisted `provrun_steer_ids` before it strips that metadata. It validates resolved wait responses and enforces monotonic `forbid_self_approval` across the wait state and compiled `human_in_loop` policies. It denies untracked sibling calls that a sibling pause interrupted instead of auto-approving them. After checks pass, it restores `/scratch/turns/` and `/workspace` deltas (with `CodeSandboxSession.uid_differs` when a session is attached) and passes restored `turn_<id>` log IDs to `CodeSandboxSession.reserve_turn_ids()`. A checkpoint with `workspace_snapshot_uri` requires a writable `run.workspace_dir`.

In `historical_replay`, a completed checkpoint that ends in a text `ModelResponse` with no unpaired tool calls replays offline without touching `/scratch` or `/workspace`. It emits `trace_imported`, writes `/output/response.txt`, and returns zero usage. Otherwise, live model calls, new waits, active waits, deferred waits, and interrupted external tool calls fail closed with `RunSettingError`.

In the PydanticAI backend, one PydanticAI capability writes `model_called` and `tool_called`. A capability is PydanticAI's hook on each step of an agent run. It records:

- each model request, streamed or not, as `model_called`, with `streamed` and `answered_by` in its data. In a run with `stream: true`, a request that returned text also has `first_token_ms`. Behind a fallback model, `answered_by` names the model that answered;
- each call of a function tool as `tool_called`, also for a tool that another capability adds;
- a call that waits for approval as `tool_called` with `deferred` set, and again when it runs;
- the output tool, when the agent answers through one, as `tool_called` with `output_tool` set;
- each tool that the provider ran itself, such as a web search, as `tool_called` with `provider_run` set and confidence `parsed`. provrun sees only the provider's account of such a call.

The backend gives text output and no provider tools, so its runs have neither of the last two. Other code can pass the capability, `evidence_capability`, to its own agent, and stream. Step 17 of the [tour](provrun-tour.md) streams Claude Haiku this way. In a streamed request, the output tool's event comes before the `model_called` that asked for it.

Each `model_called` event lists the tool calls that the model asked for, under `tool_calls`. The list includes a call to an unknown tool, or a call with bad arguments. PydanticAI refuses such a call before the tool runs, so it has no `tool_called` event.

The PydanticAI agent sees `/input` read-only, `/output` and `/scratch` (plus read-only `/paged` when `provcat_ro_prefixes` is set, and brokered MCP tools via `broker_gateway_toolset` when `mcp_servers` or `provcat_ro_prefixes` is set). If the agent tries to write to `/input`, the sandbox refuses. The refusal is in the evidence as `step_failed`, and the model gets the refusal as a message, so it can try another way.

## What the evidence holds

The run folder holds the evidence:

```
<run folder>/evidence/events.jsonl       one event on each line
<run folder>/evidence/payloads/<sha256>  prompts, responses and tool calls
<run folder>/evidence/manifest.json      the hash of the last event, written at the end
<run folder>/output/                     the outputs
<run folder>/input/                      the staged inputs, not in the bundle
<run folder>/scratch/                    working space, not in the bundle
```

Each event holds the SHA-256 of the line before it. `provr verify` checks these things, by calling provevi, which also has the command `prove verify`:

- the chain, and the sequence number of each event
- that the first event is `run_created`, and that the last event is `run_completed`, `run_failed` or `run_paused`
- that the manifest counts every event and ends at the last one
- that every event and the manifest belong to the run of the folder
- the payloads, by their SHA-256, and that the payload folder holds exactly the payloads that the manifest lists
- that the output folder holds exactly the recorded outputs, with the recorded SHA-256
- that each output is a regular file, recorded once, and named by the reference of its event

If someone changes, removes, adds or reorders an event, or changes a payload or an output, the check fails.

The local check proves that the folder is consistent. But someone who can write the folder can write a consistent false record. If the run has a committed bundle, `provr verify RUN --config CONFIG` also reads the events and the manifest from the commit, and compares them with the folder. The file `bundle.json` in the run folder names the commit.

Someone who can write the folder can delete that file. So a checker who does not trust the folder passes the commit with `--bundle URI`. `--require-bundle` fails a run that has no commit to compare with.

The runs root is `~/.local/share/provrun/runs`, or `$XDG_DATA_HOME/provrun/runs` if that variable is set. The environment variable `PROVRUN_RUNS` or the option `--runs` changes it. The option `--store` chooses the evidence store, as in `provr --store sqlite:///evidence.db run run.yaml`. For `provr run`, it takes the place of the run file's store. `provr show` reads the events from it, and `provr verify` also checks the run as the store holds it.

provrun also opens an OpenTelemetry span for each step, with the names of the GenAI semantic conventions. Each step's event holds two kinds of value in its data:

- `started_at`, the time the step began, in the same form as the event's `time`, which is the time it ended. It is there with or without tracing, and in `step_failed` too.
- `trace_id`, `span_id` and `parent_span_id`. provrun's spans come from its own tracer provider, which "Control of library telemetry" below describes, so a run's events hold them. `parent_span_id` names the span of the step that holds this one. A recorder used outside a run, with no tracer provider, gives none of the three. So does a span that a provider's sampler drops. The recorder sets these four keys, and drops any value a step gives for them.

Each run is one trace. `run_agent` opens a root span named `run` before it writes `run_created`, and ends it after the event that ends the run. Its attributes name the run and the agent. Its status is an error when the run fails.

Each top-level step is the root span's child, so its `parent_span_id` is the root span's ID. `run_created`, and `run_completed`, `run_failed` or `run_paused`, hold the root span's `trace_id` and `span_id`, so a reader finds the root without a guess. Their times are the run's start and end. The root span starts a new trace even when the program that calls `run_agent` has a span open.

A tool that the provider ran gets a span too, as a child of the `model_called` span whose response reported it. provrun did not see the tool run, so the span marks only where the call sits, and the event has no `started_at`. Its event still comes after that `model_called`.

The names are those of release 1.37.0 of the semantic conventions. The GenAI conventions have since moved to their own repository, `open-telemetry/semantic-conventions-genai`, which has no release and no schema URL yet. So provrun claims no schema URL. `provrun/otel.py` keeps every name in one place.

LiteLLM's OpenTelemetry loggers, such as `otel`, `logfire` and `arize`, make no span of their own when a span is active. They write onto the active span, which is provrun's `model_called` span, often after that span ended. So the LiteLLM backend sets `USE_OTEL_LITELLM_REQUEST_SPAN=true` before each call, and those loggers make their own span. The setting stays for the rest of the process. If you set that variable yourself to another value, provrun keeps it and warns. A run empties LiteLLM's callback lists, as "Control of library telemetry" below says, so the setting has an effect only on a logger that is added during a call.

The evidence has two modes. In the strict mode, a lost event stops the run. provrun still closes the evidence, writes the manifest and the bundle, and then raises the error. In the lenient mode, provrun warns and goes on. In both modes, the manifest marks the evidence as incomplete and names each lost event.

A run in the `dev` environment is lenient by default, and a run in any other environment is strict. The option `--mode` changes it.

## Control of library telemetry

The libraries that a run loads can record or send data by themselves, such as LiteLLM's callbacks or MLflow's autolog. In a controlled run, the evidence must be the only record, unless the operator approves another. The operator writes a telemetry policy, which [provevi's page](provevi.md#check-a-telemetry-policy) describes. Phase 3 of [provevi's plan](provevi-plan.md) gives all the steps.

provrun does steps 2 to 10. The steps record the telemetry variables and own the providers. They turn off MLflow, LiteLLM's callbacks, PydanticAI's instrumentation and the loggers' debug levels. They find what cannot be turned off, and check again during the run. Step 9 keeps a run's spans and sends them to the places the policy approves. It copies a sealed run into MLflow, through the copy of Phase 4.

**Where the policy comes from.** In order:

1. the `policy` argument of `run_agent`, `run_file` or `run_file_sync`, or `provr run --policy FILE`;
2. the file that the environment variable `PROVRUN_TELEMETRY_POLICY` names;
3. otherwise, a policy that approves nothing.

A run file cannot name the policy file, because the operator owns it. The run file's `telemetry` section can only narrow the policy. A section that would widen it fails the run before the run folder is made.

**The environment.** The telemetry variables are the user's configuration. `OTEL_EXPORTER_OTLP_ENDPOINT` and its headers name a collector. `MLFLOW_TRACKING_URI` names a tracking server or a database. `LOGFIRE_TOKEN` names a Logfire project.

So a run leaves them as they are, credentials included. provrun sends the run's spans where they point, when the policy approves, as "Where a run's spans go" below says. Libraries do not act on them, because the steps below turn the libraries' own telemetry off.

Before the backend loads its library, provrun sets only these settings. None of them names a destination:

- `LITELLM_LOCAL_MODEL_COST_MAP=True`, `LITELLM_LOCAL_ANTHROPIC_BETA_HEADERS=True` and `LITELLM_MODE=PRODUCTION`. With these, LiteLLM fetches no price table and reads no `.env` file when it is imported. A user who keeps keys in a `.env` file for LiteLLM must load it before the run.
- `LITELLM_LOG=ERROR`, because with no value LiteLLM's log handler takes every level, and `PYDANTIC_AI_NO_BANNER=1`.
- `MLFLOW_USE_DEFAULT_TRACER_PROVIDER=true` and `MLFLOW_DISABLE_TELEMETRY=true`, so that MLflow keeps off provrun's provider and sends no usage reports.
- `LOGFIRE_SEND_TO_LOGFIRE=false` and `LOGFIRE_CONSOLE=false`, the off switches of a Logfire that a library configures for itself.

provrun sets them again as each run starts, so a value changed during one run does not reach a run that starts later. It puts back what the user had when the last run that is going on ends.

`OTEL_SDK_DISABLED` stays as the user set it. provrun makes its own providers live even when it is set, so that its spans still record.

**What a run records about the variables.** `run_created` lists each variable of the `OTEL_*`, `LOGFIRE_*`, `MLFLOW_*` and `LITELLM_*` families that is set. A variable that names a place is recorded by where it points. Such a variable's name ends in `_ENDPOINT`, `_URI` or `_URL`, or is `OTEL_SERVICE_NAME` or `OTEL_EXPORTER_OTLP_PROTOCOL`.

The value of `OTEL_SERVICE_NAME` or `OTEL_EXPORTER_OTLP_PROTOCOL`, such as `http/protobuf`, is kept if it holds only letters, digits and the marks `.`, `_`, `/` and `-`. Otherwise it is recorded as `<not recorded>`.

The value of a name ending in `_ENDPOINT`, `_URI` or `_URL` is recorded in one of these forms:

- A URL with a host gives its scheme, host and port only. The user, password, path, query and fragment are left out, because a token, a password or a local path can sit in each.
- A URL without a host, such as `sqlite:///data/mlflow.db`, gives its scheme only, as `sqlite:<path not recorded>`.
- A bare name of letters and hyphens, such as `databricks`, is kept.
- A URL with a port that is not a number is recorded as `<not recorded: not a valid URL>`.
- Any other value is recorded as `<not recorded: not a URL>`. Such values include a value with an `@` outside its user part, and a value such as `localhost:5000`, which has no `//`.

Every other variable, such as a token, a header or a key, is recorded by its name only. For example:

```json
"variables": {
  "LOGFIRE_TOKEN": null,
  "MLFLOW_TRACKING_URI": "postgresql://db.example:5432",
  "OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector.example:4318",
  "OTEL_EXPORTER_OTLP_HEADERS": null
}
```

`overridden` holds the user's own value of each setting above that the run changed, such as `"LITELLM_MODE": "DEV"`.

A library that the program imported before the run read the environment before provrun set it. The run records such libraries. Such an import is not a failure, because a program that passes in a model has imported its library already.

**The providers.** OpenTelemetry has one global tracer provider, meter provider and logger provider in a process, and each can be set once. The first run sets all three to provrun's own. provrun's spans come from its own provider, so the step events of a run hold span IDs. A step event is one that a step writes when it ends, such as `model_called`. `run_created` is not one.

provrun's tracer and logger providers refuse a processor that provrun did not add through their `add_span_processor` and `add_log_record_processor`. MLflow does this when `MLFLOW_USE_DEFAULT_TRACER_PROVIDER` is false. Code that reaches into a provider's private parts can still add one. The checks below find a global provider that was replaced.

Each refusal is written to each open run's evidence as `telemetry_blocked`. Outside a run, it is a warning. `prove telemetry RUN` lists a run's refusals.

**The libraries.** As each run starts, and again before and after each model call, provrun turns off what a library has switched on. It writes a `telemetry_blocked` event for each thing it turns off.

The event's `library` is the distribution that installed the code, the name pip knows it by, such as `opentelemetry-sdk` or `pydantic-ai-slim`. Code that no distribution installed, such as a program's own package, is named by its top module. The name takes the form that pip uses, so `my_tools` becomes `my-tools`. A program's own script, `__main__`, gets no library.

- **MLflow.** Only when the program has loaded MLflow, because the calls would load it. provrun calls `mlflow.autolog(disable=True)`. Then it calls `autolog(disable=True)` for each MLflow flavor that is on. It does so for the flavors of LiteLLM, PydanticAI, OpenAI and Anthropic too, when their library is loaded. The general call does not undo a flavor's own call, so each goes by name. Then it calls `mlflow.tracing.disable()`. As each run starts, it also calls `set_telemetry_client()`, so that an MLflow loaded before the run reads `MLFLOW_DISABLE_TELEMETRY`. The event names each flavor that was on.
- **LiteLLM's callbacks.** provrun empties all nine of LiteLLM's callback lists, such as `success_callback` and `_async_success_callback`, and the logger that a call's `logger_fn` argument leaves behind. A call's `callbacks=` argument stays in the global lists, so provrun empties them after each call too. A policy cannot keep a LiteLLM logger yet. Each sends to its own service, past the policy's levels. The one that writes to provrun's tracer provider, `otel`, does not start without LiteLLM's proxy package.
- **PydanticAI's instrumentation.** provrun sets `instrument` on the agent it builds. The agent's own value wins over `Agent.instrument_all`, so provrun leaves that class setting alone. The value is `False`, unless the policy gives PydanticAI a destination, as `pydantic-ai` or `pydantic-ai-slim`. Then it is `InstrumentationSettings` with provrun's tracer and meter providers, so PydanticAI's spans go to provrun's providers. The spans hold no binary content. They hold prompts and replies only when every one of its destinations receives bodies.

  A model passed in, wrapped in an `InstrumentedModel`, is taken out of the wrapper first, because the wrapper's settings would win. An `InstrumentedModel` deeper inside, such as in a `FallbackModel`, fails the run. PydanticAI looks only at the outer model, so the inner one would send spans to its own provider.
- **The loggers.** provrun holds the loggers `LiteLLM`, `LiteLLM Router`, `LiteLLM Proxy`, `anthropic`, `openai` and their `_base_client` children at `WARNING`, because some log request bodies at `DEBUG`. It holds `botocore` there too, which provcat uses for S3, because it logs request signatures and headers. A root logger at `DEBUG` then cannot turn them on. The event names a logger that would have logged below `WARNING`.

When the last run that is going on ends, LiteLLM's lists get back what they held before the first run. The loggers get back their levels. A callback that was added during a run does not come back. MLflow's autolog and tracing stay off, because MLflow has no call that puts them back as they were.

**What `run_created` records,** under `telemetry`:

| Key | Meaning |
|---|---|
| `policy` | The SHA-256 of the policy the run ran under, after the run file narrowed it. |
| `policy_source` | Where the policy came from. |
| `variables` | The telemetry variables that were set, as above. A credential is recorded by its name only. |
| `overridden` | The user's value of each setting that the run changed. |
| `problems` | The problems found, as below. |
| `imported_before` | The libraries the program imported before the run. |
| `destinations` | Each place that the variables name, and whether the run sends to it, as below. |
| `redirects` | The proxy and Postgres variables that were set, by name only, as below. |
| `live` | The policy's live viewer, `destination` and `receives`, both `null` with none, and `feed`, whether the run had a live feed. [Watch a run as it goes](#watch-a-run-as-it-goes) says more. |

**Problems.** A problem is something that sends past the policy, or may, and that provrun cannot turn off. As a run starts, a problem fails a strict run before the run folder is made. In lenient mode, the run warns, and `run_created` lists it under `problems`.

A run looks for each of the following as it starts:

- an approved library is installed at a version that the policy does not name;
- someone else set a global provider before provrun did. provrun's spans still come from its own provider;
- `logfire.configure()` has run. Logfire's own exporters then send to Logfire, and to the `OTEL_EXPORTER_OTLP_*` endpoint, past the policy;
- an OpenTelemetry auto-configuration is loaded, by `opentelemetry-instrument` or a distro. It sends by the environment, past the policy;
- an MLflow patch is still on after MLflow's autolog was turned off;
- MLflow cannot be turned off, such as an MLflow with no tracing module.

**Checks during a run.** Before and after each model call, provrun turns off again what came back, as "The libraries" above says. It then looks for Logfire, an auto-configuration, and a global provider that was replaced. This check takes some tens of microseconds.

At the run's end, provrun scans the modules of LiteLLM, PydanticAI, the OpenAI and Anthropic SDKs and the HTTP libraries for patches. It runs even when the run has failed with an error, but not when the run is cancelled or interrupted. A patch is a function that was there at the run's start and was replaced by a wrapper, or an MLflow patch. The scan also runs as the run starts, to note each function. A function first seen during the run, as a module loads, is not a patch.

The scan reads each function without running any library code. It takes from 200 to 350 milliseconds, by how many of these libraries are loaded. So it adds up to about 0.7 seconds to a run. It holds up the other runs in the process while it runs.

A problem found during a run is written as a `telemetry_problem` event, with the problem under `problem`. A strict run then fails at its next check. The model call or the end of the run raises the error, and the run ends with `run_failed`. A lenient run warns and goes on. Each problem is reported once to each run.

The checks look at the whole process. A problem that one run causes, such as a `logfire.configure()`, is a problem for every open run. It fails each strict one.

`prove telemetry RUN` lists the `telemetry_blocked` and the `telemetry_problem` events.

**Where a run's spans go.** A run's spans are provrun's own, one for the run and one for each step. Spans also come from a library whose instrumentation the policy approves, such as PydanticAI's. The run keeps them all, and sends them only to the places that the policy approves.

- **The evidence.** Each step's event holds its span's IDs and data, so provrun's own spans are in the evidence already. An approved library's span is written as a `span_recorded` event. The event holds the span's name, library, IDs, times, status and its names and usage attributes. Its bodies, such as a prompt, and its events go into the event's payload.
- **A library that the policy does not approve.** A span from such a library, made with provrun's provider, goes nowhere. The run writes one `telemetry_blocked` event for that library, with the path `opentelemetry.span`.

As each run starts, provrun reads the variables that name a place:

| Kind | Variables | Where provrun sends |
|---|---|---|
| `otlp` | `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` or `OTEL_EXPORTER_OTLP_ENDPOINT`, with the protocol, headers, timeout and certificate variables | The traces address, by the OpenTelemetry rules that provevi's `otlp_traces_target` gives. Nothing if `OTEL_SDK_DISABLED` is true or `OTEL_TRACES_EXPORTER` is `none`. |
| `logfire` | `LOGFIRE_TOKEN`, and `LOGFIRE_BASE_URL` | The base URL, or else the region in the token, `us` or `eu`. The token is the only header provrun adds, besides the protocol's own. Nothing if the user set `LOGFIRE_SEND_TO_LOGFIRE` to `false`. |
| `mlflow` | `MLFLOW_TRACKING_URI`, or with it unset the sqlite store's own file | No span while the run goes on. A copy of the sealed run, [below](#copy-a-sealed-run-into-mlflow). |

A place gets spans only when the policy has a destination of its kind at that endpoint. provevi's `match_destination` decides this. A place with no match gets nothing, and the run writes `telemetry_blocked` with the path `destination`.

A matched place gets provrun's spans, and the spans of each library that the policy lets feed that destination. A span's library is known by its tracer's name, its scope. provevi's `span_libraries` gives the names the policy may know it by. They come only from an installed package that ships the scope's module, such as `pydantic-ai-slim` for `pydantic_ai`.

A scope that no installed package shows, such as `com.anthropic.sdk.python` or `pydantic_ai.evil`, has no name. The policy then approves none of its spans, and the run records a `telemetry_blocked` event. The copy in MLflow decides the same way.

Each span is cut down to the level the destination receives:

- `names` keeps the names attributes;
- `usage` adds the token counts;
- `bodies` keeps everything.

Below `bodies`, a span's events and its status message are dropped, because they can hold an exception's text. Its links and its scope keep only what the level allows.

A span name can hold a prompt or a person's name. So a name that is not one or two plain words becomes the library's name, as provevi's `plain_span_name` decides. A plain word holds no `/` at all. The evidence keeps such a span name in the payload.

Below `bodies`, an attribute's text that passes as a name but is not plain is left out too, as provevi's `plain_attribute` decides. Such a text holds no URL, no user and password, no setting such as `token=x`, no path from `/` and no more than one `/`. A model's name, such as `openrouter/meta-llama/llama-3-70b`, may have more than one `/`, under a key in provevi's `MODEL_KEYS`, such as `gen_ai.request.model`. A library's plain `model` key is not one of them. A shape test cannot tell a model's name from a relative path such as `data/alice/notes`, so such a path passes under a model's key. So does each path in a list under one.

provrun sends OTLP over HTTP itself, with protobuf. Its sender reads no variable of its own. So the OTLP headers never reach Logfire, and Logfire's token never reaches the collector. It does not follow a redirect from the place.

**Certificates and headers.** provrun's sender ignores `REQUESTS_CA_BUNDLE`. It trusts the certificate that `OTEL_EXPORTER_OTLP_CERTIFICATE` names. It sends the client certificate that `OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE` and `OTEL_EXPORTER_OTLP_CLIENT_KEY` name. A headers variable cannot set `Host`, `Content-Length` or another header that would change where or how the request goes.

**Protocols.** For gRPC, provrun uses OpenTelemetry's gRPC exporter, which `provrun[otlp-grpc]` installs. OpenTelemetry for Python has no `http/json` exporter, so a run with that protocol sends nothing, and warns.

**Proxies.** Some variables send a connection to another place than its URL names. They are `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `grpc_proxy` and their lower-case forms. provrun's senders ignore them, so the spans go straight to the place the policy approved.

`run_created` lists each one that was set under `redirects`, by name only, because a proxy URL can hold a password. The list also holds `PGHOST`, `PGHOSTADDR`, `PGSERVICE` and the other Postgres variables, which matter only for the MLflow destination. A firewall that allows only the proxy then blocks the spans, and the run warns that they were not sent.

`run_created` records each place under `destinations`. For example:

```json
"destinations": [
  {"kind": "otlp", "variable": "OTEL_EXPORTER_OTLP_ENDPOINT", "url": "http://127.0.0.1:4318",
   "destination": "collector", "receives": "names", "sending": true, "note": ""}
]
```

provrun sends the spans in batches while the run goes on. It sends the rest when the run ends, after the run's own span has ended, to all places at once.

The run's end waits up to about ten seconds in all, for any number of places. It waits in a thread, so the event loop goes on. The `OTEL_BSP_*` variables do not change the batches. A request that started before the run's end, and a gRPC call, keep their own timeout, from `OTEL_EXPORTER_OTLP_TIMEOUT`. A place that cannot be reached gives a warning with the number of spans lost. The run does not fail, and its evidence does not record the loss, because the evidence is closed by then.

### Copy a sealed run into MLflow

MLflow gets a copy of the run, not its spans as they end. The place is the policy's `mlflow` destination that matches `MLFLOW_TRACKING_URI`. With the variable unset, a destination with no endpoint names the sqlite evidence store's own file. With neither, a run copies nothing.

As the run starts, provrun matches the place, and records it under `destinations` in `run_created`. A place that the policy does not approve is a `telemetry_blocked` event, and gets nothing.

So is an approved place that a variable could move. For an http or https place, that is a proxy variable or one that changes which servers the copy trusts, such as `REQUESTS_CA_BUNDLE`. For a Postgres or MySQL place, it is one of that database's variables, such as `PGHOST`. provevi's `refuse_redirects` gives the list.

The event names the variable, and records only the scheme, host and port of its URL, so no password or local path. A file store has no file for MLflow's tables, so a run with the file store and no variable copies nothing, and warns.

When the run is sealed, provrun calls provevi's `copy_run` in a process of its own, with the user's variables. The copy changes variables and loaded modules while it works, and these do not reach another run of the program.

It reads the run back from the store and checks its chain. Then it writes one MLflow run and one trace, cut to the level the destination receives. [provevi's page](provevi.md#copy-a-run-into-mlflow) gives its rules. A failed run is copied too, but a cancelled or interrupted run is not copied.

The summary of `provr run`, and `outcome.mlflow`, say where the copy went:

```json
"mlflow": {"destination": "own", "receives": "names", "copied": true,
           "tracking_uri": "sqlite:////tmp/provrun-tour/mlflow-evidence.db", "experiment_id": "1",
           "mlflow_run_id": "...", "trace_id": "tr-...", "spans": 7}
```

The run's end waits for the copy, for 120 seconds at most, `COPY_SECONDS` in `provrun.destinations`. If you do not set them, MLflow retries a server twice, and waits 20 seconds for each answer. A copy that fails, or takes too long, gives a warning, and the summary has `"copied": false` with the error. The run does not fail, because its evidence is sealed by then. `prove mlflow RUN` makes the copy again, once the cause is fixed. Step 13 of [the tour](provrun-tour.md) makes a copy.

## The stub broker

The stub broker grants a URI if all of these are true:

- The URI, without its selector, is an input of the agent, the run's experiment, or in the `allow` list. An `allow` entry that ends with `/` allows every URI under it.
- A URI with a selector, such as `?at=branch:prod`, is in the `allow` list with that same selector. A selector can name another branch, and the branch is often the environment.
- The mode is `mounted_snapshot`, a read-only snapshot of an input for the agent, or `pinned_read`, a read of one version of the run's experiment that provrun makes itself. The stub grants no other mode. An input that asks for `pinned_read` stops the run with `RunSettingError`, because the agent sees its inputs.
- For a logical URI, of the form `scheme://org/domain/env/...`, the org and the environment are those of the run.
- For a physical URI, the run is in the `dev` environment. A URI is physical if its scheme names a store of the catalog. The store can be built in, such as `file` or `s3`, or added by the configuration, such as `lakefs-acme`. A physical URI names no environment, so the stub does not grant one in `staging` or `prod`.

## The bundle

If the run file sets `bundle_scheme`, provrun writes the bundle through provcat to `<scheme>://<org>/<domain>/<env>/<project>/<experiment>/<run ID>` (taking `(org, domain, env, project, experiment)` from the resolved experiment URI), and commits it. The scheme must be a logical scheme in the provcat configuration. For example, this scheme puts bundles in a versioned bucket named `runs`:

```
schemes:
  run:
    parts: [org, domain, env, project, experiment, run_id]
    rest: path
    target: "s3://runs/{ref}/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}"
    ref: main
```

provrun prints the pinned URI of the commit. Another run can commit the same branch first and take in this bundle. Then provrun reads the newest commit, and accepts it if it holds this bundle.

If the store for bundles is an unrooted `file` store (or a rooted `file` store with `versioned: false`), which has no commits, provrun writes the bundle and says that it is not pinned. A rooted `file` store (`versioned: true`, the default) commits the bundle under `.provcat/` and returns a pinned `?at=commit:<sha256>` URI. A bucket for bundles must have versioning on. Otherwise the commit fails, and so does the bundle. If the bundle cannot be written or committed, a strict run fails, and a lenient run warns.

## Known limits

| Limit | What to do |
|---|---|
| `StubBroker` checks only an allow list and environment. | Pass a `ProfilePolicy`, `profile_pin`, `secrets_manager` or `ResourceBroker` for profile-enforced authorization. |
| The stub tells a commit from a branch by its look: 7 to 64 hex digits in lower case. GitHub takes a branch name where a commit goes. So a branch named like a commit ID, such as `deadbeef`, passes as a commit. An experiment in GitHub at `?at=commit:deadbeef` then reads that branch with no `allow` entry. lakeFS refuses a `commit:` selector, and Hugging Face checks that the commit it finds starts with the value. The run still records the commit that it read. | Do not name a branch with hex digits only. A real broker should ask the store whether the name is a commit. |
| Snapshots and staged inputs are read-only, so `rm -rf` cannot delete them. | Run `chmod -R u+w` on the folder first. |
| Snapshots are never deleted. | Delete old folders under `<cache>/.provcat/snapshots` when no run uses them. |
| LiteLLM can print a warning that a logging coroutine was never awaited. | Ignore it. It comes from LiteLLM's logging, after the run ends. |
| PydanticAI printed a banner about Logfire in a terminal if a program imported it before a run. | Set `PYDANTIC_AI_NO_BANNER=1`. A run sets it before the backend loads PydanticAI. |
| Direct `in_process` (and CLI `--runtime none`) runs do not guard the network. A run without sandbox isolation can reach any host the machine can. | Run isolated `code+pkg://` workers under `bwrap` (`--unshare-net`), `sandbox-exec` (`(deny network*)`) or Docker (`--network=none`), or enforce egress with a host firewall. |
| A copy into MLflow that fails is a warning only, and the evidence does not record it. | Read the summary's `mlflow` part, and run `prove mlflow RUN` again once the cause is fixed. |
| A span that a place did not get is a warning only, because the run's evidence is closed when the last spans are sent. | Watch the warnings, or the place's own logs. |
| A library is known by the name of its tracer, if an installed package ships that module. Code that names its tracer after a module of an approved library, such as `litellm`, has its spans kept and sent as that library's. | Approve only libraries whose code you run. A container is the boundary for the rest. |
| A library's span made in a thread that lost the run's context starts a new trace. It goes to no run, so it is neither kept nor sent. | None yet. |
| The scan for patches looks only in the libraries named above, and finds a function replaced by a wrapper. A library that changes a function in place, or patches another library, is not found. A Logfire configured with `local=True` is not found either. | The checks catch the known paths. A container is the boundary for the rest. |
| The scan finds a patch only on a library that was loaded when the run started. `provr run` starts with no backend loaded. So a library that is loaded during the run, and patched by an import hook as it loads, is not found. Only MLflow's patches are found then, by their marks. | Load the backend's libraries before the run, in a program that calls provrun, or use a container. |
| A warning from a step that runs in a thread names Python's thread code as its place, not provrun. A filter on the warning's module does not match it. | Filter provrun's warnings by their text. Each one starts with `provrun:`. |
| After a run, MLflow's autolog and tracing stay off for the rest of the process. | Turn them on again after the run, if the program needs them. |
| Only local (`in_process`, `subprocess`, `bwrap`/`sandbox-exec`) and single-container Docker (`--runtime docker`) runtimes exist today. | Multi-container Compose and remote backends are planned. See [provrun-plan.md](provrun-plan.md). |
