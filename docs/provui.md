---
title: provui
---

`provui` is the unified web server and browser interface for MahaCata. It sits in its own workspace package (`packages/provui`) so web and authentication dependencies stay out of `provcat`, `provrun` and `provevi`.

Phase 1 covers the FastAPI server, the React and TypeScript frontend, authentication, the permission broker, the `@require(...)` route guard and the `provu` CLI. Phase 2 adds the noun-first UI (`/projects`, `/apps`, `/experiments`, `/experiments/compare`, `/data`, `/runs/{run_id}`, `/audit` and `/systems`) with breadcrumbs, the config-backed `projects:` registry, experiment and run inspection, the live Permissions panel, reverse lineage and `provu seed-demo`. Phase 3 adds the persistent SQLite execution queue, out-of-process worker subprocesses for runs and allowlisted tours, live SSE streams, guided and YAML run launchers, pinned re-runs, experiment authoring and version diffs, and the agents registry. Phase 4 adds the seven-tab Run Evidence workspace with external bundle verification, SHA-256 payload inspection, span waterfalls, output artifact previews, telemetry governance, MLflow export and policy-filtered replay. It also displays verified `runtime_inventory.json` snapshots and grouped Code Mode execution turns linked to host-observed MCP and LLM calls.

Phase 5 adds the Evaluation Workbench (`/evaluations`) with experiment-scoped deep URLs, DAG and Model-by-Setup matrices, the filterable Runs tab and the Run Detail Stepper. It also adds server-side web URL broker guards, catalog-first `run://` bundle reading, sweep linting, offline cost and cache savings, out-of-process `sweep`, `judge` and `mlflow_copy` workers, inline grading, Cohen's kappa agreement, blind pairwise A/B voting, Elo rankings and `provu seed-demo --profile workbench`. The Images registry (`/images`, `/api/v1/images*`) and Docker `code+pkg://` + `image://` web runs and sweeps add cataloged container management with host-side image materialization and reverse lineage; see [Cataloged container images](images.md).

## Architecture

The Python server exposes versioned JSON endpoints under `/api/v1`, authentication routes under `/auth` and a History API fallback for bookmarkable frontend paths. The frontend in `packages/provui/frontend` uses React, TypeScript, Vite and Tailwind with clickable breadcrumbs and `?` in-app help popovers on sections and cards. The sidebar organizes routes into **Workspace** (Dashboard, Approvals & Forms, Projects, Apps, Experiments, Eval Workbench, Audit & Runs), **Catalog & Registries** (Data, Models, Agents, Images, Profiles) and **Platform** (Systems).

Path-based deep links cover every workspace section, registry, sub-tab and filter (`/`, `/projects?kind=...`, `/projects/{org}/{domain}/{env}/{name}/{apps|prompts|skills|answers}`, `/apps`, `/apps/{org}/{domain}/{env}/{project}/{app_name}`, `/models/...`, `/agents`, `/agents/{org}/{domain}/{env}/{name}`, `/agents/observed/{name}`, `/profiles/...`, `/images`, `/images/{org}/{domain}/{env}/...`, `/experiments/...`, `/experiments/compare`, `/evaluations/{org}/{domain}/{env}/{project}/{name}/{info|runs|jobs|judges|arena|config/experiment|config/sweep|prompts|skills|answers}`, `/waits`, `/waits/{wait_id}`, `/data/{scheme}/{path...}?tab=...`, `/runs/{run_id}/{overview|events|spans|access|io|telemetry|replay}`, `/audit/{runs|jobs|agents}` and `/systems/{stores|schemes|entries|stages|files|policies}`). Tutorials and tours are registered as cataloged projects whose experiments have `type: tutorial` or `type: tour`, so tutorial views load directly from the evidence database. Data pages show datasets, folders, previews and lineage, while physical store URIs, `files://` paths and resolution traces appear in an **Implementation** tab and under `/systems`.

- **`AuthProvider` and `PasswordFileAuthProvider`** verify credentials and turn an HTTP request into a `Principal`. Stored passwords use `scrypt` with a random per-user salt, and the server rejects plaintext passwords at startup.
- **`PermissionBroker` and `AllowAllBroker`** evaluate every protected API action and return a `provrun.access.Grant`. `AllowAllBroker` grants all authenticated actions, writes a structured entry to the audit log and delegates run-time URI grants to `provrun.access.StubBroker`.
- **`@require(...)` and `GuardedAPIRoute`** run authentication and broker authorization before endpoint dependencies. At startup, `verify_route_guards()` checks every route under `/api/v1` and raises `RouteGuardError` if any route has no active guard.
- **Server-side web URL guard (`web_guard.py`)** protects every non-public frontend route before serving the SPA shell. Unauthenticated browsers redirect with `302` to `/login?next=...` (non-HTML clients get `401`), and broker denials return `403` with an Access Denied page carrying the `grant_id` and policy name without leaking whether the resource exists. `verify_web_route_coverage()` checks every declared SPA route prefix at startup.
- **Catalog-first bundle reading** serves run prompts, outputs, payloads, replays and verification from `runs_root` or committed `pinned_bundle` `run://` catalog bundles when the originally recorded local run folder is absent or partial on the server. Open runs with no sealed manifest yet return an unsealed event preview with a warning instead of failing replay. When a resource referenced inside an allowed page is denied by the broker, the API returns an inline redacted placeholder instead of failing the whole page.
- **Safety controls for the catalog** redact secret-like store options, URL credentials and root paths on the host filesystem from API responses. The web API blocks direct access to `file://` stores with no root, rejects new `driver: file` stores and rejects `${...}` interpolations in edited configuration fields.

## Stakeholder roles

Every `Principal` has one or more roles from `ROLES`.

| Role | Default focus |
|---|---|
| `researcher` | Experiments, sweeps, evaluations, active runs, pinned inputs and cost metrics. |
| `user` | Ready-to-run agents, simple run launcher, recent answers and cited inputs. |
| `systems` | Configured stores, cache stats, active jobs, telemetry routes and library versions. |
| `compliance` | Verification health, assessments, tamper alerts, access grants and reverse lineage. |
| `executive` | Cross-project run counts, composite scores, cost rollups and verification rates. |

## Manage users, tours and permissions with `provu`

Run `provu user add` to create a password file and add a user.

```bash
uv run provu user add \
  --file /tmp/provui-users.yaml \
  --id alice \
  --actor alice@example.com \
  --name "Alice Researcher" \
  --org acme \
  --roles researcher,systems
```

Use `provu user passwd` to rotate a password, `provu user update` to change metadata, roles or groups (pass `--groups ""` to clear groups), `provu user delete` to remove an account, and `provu user list` to print accounts without password hashes.

```bash
uv run provu user passwd --file /tmp/provui-users.yaml --id alice
uv run provu user update --file /tmp/provui-users.yaml --id alice --roles researcher,compliance
uv run provu user list --file /tmp/provui-users.yaml
uv run provu user delete --file /tmp/provui-users.yaml --id alice
```

`provu` saves user files atomically with `0600` permissions, and the server reloads the file when it changes on disk.

Use `provu tours` to list and run allowlisted tutorials and tours from the terminal, and `provu permissions` to inspect `PermissionBroker` decisions and effective catalog permissions for a user in a users file.

```bash
uv run provu tours list --json
uv run provu tours run provcat
uv run provu permissions --users /tmp/provui-users.yaml --id alice --resource "experiment://acme/*" --json
```

| Command | What it does |
|---|---|
| `provu user add` | Adds a user with an `scrypt`-hashed password (`--file`, `--id`, `--actor`, `--name`, `--org`, `--roles`, optional `--groups` and `--password`). |
| `provu user passwd` | Rotates a user's password (`--file`, `--id`, optional `--password`). |
| `provu user list` | Lists users in a password file without hashes (`--file`). |
| `provu user update` | Updates one or more fields (`--actor`, `--name`, `--org`, `--roles`, `--groups`) for an existing user (`--file`, `--id`). |
| `provu user delete` | Removes an existing user from a password file (`--file`, `--id`). |
| `provu tours list` | Lists allowlisted MahaCata tutorials and tours and whether each script is present (`--repo-root`, `--json`). |
| `provu tours run TOUR_ID` | Runs one allowlisted tutorial or tour script and exits with its return code (`--repo-root`, `--online`). |
| `provu permissions` | Evaluates `PermissionBroker` (`AllowAllBroker`) decisions and effective catalog permissions for a user (`--users`, `--id`, optional `--action`, `--resource`, `--read-only`, `--json`). |

## Run the server and frontend

Set `PROVUI_USERS_FILE` and `PROVUI_SESSION_SECRET` (at least 16 bytes), then start the API server. Pass `--catalog` for a `provcat` YAML file or etcd URL, and add `--catalog-writable` to turn on atomic YAML writes. Pass `--evidence-db` to connect a `provevi` SQLite database for reverse lineage.

```bash
export PROVUI_USERS_FILE=/tmp/provui-users.yaml
export PROVUI_SESSION_SECRET="replace-with-a-long-random-secret"
uv run provu serve --port 8000 --catalog provcat.yaml --evidence-db runs/evidence.db
```

Start the Vite development server in another terminal. It proxies `/auth`, `/api` and `/healthz` to port 8000. Or build a production bundle and point `PROVUI_FRONTEND_DIST` at `packages/provui/frontend/dist`.

```bash
just provui ui-install
just provui ui-dev
```

## Bootstrap a demo workspace from scratch

Run `provu seed-demo` against a versioned S3 store (such as a local `moto_server` on port 5055) to create a demo workspace from scratch. Export dummy AWS credentials before starting `provu serve` so S3 reads succeed on hosts without `~/.aws/credentials`:

```bash
export AWS_ACCESS_KEY_ID=demo
export AWS_SECRET_ACCESS_KEY=demo
export AWS_DEFAULT_REGION=us-east-1
uv run moto_server -p 5055 &
uv run provu seed-demo --dir /tmp/provui-demo --s3-endpoint http://127.0.0.1:5055
uv run provu serve --port 8000 \
  --catalog /tmp/provui-demo/provcat.yaml --catalog-writable \
  --catalog-cache /tmp/provui-demo/cache \
  --evidence-db /tmp/provui-demo/evidence.db
```

The command writes `provcat.yaml` with versioned S3 stores and a rooted `files://` local store using `.provcat/` commits. It seeds `prompt://`, `skill://` and `answer://` assets alongside baseline, canary, `tutorial` and `tour` experiments, executes real runs into `evidence.db` and checks every run with `verify_run()`.

Pass `--profile workbench` to also seed multi-backend catalog stores (versioned S3, rooted `file`, `lakefs`, read-only `github` and `hf`), a two-step `depends_on` DAG sweep across three models, real `RubricJudge` executions with Judge Traces and Cohen's kappa, and blind pairwise votes. Pass `--profile tutorial` to seed the [Financial analysis tutorials](financial-analysis-tutorial.md) workspace with Acme and Globex FY2025 annual reports, scoped `prompt://`, `skill://` and `answer://` assets, and `model://` and `agent://` manifests. The tutorial profile also seeds a committed four-question diamond DAG `sweep.yaml` linked to the `Annual Report Analyst Workbench` app, precision-checker code scores and real `RubricJudge`, `ReferenceJudge` and `EloJudge` runs.

## Configuration variables

| Variable | Default | Meaning |
|---|---|---|
| `PROVUI_USERS_FILE` | required | Path to the YAML or JSON users file. |
| `PROVUI_SESSION_SECRET` | required | Signing secret for session cookies and bearer tokens (at least 16 bytes). |
| `PROVUI_AUTH_MODE` | `password_file` | Authentication provider name. |
| `PROVUI_SESSION_TTL_SECONDS` | `43200` | Session cookie and bearer token lifetime in seconds (minimum 60). |
| `PROVUI_SECURE_COOKIE` | `false` | Set `true` when serving behind HTTPS. |
| `PROVUI_FRONTEND_DIST` | unset | Built frontend `dist` folder served by FastAPI. |
| `PROVUI_HOST` | `127.0.0.1` | Bind host for `provu serve`. |
| `PROVUI_PORT` | `8000` | Bind port for `provu serve` (`1` to `65535`). |
| `PROVUI_CATALOG_CONFIG` | unset | Path to a `provcat` YAML file or an `etcd://` URL. |
| `PROVUI_CATALOG_WRITABLE` | `false` | Set `true` to turn on atomic `YamlConfig.save()` edits. |
| `PROVUI_CATALOG_CACHE` | unset | Local cache directory passed to `provcat`. |
| `PROVUI_NODE_CACHE` | unset | Lock-free `NodeBlobCache` directory used in place of `PROVUI_CATALOG_CACHE` when set (`--node-cache`). |
| `PROVUI_ALLOW_LOOPBACK_MCP` | `false` | Operator opt-in permitting `http://127.0.0.1` MCP upstreams inside `BrokerGateway` for local demos (`--allow-loopback-mcp`). |
| `PROVUI_EVIDENCE_DB` | `PROVEVI_STORE` or unset | Path to a `provevi` SQLite database for lineage, experiments, runs and worker writes. |
| `PROVUI_EXECUTIONS_DB` | `PROVEVI_EXECUTIONS_DB` or beside `PROVUI_EVIDENCE_DB` | Single shared `provrun` `ExecutionStore` SQLite database (`executions.db`) for both web and `provr` CLI executions. |
| `PROVUI_RUNS_ROOT` | beside `PROVUI_EVIDENCE_DB` | Folder where worker subprocesses write run directories. |
| `PROVUI_MAX_CONCURRENT_JOBS` | `2` | Maximum concurrent worker subprocesses (`1` to `32`). |
| `PROVUI_WORKER_ENV_ALLOWLIST` | unset | Comma-separated host environment variable names forwarded to isolated worker subprocesses (server auth secrets are always blocked). |
| `PROVUI_REPO_ROOT` | auto-detected | Repository root containing allowlisted `tours/*/run.sh` scripts. |
| `PROVUI_MLFLOW_TRACKING_URI` | unset | Server-approved MLflow tracking URI for verified evidence export. |
| `PROVUI_MLFLOW_LEVEL` | `usage` | Maximum telemetry visibility level for MLflow copies (`names`, `usage` or `bodies`). |
| `PROVUI_ORCHESTRATOR` | `local_process` | Execution orchestrator driver for `JobSupervisor` (`local_process`; per-run `runtime="single_container"` launches Docker workers while `JobSupervisor` reconciles and cancels `local_docker` handles). |
| `PROVUI_CONTROL_PLANE_URL` | derived from host and port in `provu serve` | Base HTTP or HTTPS URL passed to trusted host execution shims as `PROVRUN_CONTROL_URL` so they report over `/api/v1/internal/executions/*` without opening `executions.db`. |

## HTTP routes

### Core and authentication

- `GET /healthz` returns `{"status": "ok"}` without authentication.
- `POST /auth/login`, `POST /auth/token`, `POST /auth/logout` and `GET /auth/me` handle session cookies and bearer tokens.
- `GET /api/v1/system/health` (`policy.read`) returns server status, active providers, catalog source status, execution store status (`executions_configured`, `orchestrator`) and grant metadata.
- `GET /api/v1/dashboard/{role}` (`dashboard.read`) returns view metadata for any stakeholder role in `ROLES`.
- `GET /api/v1/tours`, `GET /api/v1/tours/{tour_id}` (`tour.read`) and `POST /api/v1/tours/{tour_id}/run` (`tour.run`) list allowlisted repository tutorials and tours and enqueue isolated `kind=tour` jobs with optional `--online` mode.

### Catalog, applications and lineage

- `GET /api/v1/catalog/items` (`catalog.read`) lists discovered datasets, files and folders across configured data schemes, entries and stages (excluding `app` and `project` config). It infers omitted template parts and authority placeholders from known tenants, projects and the caller's org, and returns a `warnings` list for any scheme that cannot be enumerated automatically (such as unrooted file stores, missing stores or unresolvable placeholders).
- `GET /api/v1/catalog/config` (`catalog.read`) lists configured stores, schemes, entries, stages, tenant views and active hooks.
- `GET /api/v1/catalog/resolve` (`catalog.resolve`) resolves a logical or physical URI, returns its `via` trace and pins it when `pin=true`.
- `GET /api/v1/catalog/ls`, `GET /api/v1/catalog/stat` and `GET /api/v1/catalog/cat` (`catalog.read`) list folders, inspect metadata with commit logs and return bounded file previews.
- `GET /api/v1/catalog/permissions` (`catalog.read`) evaluates live effective permissions from `PermissionBroker.effective_permissions()`, lists scope and boundary metadata, and includes the Phase 6 ACL placeholder.
- `POST /api/v1/catalog/elements` (`catalog.write`) and `DELETE /api/v1/catalog/elements` (`catalog.delete`) add or delete config elements (with impact previews when `dry_run=true`) and write or delete stored objects.
- `POST /api/v1/catalog/commit`, `POST /api/v1/catalog/branch` and `POST /api/v1/catalog/merge` (`catalog.write`) commit folders, create branches and merge branches on supported stores.
- `GET /api/v1/experiments` (`run.read`) lists experiments from SQLite merged with zero-run `experiment.yaml` folders discovered in the configured catalog (gated by `catalog.read` and `run.read`), with `project` and `type` filters and distinct `types` and `projects`. It works when a catalog is configured even with no evidence database. `POST /api/v1/experiments` (`catalog.write`) commits a new `experiment.yaml` version through `provevi.experiments.write_experiment()`. `GET /api/v1/experiments/show` shows versions, runs, live manifest and comparable experiments, and falls back to reading the catalog manifest for zero-run experiments not yet in SQLite. `GET /api/v1/experiments/diff` compares two pinned versions side by side, and `GET /api/v1/experiments/compare` compares runs across compatible experiments with `SqliteStore.runs_of_experiments()`.
- `GET /api/v1/agents` and `GET /api/v1/agents/{name}` (`run.read`) list agent classes and inspect recorded spec SHA-256 digests.
- `GET /api/v1/executions`, `GET /api/v1/executions/{execution_id}` (`run.read`), `GET /api/v1/executions/{execution_id}/events` (`evidence.read`), `GET /api/v1/executions/{execution_id}/steer` (`run.read`), `POST /api/v1/executions/{execution_id}/steer` (`run.steer`), `POST /api/v1/executions/{execution_id}/resume` (`run.resume`), `DELETE /api/v1/executions/{execution_id}` (`run.cancel`), and `POST /api/v1/executions/reconcile` (`run.cancel`) manage web and `provr` CLI executions in `executions.db`. They tail redacted logs, stream SSE events with `Last-Event-ID`, and cancel work. They also reconcile subprocess and `LocalDockerOrchestrator` handles (also available from **Reconcile Stale** on the Executions tab). Terminal `done` SSE frames include relative output artifact paths only at visibility level `bodies`. For multi-attempt `single_run` executions, `run_id` in execution summaries and terminal `done` frames uses the latest attempt (`run_ids[-1]`). `judge_pass` omits `run_id` in `done` frames, and other kinds keep `run_ids[0]`. Pass `--executions-db` to `provu serve` or set `PROVEVI_EXECUTIONS_DB` (or `PROVUI_EXECUTIONS_DB`) to share one registry across `provr` and `provui`.
  - `GET /api/v1/executions/{execution_id}/steer` lists unconsumed steering messages. It requires `evidence.bodies` for `body_text`, `author_principal_id`, and `author_actor`. It returns `400` on invalid IDs, `403` on denial, and `404` when missing.
  - `POST /api/v1/executions/{execution_id}/steer` accepts `body_text` up to `MAX_STEER_BODY_BYTES` (16 KiB UTF-8) and an optional `Idempotency-Key` or `client_steer_id` (`Idempotency-Key` wins when non-blank). The server scopes keys to `(execution_id, principal.id)`. Fresh writes return `201`, and matching replays return `200`. The server checks the rate limit after idempotent replay. More than `STEER_RATE_LIMIT_MAX` (`20`) requests per `STEER_RATE_LIMIT_WINDOW_S` (`60.0` seconds) return `429` with `Retry-After`.
    - Invalid IDs, NUL bytes, or blank text return `400`, and oversized bodies return `413`. Invalid payloads (including lone UTF-16 surrogates) return `422`, and the app `RequestValidationError` handler sanitizes those errors. Denial returns `403`, and missing executions return `404`. Key conflicts, terminal executions, and fencing return `409`.
  - `POST /api/v1/executions/{execution_id}/resume` expires overdue waits and returns `202` when queued. It returns `400` on invalid IDs, `403` on denial, `404` if missing, and `409` if an active wait remains or resume fails.
  - `GET /api/v1/executions/{execution_id}/events` emits a `waiting_human` or `paused` SSE frame with non-body wait metadata and closes when an execution parks (`waiting_human` or `paused`). The frame includes `wait_id`, `wait_key`, and `kind` when an active wait row exists, or `metadata.active_wait_id` otherwise.
- `GET /api/v1/waits` (`run.read`), `GET /api/v1/waits/events` (`run.read`), `GET /api/v1/waits/{wait_id}` (`run.read`), and `POST /api/v1/waits/{wait_id}/resolve` (`run.approve`) manage durable human-in-the-loop waits (`provui.waits_api`). Overdue waits also expire during `JobSupervisor.reconcile()` and on a periodic lifespan sweep. The sweep defaults to `5.0` seconds (`wait_expiry_sweep_interval_s`), and a value of `0` or less turns it off. `provui.web_guard` reserves `/waits` (`run.read` on `*`) and `/waits/{wait_id}` (`run.read` on the wait ID).
  - **Approvals & Forms** (`/waits` and `/waits/{wait_id}`) opens one `/api/v1/waits/events` SSE stream per tab in `AppShell` and sends `Last-Event-ID` on reconnects. `AppShell` passes wait events through `WaitEventsBus` (`packages/provui/frontend/src/waitEventsBus.ts`) to `WaitsView` and `EvidenceWorkspace`, so the browser does not open duplicate HTTP/1.1 streams. It also updates the active-waits badge in the sidebar and the Dashboard card from `GET /api/v1/waits?status=active&limit=100`. `WaitsView` shows bookmarkable `<a href>` links to waits and runs, and it filters by `status`, `kind`, `required_role`, and `execution_id`. When `status` or `kind` changes on `/waits`, the page updates the URL. It shows `Resume Execution` for a settled wait on a parked execution, and **Execution Steering** (`GET` and `POST /api/v1/executions/{execution_id}/steer`) while the execution is not terminal.
  - `UiDocRenderer` renders compiled `ui_doc_ast` blocks, bounded prototype-safe `context` tables, safe `http` or `https` links, `output:` artifact previews and downloads, and JSON Schema fallback controls without HTML or JavaScript injection. Validated `run://` refs appear as labels without a preview URL. It supports `surface="full"`, `surface="inline"`, and `surface="app_start"`. Outside `app_start`, it treats `confirm` as an instant Approve or Reject gate only for a single `approved` control on an `approval` wait. When `bodies_redacted` is `true`, it hides prompts, form controls, the submit button, and `Edit as JSON`, but keeps metadata and authorized `Cancel Wait` actions. It keeps user drafts across SSE refreshes (`keepDraft`, keyed by `draftKey`), keeps `ui_doc_ast` through `mergeResolvedWait()`, and shows a receipt banner when a wait settles elsewhere, expires, or returns HTTP `409`.
  - Run Detail (`/runs/{run_id}`) shows an inline card and steering bar for active waits matched by `run.execution_id` or `wait.run_id`. The steering bar appears while `inlineWait.execution` is not terminal (`completed`, `failed`, or `cancelled`). The Jobs table (`/audit/jobs`) highlights `waiting_human` and `paused` states, shows `Review Wait` when `metadata.active_wait_id` is set, and shows `Resume` for parked executions. `LiveFeedPanel` stops streaming on `waiting_human` or `paused` frames, shows the parked status badge, and links `Review Wait` to `/waits/{wait_id}` when `wait_id` is present.
  - `GET /api/v1/waits` accepts `status`, `execution_id`, `session_id`, `kind`, `required_role`, and `limit` (default `100`, range `1` to `500`). Invalid filter values return `400`, and an out-of-range `limit` returns `422`. It checks per-execution broker access with the owning `app` and `surface` in `ActionRequest.scope`. It also expires overdue waits lazily and sets `bodies_redacted`. Body fields (`prompt_text`, `response_schema`, `context`, `ui_doc`, `response`, `requested_by_principal_id`, `requested_by_actor`, `resolved_by_principal_id`, and `resolved_by_actor`) require `evidence.bodies`.
  - `GET /api/v1/waits/events` is registered before `/waits/{wait_id}` and accepts `after` (default `0`), `execution_id`, `once` (default `false`), and `Last-Event-ID`. While polling, it expires overdue waits and checks per-execution `run.read`. It streams numbered SSE frames (`id: <seq>`, `event: <event_type>`) with allowlisted non-body wait fields.
  - `GET /api/v1/waits/{wait_id}` returns `400` on invalid `wait_id`, `403` on denial, or `404` if missing. It always returns redacted `execution` metadata, while `wait` body fields and compiled `ui_doc_ast` require `evidence.bodies`.
  - `POST /api/v1/waits/{wait_id}/resolve` takes `decision` (`approved`, `rejected`, `answered`, or `cancelled`), `response`, and `resume` (default `true`). It rejects extra fields with `422`. It enforces `required_roles`. If `decision` is not `cancelled`, it also enforces `forbid_self_approval` case-insensitively across `Principal.id` and `Principal.actor`. It validates `response` with Draft 2020-12 JSON Schema (or `{"type": "object"}` when cancelling with a non-null `response`) and resolves atomically with compare-and-swap (CAS).
    - Invalid `wait_id`, `decision`, `response`, or kind and decision mismatches return `400`. Broker denial, missing `required_roles`, self-approval, or missing requester identity under `forbid_self_approval` return `403`. Missing waits return `404`, and malformed stored `response_schema_json` returns `500`. Inactive waits, losing a concurrent resolve, or fencing return `409` (with `resolved_by_actor` included only under `evidence.bodies`).
    - Resolution appends a non-body `wait_resolved` marker to a confined regular `event_log_path`. When `resume` is `true`, the target status is not `cancelled`, and the execution is still parked, it calls `JobSupervisor.resume_execution()`. Any resume error returns HTTP `200` with `resolved: true`, `resumed: false`, and `resume_error`.
  - To test `/waits` and `AppManifest` start forms locally, run `examples/code_mode/sql_hitl_approval.py --workspace DIR --pause-only`, `examples/hitl_form_app/vendor_review.py --workspace DIR --pause-only`, or the `high_value_override` scenario in `examples/benefits_navigator/` alongside `provu serve`. See [External app integration](app-integration.md#cross-surface-hitl-overrides-and-zero-react-forms).
- `GET /api/v1/runs` (`run.read`) lists runs with their `run_kind` (`agent`, `dag`, `judge`, `script`, `tool`), `session_id`, `surface`, and `execution_id`. It accepts `?session_id=` and `?surface=` filters alongside `project`, `app`, `experiment`, `agent` and `status`, and accepts `include_internal=false` to hide `dag` coordinator and `judge` child runs. `GET /api/v1/sessions/{session_id}/runs` (`run.read`) returns authorized runs for a session in chronological order. `POST /api/v1/runs` (`run.create`) validates guided or YAML specs (including `workflow` backend, `mcp_servers` and `provcat_ro_prefixes`) with optional `mode`, `runtime`, `session_id`, `parent_run`, `surface`, `external_facing` and `profile_pin` fields. It enforces registered `app://` status, `PROVRUN_TELEMETRY_POLICY` ceilings, inherited `profile_pin` and linked experiments, supports `dry_run=true` pre-flight checks, and launches isolated workers with host-leased model and MCP credentials. `DELETE /api/v1/runs/{run_id}` (`run.cancel`) stops active single-run, sweep or judge executions. External web services and CLIs can call these routes through the thin `httpx`-only `provclient` SDK (`PlatformClient` and `AsyncPlatformClient`).
- `GET /api/v1/runs/{run_id}` (`evidence.read`), `GET /api/v1/runs/{run_id}/events` (`evidence.read`, plus `evidence.bodies` when `level=bodies`) and `GET /api/v1/runs/{run_id}/rerun-spec` (`run.read`) inspect runs, stream live SSE or replay sealed and unsealed runs with `runs_root` and `pinned_bundle` fallback, and prepare pinned re-runs via `provrun.build_rerun_spec()`. If SQLite already has an evidence row for a parked execution (`waiting_human` or `paused`), `GET /api/v1/runs/{run_id}/events` replays that row instead of tailing the execution stream. `rerun-spec` returns HTTP `400` for `run_kind="dag"` coordinator runs because sweeps re-run from Experiments.
- `GET /api/v1/evidence/lineage` (`evidence.read`) queries `SqliteStore.runs_reading()` to list runs that staged a URI or a pinned version of it.
- `GET /api/v1/evidence/runs/{run_id}` (`evidence.read`) returns the structured data for all seven Evidence tabs, including metadata (with `execution_id` from `_sanitize_run_row()`), child runs, timeline events, span waterfalls (`provevi.build_span_waterfall()`), access decisions, verified inputs, output artifacts and telemetry governance. It also returns the verified `runtime_inventory` from `sandbox_started` and grouped `code_turns` linking each `code_executed` turn to its host-observed `tool_called` and `model_called` events by `code_turn_id`. Without `evidence.bodies`, `runtime_inventory` returns its recorded SHA-256 with `available: false`, `redacted: true` and `inventory: null`. Under the same restriction, `code_turns` returns usage-tier fields with `container_recycled: null`, non-plain `code_turn_id` values omitted, and paths, warnings and bodies withheld.
- `GET /api/v1/evidence/runs/{run_id}/payloads/{sha256}` (`evidence.bodies`) returns one SHA-256 verified payload with a bounded preview size.
- `GET /api/v1/evidence/runs/{run_id}/outputs/{artifact_path}` (`evidence.read`) previews or downloads one recorded output artifact confined inside the run's output directory.
- `POST /api/v1/evidence/runs/{run_id}/verify` (`evidence.verify`) is the single verification route. It runs `verify_run()` with optional external `bundle` URI and `require_bundle` zero-trust checks, and falls back to the run's committed `pinned_bundle` URI in the catalog when the local run folder is absent on the server.
- `POST /api/v1/evidence/runs/{run_id}/mlflow` (`evidence.export`) copies a verified run to the server-configured MLflow destination through `provevi.mlflow_copy.copy_run()`.
- `GET /api/v1/evidence/runs/{run_id}/replay` (`evidence.read`, plus `evidence.bodies` for `bodies`) returns verified replay items from `provevi.live.replay()` at `names`, `usage` or `bodies`, resolving payloads through `runs_root` and `pinned_bundle` when local files moved or were removed. Open runs with no sealed manifest yet return `unsealed: true` and a `warning` alongside policy-filtered recorded events.
- `GET /api/v1/evals/summary` (`run.read`) and `GET /api/v1/evals/leaderboard` (`run.read`) accept `?project=` alongside `?app=` and return filtered cost, cache savings, latency percentiles, composite scores, Elo rankings and Cohen's kappa agreement, excluding `run_kind='dag'` coordinator runs.
- `GET /api/v1/evals/runs` (`run.read`) accepts `?project=` and `?app=` alongside experiment and facet filters, and attaches each run's `run` and `span` assessments (with `run_id`) when `evidence.read` is granted. `GET /api/v1/evals/runs/{run_id}/trace` (`evidence.read`), `GET /api/v1/evals/runs/{run_id}/judge-trace` (`evidence.read`) and `GET /api/v1/evals/traces` (`evidence.read`) power the multi-axis Runs list and Run Detail Stepper with inline redaction when `evidence.bodies` or a judge run is denied.
- `POST /api/v1/evals/lint` (`catalog.read`) validates a sweep YAML spec (including `setup.agent`, `code+pkg://`, and transitive `image://` references) through `provrun.lint_sweep_spec()` without executing any model calls. When the sweep parses cleanly, it also returns the structured DAG (`nodes`, `edges`, `order` and `mermaid` flowchart definition).
- `GET /api/v1/evals/assessments` (`evidence.read`, plus `evidence.bodies` for run snippets), `POST /api/v1/evals/assessments` (`eval.write`) and `DELETE /api/v1/evals/assessments/{assessment_id}` (`eval.write`) list, record and remove human or automated assessments on both `run` and `span` targets. `GET /api/v1/evals/assessments` annotates each `span` assessment with its owning `run_id`, and the Eval Workbench renders span assessments on their parent run with a `span:<id>` badge.
- `GET /api/v1/evals/pairwise` (`evidence.read`, plus `evidence.bodies` for blind candidate outputs), `POST /api/v1/evals/pairwise` (`eval.write`) and `GET /api/v1/evals/elo` (`evidence.read`) serve unvoted blind A/B pairs, record votes and rank Elo ratings.
- `POST /api/v1/evals/sweeps` (`run.create`), `POST /api/v1/evals/judges` (`eval.write`, `evidence.bodies`, plus `run.create` for LLM judges) and `POST /api/v1/evals/mlflow-batch` (`evidence.export`, plus `evidence.bodies` for `bodies`) enqueue out-of-process worker jobs with SSE progress. Sweeps and judges enforce `PROVRUN_TELEMETRY_POLICY` ceilings and run `preflight_isolated_sweep()` or `preflight_isolated_run()` with optional `profile_pin`, `surface`, `external_facing`, `runtime`, `session_id` and judge mode (`strict` or `lenient`) fields. For `code+pkg://` sweeps (`local_uv` and Docker `single_container` with `image://`), the server authorizes every code source URI and `image://` manifest through RBAC and store confinement, materializes pinned container images on the host with `materialize_isolated_sweep_images()`, and passes credential-free `resolved_images` to the worker. `POST /api/v1/evals/judges` supports `contains`, `regex`, `llm`, `reference`, `agentic` and `elo` modes.
- `GET /api/v1/projects`, `GET /api/v1/projects/show`, `POST /api/v1/projects`, `DELETE /api/v1/projects`, `POST /api/v1/projects/tours` and `GET /api/v1/projects/runs` manage cataloged `project://` records and list their experiments and runs.
- `GET /api/v1/projects/apps`, `GET /api/v1/projects/apps/show`, `POST /api/v1/projects/apps` and `DELETE /api/v1/projects/apps` manage config-backed 5-segment `app://` records (`apps:` in YAML or etcd). They inspect bound `profile://` pin drift and associated experiments with inline redaction on denied profiles, preserve linked experiments (`default_experiment`, `canary_experiments`, `experiments`) across edits and pin updates, and list app-scoped runs.
  - Apps can also declare an optional start form with `input_schema` and `ui_doc` (each at most 64 KiB). `input_schema` must be a Draft 2020-12 JSON Schema with finite JSON values, and `ui_doc` must be non-empty UTF-8 without NUL bytes or lone surrogates. `POST /api/v1/projects/apps` validates both fields with `provrun.hitl.validate_wait_schema()` and `provrun.ui_doc.compile_ui_doc()`, generates fallback controls when only `input_schema` is set, rejects `${...}` interpolations, and returns `400` on invalid input. `GET /api/v1/projects/apps/show` and `POST /api/v1/projects/apps` return compiled `ui_doc_ast` (or `null` when neither field is set). `AppManifest.to_dict()` omits unset `input_schema` and `ui_doc` keys so existing digests stay unchanged. In React, the **Overview** tab of App detail renders the start form through `UiDocRenderer` (`surface="app_start"`). It starts runs through `POST /api/v1/runs` (with `agent.prompt` set to JSON-encoded form values and `live_level="usage"`) and streams progress inline with `LiveFeedPanel`. Optional **Runtime Options** set backend, model, and mock response. Editors can set or clear `input_schema` and `ui_doc` in the app form, and pin updates preserve both fields.
- `GET /api/v1/models`, `GET /api/v1/models/show` and `POST /api/v1/models` list, inspect and commit versioned `model://` manifests with offline pricing, allowed environments, reverse lineage runs and broker-filtered spend.
- `GET /api/v1/agents/manifests`, `GET /api/v1/agents/manifests/show` and `POST /api/v1/agents/manifests` list, inspect and commit versioned `agent://` manifests with dependency graphs (`model://`, `prompt://`, `skill://`) and inline redaction. `GET /api/v1/agents`, `GET /api/v1/agents/{name}` and `GET /api/v1/agents/diff` list observed SQLite agent classes and diff two spec SHA-256 versions side by side, gating body-tier fields on `evidence.bodies`.
- `GET /api/v1/profiles`, `GET /api/v1/profiles/show`, `GET /api/v1/profiles/resolve`, `POST /api/v1/profiles/preview` and `POST /api/v1/profiles` list, inspect multi-hop inheritance chains, dry-run preview edits and commit `profile://` governance profiles.
- `GET /api/v1/images`, `GET /api/v1/images/detail`, `POST /api/v1/images/register` and `POST /api/v1/images/refresh` list, inspect, register, import (`ext/`) and refresh cataloged `image://` container manifests. They expose commits, stage pointers (`active`, `canary`), admission hook verdicts, lineage links (`base_image`, `source_code`), and reverse lineage runs (`SqliteStore.runs_of_image()`). See [Cataloged container images](images.md).
- `GET /api/v1/evals/config` (`catalog.read`) and `PUT /api/v1/evals/config` (`catalog.write`) power the split Experiment (`/config/experiment`) and `provrun` Sweep (`/config/sweep`) editors with `agent://` and `model://` pickers, live linting and commit-on-save. When `sweep.yaml` parses cleanly, `GET /api/v1/evals/config` also returns its structured DAG and Mermaid flowchart, rendered as an interactive offline SVG and Mermaid diagram across the Info, Config Sweep and Sweeps & Jobs tabs.
- `GET /api/v1/evals/assets` (`catalog.read`), `PUT /api/v1/evals/assets` (`catalog.write`) and `POST /api/v1/evals/answers/from-run` (`evidence.bodies` and `catalog.write`) read, commit and promote scoped `prompt://`, `skill://` and `answer://` files.
- `GET /api/v1/evals/saved-filters`, `POST /api/v1/evals/saved-filters` and `DELETE /api/v1/evals/saved-filters/{name}` store catalog-backed YAML filter presets under `experiment://.../saved_filters/<name>.yaml`. `GET /api/v1/evals/saved-filters` also returns a `warnings` list reporting any skipped files (non-`.yaml` files, invalid names, unreadable YAML or non-mapping roots).
- `GET /api/v1/evals/judges/progression` (`evidence.read`) summarizes judge scores, pass rates and normalized human agreement across experiment commit pins.

### Internal control-plane routes for trusted execution shims

Trusted host and remote execution shims (`provui.worker` and `provrun.orchestrator_worker`) report execution state through eight internal routes. The routes are mounted on `WorkerTokenAPIRoute` (`provui.internal_executions_api`), and `verify_route_guards()` verifies them at startup:

- `GET /api/v1/internal/executions/{execution_id}` (`@require_worker_token`) returns `status`, `cancel_requested`, `fencing_epoch` (from the worker lease when present), `run_ids`, `heartbeat_at`, and `active_wait_id`.
- `POST /api/v1/internal/executions/{execution_id}/heartbeat` (`@require_worker_token`) updates `heartbeat_at` and optional `external_ref`, and optionally renews the lease for `fencing_epoch`. It returns HTTP `400` if `fencing_epoch` is invalid or outside the positive signed 64-bit integer range (`1` to `2**63 - 1`). It returns HTTP `409 Conflict` if `cancel_requested` is set, or if the execution is terminal, parked, or fenced by epoch.
- `POST /api/v1/internal/executions/{execution_id}/events` (`@require_worker_token`) accepts optional `fencing_epoch` (`1` to `2**63 - 1`) and appends one or a bounded batch of NDJSON progress events to `stream.jsonl`, deduplicated by `(execution_id, fencing_epoch, seq)`. It returns HTTP `409 Conflict` if the execution is terminal, parked, or fenced by epoch.
- `POST /api/v1/internal/executions/{execution_id}/runs` (`@require_worker_token`) accepts optional `fencing_epoch` (`1` to `2**63 - 1`) and attaches a validated child `run_id`. It returns HTTP `409 Conflict` if the execution is terminal, parked, or fenced by epoch. It also returns HTTP `409 Conflict` if another execution already owns that `run_id`.
- `POST /api/v1/internal/executions/{execution_id}/status` (`@require_worker_token`) accepts optional `fencing_epoch` (`1` to `2**63 - 1`) and records a terminal (`completed`, `failed`, or `cancelled`) or parked (`waiting_human` or `paused`) outcome. It records that outcome only after host output checks and `provevi` sealing finish, and writes a `done` frame or a parked event frame. `ALLOWED_SHIM_METADATA_KEYS` permits `pause_reason` alongside terminal metadata keys. When `job_supervisor` is attached, the route checks that `event_log_path` is inside `allowed_log_roots()` before writing either a terminal `done` frame or a parked event frame. For parked frames, it pins `park_key` to the row's epoch and wait ID. It returns HTTP `409 Conflict` if the execution is terminal, parked, or fenced by epoch. For `completed`, it also returns HTTP `409 Conflict` on `cancel_requested`, active waits, blocking effects, or unfinished recovery.
- `POST /api/v1/internal/executions/{execution_id}/checkpoints` (`@require_worker_token`) requires `fencing_epoch` (`1` to `2**63 - 1`) and commits a thin checkpoint pointer into `provrun_checkpoints`. It accepts `step_seq` and `journal_seq` in `0` to `2**63 - 1`. It returns HTTP `400` on invalid or out-of-range fields, HTTP `501 Not Implemented` when the store raises `NotImplementedError`, and HTTP `409 Conflict` on conflict or fencing. On exact replay while the lease is active and not mid-recovery, it returns the existing row.
- `POST /api/v1/internal/executions/{execution_id}/effects` (`@require_worker_token`) requires `fencing_epoch` (`1` to `2**63 - 1`) and inserts or updates an effect barrier in `provrun_effects`. It returns HTTP `400` on invalid or out-of-range fields. It returns HTTP `501 Not Implemented` when the store raises `NotImplementedError`, and HTTP `409 Conflict` if fenced by epoch or execution state. On exact replay, it returns the existing record.
- `POST /api/v1/internal/executions/{execution_id}/waits` (`@require_worker_token`) requires `fencing_epoch` (`1` to `2**63 - 1`), opens a durable wait in `provrun_waits`, and appends `wait_opened` to `provrun_wait_events`. It accepts `step_seq` in `0` to `2**63 - 1`. It returns HTTP `400` on invalid or out-of-range fields, HTTP `501 Not Implemented` when the store raises `NotImplementedError`, and HTTP `409 Conflict` on conflict or fencing. On exact replay while the lease is active and not mid-recovery, it returns the existing wait and `event_seq`.

Every route rejects browser `Origin` headers, `Sec-Fetch-*` headers, user session `Cookie` headers, and cross-execution tokens with HTTP `403`. Invalid `execution_id` values (including `..`) and out-of-range signed 64-bit integer fields (`fencing_epoch`, `step_seq`, and `journal_seq`) return HTTP `400`. The routes never emit CORS headers and never mount on `BrokerGatewayServer`'s sandbox-facing socket. Untrusted sandboxed and containerized workers never receive `PROVRUN_CONTROL_URL`, `PROVRUN_CONTROL_TOKEN_FILE`, or `PROVRUN_FENCING_EPOCH`. Calling the routes through `HttpExecutionClient` prints:

```json
{
  "heartbeat_ok": true,
  "events_accepted_first": 1,
  "events_accepted_retry": 0,
  "run_ids": [
    "run-demo-001"
  ],
  "final_status": "completed",
  "fencing_epoch": 0
}
```
