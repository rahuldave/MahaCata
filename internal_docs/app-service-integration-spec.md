---
title: External application service and web app integration specification
---

This specification defines how an external service for an agent application and its user-facing web site integrate with MahaCata as a managed `app://` access surface.

> **Implementation status.** Phases A, B, and C below are built on `main`. That includes `app://` runtime invariants, `profile_pin` inheritance, `SecretLease` backend injection, `provclient`, Schema v8 `session_id` and Schema v9 `surface`, `code+pkg://` + `WorkflowBackend`, `mcp://` + `BrokerGateway` + `provcat-ro`, and the ported `examples/benefits_navigator/` v1/v2 app and CLI. Phase D (ACL/RBAC `PermissionBroker`, `EntraAuthProvider` OIDC/PKCE, canary traffic weights) and cataloged `api://` surfaces remain deferred.

## Summary

The reference agent-service implementation pairs a service for catalog inspection with a separate user-facing web application for its domain over an in-process Python SDK. Both services share a local SQLite database for runs, a verified build-time snapshot of data, a static bearer-token map, and application profiles in YAML with monotonic inheritance checks.

Under MahaCata, `provcat`, `provrun`, `provevi`, and `provui` handle catalog configuration, profile resolution, execution orchestration, host secrets, and hash-chained evidence. The external web site stays as a thin user-facing surface registered under `app://org/domain/env/project/app_name`. It delegates catalog reads, run execution, SSE streaming, and evidence storage to MahaCata over HTTP.

## Terms

| Term | Meaning |
|---|---|
| reference service | The external agent-service implementation inspected for this integration design. |
| reference web app | The separate user-facing domain web site and server bundled with the reference service. |
| managed app surface | A 5-segment `app://org/domain/env/project/app_name` entry in `provcat` config that binds a user-facing UI or API to a `project://`, a pinned `profile://`, and project experiments. |
| inversion of control | Moving orchestration from CLI or admin launchers into an external app server that accepts end-user requests and calls MahaCata under a pinned `profile://` contract. |
| shadow store | A duplicate database, token file, or catalog registry owned by an external web site outside `provcat`, `executions.db`, and `evidence.db`. |
| provenance headers | Request headers (`X-Mahacata-Parent-Run`, `X-Mahacata-Experiment-Id`, `X-Mahacata-Experiment-Pin`, `X-Mahacata-App-Uri`, `X-Mahacata-Grant-Id`, and W3C `traceparent`) propagated across tool and sub-agent calls. |
| secret lease | A time-bounded `SecretLease` resolved only on the host by `provrun.secrets.SecretsManager` without exposing raw credentials to runs or browser clients. |

## Motivation

Teams build domain-specific web applications that give users simple forms, structured answers, and source citations rather than generic developer workbenches. Asking those users to work inside `provui`'s catalog or evaluation screens breaks their workflow. Running an isolated application service with its own SQLite table for runs and its own token file breaks compliance, cost tracking, and tamper verification.

Integrating the external web site as a managed `app://` surface avoids both problems. End users keep a focused interface for their domain. Operators, researchers, and compliance reviewers see every run, cost metric, access decision, and hash-chained bundle inside MahaCata.

## Patterns and couplings in the reference service

The reference service uses five reusable patterns and six architectural couplings that conflict with MahaCata's invariants.

### Patterns worth preserving

- **Recursive profile inheritance and monotonic guards.** A profile resolver loads base and application YAML documents, validates them against Draft 2020-12 JSON Schema, and merges nested mappings recursively. It emits a per-field origin report (`inherited`, `overridden`, `added`) and computes a SHA-256 version for the profile. Child profiles cannot weaken safety flags or remove prohibited actions.
- **Registry validation and component graphs.** Startup checks verify that every tool, capability, and data source in an application profile exists in the registry. The catalog then builds a typed graph of components and a summary of snapshot status for callers.
- **Pre-materialization read-only broker.** Before reading data files, the broker checks tenant and project ownership, role (`operator` or `reader`), and data classification. It also checks disabled writeback, prefixes for source URIs, and access modes (`database_readonly` or `retrieval`). It gives workflows a lazy `Mapping` that loads and verifies each source on first read.
- **Verified snapshot and full-text index.** An offline builder copies CSV tables and Markdown or text files into a build folder and creates a read-only SQLite FTS5 index of chunks. It writes a SHA-256 manifest and checks file digests on every read.
- **Best-effort trace propagation.** A trace session creates nested spans across catalog validation, broker checks, workflow dispatch, and tool steps. It forwards W3C `traceparent` headers without authorization tokens, and records trace readback status separately so trace outages never cause business calls to fail.

### Couplings that conflict with MahaCata

1. **In-process SDK coupling.** The reference `PlatformClient` imports the catalog and runtime modules directly in the web-app process and requires local filesystem access to snapshots and SQLite.
2. **Shadow run store and unchained evidence.** Runs serialize into one mutable JSON table in SQLite with `formal_schema_validated: false`, no SHA-256 hash chain over events, no content-addressed payload store, and no immutable commit of a `run://` bundle.
3. **Static local credentials and catalog index without authentication.** Bearer tokens and application ACLs are stored in one local YAML file, and the catalog listing endpoint exposes application metadata without authentication.
4. **Synchronous execution with no streaming or multi-turn lineage.** `POST /runs` blocks until the run finishes, omits SSE progress or `Last-Event-ID` reconnects, has no cancellation, and lacks `parent_run` or session chaining.
5. **Global experiment routing.** The service logs all traces under one MLflow experiment name from an environment variable rather than per-project `experiment://` baseline and canary versions.
6. **Duplicate catalog browser.** A second standalone HTML and JavaScript site on a separate port duplicates run history, profile inheritance, and trace inspection that `provui` already has.

## Concept map from the reference service to MahaCata

The table below maps every concept in the reference service and its web site to MahaCata's canonical nouns, URIs, and packages on `main`.

| Reference concept | MahaCata noun or URI | Owning package and current symbol | Integration change |
|---|---|---|---|
| `app_id` string | `app://org/domain/env/project/app_name` | `provcat.config`, `provevi.apps.AppManifest`, `AppRecord` | Register under `apps:` in YAML or `etcd`, never in a SQLite app table. |
| `tenant` and `project` strings | `org`, `domain`, `env`, `project://org/domain/env/project` | `provcat.config`, `provevi.projects.ProjectManifest` | Derive project structurally from the 5-segment `app://` URI. |
| `Actor` and static token map | `Principal` (`id`, `actor`, `org`, `roles`, `groups`) | `provui.identity.Principal`, `provui.auth.AuthProvider` | Replace static YAML tokens with `PasswordFileAuthProvider` (`/auth/token`) or `EntraAuthProvider`. |
| Application access YAML and `DemoAccess` | `PermissionBroker` and `ResourceBroker` | `provui.broker.PermissionBroker`, `provrun.access.ResourceBroker` | Replace `AllowAllBroker` and `StubBroker` defaults with profile-aware policy enforcement. |
| YAML profiles and `ProfileResolver` | `profile://org/domain/env/name` (`profile.yaml`) | `provevi.profiles.read_profile_chain()`, `ProfilePolicy` | Store in `provcat`, translate typed `{value}` wrappers if imported, and bind via `profile_pin`. |
| Data source YAML and CSV/FTS5 snapshot | `data://`, `dataset://`, `data+table://` | `provcat.Catalog`, `provrun.resolve.ProvcatResolver`, `LocalBindStager` | Pin immutable `?at=commit:` trees for staged reads; move live FTS5 or SQL queries behind `mcp://`. |
| Tool and capability registries | `tool://<name>` and `mcp://org/domain/env/name` | `provrun.tools.ToolRegistry`, `provcat.mcp`, `provrun.mcp_gateway.BrokerGateway` | Expose external lookup and retrieval capabilities as Streamable HTTP `mcp://` servers. |
| `workflows.yaml` (`workflow_ref`) | `agent://org/domain/env/name` or `code+pkg://org/domain/env/name` | `provrun.models.AgentManifest`, `provrun.backends.WorkflowBackend` | Model deterministic pipelines as cataloged `code+pkg://` workers or `mcp://` tool services. |
| Global MLflow experiment env var | `experiment://org/domain/env/project/exp_name` | `provevi.experiments`, `provevi.mlflow_copy`, `provrun.otel` | Resolve `default_experiment` or `canary_experiments` per run; export post-seal via `TelemetryPolicy`. |
| In-process `PlatformClient` | External HTTP/SSE client SDK | `provclient` (`PlatformClient`, `AsyncPlatformClient`) over `provui` `/api/v1/*` | Replace in-process `Runtime` calls with authenticated HTTP submission and SSE streaming. |
| `RunRequest` payload | `CreateRunPayload` and `RunFile` | `provui.jobs_api.CreateRunPayload`, `provrun.spec.RunFile` | Bind `app`, `experiment`, `profile_pin`, `parent_run`, `session_id`, `surface`, and structured inputs on `POST /api/v1/runs`. |
| `runs.sqlite3` and `build_evidence()` | `evidence.db` (Schema v9), `executions.db`, `run://` | `provevi.sqlite.SqliteStore`, `provrun.orchestrator.ExecutionStore` | Record lifecycle in `executions.db`, hash-chained events in `evidence.db`, and commit `run://` bundles. |
| Reference catalog web UI | `provui` single pane of glass | `packages/provui` (`provu serve`) | Retire the duplicate catalog HTML UI and deep-link to `/runs/{run_id}` and `/apps/...`. |
| Reference domain web app | Managed external `app://` access surface | External static or BFF app calling `/api/v1/*` | Keep the domain form and answer cards, backed solely by MahaCata APIs. |

## The user-facing web site as a managed `app://` surface

MahaCata separates research projects (`project://`) from user-facing applications (`app://`). Running the reference web site as a thin frontend for its domain keeps its tailored user interface without adding a second control plane.

### Web app entries under `provcat` `apps:`

Every managed app is configured in `provcat` (`YAML` or `etcd`) under `apps:`, isolated by tenant on `org`. Schema v7 removed the `provevi_apps` table from SQLite, so `provcat` config is the only store for app definitions.

```yaml
projects:
  project://acme/lookup/prod/portal:
    kind: agent
    description: Structured record lookup and cited document Q&A workspace.
    owner: portal-team
    default_experiment: experiment://acme/lookup/prod/portal/baseline
    canary_experiments:
      - experiment://acme/lookup/prod/portal/canary-v2

apps:
  app://acme/lookup/prod/portal/web:
    name: Domain Lookup Portal
    description: User-facing web surface for structured lookups and cited plan excerpts.
    owner: portal-team
    status: active
    surfaces:
      - react_app
      - api
    entrypoints:
      - https://portal.acme.example/
      - POST /api/v1/runs
    profile_uri: profile://acme/platform/prod/lookup-app
    profile_pin: profile://acme/platform/prod/lookup-app?at=commit:1234abcd
    default_experiment: experiment://acme/lookup/prod/portal/baseline
    canary_experiments:
      - experiment://acme/lookup/prod/portal/canary-v2
    experiments:
      - experiment://acme/lookup/prod/portal/eval-golden
```

`provevi.apps` checks all five segments of the `app://` URI and rejects reserved UI tab names (`overview`, `apps`, `runs`, `profile`, `prompts`, `skills`, `answers`, `permissions`). It also checks that `default_experiment`, `canary_experiments`, and `experiments` all belong to the `project://` that owns the app.

### `profile://` pins and surface checks

`GET /api/v1/projects/apps/show` displays `profile_uri`, `profile_pin`, and pin drift, and `POST /api/v1/runs` (`provui.jobs_api`) and `provrun.runner` enforce two automatic runtime checks (implemented in Phase A):

1. **Automatic `profile_pin` inheritance.** When a caller passes `app://` without an explicit `profile_pin`, `POST /api/v1/runs` and `provrun.runner` inherit `app_record.app.profile_pin` automatically and reject mismatched or unpinned overrides in `strict` mode.
2. **Lifecycle and surface checks.** Both entrypoints check `AppManifest.status` (`draft`, `active`, `paused`, `retired`) and validate the caller's `surface` (for example `react_app`, `cli`, or `api`) against `app.surfaces`, `profile.surfaces.allowed_surface_types`, and `surfaces.external_facing_allowed`. Runs on `paused` or `retired` apps are rejected, `draft` apps run only in `dev`, and disallowed surfaces fail before work starts.

### Experiment bindings for `default_experiment` and `canary_experiments`

`provrun.runner` resolves an omitted `experiment` in four steps. It checks explicit `experiment`, then `app.default_experiment`, then `project.default_experiment`, and finally the `default` project. Safe rollouts for an external web app rely on two rules:

- **Experiment allowlist per app (built in Phase A).** When an external app passes an explicit `experiment`, the platform checks that the URI matches `app.default_experiment`, `app.canary_experiments`, or `app.experiments`, stopping traffic from targeting an unapproved experiment.
- **Deterministic canary selection (deferred to Phase D).** A future `apps:` routing rule (weighted percentage or an authorized cohort header) will select between `default_experiment` and `canary_experiments`, stamping the chosen `experiment`, `experiment_pin`, and `app_instance` into `run_created`.

### HTTP API calls without a shadow store

The ported web app keeps only its static UI assets and an optional thin Backend-for-Frontend (BFF) adapter. That adapter stores no database, no `Catalog`, and no profile YAML files. The web app calls MahaCata's HTTP API for each user action:

1. **Authenticate.** Sign the user in through `/auth/login`, `/auth/token`, or an OIDC `Authorization: Bearer <token>` header validated by `AuthProvider`.
2. **Preflight (optional).** Call `POST /api/v1/runs` with `dry_run: true`, or read `GET /api/v1/projects/apps/show?uri=app://...`, to check allowed surfaces, the status of the pinned profile, and effective grants.
3. **Submit.** Call `POST /api/v1/runs` with `app: "app://..."`, `surface: "react_app"`, optional `parent_run` or `session_id`, and structured form inputs.
4. **Stream.** Subscribe to `GET /api/v1/executions/{execution_id}/events` (or `GET /api/v1/runs/{run_id}/events`) with `Last-Event-ID` support to render live step progress and streamed answer tokens.
5. **Inspect and verify.** Fetch final outputs from `GET /api/v1/evidence/runs/{run_id}` and `/api/v1/evidence/runs/{run_id}/outputs/{path}`. Link the "Inspect evidence" button to `provui` at `/runs/{run_id}` instead of serving a second web UI for the catalog.

## Service-to-platform contract

The diagram below shows how requests from an external web site pass through authentication, broker, orchestration, secrets, and evidence checks without exposing host credentials or `evidence.db`.

```mermaid
flowchart LR
    Web["External Web UI / BFF"] -->|"Bearer or Cookie + app:// + surface"| API["provui HTTP/SSE API (@require)"]
    API -->|"Principal + ActionRequest"| PB["PermissionBroker + ProfilePolicy"]
    API -->|"ExecutionPlan"| Orch["provrun Orchestrator + ExecutionStore (executions.db)"]
    Orch -->|"SecretLease + _build_worker_env"| Sec["Host SecretsManager"]
    Orch -->|"Isolated Worker / Container"| Run["provrun Runner + ResourceBroker"]
    Run -->|"Provenance Headers + traceparent"| MCP["mcp:// Streamable HTTP Gateway / LLM"]
    Run -->|"Host Verify + Seal"| Ev["provevi SqliteStore (evidence.db) + run:// Bundle"]
```

In this inversion-of-control flow, the external web app handles user presentation. MahaCata's host control plane remains the only component responsible for authorization, secret leasing, execution tracking, and immutable sealing of evidence.

### Principal and tenant checks in `PermissionBroker`

- **Request identity.** `AuthProvider.resolve_request()` authenticates session cookies or `Authorization: Bearer <token>` headers and returns a `Principal(id, actor, display_name, org, roles, groups, auth_source)`.
- **Tenant isolation.** Route handlers and `PermissionBroker` must enforce `Principal.org == app_uri.authority` if no explicit cross-tenant admin policy grants access. Admin roles stay scoped to their tenant and project when reading runs or searching documents. That scoping matches the tenant guard in the reference service.
- **UI roles and app roles.** On `main`, `provui.identity.ROLES` accepts only the five internal stakeholder panes (`researcher`, `user`, `systems`, `compliance`, `executive`). `PermissionBroker` must evaluate app-level callers (`operator`, `reviewer`, `reader`, or domain end users) by mapping them onto `Principal.roles` or `Principal.groups`.
- **Replacing `AllowAllBroker` and `StubBroker`.** `provui.app.create_app()` defaults to `AllowAllBroker`, whose `for_run()` delegates to `StubBroker`. For managed `app://` surfaces, `PermissionBroker.for_run()` must build a `ResourceBroker` with the app's compiled `ProfilePolicy` and host `SecretsManager`. API and run-time grants then share one trail of policy decisions.

### Synchronous and streaming invocation API

MahaCata's `provui` already has the asynchronous SSE endpoints that the reference service lacked:

- `POST /api/v1/runs` validates `CreateRunPayload`, checks `@require("run.create", ...)` and preflight grants, binds `run.actor = principal.actor`, enqueues an `ExecutionHandle`, and returns HTTP `202` with `execution_id`.
- `GET /api/v1/executions/{execution_id}/events` and `GET /api/v1/runs/{run_id}/events` stream numbered SSE frames (`id: <n>\ndata: <json>\n\n`). Both endpoints honor `Last-Event-ID` and `?after=`, filter fields by visibility level (`names`, `usage`, `bodies`), scrub host paths, and replay sealed runs from `provevi.live.replay()`.
- `DELETE /api/v1/executions/{execution_id}` and `DELETE /api/v1/runs/{run_id}` cancel queued or active executions across CLI and web runs.

Four contract rules govern external web app invocation:

1. **Unified `Orchestrator` dispatch (built in Phase A / Spec 1).** `provui.jobs.JobSupervisor` delegates execution lifecycle, worker environment building (`build_worker_env`), lease cleanup, and reconciliation through `Orchestrator(ABC)` (`launch_claimed()`, `release_leases()`, `reconcile()`) rather than copying host `os.environ`.
2. **Non-blocking submission with SDK wait (built in Phase B).** `POST /api/v1/runs` stays strictly `202 Accepted` plus SSE, and `provclient` provides `submit_and_wait()` to stream until completion and optionally fetch one output artifact.
3. **Structured output artifacts (built in Phase B).** When an app uses `AgentSpec.output_schema` or `WorkflowBackend`, the run writes `/output/response.json` beside `/output/response.txt`, and `bodies`-level terminal SSE `done` frames include relative `artifacts` paths.
4. **Schema validation for app inputs (optional future work).** External apps pass structured input dicts inside `/input/_request.json`; optional declarative `input_schema` validation on `AppManifest` remains a future enhancement.

### Multi-turn session and thread lineage

Multi-turn conversational web apps use `parent_run` chaining (`SqliteStore.child_runs(run_id)`) plus three session and surface capabilities (built in Phase B and PR 3):

- **Indexed `session_id` and `surface` (Schemas v8 and v9).** `run_created` records `session_id` and `surface`, indexed on `provevi_runs` with backfill and tamper verification. Each turn links to the previous turn through `parent_run`, and one `session_id` groups the whole conversation.
- **Query helpers and API for threads.** `SqliteStore.runs_of_session(session_id)`, `SqliteStore.runs_of_surface(surface)`, `GET /api/v1/sessions/{session_id}/runs`, and `GET /api/v1/runs?session_id=...&surface=...` (filtered per item by `PermissionBroker`) let web clients reload history without a shadow database.
- **Explicit context carryover.** Pass outputs or summaries from earlier turns into the next turn through pinned `run://.../output/...` input URIs so `build_rerun_spec()` reproduces each run deterministically.

### `experiment_id` and `app_uri` headers across agent and tool calls

When an external app triggers a run, `run_created` stamps `project`, `app_instance` (`app_uri`), `profile_pin`, `experiment`, `experiment_pin`, `experiment_sha256`, `session_id`, `surface`, and root OTel `trace_id` and `span_id`. Three rules preserve lineage when an agent calls tools or sub-agents over `mcp://` (Streamable HTTP MCP):

1. **Propagate signed provenance headers (built in Spec 2).** `BrokerGateway` signs and forwards `X-Mahacata-Parent-Run`, `X-Mahacata-Experiment-Id`, `X-Mahacata-Experiment-Pin`, `X-Mahacata-App-Uri`, `X-Mahacata-Profile-Pin`, `X-Mahacata-Grant-Id`, and W3C `traceparent` / `tracestate` when `propagate_provenance` is enabled, without forwarding raw user `Authorization` secrets.
2. **Record every call in the caller's evidence (built in Spec 2).** `BrokerGateway` records `observed` `tool_called` events with the `mcp://` URI, `grant_id`, latency, and redacted arguments and results in the calling run's `EvidenceRecorder`. Future Agent-as-MCP services will open linked child runs from verified headers.
3. **4-segment `mcp://` URI enforcement in `ResourceBroker` (built in Phase C / Spec 2).** `ResourceBroker.decide()` and `check_mcp_uri()` enforce 4-segment `mcp://org/domain/env/name` URIs against `ctx.org`, `ctx.env` (unless permitted in `allowed_cross_env_mcps`), and `ProfilePolicy.allowed_mcp_servers`.

### Secrets and LLM credentials in `SecretsManager`

MahaCata implements `provrun.secrets.SecretsManager` (`LocalEnvSecretsManager`, `LocalEncryptedSecretsManager`, and `AzureKeyVaultSecretsManager`), `SecretLease`, `ModelEndpoint.credential_ref`, and `LocalProcessOrchestrator` lease resolution with `build_worker_env()`. Both initial Phase A gaps are now closed:

- **Isolated worker environment (`build_worker_env`).** `JobSupervisor` no longer copies ambient host `os.environ`; workers receive only scrubbed baseline vars plus host-leased `SecretLease` references through `Orchestrator.launch_claimed()`.
- **Backend credential injection.** `run_agent()` passes leased credentials into `RunSpec.env` (redacted from `repr()` and evidence), `LiteLLMBackend` receives per-call `api_key`, `PydanticAIBackend` injects credentials via `provider_factory`, and `BrokerGateway` injects upstream MCP credentials host-side. Active leases revoke in `finally:`.

### Evidence writes to `provevi` and `executions.db`

MahaCata separates mutable execution status (`executions.db` in `ExecutionStore`) from immutable cryptographic evidence (`evidence.db` in `SqliteStore` plus `run://` bundles). External web sites never write directly to `evidence.db` or forge hash chains of events.

When an external app runs deterministic domain code (for example tabular lookups, FTS5 retrieval, and rule checks in the reference service), two integration modes work:

1. **In-platform deterministic `Backend` or `mcp://` tools.** Register the deterministic pipeline as a `provrun.backends.Backend`, or expose its lookup and retrieval steps as `mcp://` tools under `RunContext`. `EvidenceRecorder` writes `access_requested`, `access_granted`, `context_resolved`, `tool_called`, `output_artifact_created`, and `run_completed`, then seals the `run://` bundle.
2. **`TraceImporter` for container outboxes.** When domain logic runs inside a Phase 1 or Phase 2 container, the container writes structured NDJSON step records to `/output` or the execution outbox. The host `TraceImporter` validates those records and writes them into `EvidenceRecorder` with `confidence="parsed"`.

## Gap analysis and phased implementation plan

The table below compares what exists on `main` with what remains deferred for external `app://` apps (updated after Phases A to C and Specs 1 and 2 landed).

| Area | Available on `main` today | Remaining deferred work |
|---|---|---|
| `provcat` | `projects:` and `apps:` config sections, `RESERVED_APP_NAMES`, rooted `LocalStore` commits, `NodeBlobCache`, `CatalogFileSystem.sync_readonly()`, `mcp://` (`mcp.yaml`) validation/discovery (`provcat.mcp`). | Cataloged `api://` manifests (deferred). |
| `provevi` | `AppManifest` / `AppRecord`, Schema v9 (`session_id` + `runs_of_session()`, `surface` + `runs_of_surface()`), `read_profile_chain()`, `convert_wrapped_profile()`, `ProfilePolicy`, `QueryableEvidenceStore` (`runs_of_app()`, `runs_of_profile()`). | Optional CLI wrapper around `convert_wrapped_profile()`. |
| `provrun` | `Orchestrator`, `ExecutionStore(ABC)`, `LocalProcessOrchestrator`, `LocalDockerOrchestrator`, `SecretsManager` lease injection into backends, `ResourceBroker` + `app.profile_pin`/status/surface/experiment invariants, `WorkflowBackend` (`code+pkg://`), `BrokerGateway` + `provcat-ro` + signed provenance headers, `PydanticAIBackend` `broker_gateway_toolset()`. | Remote SSH / fleet orchestrators, `api://` proxy, Agent-as-MCP export (`provr export-mcp`). |
| `provui` | `/api/v1/projects/apps*`, `/api/v1/runs` (`?session_id=`, `?surface=`), `/api/v1/sessions/{session_id}/runs`, `/api/v1/executions*` (delegated through `Orchestrator` ABC), SSE with `Last-Event-ID`, `PasswordFileAuthProvider` (`/auth/token`). | Replace `AllowAllBroker` with ACL/RBAC `PermissionBroker`; add `EntraAuthProvider` OIDC/PKCE and canary traffic weights. |
| External app surface | Thin `provclient` (`PlatformClient` / `AsyncPlatformClient`) HTTP/SSE SDK with `submit_and_wait()`, plus ported `examples/benefits_navigator/` (v1, v2, and port-free CLI) with zero internal imports or shadow DB. | Production IdP / browser direct-to-`provui` OIDC deployment. |

### Phased work plan aligned to MahaCata's roadmap

#### Phase A: Pre-Docker and pre-MCP runtime hardening

1. **Consolidate `provui` dispatch onto `LocalProcessOrchestrator`.** Retire `JobSupervisor._worker_env()` and custom `subprocess.Popen` code so all CLI and web executions share `_build_worker_env()`, `SecretsManager` lease injection, and `ExecutionStore`.
2. **Wire `SecretLease` into `provrun` backends.** Pass `active_leases` (env bindings or proxy tokens on the host) from `_run_agent()` into `LiteLLMBackend`, `PydanticAIBackend`, and `RunSpec.env`. Never write secrets into `run_created` or `events.jsonl`.
3. **Enforce runtime invariants for `app://` in `runner.py` and `jobs_api.py`.** Inherit `app_record.app.profile_pin` automatically when `app` is present, enforce `AppManifest.status`, check `surface` against `profile.surfaces`, and restrict `experiment` to `default_experiment`, `canary_experiments`, and `experiments`.
4. **Add a converter for importing profiles.** Add a small translation script or CLI option that converts external typed-wrapper profiles (`{value, type, description, allowed_values}`) into MahaCata's flat `profile.yaml` layout. Keep `inheritance.parent` and `warnings` during conversion.

#### Phase B: Docker Phases 1 to 2 and client SDK foundation

1. **Add deterministic workflow execution and `TraceImporter`.** Support a `workflow` `Backend` for pure Python pipelines for lookup, retrieval, and rules alongside outbox ingestion through `TraceImporter` for Phase 1 and Phase 2 containers.
2. **Add multi-turn `session_id` lineage (Schema v8).** Record `session_id` in `run_created` and `provevi_runs`, add `SqliteStore.runs_of_session()`, and expose `GET /api/v1/sessions/{session_id}/runs`.
3. **Add structured output delivery and a thin HTTP SDK.** Keep `POST /api/v1/runs` non-blocking (`202 Accepted` plus SSE) and include paths to output artifacts on terminal events. Ship an external HTTP/SSE client package (`PlatformClient`) with bounded `submit_and_wait()` that authenticates through `/auth/token` or OIDC tokens with zero local `Catalog` or SQLite imports.

#### Phase C: Stage (a) `mcp://` gateway and live data retrieval

1. **Standardize `mcp://` manifests and `ResourceBroker` alignment.** Add `mcp.yaml` resolution in `provcat` for `mcp://org/domain/env/name`. Align `ResourceBroker.decide()` to enforce org and env scopes alongside `allowed_mcp_servers`, and enforce `data.db.read_only` and `data.db.max_rows` from `ProfilePolicy`.
2. **Build the Streamable HTTP MCP gateway (`HostProxyManager`).** Expose the reference service's FTS5 document retriever and lookups on verified CSV or SQL tables as cataloged `mcp://` services rather than in-process Python dictionaries. Forward signed provenance headers (`parent_run`, `experiment_id`, `experiment_pin`, `app_uri`, `grant_id`, `traceparent`) on every call.

#### Phase D: Stages (b) and (c) policy broker and ported `app://` web site

1. **Replace `AllowAllBroker` with a profile- and ACL-backed `PermissionBroker`.** Wire `PermissionBroker.for_run()` to `ResourceBroker`, enforce tenant (`Principal.org`) scoping across all routes, and support `EntraAuthProvider` OIDC/PKCE alongside role and group mapping for app surfaces.
2. **Port the reference web app as a thin `app://` surface.** Register the web site under `apps:` in `provcat` and connect its form and answer cards to the Phase B HTTP/SSE SDK. Link run inspection to `provui`'s `/runs/{run_id}`, delete the duplicate catalog UI and `runs.sqlite3`, and turn on canary routing between `default_experiment` and `canary_experiments`.

## Decided design rules

Security is the primary invariant across every boundary. Fail-closed authorization, tenant isolation, zero ambient credentials, strict `ProfilePolicy` checks, and cryptographic evidence take precedence over convenience. Where the reference service conflicts with MahaCata, MahaCata wins.

The following decisions are locked in for future implementation:

1. **Profile schema.** Keep MahaCata's flat `profile.yaml` layout strict. Convert external typed `{value, type, description, allowed_values}` wrappers once on import so `ProfilePolicy` and `provui`'s inheritance viewer keep one schema.
2. **`mcp://` URI authority.** Standardize on `mcp://org/domain/env/name` (per `nouns-and-uris-spec.md`) and update `ResourceBroker` to enforce `org`, `domain`, and `env` uniformly across every catalog scheme.
3. **App-surface roles versus stakeholder roles.** Keep `provui.identity.ROLES` for the five UI stakeholder views (`researcher`, `user`, `systems`, `compliance`, `executive`). Carry domain-app roles (`operator`, `reviewer`, `reader`) in `Principal.groups` or IdP claims and authorize them in `PermissionBroker`.
4. **Network topology between browser and platform.** Call MahaCata's `/api/v1/*` directly from the browser under one origin by default. Allow a thin, stateless app-owned BFF when an app needs custom request shaping or non-MahaCata APIs, with a strict rule that BFFs hold zero run or catalog state.
5. **Hosting deterministic domain logic.** Expose reusable data, retrieval, and rule capabilities as governed `mcp://` tools, and run deterministic non-LLM pipelines as a `provrun` `workflow` `Backend` that calls those same `mcp://` tools. Deterministic apps and LLM agents then share one brokered tool and evidence path.
6. **Invocation ergonomics.** Keep `POST /api/v1/runs` strictly `202 Accepted` plus SSE on the server, and provide bounded `submit_and_wait()` in the thin HTTP SDK so dispatch stays non-blocking.
7. **Multi-turn conversation threads.** Add a first-class `session_id` column on `provevi_runs` (Schema v8) plus `GET /api/v1/sessions/{session_id}/runs`, alongside `parent_run` turn links for O(1) thread queries.

## Future direction: cataloged `api://` surfaces and out-of-sandbox RPC

Later phases will generalize the `mcp://` gateway pattern to arbitrary internal and external APIs:

- **Cataloged `api://` URI scheme.** Introduce `api://org/domain/env/name` manifests in `provcat` so REST and RPC endpoints get the same governance as `mcp://` servers. Each call goes through `PermissionBroker` and `ProfilePolicy` gating, `SecretsManager` credential injection on the host, signed provenance headers, and full `provevi` evidence logging.
- **Out-of-sandbox RPC boundary.** Run `mcp://` servers, `api://` proxies, and external services outside the agent's container or sandbox. Sandboxed agents call them only over a narrow, RPC-limited host-proxied boundary with no direct network egress and no ambient credentials inside the agent sandbox. For now, deterministic `workflow` backends alongside `mcp://` cover immediate app integration without blocking on the full remote RPC proxy.
