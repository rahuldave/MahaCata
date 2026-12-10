---
title: Unified web UI specification
---

This specification defines a single web application for MahaCata that covers provcat, provrun and provevi. Five stakeholder roles share one interface, each with a default view tailored to its work. Authentication, roles and permissions use abstract interfaces. The first build uses a password file and an allow-all broker.

The design draws on the workflows in [the overall tutorial](../docs/tutorial.md), [the provcat tour](../docs/tour.md), [the provrun tour](../docs/provrun-tour.md) and [the provevi tour](../docs/provevi-tour.md). It builds on the existing live feed example in `packages/provrun/examples/live_server.py` and the planned broker hook in [the access notes](../docs/access-notes.md).

## Terms

| Term | Meaning |
|---|---|
| single pane of glass | One web application that covers catalog management, run execution and evidence inspection across all three packages. |
| principal | The signed-in identity of a request. It holds a user ID, an actor email, a tenant or org, and a list of roles. |
| role | One of five stakeholder groups (`researcher`, `user`, `systems`, `compliance`, `executive`) that selects a default view and future access rules. |
| auth provider | An abstract interface that verifies credentials and turns an HTTP request into a principal. |
| permission broker | An abstract interface that decides whether a principal may run an action on a resource, returning a grant or a deny. |
| route guard | A FastAPI decorator (`@require(...)`) that reads the principal from a request, asks the permission broker and returns HTTP 403 on a deny. |
| catalog element | A configured item in provcat (`store`, `scheme`, `entry`, `stage`) or an object stored under a logical URI (file, folder, branch, commit or pin). |
| project | A cataloged workspace (`project://org/domain/env/name` under `projects:` in YAML or `etcd`) that owns default, canary and evaluation experiments, scoped prompts/skills/answers, agents and zero or more user-facing apps. |
| app | A 5-segment user-facing, API-driven instantiation of a project (`app://org/domain/env/project/app_name`, stored in `provcat` config `apps:`, linked to its owning `project://`, a pinned `profile://` and one or more project experiments) where external requests arrive at an entry UI or web server and invoke MahaCata's API entrypoints. |
| profile | An inheritable YAML governance and runtime contract (`profile://org/domain/env/name`) that replaces local `hooks.yaml` and binds identity, `org`/`domain`/`env`, surfaces, authority levels, permissions, `provcat` hooks and evidence rules into projects and apps. |
| project scope | A grouping of runs, experiments and apps by org, team (or domain), environment and project URI. |
| visibility level | One of the three provevi telemetry tiers (`names`, `usage`, `bodies`) that controls how much event detail a viewer sees. |

## Motivation

Today a person works with MahaCata through three CLIs (`provc`, `provr`, `prove`) and optional copies in MLflow (`prove ui`). That split works for local scripting and tutorials, but it breaks down for teams with different responsibilities.

- An analyst wants to browse catalog datasets, start a run and read its answer without editing YAML files or shell variables.
- A researcher wants to group runs by project and experiment, watch streamed tool calls live and compare versions side by side.
- A systems engineer wants to inspect stores, hooks, telemetry policies, collector routes and failed runs in one place.
- A compliance reviewer wants to verify hash chains, check committed bundles, inspect access denials and trace every run that read a restated file.
- An executive wants cross-project counts, verification rates and usage trends without reading raw prompts.

[The provevi plan](../docs/provevi-plan.md) notes that MLflow has no place for most of a run and stores no hash chain, so MahaCata needs a native viewer. [The provrun reference](../docs/provrun.md) also lists what `live_server.py` lacks before network use, namely sign-in, run limits and a way to evict finished live feeds from memory.

## Existing system state and gaps

The table below compares what the repository already implements with each gap for the UI.

| Area | Built today | Gap for the UI |
|---|---|---|
| Access broker | `provrun.access.Broker` and `StubBroker`. When no broker is passed, `runner.py` populates `StubBroker`'s `allow` list with declared inputs and the run's pinned commit experiment (when `?at=commit:<hex>` or unpinned), so normal `dev` runs pass everything while keeping `org`, `env` and physical-in-dev checks. | `StubBroker` decides only run-time URI reads (`mounted_snapshot` and `pinned_read`), not UI or catalog actions (`catalog.write`, `catalog.delete`, `run.create`, `evidence.verify`). |
| Catalog config | `YamlConfig` (read-only) and `EtcdConfig` (supports `save()`), with tenant views and `config.check()`. | `YamlConfig` cannot save added or deleted entries and stages. There is no persistent permissions store for catalog elements. |
| Catalog history | `Catalog` supports `resolve`, `stat`, `list`, `pin`, `fetch`, `put`, `delete`, `commit`, `branch` and `merge`. | `Catalog` exposes no public `log()` method to list commits on a bucket or lakeFS branch. |
| Runs and live feed | `start_run()` and `LiveRun.follow(after=n)` stream SSE events in `live_server.py`. | `LiveFeed` stays in memory in one process until exit. Telemetry setup mutates process-global state. |
| Project scoping | `RunSettings` has `org`, `domain`, `env` and `actor`. Experiments use `experiment://org/domain/env/project/name`. | There is no dedicated `project` column in `provevi_runs`. `SqliteStore.run()` omits `parent_run`, and there is no `child_runs()` or `outputs()` query helper. |
| Evidence queries | `SqliteStore` supports `list_runs`, `runs_reading`, `runs_of_experiment`, `runs_of_agent`, `experiments`, `agents`, `run`, `access` and `inputs`, and `provevi.checks.verify_run` verifies runs. | `list_runs()` has no pagination or filter parameters (status, actor, org, domain, env, date range). There is no aggregate summary query or span-tree helper. |

## Architecture overview

The UI lives in a new workspace package, `packages/provui`, with a CLI entry point `provu`. A separate package keeps FastAPI, Uvicorn and auth dependencies out of `provcat`, `provrun` and `provevi`. The browser frontend uses React, TypeScript, Vite and Tailwind CSS inside `packages/provui/frontend` and stores navigation state in URL query parameters.

```text
Browser (React + TypeScript + Vite + Tailwind, URL-driven navigation)
  |  HTTPS / JSON + Server-Sent Events (SSE)
  v
FastAPI server (packages/provui)
  |-- AuthProvider       (abstract; PasswordFileAuthProvider first, Entra later)
  |-- @require(...)      (FastAPI route decorator -> PermissionBroker)
  |-- PermissionBroker   (abstract; AllowAllBroker first, policy broker later)
  |-- JobQueue           (persistent jobs table + out-of-process worker pool)
  |
  +--> provcat  (Catalog opened per request with principal and tenant; includes app://)
  +--> provrun  (out-of-process worker runs + LiveRun/store SSE + StubBroker)
  +--> provevi  (EvidenceStore / SqliteStore queries, verify_run, replay, experiments)
```

Every action in the browser calls a versioned JSON or SSE API under `/api/v1`. The frontend stays separate from the Python backend, so tests and scripts can drive the same API through `httpx.AsyncClient` and `ASGITransport`. The pattern matches `packages/provrun/tests/test_live_server.py`.

## Authentication and identity interface

Authentication uses an abstract base class. Later, Microsoft Entra ID (OpenID Connect and OAuth 2.0) or another identity provider can replace the password file without changing route handlers or UI screens.

### Identity types

```python
ROLES = ("researcher", "user", "systems", "compliance", "executive")


@dataclass(frozen=True)
class Principal:
    id: str  # stable user ID (subject claim in OIDC, username in file)
    actor: str  # email or actor string recorded in provrun evidence
    display_name: str
    org: str  # default tenant or org
    roles: tuple[str, ...]  # one or more values from ROLES
    groups: tuple[str, ...] = ()
    auth_source: str = "password_file"
```

Every run started from the UI records `principal.actor` as the run's `actor` and logs `principal.id` in the audit trail. A user with more than one role picks an active view in the top bar without signing in again.

### Abstract AuthProvider

```python
class AuthProvider(ABC):
    name: str

    @abstractmethod
    async def authenticate_credentials(self, username: str, password: str) -> Principal | None:
        """Verify direct credentials when the provider supports password login."""

    @abstractmethod
    async def resolve_request(self, request: Request) -> Principal | None:
        """Read the session cookie or bearer token and return the signed-in principal."""

    @abstractmethod
    async def issue_session(self, response: Response, principal: Principal) -> None:
        """Attach a signed HTTP-only session cookie to the response."""

    @abstractmethod
    async def clear_session(self, response: Response) -> None:
        """Remove the session cookie on sign-out."""

    def login_routes(self) -> APIRouter:
        """Return provider-specific routes such as /auth/login or /auth/oidc/callback."""
```

### Initial implementation: password file

The first build ships `PasswordFileAuthProvider`, configured by `PROVUI_USERS_FILE` and a signing key in `PROVUI_SESSION_SECRET`.

- The password file is YAML or JSON on the server. It is not committed to Git, and the server does not serve it to clients.
- Each user entry has `id`, `actor`, `display_name`, `org`, `roles` and `password_hash`.
- Passwords use `scrypt` (from Python's standard `hashlib.scrypt` with a random per-user salt) or Argon2. The server rejects plaintext passwords at startup.
- A CLI helper (`provu user add` and `provu user passwd`) creates and updates entries.
- Sessions use signed HTTP-only `SameSite=Lax` cookies with configurable expiry. API automation can pass an `Authorization: Bearer <token>` header backed by the same provider.
- Local development can set `PROVUI_AUTH_MODE=password_file` (default). There is no anonymous bypass on network binds. Unauthenticated requests to `/api/v1/*` receive HTTP 401.

### Future implementation: Microsoft Entra ID

A later build adds `EntraAuthProvider` behind the same `AuthProvider` interface:

- `login_routes()` exposes `/auth/oidc/login` and `/auth/oidc/callback` using Authorization Code flow with PKCE.
- `resolve_request()` validates the session cookie or an Entra JWT (`iss`, `aud`, `exp`, JWKS signature).
- Entra app roles and security group IDs map to `Principal.roles` and `Principal.org` through a server configuration table. Downstream broker checks and UI views stay unchanged.

## Authorization and the permission broker

A FastAPI decorator protects every API route and delegates all grant or deny decisions to the permission broker. Route handlers do not hard-code role checks.

### One permission broker for UI and runs

Today `provrun.access.Broker` decides one question, namely whether a `RunContext` or `RunScope` may use one `uri` in one `mode` (`mounted_snapshot`, `pinned_read`, `mounted_readwrite`, `retrieval`, `api`). The UI also needs broker decisions on API actions. Examples are whether a user may read or delete catalog items, create a run, verify evidence or view prompt bodies.

To keep one permission model across the system, `PermissionBroker` (in `provui.auth` or a shared module) bridges `provrun.access.Broker` and `provcat.hooks`:

```python
@dataclass(frozen=True)
class ActionRequest:
    principal: Principal
    action: str  # e.g. "catalog.read", "catalog.write", "catalog.delete",
    #      "run.create", "run.read", "run.cancel",
    #      "evidence.read", "evidence.verify", "evidence.bodies",
    #      "policy.read", "admin.config"
    resource: str  # logical URI, run ID, experiment URI, or "*"
    mode: str | None = None  # optional provrun access mode when applicable
    scope: dict[str, str] = field(default_factory=dict)  # org, domain, project, env


class PermissionBroker(ABC):
    @abstractmethod
    def decide_action(self, req: ActionRequest) -> Grant:
        """Return a provrun.access.Grant with decision 'grant' or 'deny' and a reason."""

    @abstractmethod
    def effective_permissions(self, resource: str, roles: Iterable[str]) -> list[PermissionSummary]:
        """Evaluate effective actions per role for the Catalog Permissions panel."""

    def for_run(self, principal: Principal, run_settings: RunSettings, catalog: Catalog) -> Broker:
        """Return a provrun.access.Broker bound to this principal for run execution."""
```

- `decide_action()` returns the same `Grant` dataclass (`id`, `uri`, `mode`, `decision`, `reason`, `expires_at`, `policy`) defined in `provrun.access`.
- `for_run()` gives `provrun` a `Broker` instance so run-time URI grants and UI route grants come from one policy source.
- When `provcat` runs with hooks (`docs/access-notes.md`, Step 6), `provcat` calls the same broker as a gate hook with `Context(app="provui", principal=principal.actor, tenant=principal.org)`.

### Initial broker: AllowAllBroker

The first build uses `AllowAllBroker`, so every authenticated user sees everything and can run every UI action.

- `decide_action(req)` returns `Grant(..., decision="grant", reason="initial allow-all broker", policy="allow_all")` and writes a structured audit log line (`principal`, `action`, `resource`, `grant_id`).
- `effective_permissions(resource, roles)` reports all actions as `granted (policy: allow_all)`, except actions that a store driver forbids (for example, `write` and `delete` on read-only `github` and `hf` stores).
- `for_run()` delegates directly to the existing `StubBroker` (`provrun.access.StubBroker`), using `runner.py`'s default auto-allow list of declared inputs and the run's pinned commit experiment. This delegation keeps `StubBroker`'s `org`, `env` and physical-in-dev checks active without adding a second run-time broker.

### FastAPI route decorator

Routes use a declarative `@require(...)` decorator that hooks into FastAPI request handling without breaking OpenAPI schemas or FastAPI dependency injection.

```python
@router.delete("/api/v1/catalog/elements")
@require("catalog.delete", resource=from_query("uri"))
async def delete_catalog_element(
    uri: str,
    request: Request,
    principal: Principal = Depends(current_principal),
    grant: Grant = Depends(current_grant),
) -> dict: ...
```

How `@require` works:

1. At import time, `@require` wraps the endpoint (or attaches a route-level FastAPI dependency). Every protected route enforces authentication first and returns HTTP 401 when no `Principal` is present.
2. Before the handler body runs, the decorator resolves `resource` and optional `scope` (`org`, `domain`, `project`, `env`) from path, query or validated body parameters.
3. The decorator calls `broker.decide_action(ActionRequest(principal=principal, action=action, resource=resource, mode=mode, scope=scope))`.
4. If `grant.granted` is `False`, the decorator logs the denial and raises HTTP 403 with `{"detail": grant.reason, "grant_id": grant.id, "policy": grant.policy}`.
5. If `grant.granted` is `True`, the decorator stores `grant` on `request.state.grant` so the handler can pass it to audit logs or downstream calls.
6. A startup check inspects every registered route under `/api/v1` and fails startup if any non-public route lacks `@require(...)`. This check prevents accidental unprotected endpoints.

### Web URL permission gating

One `PermissionBroker` instance (`app.state.broker`) governs Web URLs, API routes, `provrun` runs (`broker.for_run()`) and `provcat` hooks over one unified action set (`catalog.{read,resolve,write,delete}`, `run.{read,create,cancel}`, `evidence.{read,verify,bodies,export}`, `eval.write`, `tour.{read,run}`, `dashboard.read`, `policy.read`, `admin.config`). A principal with several roles or groups gets the union of granted actions across those roles, and any explicit deny wins over a grant.

The SPA fallback handler does not serve `index.html` for arbitrary paths without a broker check. Before serving the React shell on any non-public web path, a server-side web route guard runs three checks:

1. **Public asset and login bypass.** Static bundle files (`/assets/*`), `/healthz` and `/login` stay accessible without a session.
2. **Authentication check.** Unauthenticated browser requests for protected web routes redirect to `/login?next=<encoded_path_and_query>`. Requests that do not accept HTML receive HTTP 401.
3. **Broker check on the primary web resource.** A declarative route table maps each web path to its canonical catalog resource URI and required read action before calling `broker.decide_action(...)`:

| Web URL pattern | Required action | Canonical broker resource |
|---|---|---|
| `/` | `dashboard.read` | `*` |
| `/projects`, `/experiments`, `/evaluations` | `run.read` | `*` |
| `/apps`, `/models`, `/agents` (default `catalog`), `/prompts`, `/skills`, `/answers`, `/profiles`, `/data` | `catalog.read` | `*` |
| `/agents?tab=observed` and `/agents/observed/{name...}` | `run.read` | `*` or `agent://{name}` |
| `/projects/{org}/{domain}/{env}/{name}` (overview) | `catalog.read` | `project://{org}/{domain}/{env}/{name}` |
| `/projects/{org}/{domain}/{env}/{name}/{prompts\|skills\|answers}` (and subpaths) | `catalog.read` | `project://{org}/{domain}/{env}/{name}` and `{scheme}://{org}/{domain}/{env}/{name}[/{subpath}]` |
| `/apps/{org}/{domain}/{env}/{project}/{app_name}[/{tab}]` | `catalog.read` (plus `run.read` on `runs`) | `project://{org}/{domain}/{env}/{project}` and `app://{org}/{domain}/{env}/{project}/{app_name}` |
| `/profiles/{org}/{domain}/{env}/{name}` | `catalog.read` | `profile://{org}/{domain}/{env}/{name}` |
| `/experiments/{org}/{domain}/{env}/{project}/{name}` (and sub-tabs) | `run.read` | `experiment://{org}/{domain}/{env}/{project}/{name}` (plus `catalog.read` on `{scheme}://...` for `prompts`, `skills` or `answers`) |
| `/experiments/compare?uris=...` | `run.read` | Every normalized `experiment://` URI in `uris` |
| `/evaluations/{org}/{domain}/{env}/{project}/{name}` (`info`, `runs`, `jobs`) | `run.read` | `experiment://{org}/{domain}/{env}/{project}/{name}` |
| `/evaluations/{org}/{domain}/{env}/{project}/{name}/config` | `catalog.read` | `experiment://{org}/{domain}/{env}/{project}/{name}` |
| `/evaluations/{org}/{domain}/{env}/{project}/{name}/{prompts\|skills\|answers}` (and subpaths) | `catalog.read` | `experiment://{org}/{domain}/{env}/{project}/{name}` and `{scheme}://{org}/{domain}/{env}/{project}/{name}[/{subpath}]` |
| `/evaluations/{org}/{domain}/{env}/{project}/{name}` (`judges`, `arena`) | `evidence.read` | `experiment://{org}/{domain}/{env}/{project}/{name}` |
| `/evaluations/{org}/{domain}/{env}/{project}/{name}/runs/{run_id}` | `evidence.read` | `experiment://...` and `run://{org}/{domain}/{env}/{project}/{experiment}/{run_id}` (plus Phase 3–5B aliases `run://{run_id}` and bare `run_id`) |
| `/runs/{run_id}` (and sub-tabs) | `evidence.read` | `run://{org}/{domain}/{env}/{project}/{experiment}/{run_id}` (plus `run://{run_id}` and bare `run_id`), plus owning `experiment://` and `app://` |
| `/models/{org}/{domain}/{env}/{provider}/{name}` | `catalog.read` | `model://{org}/{domain}/{env}/{provider}/{name}` |
| `/agents/{org}/{domain}/{env}/{name}` | `catalog.read` | `agent://{org}/{domain}/{env}/{name}` |
| `/prompts/{org}/{domain}/{env}/{path...}` | `catalog.read` | `prompt://{org}/{domain}/{env}/{path}` |
| `/skills/{org}/{domain}/{env}/{path...}` | `catalog.read` | `skill://{org}/{domain}/{env}/{path}` |
| `/answers/{org}/{domain}/{env}/{path...}` | `catalog.read` | `answer://{org}/{domain}/{env}/{path}` |
| `/data/{scheme}/{path...}` (with optional `?root=1`) | `catalog.read` | `{scheme}://{path}` or `{scheme}:///{path}` when `root=1` (with `?at=` stripped for policy matching) |
| `/audit` (and `/audit/{runs\|jobs\|agents}`) | `evidence.read` | `*` |
| `/systems` (and `/systems/*`) | `admin.config` | `*` |

When the broker denies the primary resource of a web URL, the server returns HTTP 403 with a minimal Access Denied HTML page that names `grant_id` and `policy`. It does not reveal whether a denied org, experiment, run or file exists. A startup check verifies that every declared SPA route prefix has a broker mapping.

Page access stays separate from embedded resource access. A principal may open a page (for example `/evaluations/.../runs/{run_id}` with `evidence.read`) without holding permission on every resource referenced inside it (such as a restricted `dataset://...` input, a `prompt://...` file, a child judge run or response bodies under `evidence.bodies`). API handlers and `provcat` hooks check each referenced resource independently through the same broker, so denied items render inline as redacted placeholders instead of blocking the whole page.

### Visibility tiers and telemetry policy

Both the broker and the active `TelemetryPolicy` govern access to evidence bodies and live streamed tokens:

- Under `AllowAllBroker`, all five roles can request up to the highest level that the server's telemetry policy lets through (`names`, `usage` or `bodies`).
- When a future policy broker restricts a role (for example, `executive` to `usage`), `provevi.live.replay` and `provrun.live.LiveFeed` already filter fields at `names`, `usage` and `bodies`. The UI reuses those filters with no duplicated redaction code.

## Single pane of glass and stakeholder views

The web application has one shared layout:

- **Top bar.** Workspace/org selector, global URI or run-ID search, signed-in user menu and **Stakeholder View** switcher.
- **Left navigation and universal `pushState` URLs.** Every screen, sub-tab, filter combination, selected artifact version, comparison and run inspector has a canonical shareable URL. The React SPA updates routes with `history.pushState` and handles `popstate` so browser Back and Forward work across every view. It uses `replaceState` only while a user types in a search box:
  1. **Dashboard (`/`).** Role-tailored summary (`?role=...`).
  2. **Projects (`/projects?kind=...` and `/projects/{org}/{domain}/{env}/{name}/{tab?}`).** Projects registered in catalog config (`projects:` in YAML or `etcd`), with URL-addressed tabs for `overview`, `prompts` (plus optional subpaths such as `prompts/system` and `prompts/user`), `skills`, `answers` and linked `apps`. `/apps/{org}/{domain}/{env}/{project}/{app_name}` addresses user-facing app instantiations stored in `provcat` config (`apps:`).
  3. **Experiments (`/experiments`, `/experiments/{org}/{domain}/{env}/{project}/{name}` and `/experiments/compare?uris=...`).** Standalone and project-linked experiments, filterable by `project` or compatibility `type`, with direct links to the Evaluation Workbench and experiment-scoped `prompts`, `skills` and `answers`. Run comparison works only across compatible experiments (same `project` or same `type`).
  4. **Evaluations (`/evaluations` and `/evaluations/{org}/{domain}/{env}/{project}/{name}/{tab}` plus `/runs/{run_id}`).** Full evaluation workbench (detailed in [the evaluation workbench specification](eval-workbench-spec.md)) with shareable URLs for `info`, `runs`, `runs/{run_id}`, `config`, `prompts` (`prompts/system`, `prompts/user`), `skills`, `answers`, `judges`, `jobs` and `arena`. Navigation preserves all active filter query parameters.
  5. **Models, Agents, Prompts and Profiles (`/models/...`, `/agents/...`, `/prompts/...`, `/skills/...`, `/answers/...`, `/profiles/...`).** Catalog-addressed registries defined in [the catalog of everything specification](catalog-of-everything-spec.md), with versioned detail URLs (`?at=commit:...`), profile inheritance views and reverse lineage links to runs.
  6. **Data (`/data` and `/data/{scheme}/{path...}?at=...&tab=...`).** Catalog-URI-first browser showing logical catalog URIs (`dataset://...`, `prompt://...`, `skill://...`, `answer://...`, `model://...`, `agent://...`, `profile://...`) with scheme filters and prefix search so users find catalog items directly by logical URI rather than raw folder names. Previews (`overview`), `lineage`, `permissions` and `implementation` each have URL-addressed tabs, while physical store URIs (`s3://`, `lakefs://`, `files://`) and storage driver plumbing stay in the **Implementation** tab and under `/systems`.
  7. **Audit (`/audit/{runs|jobs|agents}?status=...&agent=...` and `/runs/{run_id}/{tab?}`).** Compliance and operations views (runs ledger, active jobs queue and agent spec versions) and the seven-tab Run Evidence workspace (`overview`, `events`, `spans`, `access`, `io`, `telemetry` and `replay`, with aliases `verify` and `payloads`).
  8. **Systems (`/systems/stores`, `/systems/schemes`, `/systems/entries`, `/systems/stages`, `/systems/files`, `/systems/policies`).** Catalog configuration and storage implementation details.
- **Role-based default view.** Signing in opens the dashboard for the user's primary role. While `AllowAllBroker` is active, any user can switch to any other stakeholder view or open any section.

| Role | Default dashboard focus | Primary sections used |
|---|---|---|
| `researcher` | Recent experiments, version diffs, active runs, pinned inputs and model token metrics. | Apps, Experiments (versions, diffs, compatible comparisons), Data (datasets, models, branches). |
| `user` | Ready-to-run app cards, simple run launcher form, recent answers and cited source documents. | Apps (launcher, runs and live output), Data (input citations). |
| `systems` | Configured stores, cache stats, active in-flight runs, OTLP and MLflow destination status, telemetry blocks and library versions. | Systems (stores, schemes, entries, stages, hooks, files, policies), Audit (active jobs, cancel, logs). |
| `compliance` | Verification health summary, failed checks, tamper alerts, access grants and denials, telemetry blocks and reverse data lineage. | Audit (verify, access log, telemetry audit, bundle pins), Data (Permissions panel, reverse lineage). |
| `executive` | Cross-app run volume, completion and verification rates, token and cost summaries by org, app and model, active experiment rollups. | Dashboard (aggregates at `usage` level), Apps and Experiments summaries. |

## Catalog UI (provcat)

The Data, Apps and Systems views cover every provcat concept from [the provcat tour](../docs/tour.md) and [the provcat tutorial](../docs/provcat-tutorial.md). They also add config-backed applications (`apps:` in YAML or etcd) and a Permissions panel for each element.

### Browse catalog elements

The UI keeps domain data, applications and storage configuration separate:

1. **Data (`/data` and `/data/{scheme}/{path...}`):**
   - Catalog-URI-first discovery of logical catalog objects (`dataset://`, `prompt://`, `skill://`, `answer://`, `model://`, `agent://`, `profile://`) via `GET /api/v1/catalog/items` and scoped `GET /api/v1/catalog/ls`, excluding project config and raw `files://` buckets.
   - Displays full logical catalog URIs prominently on index cards, rows and headers with scheme filter chips, prefix filtering and copy-URI controls so users find catalog items directly without thinking in raw storage folders.
   - Shows clickable breadcrumbs, live preview (`Catalog.open_file()`), resolution trace (`Catalog.resolve()` and `Resolution.via`), pinned URI (`Catalog.pin()`), write/delete/commit/branch actions in the **Implementation** tab, Permissions and reverse lineage.
   - Switches branch or selector (`?at=branch:`, `?at=commit:`, `?at=version:`, `?at=stage:`, `?at=ts:`).
   - Redacts server filesystem paths from the catalog source summary and shows only the backend (`etcd` or `yaml`).
2. **Projects (`/projects` and `/projects/{org}/{domain}/{env}/{name}`):**
   - Reads and writes cataloged projects in provcat's `projects` configuration section (YAML or `etcd`) through `GET /api/v1/projects`, `GET /api/v1/projects/show`, `POST /api/v1/projects` and `DELETE /api/v1/projects`.
   - Shows `default_experiment` (production baseline), `canary_experiments` (active canary deploys), linked eval `experiments`, `agents`, project-scoped `prompts`/`skills`/`answers`, direct comparison of baseline against canary, and the project's registered user-facing **Apps** (from `provcat` config `apps:`).
   - Registers MahaCata's built-in tutorials and tours in catalog config in one click (`POST /api/v1/projects/tours`).
3. **Systems (`/systems/...`):**
   - **Stores.** Name, driver (`file`, `s3`, `gcs`, `azure`, `lakefs`, `github`, `hf`), read-only status, endpoint/bucket/repo summary and tenant ownership.
   - **Schemes.** Name (for example `dataset`, `model`, `agent`, `prompt`, `skill`, `answer`, `code`, `files`, `experiment`, `run`; older compound examples such as `data+table` or `artifact+prompt` are phased out in favor of implementation-neutral schemes), `parts`, `match` patterns, template and `tenant` key.
   - **Entries.** Logical prefix, target template, `ref` default and tenant scope.
   - **Stages.** Logical URI, stage name (for example `prod` or `staging`) and pinned target.
   - **Files (`files://`).** Browsing raw buckets and underlying storage.

### Add and delete catalog elements

Every write endpoint runs through `@require("catalog.write", ...)` or `@require("catalog.delete", ...)` and validates inputs before writing.

- **Configuration elements** (add or delete `entries`, `stages`, `schemes` and `stores`):
  - Supported immediately on `EtcdConfig` through `EtcdConfig.save()`, after running `provcat.config.check()` to enforce tenant isolation and pattern rules.
  - To support local YAML deployments, add an opt-in writable `YamlConfig.save()` with atomic temp-file writes, a backup and `config.check()`. Turn it on only when the server uses a writable catalog file.
  - Deleting an entry or stage shows a preview of affected logical URIs and asks for confirmation.
- **Stored objects** (add, commit, branch and delete):
  - Upload a file or create a text file at a logical URI through `Catalog.put()`.
  - Commit a folder with a message and metadata through `Catalog.commit()`, then show the returned pinned commit URI.
  - Create a branch (`Catalog.branch()`) or merge branches on lakeFS (`Catalog.merge()`).
  - Delete an object at a logical URI through `Catalog.delete()`. Read-only stores such as `github` and `hf` disable delete and state why.

### Permissions area for every catalog element

`provcat` has no persistent ACL or profile store yet. The detail view for every catalog element (store, scheme, entry, stage or object URI) includes a **Permissions** tab with three panels:

1. **Effective permissions (live from broker).** A table lists the five roles across `read`, `write`, `delete`, `commit`, `branch` and `admin`, evaluated by `PermissionBroker.effective_permissions()`. Under `AllowAllBroker`, every supported action shows `Granted (policy: allow_all)`, and read-only driver actions show `Unavailable (read-only store)`.
2. **Active scope and boundary metadata.** This panel lists tenant ownership from `provcat.config.View`, active hooks (for example, `provcat.logical_only` or `provcat.log`) and the store boundary (a bucket prefix or lakeFS repository).
3. **Policy rules (placeholder for future broker).** An empty-state panel displays "No explicit element ACL rules configured; broker uses default policy (`allow_all`)". It reserves space for future profile and ACL editors.

### Reverse lineage from catalog to runs

The detail view for every object or logical URI includes a **Used by runs** tab backed by `SqliteStore.runs_reading(uri)`. It answers "which runs read this report, and which pinned version did each see?", and clicking any run opens its Evidence view directly.

## Runs, jobs and experiments UI (provrun)

The Runs & Experiments area covers every workflow from [the provrun tour](../docs/provrun-tour.md) and [the provrun tutorial](../docs/provrun-tutorial.md). It organizes work by application, project and experiment scope and runs jobs through an out-of-process job queue.

### Projects, experiments, apps and profiles

Users navigate work through one clear hierarchy that separates **projects** (research, evaluation and engineering workspaces) from **apps** (user-facing API-driven instantiations):

```text
Org  -->  Project (project://org/domain/env/project)
            |-- Experiments (experiment://org/domain/env/project/exp_name)  -->  CLI / UI Jobs & Runs
            |-- Scoped Assets (prompt://, skill://, answer://)
            +-- Apps (provcat config apps: app://org/domain/env/project/app_name)
                  |-- Associated Experiments (default_experiment, canary_experiments, experiments)
                  +-- Bound Profile (profile://org/domain/env/name?at=commit:...)  -->  Entry UI / API Requests  -->  Runs
```

- **Cataloged projects and apps (`projects:` and `apps:` in YAML / `etcd`).** Register 4-segment projects at `project://org/domain/env/project` in provcat's `projects` configuration section (`kind`, `description`, `owner`, optional `default_experiment`, `canary_experiments`, `experiments`, `agents`, `entrypoint` and `supports_online`). Register 5-segment user-facing apps at `app://org/domain/env/project/app_name` in provcat's `apps` configuration section (`name`, `description`, `owner`, `profile_uri`, `profile_pin`, `surfaces`, `entrypoints`, `status`, `default_experiment`, `canary_experiments`, `experiments`), tenant-isolated on `org` and owned by `project://org/domain/env/project`. Both stay in YAML or `etcd` rather than in a data store or SQLite table.
- **Database schema (`provevi` Schema v7).** Schema v6 renamed `app_uri` and `app_sha256` on `provevi_runs`, `provevi_experiments` and `provevi_experiment_versions` to `project_uri` and `project_sha256`, and introduced `provevi_runs.app_uri` and `provevi_runs.profile_pin`. Schema v7 drops the removed `provevi_apps` SQLite table so `apps:` lives exclusively in `provcat` config (`YAML` / `etcd`) with no duplicate registry table. `provevi_runs.app_uri` stays on runs so `runs_of_app(uri)` continues querying run history.
- **CLI-driven workflows versus API-driven apps (inversion of control).** Researchers and engineers run sweeps, single runs and judges directly from the CLI (`provr`, `prove`, `provc`) or through `provui` worker jobs, where every run resolves to an experiment owned by a project (explicit `experiment`, `app.default_experiment`, `project.default_experiment` or the default experiment). User-facing **apps** invert control. An external web server or entry UI receives end-user requests and calls MahaCata's HTTP API entrypoints, sharing the same executors available on the CLI. Profiles feed into apps through those entry UIs so the entry UI, broker, `provcat` hooks and runtime share one resolved contract. No live user-facing apps exist yet. Config-backed `apps:` and `/api/v1/projects/apps` establish the registry and API contract ahead of future app runtimes.
- **Built-in tutorials and tours as cataloged projects and typed experiments.** Tutorials and tours do not have their own top-level section in the UI. Each walkthrough is registered as a project in `projects:` (`project://<org>/tours/<env>/<tour_id>`), with `default_experiment` pointing to a project-linked experiment that has `type: tutorial` or `type: tour`. The UI reads tutorial and tour views from the evidence database (`SqliteStore.experiments(exp_type=...)` and `GET /api/v1/experiments?type=tutorial`), not from a static stub list, so every entry links to real runs and experiments. `POST /api/v1/projects/tours` writes MahaCata's seven allowlisted walkthroughs into `projects:`, using `kind: agent` for agent walkthroughs and `kind: workflow` for pure catalog walkthroughs. Each record stores its repository script in `entrypoint` and records whether it accepts `--online` in `supports_online`.
- **Reproducible demo bootstrap (`provu seed-demo`).** Demo and test environments populate the catalog and SQLite evidence store from scratch instead of loading static stub rows. `provu seed-demo` connects to a versioned store (such as a local `moto_server` S3 endpoint or lakeFS) and writes a new `provcat.yaml` with `data://`, `experiment://`, `profile://` and `run://` schemes plus config-backed `projects:` and `apps:`. It commits real datasets, sample base and child profiles and `experiment.yaml` manifests (`project:` plus `type:` for baseline, canary, offline eval, `tutorial` and `tour` experiments). It then executes real `provrun` runs, records them in a fresh `evidence.db` and verifies every run with `verify_run()`.
- **Experiment scope and comparability.** Every 5-segment experiment (`experiment://org/domain/env/project/exp_name`) belongs to its 4-segment project (`project://org/domain/env/project`), and carries an optional freeform `type:` tag for compatibility. Runs are comparable within an experiment or across experiments that share the same `project` (such as `default_experiment` vs. `canary_experiments`) or the same `type`.
- **Experiment management** (list, write and compare):
  - List project-owned experiments (`SqliteStore.experiments(project=..., exp_type=...)`) with version count, run count and latest pin.
  - Create or update an experiment (`kind`, `description`, `inputs`, `metrics`, owning `project` and optional `type`) through `provevi.experiments.write_experiment()`. The call commits a new version through `provcat` and returns its pin and SHA-256.
  - Inspect version history (`SqliteStore.experiment(uri)` + `read_experiment()` at each pin), diff two versions side by side, and compare runs across compatible experiments (`SqliteStore.comparable_experiments()`).
- **Agent registry.** List agent classes (`SqliteStore.agents()`) and versions (`spec_sha256` from `SqliteStore.agent(name)`) to show which runs share the same backend, model, instructions, tools and limits.

### Single-store execution queue (`provrun` `ExecutionStore` and `Orchestrator`)

Agent runs, sweeps, judge passes, MLflow copies, and tours do not run inside the FastAPI web process. Running in-process would block the web server and share process-global state across concurrent requests.

`provui` keeps no separate `jobs.db` database and no `JobStore`. Because core APIs and CLIs are sacrosanct and `provui` is a thin web add-on, every web-launched and CLI-launched execution lives in `provrun`'s single `executions.db` (`ExecutionStore`) and runs through `provrun`'s `Orchestrator`:

- **Single `provrun_executions` table.** Stored in sibling WAL-mode SQLite `executions.db` (configured via `PROVEVI_EXECUTIONS_DB` or auto-derived next to `evidence.db`), each row uses one ID format (`exec-<YYYYMMDDTHHMMSSZ>-<hex8>`), one kind enum (`single_run`, `dag_sweep`, `judge_pass`, `mlflow_copy`, `tour`), and one status enum (`queued`, `running`, `completed`, `failed`, `cancelled`).
- **Atomic queue dispatch and concurrency cap.** Submitting a run creates a `queued` row in `executions.db`. `LocalProcessOrchestrator` (bounded by `PROVUI_MAX_CONCURRENT_JOBS`) atomically claims the oldest `queued` row inside SQLite `BEGIN IMMEDIATE` and spawns one isolated worker subprocess with a clean environment allowlist, telemetry policy, and log file.
- **Crash recovery.** At startup and on demand (`POST /api/v1/executions/reconcile`), `Orchestrator.reconcile()` checks recorded process identities (`pid` plus start ticks) for `running` and stale `queued` rows, atomically transitions dead executions to `failed`, and appends a failure event only when that atomic transition succeeds.
- **Cancellation.** `DELETE /api/v1/executions/{execution_id}` (and `DELETE /api/v1/runs/{run_id}`) calls `Orchestrator.cancel()`, which atomically cancels queued rows or sends `SIGTERM` then `SIGKILL` to active worker process groups. Cancelling from `provr executions cancel` or the web UI updates the exact same row.
- **Execution kinds.** Single runs (`single_run`), multi-run DAG sweeps (`dag_sweep`), judge passes (`judge_pass`), verified MLflow copies (`mlflow_copy`), and allowlisted repository walkthroughs (`tour`) all run through the same `Orchestrator` and `ExecutionStore`.

### Create and start runs

The UI supports three ways to start a run, all backed by `POST /api/v1/runs` (which enqueues a job) with `@require("run.create", ...)`:

1. **Guided form (default for `user` and `researcher`):**
   - Select org, application/project, environment, optional experiment URI and optional parent run ID.
   - Pick an existing agent template or configure backend (`litellm` or `pydantic-ai`), model, instructions, prompt, tools (`grep_file`, `add_note`), settings, request limits and a streaming toggle (`stream: true`).
   - Pick inputs from the Catalog browser (logical URI or pinned historical URI).
   - Optional telemetry narrowing (cannot widen the server's `TelemetryPolicy`, enforced by `TelemetryPolicy.narrow()`).
2. **YAML editor (for `researcher` and `systems`):**
   - Edit or upload a standard `RunFile` YAML directly. The server validates it with `RunFile.load()` or a new `RunFile.from_dict()` helper, so in-memory YAML rejects secret-like keys in `agent.settings` without a temp file.
   - Show a pre-flight summary before the job starts. It lists the broker grants to check, the active telemetry policy SHA-256 and the destinations that will receive spans or MLflow copies.
3. **One-click reproduce / re-run (from any past run):**
   - The button pre-fills the run form with the past run's agent spec and its exact `snapshot_materialized` pinned input URIs (Step 7 of [the provrun tour](../docs/provrun-tour.md)). Users can also link `--parent-run` to the original run.

### Executions, live runs and completed runs

- **Executions queue view (`/api/v1/executions`).** Lists queued, running, completed, failed, and cancelled executions from both `provr` CLI and the web UI with `execution_id`, `kind`, `orchestrator_name`, `topology`, `requested_by`, start/end times, exit code, redacted log tail, and **Cancel** / **Reconcile** actions.
- **Run list.** Filter by org, application/project, environment, experiment, experiment version, agent class, execution ID, status (`queued`, `running`, `completed`, `failed`, `cancelled`), actor, and verification status.
- **Live run view** (unified SSE):
  - `GET /api/v1/executions/{execution_id}/events` and `GET /api/v1/runs/{run_id}/events` share one confined, path-redacted SSE streamer with `Last-Event-ID` reconnect support.
  - While an execution (web or CLI) is active, the streamer tails its `ExecutionHandle.event_log_path` through the visibility filter (`names`, `usage`, or `bodies`).
  - Once the run seals in `evidence.db`, viewers receive verified events from `provevi.live.replay()` through the same SSE schema.

## Evidence UI (provevi)

The Evidence area shows the full cryptographic record of every run from [the provevi tour](../docs/provevi-tour.md) and [the provrun tour](../docs/provrun-tour.md). It uses the same org, application, project and experiment filters.

### Run evidence workspace

Select any run to open its evidence view, which has seven tabs:

1. **Overview and verification:**
   - Run metadata (`run_id`, status, start/end time, actor, org, domain, env, agent class and `spec_sha256`, experiment URI and pin, parent run and child runs tree).
   - **Verify** button (`POST /api/v1/evidence/runs/{run_id}/verify`) calling `provevi.checks.verify_run()` against the run folder, evidence store, committed bundle and pinned experiment.
   - Optional external `--bundle` URI input and `--require-bundle` toggle for zero-trust audit verification (Step 8 of [the provrun tour](../docs/provrun-tour.md)).
   - Displays exact problem lines if tampering is found (for example, `output response.txt was changed` or `in the store: line 3: the chain is broken`).
2. **Event timeline and payloads:**
   - Ordered table of all events (`seq`, timestamp, `type`, `component`, `confidence`, `refs`, `prev` hash link, summary `data`).
   - Expand any event to view its full JSON `data`. When the viewer's visibility level is `bodies`, the panel also fetches the event's SHA-256 `payload` (rendered prompt, model request and response, tool arguments and results, `trace_imported` history).
3. **Span waterfall:**
   - Tree and Gantt timeline built from `trace_id`, `span_id` and `parent_span_id`. It uses `started_at` and `time` on provrun step events and nanosecond `start_time` and `end_time` on approved `span_recorded` library spans.
   - Highlights duration, token counts (`input_tokens`, `output_tokens`, `first_token_ms`) and tool calls (`grep_file`, `add_note`, `write_file`).
4. **Access log:**
   - Lists every `access_requested`, `access_granted` and `access_denied` event from the run's `events()` log. `SqliteStore.access(run_id)` supplies indexed grant and refusal rows (`seq`, `time`, `decision`, `uri`, `mode` and `reason`). Full event records supply `grant_id` and `policy` alongside the mode (`mounted_snapshot`, `pinned_read`), URI and exact reason.
   - Failed runs stopped at `access_denied` remain inspectable and verifiable here.
5. **Inputs and outputs:**
   - **Inputs.** Staged entries from `SqliteStore.inputs(run_id)` with logical URI, physical URI, pinned URI, SHA-256, `/input/...` path and post-run `input_verified` badge. Each URI links back to the Catalog UI and to "other runs reading this URI".
   - **Outputs.** Artifacts from `output_artifact_created` with path, byte size, SHA-256, content preview, download link and committed bundle URI/pin.
6. **Telemetry governance:**
   - Active `TelemetryPolicy` SHA-256 and source, recorded sanitized env variables, overridden variables (`LITELLM_MODE`), redirect variables (`HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`), approved destinations (`otlp`, `logfire`, `mlflow`, `live`) and every `telemetry_blocked` or `telemetry_problem` event.
   - **Copy to MLflow** action (`POST /api/v1/evidence/runs/{run_id}/mlflow`) when a policy approves an MLflow destination, plus deep link to the MLflow trace ID if copied.
7. **Policy-filtered replay:**
   - Preview the run through `provevi.live.replay(store, run_id, level)` at `names`, `usage` or `bodies`, up to the viewer's allowed ceiling. Compliance and systems engineers can verify what a restricted viewer sees.

## API contract summary

All routes under `/api/v1` require authentication (HTTP 401) and pass through `@require(...)` (HTTP 403 on broker deny).

| Method and path | Action name | Purpose |
|---|---|---|
| `POST /auth/login`, `POST /auth/logout`, `GET /auth/me` | public / authenticated | Sign in, sign out and fetch current `Principal`, roles and active view. |
| `GET /api/v1/catalog/config` | `catalog.read` | List stores, schemes, entries, stages and tenant view metadata. |
| `GET /api/v1/catalog/items` | `catalog.read` | Discover stored data objects and folders across configured schemes, entries and stages. |
| `GET /api/v1/catalog/resolve` | `catalog.resolve` | Resolve logical URI to physical URI, `via` trace and optional pin. |
| `GET /api/v1/catalog/ls`, `GET /api/v1/catalog/stat`, `GET /api/v1/catalog/cat` | `catalog.read` | Browse folders, inspect metadata and preview object bytes. |
| `GET /api/v1/catalog/permissions` | `catalog.read` | Return live broker effective permissions, hooks and scope for a URI or element. |
| `POST /api/v1/catalog/elements`, `DELETE /api/v1/catalog/elements` | `catalog.write` / `catalog.delete` | Add or delete config entries/stages/schemes or upload/delete store objects. |
| `POST /api/v1/catalog/commit`, `POST /api/v1/catalog/branch`, `POST /api/v1/catalog/merge` | `catalog.write` | Commit folders, create branches and merge on lakeFS. |
| `GET /api/v1/projects`, `POST /api/v1/projects`, `DELETE /api/v1/projects`, `GET /api/v1/projects/show`, `POST /api/v1/projects/tours`, `GET /api/v1/projects/apps`, `POST /api/v1/projects/apps` | `catalog.read` / `catalog.write` / `catalog.delete` | Manage cataloged projects (`project://`) and 5-segment user-facing apps (`app://`) in provcat config (`projects:` and `apps:` in YAML or etcd). |
| `GET /api/v1/experiments`, `GET /api/v1/experiments/show`, `GET /api/v1/experiments/compare` | `run.read` | List experiments (filterable by `project` and `type`, plus distinct stored `types`), inspect versions, runs and comparable experiments, and compare runs across compatible experiments (`runs_of_experiments`). |
| `GET /api/v1/runs`, `GET /api/v1/runs/{run_id}` | `run.read` / `evidence.read` | List runs from SQLite and inspect one run's summary, events, inputs and access decisions (verification uses the single canonical `POST /api/v1/evidence/runs/{run_id}/verify` route). |
| `GET /api/v1/agents`, `GET /api/v1/agents/{name}` | `run.read` | List agent classes and spec versions (`spec_sha256`). |
| `GET /api/v1/executions`, `GET /api/v1/executions/{execution_id}`, `GET /api/v1/executions/{execution_id}/events`, `DELETE /api/v1/executions/{execution_id}`, `POST /api/v1/executions/reconcile` | `run.read` / `evidence.read` / `run.cancel` | Single unified execution API over `provrun`'s `ExecutionStore` and `Orchestrator` for both CLI and web runs (replacing `/api/v1/jobs*`). |
| `POST /api/v1/runs`, `DELETE /api/v1/runs/{run_id}` | `run.create` / `run.cancel` | Submit a new `single_run` execution to `Orchestrator` (returning `execution_id`) and cancel an active run. |
| `GET /api/v1/runs/{run_id}/events` | `evidence.read` | Stream live SSE events (with `Last-Event-ID`) or replay a sealed run. |
| `GET /api/v1/evidence/runs/{run_id}` | `evidence.read` | Fetch run summary, events, spans, access log, inputs, outputs and telemetry. |
| `GET /api/v1/evidence/runs/{run_id}/payloads/{sha256}` | `evidence.bodies` | Fetch one content-addressed payload (subject to visibility level). |
| `POST /api/v1/evidence/runs/{run_id}/verify` | `evidence.verify` | Run `verify_run()` with optional external `bundle` and `require_bundle`. |
| `POST /api/v1/evidence/runs/{run_id}/mlflow` | `evidence.export` | Trigger verified `copy_run()` to an approved MLflow destination. |
| `GET /api/v1/evidence/lineage` | `evidence.read` | Reverse lookup of runs reading a logical or pinned URI (`runs_reading`). |
| `GET /api/v1/evals/summary`, `GET /api/v1/evals/leaderboard` | `run.read` | Cross-run evaluation metrics, composite scores, USD cost, token totals, cache savings, latency percentiles, Cohen's kappa and confusion matrices. |
| `GET /api/v1/evals/assessments`, `POST /api/v1/evals/assessments`, `DELETE /api/v1/evals/assessments/{id}` | `evidence.read` / `eval.write` | Read, record and delete human or judge assessments on runs and spans in `provevi_assessments`. |
| `GET /api/v1/evals/pairwise`, `POST /api/v1/evals/pairwise`, `GET /api/v1/evals/elo` | `evidence.read` / `eval.write` | Blind A/B pairwise comparison queue, vote recording and Elo ratings. |
| `POST /api/v1/evals/sweeps`, `POST /api/v1/evals/judges`, `POST /api/v1/evals/mlflow-batch` | `run.create` / `eval.write` / `evidence.export` | Enqueue out-of-process `kind=sweep`, `kind=judge` and `kind=mlflow_copy` worker jobs. |
| `GET /api/v1/tours`, `GET /api/v1/tours/{tour_id}`, `POST /api/v1/tours/{tour_id}/run` | `tour.read` / `tour.run` | List allowlisted tutorials and tours, inspect one script and enqueue an out-of-process `kind=tour` job (Phase 3). |
| `GET /api/v1/dashboard/{role}` | `dashboard.read` | Role-scoped summary metrics and recent activity for each stakeholder view. |

## Operational constraints and safety

Because of how `provrun` and `provevi` behave at runtime, the server follows four rules:

1. **Bounded job concurrency and memory hygiene.** The server caps active worker subprocesses (`PROVUI_MAX_CONCURRENT_JOBS`), caps payload preview sizes and streams finished runs from `provevi.live.replay()` rather than retaining run state in server RAM.
2. **Process isolation for every run from Phase 3.** `provrun` mutates process-global telemetry hooks and environment variables during a run (`docs/provrun.md`). Every UI-initiated run executes in its own worker subprocess managed by the job queue so the FastAPI web process stays responsive and isolated.
3. **No path traversal or arbitrary file access.** Every run lookup uses `provevi.runs.find_run(..., ids_only=True)` (which rejects symlinks and path traversal). Physical `file://` URIs remain restricted to `dev` unless broker policy allows them.
4. **No secret leakage in UI or logs.** API responses reuse `provevi.telemetry` sanitization rules so credentials in environment variables, headers or tracking URIs never reach the browser. `AgentSpec` continues to reject secret-like keys in `settings`.

## Required small additions to existing packages

Three small additions to existing packages, built before or alongside `packages/provui`, avoid duplicating logic in the UI:

- **`provcat`.** Add the `projects` configuration section in YAML and etcd config (shared, per-tenant and admin views), shared `provcat.discover` manifest discovery, opt-in atomic `YamlConfig.save()` (using `config.check()`) and a public `Catalog.log(uri)` helper to list store commits.
- **`provrun`.** Add `RunFile.from_dict()`, `build_rerun_spec()`, and optional `project: str | None = None` plus 5-segment `app: str | None = None` on `RunFile`, `run_agent` and `provr run` (inheriting `default_experiment` from catalog config). Reuse the existing `StubBroker` for run-time grants, and add a worker-friendly live event stream option for subprocess runs. Record offline `cost_usd`, `saved_cache_cost_usd`, `cached_tokens` and `reasoning_tokens` in `model_called` events, support optional `output_schema` on `AgentSpec`, and add `provrun.sweep` plus `provr sweep` for cartesian sweeps and `depends_on` question DAGs with idempotent gap-fill.
- **`provevi`.** Add config-backed `ProjectManifest` and `projects` helpers (`list_projects`, `read_project`, `write_project`, `delete_project`), plus 5-segment user-facing `provevi_apps` registry helpers. Add optional `project` and `type` compatibility tags on `Experiment` with `experiments_compatible()`, saved-filter helpers (`list_saved_filters`, `save_filter_preset`, `delete_saved_filter`), `app_uri` and `parent_run` on `SqliteStore.run()`, and `runs_of_app()`, `runs_of_experiments()`, `comparable_experiments()`, `child_runs(run_id)` and `outputs(run_id)` queries. Also add `grant_id` and `policy` to `SqliteStore.access(run_id)`, filter and pagination arguments to `SqliteStore.list_runs()`, `build_span_waterfall()`, `SCHEMA_VERSION = 4` write and query APIs for `provevi_assessments` and `provevi_pairwise` (with `elo_ratings_from_votes()` and `summarize_eval_runs()`), `store.summary(...)` aggregates, and cost/cache span attributes in `provevi.mlflow_copy`.

## Delivery phases

1. **Phase 1: Core server, auth, broker and route guard.** Create `packages/provui` with the FastAPI backend and the React, TypeScript, Vite and Tailwind frontend scaffold. Implement `AuthProvider`, `PasswordFileAuthProvider`, `PermissionBroker`, `AllowAllBroker` and the `@require(...)` decorator with its startup coverage check. Add session and login routes, allowlisted tutorials and tours catalog routes, and full pytest tests.
2. **Phase 2: Catalog UI, config-backed `apps:` and Permissions panel.** Add `provcat` `apps:` config support and API routes, writable config support, store browser, URI resolution trace, add/delete/commit/branch workflows, reverse lineage links and the Permissions panel.
3. **Phase 3: Out-of-process job queue, runs, experiments, tutorials, tours and live SSE.** Add the persistent `jobs` table and the subprocess worker supervisor with `reconcile_jobs()` and cancellation. Support `kind=tour` execution for all repository tutorials and tours, with live streamed output and an optional `--online` flag. Add application, project and experiment scopes, plus experiment authoring and diff. Add guided and YAML run launchers, one-click re-run on pinned inputs, and SSE streams with `Last-Event-ID`.
4. **Phase 4: Evidence and verification UI.** Add the seven-tab Evidence workspace with verification (tamper diagnostics and external bundle check), event timeline, payload viewer and span waterfall. Also include the access log, inputs and outputs, telemetry governance, MLflow copy and filtered replay.
5. **Phase 5: Evaluation workbench, offline cost accounting, projects, apps, profiles and editors.** Detailed in [the evaluation workbench specification](eval-workbench-spec.md) and [the catalog of everything specification](catalog-of-everything-spec.md).
   - **Phase 5A (done).** `provevi` Schema v4 assessments, pairwise Elo, summary rollups and MLflow cost attributes. Also `provrun` offline cost accounting, `output_schema`, `provrun.sweep` and `provr sweep`.
   - **Phase 5B (done).** `provr judge` and `prove` eval CLIs, `provui.worker` (`sweep`, `judge`, `mlflow_copy`), guarded `/api/v1/evals/*` routes, multi-backend synthetic workbench demo seed and initial four-tab React UI.
   - **Phase 5C-1 (done).** Delivered `provcat.fs` folder operations and commits, `RunExecutor` DAG runs (Schema v5 `run_kind="dag"`), `CodeJudge` and `RubricJudge`, catalog registries (`model://` through `answer://`) and catalog-first `run://` bundle reading. Added server-side Web URL `PermissionBroker` gating, universal `pushState` deep URLs across every sub-tab, the Run Detail Stepper and trace viewers.
   - **Phase 5C-2 (done).** Renamed `app` to `project` across specs, `provcat` config (`projects:`), `provevi` Schema v6 (`project_uri`, `project_sha256`), `provrun` (`--project`) and `provui` (`/projects/...`). Added the separate `provevi_apps` table (linked to `project_uri`) and `profile://` inheritable contract modeling, and made `/data` catalog-URI-first. Delivered the dual-mode Config and YAML editor with live `lint_sweep_spec()` and commit-on-save, commit-on-save editors for scoped `Prompts`, `Skills` and `Answers` (plus Save Reference from Run), catalog-backed `Saved Filters`, extended judges (`ReferenceJudge`, `AgenticJudge`, `EloJudge`) and Judge version progression.
   - **Phase 5C-3 (done; detailed in [the Phase 5C-3 registry views specification](phase5c3-registry-views-spec.md)).** Added dedicated registry views and commit-on-save editors for **Models** (`/models/...`), **Agents** (`/agents/...` dependency graph and `/agents/observed/...` `spec_sha256` diff), **Profiles** (`/profiles/...` multi-hop inheritance diff and preview) and **Apps** (`/apps/...` `provevi_apps` registry with pin-drift detection). Split Evaluation Config into `/config/experiment` and `/config/sweep` with `SweepSetup.agent` support and registry pickers, and closed the remaining `nynpsmws` evaluation polish items.
6. **Phase 6: Stakeholder role panes (Single Pane of Glass).** Build five role-aware panes over the same entity graph. **Executive Portfolio Glass** (`executive`) rolls up inventory, value, cost trends, eval quality, verification rates and open decisions at `usage` visibility. **Product and User Glass** (`user`) shows ready-to-run projects and apps, guided launchers, cited answers and approval queues. **Researcher and Experimenter Glass** (`researcher`) highlights active experiments, diffs, sweeps, profile overrides and traces. **Systems and Production Operations Glass** (`systems`) monitors stores, caches, worker queues, live releases, latency or drift alerts and rollback handles. **Compliance and Governance Glass** (`compliance`) tracks verification health, tamper alerts, access denials, data classification, profile loosening approvals and reverse lineage.
7. **Phase 7: Enterprise auth, profile-backed policy broker, cloud adapters and API-driven apps runtime.** Implement `EntraAuthProvider` with OIDC/PKCE and group-to-role mapping. Replace `AllowAllBroker` and local `hooks.yaml` with a profile- and ACL-backed `PermissionBroker` across Web URLs, APIs, `provrun` and `provcat` gate hooks. Add AWS Bedrock, Azure AI Foundry and GCP Vertex adapters behind `model://`. Enable live API-driven user-facing **Apps** and **Entry UIs**, where external web servers call MahaCata API entrypoints under pinned `profile://` contracts.

## Decisions locked in

1. **Frontend stack.** React, TypeScript, Vite and Tailwind CSS inside `packages/provui/frontend`, with URL-driven navigation.
2. **Run execution.** Out-of-process worker subprocesses behind a persistent job queue from Phase 3.
3. **Applications in catalog config.** Store `app://` records in provcat's `apps:` configuration (YAML or etcd) rather than as `app.yaml` files inside data stores, so applications sit cleanly above experiments, jobs and runs.
4. **Internal placement.** Keep this specification and monorepo notes in `internal_docs/`, outside the public smalldocs site.
