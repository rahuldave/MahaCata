---
title: Phase 5C-3 dedicated catalog registry views and config split specification
---

This specification defines Phase 5C-3 of `provui`, `provrun` and `provevi`. It adds four dedicated catalog registry views (**Models** `/models`, **Agents** `/agents`, **Profiles** `/profiles` and **Apps** `/apps`). It also splits the monolithic Evaluation Config tab into focused Experiment and `provrun` Sweep sub-views with `agent://` and `model://` registry pickers, and closes the remaining Phase 5C-2 evaluation polish items (`nynpsmws`).

It builds on [the unified web UI specification](ui-spec.md), [the catalog of everything specification](catalog-of-everything-spec.md) and [the evaluation workbench specification](eval-workbench-spec.md).

## Limits of `DataView` and a single config tab

Through Phase 5C-2, `provui` stores and resolves `model://`, `agent://` and `profile://` YAML manifests in `provcat`, tracks observed agent spec versions (`spec_sha256`) in SQLite and stores user-facing app records in `provevi_apps`. Opening `/models`, `/agents` or `/profiles` still falls back to the generic `DataView` file browser, bare `/apps` still opens the Projects list and `/evaluations/.../config` still bundles `experiment.yaml` and `sweep.yaml` into one tab with inline-only setup fields.

Those limits create five gaps in daily work:

1. Users cannot compare LLM serving endpoints, offline prices, allowed environments and data classification limits across registered `model://` entries, or edit `model.yaml` metadata from a dedicated UI.
2. Users cannot inspect an `agent://` dependency graph (`model://`, `prompt://` and `skill://` pins), edit `agent.yaml` or diff two observed `spec_sha256` versions side by side.
3. Users cannot audit `profile://` inheritance chains, see which fields were inherited or overridden, preview edits against a parent profile or spot loosened safety controls before committing.
4. Users cannot browse all user-facing `provevi_apps` records across projects in one `/apps` collection, inspect surfaces and entrypoints or check profile pin drift, while jumping straight from a project to its apps.
5. Sweep setups in `provrun.sweep` cannot yet reference registered `agent://` manifests directly, forcing researchers to copy model, prompt, skill and tool settings inline into each `sweep.yaml` inside one combined Config view.

## Terms

| Term | Meaning |
|---|---|
| catalog registry view | A dedicated `provui` page for one logical noun (`model://`, `agent://`, `profile://` or `provevi_apps`) that renders structured fields, relationships, commit history, reverse lineage and a commit-on-save metadata editor. |
| model manifest | A versioned `model.yaml` file stored under `model://org/domain/env/provider/name` and validated by `provrun.models`. |
| agent manifest | A versioned `agent.yaml` file stored under `agent://org/domain/env/name` that pins a model, system prompt, skills, tools, output schema and limits. |
| observed agent class | An agent name recorded in `provevi_agent_versions` from real runs, grouped by immutable `spec_sha256` digests. |
| profile resolution report | The output of `provevi.profiles`, containing the raw child document, the ancestor chain, the merged document, per-field origins (`inherited`, `overridden`, `added`) and control-loosening warnings. |
| pin drift | A condition where a user-facing app's `profile_pin` commit differs from the newest commit on its logical `profile_uri`. |

## Navigation and URL contract

Every registry index, detail page, sub-tab, version pin and diff view uses a shareable `pushState` URL guarded by `provui.web_guard.guard_web_request()`.

### Left navigation layout and `SectionId`

`SectionId` in `packages/provui/frontend/src/types.ts` expands with `"models"`, `"agents"`, `"profiles"` and `"apps"`, while `/prompts`, `/skills` and `/answers` stay under `"data"`. The left sidebar keeps workspace navigation at the top and groups the three catalog registries under a **Registries** heading below it:

- Primary workspace items: Dashboard (`/`), Projects (`/projects`), Apps (`/apps`), Experiments (`/experiments`), Evaluations (`/evaluations`), Data (`/data`), Audit & Runs (`/audit`) and Systems (`/systems`).
- Grouped **Registries** items: Models (`/models`), Agents (`/agents`) and Profiles (`/profiles`).

### Canonical web URLs and PermissionBroker mappings

`urlState.ts` and `web_guard.py` share one path-parsing rule set (single percent-decode, dot-segment resolution and selector stripping before broker checks).

| Web URL pattern | Required action | Canonical broker resource | View rendered |
|---|---|---|---|
| `/models` (optional `?provider=&env=&q=`) | `catalog.read` | `*` | Models registry index |
| `/models/{org}/{domain}/{env}/{provider}/{name}` (optional `?at=&tab=overview\|yaml\|runs\|permissions`) | `catalog.read` | `model://{org}/{domain}/{env}/{provider}/{name}` | Model detail and editor view |
| `/agents` (optional `?tab=catalog\|observed&q=`) | `catalog.read` (for `catalog` or omitted) or `run.read` (for `observed`) | `*` | Agents registry index |
| `/agents/{org}/{domain}/{env}/{name}` (optional `?at=&tab=overview\|graph\|yaml\|runs\|permissions`) | `catalog.read` | `agent://{org}/{domain}/{env}/{name}` | Catalog agent detail and editor view |
| `/agents/observed/{name...}` (optional `?left=&right=`) | `run.read` | `agent://{name}` | Observed `spec_sha256` history and side-by-side diff |
| `/profiles` (optional `?status=&level=&q=`) | `catalog.read` | `*` | Profiles registry index |
| `/profiles/{org}/{domain}/{env}/{name}` (optional `?at=&tab=overview\|inheritance\|yaml\|bindings\|permissions`) | `catalog.read` | `profile://{org}/{domain}/{env}/{name}` | Profile detail, inheritance and editor view |
| `/apps` (optional `?project=&status=&surface=&q=`) | `catalog.read` | `*` | User-facing Apps registry index (`provevi_apps`) |
| `/apps/{org}/{domain}/{env}/{project}/{app_name}` (optional `/{tab}` where `tab` is `overview\|profile\|runs\|permissions`) | `catalog.read` (plus `run.read` when `tab` is `runs`) | `project://{org}/{domain}/{env}/{project}` and `app://{org}/{domain}/{env}/{project}/{app_name}` | User-facing App detail and editor view |
| `/evaluations/{org}/{domain}/{env}/{project}/{name}/config` (and `/config/experiment` or `/config/sweep`) | `catalog.read` | `experiment://{org}/{domain}/{env}/{project}/{name}` | Split Experiment and `provrun` Sweep config sub-views |

Routing and disambiguation rules:

1. **Dedicated `/apps` namespace with project links.** Every user-facing app belongs to a project (`provevi_apps.project_uri`), and no legacy 4-segment `/apps/{org}/{domain}/{env}/{name}` project routing is required. Bare `/apps` opens the `provevi_apps` registry index (`catalog.read` on `*`). Clicking an app inside `/projects/{org}/{domain}/{env}/{name}/apps` navigates straight to `/apps/{org}/{domain}/{env}/{project}/{app_name}`, and the app detail header links back to its owning `/projects/...` page. `SqliteStore.upsert_app()` and `POST /api/v1/projects/apps` require 5-segment `app_uri` values (`app://org/domain/env/project/app_name`) and reject reserved tab names (`overview`, `apps`, `runs`, `profile`, `prompts`, `skills`, `answers`, `permissions`) as `app_name`.
2. **Seven-segment app sub-tabs.** On `/apps/{org}/{domain}/{env}/{project}/{app_name}/{tab}`, `urlState.ts` sets `section = "apps"` and validates `tab` against `overview`, `profile`, `runs` and `permissions` (defaulting unknown tabs to `overview`). When `tab` is `runs`, `web_guard.py` checks both `catalog.read` and `run.read` on `project://...` and `app://...`.
3. **Reserved `observed` segment under `/agents`.** `agent://` registration (`write_agent` and `POST /api/v1/agents/manifests`) rejects `org == "observed"` so `/agents/observed/{name...}` never collides with `/agents/{org}/{domain}/{env}/{name}`. `resolve_web_route_requirements()` checks `q.get("tab")` on bare `/agents` so `?tab=observed` requires `run.read` while `catalog` requires `catalog.read`.
4. **Trailing manifest filenames in URLs.** `web_guard.py` preserves full path segments on `/models/...`, `/agents/...` and `/profiles/...` rather than truncating at `segs[1:6]` or `segs[1:5]`. It strips trailing `/model.yaml`, `/agent.yaml` or `/profile.yaml` when computing the logical folder resource so folder and file bookmarks normalize to the same broker resource and UI page.
5. **Split `/evaluations/.../config` sub-routes.** `/evaluations/.../config/experiment` opens the Experiment metadata (`experiment.yaml`) editor, and `/evaluations/.../config/sweep` opens the `provrun` Sweep and Question DAG (`sweep.yaml`) editor. Bare `/evaluations/.../config` defaults to the `experiment` sub-view and displays a clear sub-tab switcher between **Experiment** and **Sweep (`provrun`)**, plus direct links to **Judges**, **Prompts**, **Skills** and **Answers**.

## Required additions to `provrun` and `provevi`

### `provrun.models` inspection and write helpers

`ModelResolver.resolve_model()` requires an active `env` (raising when `env` is outside `allowed_envs`), and `resolve_agent()` eagerly resolves its `model://` URI. Neither works for cross-environment catalog browsing or authoring. `packages/provrun/src/provrun/models.py` adds four helpers:

1. `parse_model_manifest(raw, *, uri, pinned_uri="")` parses and validates `model.yaml` bytes into a `ModelManifest` without checking an active `env`. It enforces strict write-time types (`provider`, `pinned_model_id`, valid `backend`, `ModelEndpoint` with strict `credential_ref` prefixes `env:`, `vault:`, `role:` and valid `http://` or `https://` `base_url` without userinfo, integer `limits`, finite non-negative `pricing_usd_per_1m` and valid `allowed_envs`).
2. `parse_agent_manifest(raw, *, uri, pinned_uri="")` parses and validates `agent.yaml` bytes into an `AgentManifest` without resolving referenced `model://`, `prompt://` or `skill://` URIs. It permits bare model strings and literal `system_prompt` strings in lenient manifests.
3. `write_model(catalog, uri, doc, *, message="commit model")` rejects `?at=` selectors, segmentless org-only URIs and non-`model.yaml` filenames (case-insensitively), validates with `parse_model_manifest()`, writes `model.yaml` and commits the folder when the backing store supports commits (falling back to plain `put` on unversioned rooted stores).
4. `write_agent(catalog, uri, doc, *, message="commit agent")` follows the same strict folder/file rules, rejects `org == "observed"`, validates with `parse_agent_manifest()`, writes `agent.yaml` and commits when supported.

### `provrun.sweep` `agent://` setup references

`SweepSetup` in `packages/provrun/src/provrun/sweep.py` adds an optional `agent: str | None = None` field accepting a logical `agent://` URI (with optional `?at=commit:...`).

- When `setup.agent` is set, `backend` and `model` become optional on the setup entry. At execution time, `DagRunExecutor` resolves the `agent://` manifest through `ModelResolver.resolve_agent()`, pins it into `run_created` (`agent_uri`, `agent_pinned`), inherits its `model`, `system_prompt` (as default `instructions`), `skills`, `tools`, `output_schema` and `limits`, and applies any explicit per-setup overrides on top.
- `lint_sweep_spec()` validates `setup.agent` syntax (`agent://...`), checks existence when a catalog is supplied, verifies `model://` / `prompt://` / `skill://` references on the manifest and warns when a setup references an unpinned moving branch in compliance-oriented configs.
- `eval_api._extract_sweep_referenced_uris()` collects `setup["agent"]` URIs alongside `experiment`, `project`, `models`, `instructions`, `skills` and question `inputs`, so sweep linting and enqueueing enforce `PermissionBroker` `catalog.read` and store confinement on every referenced `agent://` manifest.

### `provevi.profiles` chain resolution and hardening

`packages/provevi/src/provevi/profiles.py` extends `read_profile()` and hardens validation:

1. `read_profile_chain(catalog, uri, *, on_visit=None)` returns the raw child document, an ordered `chain` tuple (`[root_node, ..., child_node]`, each with `uri`, `pinned_uri`, `sha256` and `doc`) and the merged `ProfileResolution`. Warnings accumulate across every hop in 3+ level inheritance chains (`grandparent -> parent -> child`) instead of dropping intermediate hop warnings.
2. `_split_profile_folder_and_file()` rejects uppercase `.YAML` and `.YML` filenames consistently (`clean_base.lower().endswith((".yaml", ".yml"))`).
3. `read_profile()` keys cycle detection on the normalized folder URI from `_split_profile_folder_and_file()` so alternating folder and `profile.yaml` references fail on the first cycle hop, and rejects non-string, non-null `inheritance.parent` values instead of ignoring them.

### `provevi.sqlite` query helpers and `provevi_apps` validation

`SqliteStore.runs_reading()` queries `provevi_inputs`, which does not store `model://` references (`runner.py` records `model_uri` and `model_pinned` in `run_created` and `model` in `provevi_run_params`). `packages/provevi/src/provevi/sqlite.py` adds four methods and hardens `upsert_app()`:

1. `SqliteStore.upsert_app()` enforces 5-segment `app_uri`, forbids reserved tab names as `app_name` and validates `status` against `("draft", "active", "paused", "retired")`.
2. `SqliteStore.apps(..., profile_uri=None)` adds optional `profile_uri` filtering alongside `project_uri` and `status`.
3. `SqliteStore.runs_of_profile(profile_uri)` returns run IDs whose `profile_pin` equals `profile_uri` or starts with `f"{profile_uri}?at="`.
4. `SqliteStore.runs_of_model(model_uri, *, pinned_model_id=None, org=None, env=None)` and `SqliteStore.model_usage(run_ids)` find runs referencing `model_uri` (from `provevi_run_params` and `run_created` events) as exact matches, plus optional `pinned_model_id` matches scoped strictly to the manifest's `org` and `env` so tenants never mix. `model_usage(run_ids)` sums `cost_usd`, `input_tokens`, `output_tokens` and `cached_tokens` from `model_called` events over only the caller-supplied, broker-approved `run_ids`.

## Backend API contracts

All routes under `/api/v1` enforce authentication (HTTP 401), pass through `@require(...)` with scoped resource extractors (HTTP 403 on deny) and open catalogs with unrooted `file://` stores replaced by `_BlockedFileStore`. On every `show` and `POST` route, URI parsing and `PermissionBroker` checks run before `_assert_safe_store()`, `cat.resolve()` or `cat.stat()` so denied URIs never leak existence through 400 or 404 responses. `_domain_errors()` also scrubs rooted `LocalStore` paths from store error messages.

### Recursive manifest discovery and FastAPI route placement

`_discover_catalog_items()` descends a fixed `len(parts)` depth and misses nested 5-segment `model://org/domain/env/provider/name/model.yaml` paths (and fails on `demo.py`'s `profile` scheme because `target` omits `{org}`). Phase 5C-3 adds a bounded recursive helper `_discover_manifest_folders(cat, loaded_view, scheme, filename)` built on `cat.fs(register=False).find(...)` (respecting scheme `parts`, `tenant` scope and a 500-item cap) for `model.yaml`, `agent.yaml` and `profile.yaml`, and fixes `demo.py`'s `profile` `target` to include `{org}`.

`app.py` mounts `catalog_api_router()` before `jobs_api_router()`, and `jobs_api.py` has a catch-all `@router.get("/agents/{name:path}")`. To prevent route shadowing and align broker resources:

- All catalog manifest routes (`/models*`, `/agents/manifests*`, `/profiles*`, `/projects/apps*`) live in `catalog_api_router()`.
- `GET /api/v1/agents/diff` registers in `jobs_api_router()` before `GET /api/v1/agents/{name:path}`.
- Observed agent routes (`GET /api/v1/agents`, `GET /api/v1/agents/{name:path}`, `GET /api/v1/agents/diff`) standardize their broker resource as `agent://{clean_name}` (stripping any leading `agent://` before prefixing so it never double-prefixes), and filter returned agent rows and run IDs per item via `PermissionBroker`.

### Models API (`/api/v1/models*`)

| Method and path | Action and resource | Purpose |
|---|---|---|
| `GET /api/v1/models` | `catalog.read` (`model://{org}/*` or `model://{tenant}/*`) | Discover `model.yaml` manifests via `_discover_manifest_folders()`, filter per item on both folder and `model.yaml`, parse summaries via `parse_model_manifest()` (`provider`, `pinned_model_id`, `backend`, `endpoint.kind`, `pricing_usd_per_1m`, `allowed_envs`, `data_classification_max`, `valid`, `error`), and compute broker-filtered run counts and USD spend (`runs_of_model` + `model_usage`). |
| `GET /api/v1/models/show?uri=model://...` | `catalog.read` (selectorless folder and `model.yaml`) | Check broker before resolving; load `model.yaml` at optional `?at=`; return parsed manifest, raw YAML, resolved pin, SHA-256, `cat.log(folder_uri)` commits (when `supports_log` is true, else `[]`), store writability, effective permissions and broker-filtered runs (separating `exact_uri` matches from org/env-scoped `pinned_model_id` matches). |
| `POST /api/v1/models` | `catalog.write` (selectorless folder and `model.yaml`) | Accept structured JSON `spec` or raw `yaml` (rejecting `${...}` interpolations and payloads over 512 KiB), authorize folder and `model.yaml`, check confinement and writability, validate via `parse_model_manifest()`, write and commit via `write_model()`, and return `{uri, pinned, sha256, model}`. |

### Agents API (`/api/v1/agents*`)

| Method and path | Action and resource | Purpose |
|---|---|---|
| `GET /api/v1/agents/manifests` | `catalog.read` (`agent://{org}/*` or `agent://{tenant}/*`) | Discover `agent.yaml` manifests, broker-filter per item on both folder and `agent.yaml`, and return parsed summaries (`uri`, `model`, `system_prompt`, `skills_count`, `tools`, `limits`, `valid`, `error`). |
| `GET /api/v1/agents/manifests/show?uri=agent://...` | `catalog.read` (selectorless folder and `agent.yaml`) | Check broker before resolving; load `agent.yaml` at optional `?at=`; return parsed manifest, raw YAML, pin, SHA-256, `cat.log(folder_uri)` commits (when `supports_log` is true), dependency graph nodes (`model`, `system_prompt`, each `skill`) and broker-filtered reverse lineage runs. |
| `POST /api/v1/agents/manifests` | `catalog.write` (selectorless folder and `agent.yaml`) | Accept structured `spec` or raw `yaml` (max 512 KiB, no `${...}`), reject `org == "observed"`, authorize `catalog.write` on folder and `agent.yaml`, authorize `catalog.read` on every referenced `model://`, `prompt://` and `skill://` URI before resolving, check confinement and writability, write and commit via `write_agent()`, and return `{uri, pinned, sha256, agent, warnings}`. |
| `GET /api/v1/agents/diff?name=...&left_sha=...&right_sha=...` | `run.read` (`agent://{name}`) | Compare two observed `spec_sha256` versions (matching exact SHA or unique prefix >= 8 hex chars). Always diff `backend`, `model`, `mode`, `tools` and `limits` from `provevi_agent_versions.spec`. Enrich `instructions`, `settings`, `output_schema` and `stream` from `provevi_events` (`type = 'run_created'`) for each version's `first_run` only when the caller holds `evidence.bodies` on that run (sanitizing secret-like keys and setting `bodies_redacted: true` otherwise). Return broker-filtered run counts and recent runs per version. |

A user with `catalog.read` on `agent://...` can still open the agent detail page when the broker denies a referenced `model://`, `prompt://` or `skill://` URI. Denied dependency nodes return `{uri, kind, status: "redacted"}` so store contents and existence stay hidden. Bare model strings (such as `openai/gpt-4o-mini`) and literal `system_prompt` strings return `{value, kind, status: "literal"}`.

### Profiles API (`/api/v1/profiles*`)

| Method and path | Action and resource | Purpose |
|---|---|---|
| `GET /api/v1/profiles` | `catalog.read` (`profile://{org}/*` or `profile://{tenant}/*`) | Discover `profile.yaml` manifests via `_discover_manifest_folders()`, broker-check both `item["uri"]` and `item["parent_uri"]`, parse summary metadata (`name`, `display_name`, `lifecycle_status`, `parent`, `override_policy`, `default_level`) and compute broker-filtered `bound_apps_count`. |
| `GET /api/v1/profiles/show?uri=profile://...` | `catalog.read` (every ancestor folder and `profile.yaml`) | Check broker before resolving; call `read_profile_chain()` with `_BlockedFileStore` and `on_visit` checks; return raw child doc, ordered ancestor `chain`, merged `ProfileResolution`, raw YAML, `cat.log(folder_uri)` commits (when `supports_log` is true), broker-filtered `bound_apps` from `provevi_apps`, broker-filtered `runs` from `runs_of_profile()` and store writability. |
| `POST /api/v1/profiles/preview` | `catalog.read` (target `profile://` and every resolved ancestor) | Accept target `uri` plus `spec` dict or raw `yaml` (max 512 KiB, no `${...}`). Validate `uri` and `inheritance.parent` syntax and check broker `catalog.read` before opening the catalog; resolve parent chain with `_BlockedFileStore` + `on_visit`; run `resolve_profile()` in memory and return `{resolved, field_origins, warnings, chain, valid, error}`. |
| `POST /api/v1/profiles` | `catalog.write` (folder and `profile.yaml`) | Accept either `spec` dict or raw `yaml` (max 512 KiB), validate `inheritance.parent` syntax (`profile://...`), check broker `catalog.read` on the parent chain and enforce a `strict` parent's `override_policy` before committing. |

### User-facing Apps API (`/api/v1/projects/apps*`)

| Method and path | Action and resource | Purpose |
|---|---|---|
| `GET /api/v1/projects/apps/show?uri=app://...` | `catalog.read` (`app://...` and owning `project://...`) | Validate 5-segment `app_uri` and check broker before reading SQLite; return the `provevi_apps` row, owning project summary, effective permissions, broker-filtered `runs` from `store.runs_of_app(uri)` and bound profile summary. If the caller lacks `catalog.read` on `profile_uri` or any ancestor, redact the profile block inline as `{"uri": profile_uri, "status": "redacted"}` (omitting `warnings`, `pin_drift` and resolved fields). Otherwise compute `pin_drift` by comparing `profile_pin` against the newest commit pin of `profile_uri`. |
| `POST /api/v1/projects/apps` and `DELETE /api/v1/projects/apps` | `catalog.write` / `catalog.delete` | Wrap `ro_store.app()` and `SqliteStore(ro_store.path, create=True)` (all three call sites) inside `_domain_errors()`, enforce 5-segment `app_uri`, reject reserved `app_name` values and validate `status` against `("draft", "active", "paused", "retired")`. |

### Evaluation API polish (`nynpsmws` items folded into Phase 5C-3)

1. `GET /api/v1/evals/summary`, `GET /api/v1/evals/leaderboard` and `GET /api/v1/evals/runs` accept `?project=` alongside `?app=` and accept `project://` URIs in `_normalize_app_uri()`, so project-scoped evaluations filter cleanly across every eval endpoint.
2. `GET /api/v1/evals/judges/progression` normalizes numeric values through `_agreement_label()` (`f"{float(val):g}"`) before computing Cohen's kappa so `1` and `1.0` match as equal agreement labels.
3. `GET /api/v1/experiments/show` (`noun_api.py`) returns `project` alongside `app` on the experiment summary and version items.

## Frontend UI design

Phase 5C-3 adds four dedicated React views under `packages/provui/frontend/src/components/`, splits the Evaluation Config view in `EvalWorkbenchView.tsx` and updates `AppShell.tsx`, `AppsView.tsx`, `urlState.ts`, `types.ts` and `api.ts`. Every screen keeps the existing dark Tailwind visual language, breadcrumb hierarchy, Copy URI actions and `onAuthExpired` handling.

### 1. Models view (`ModelsView.tsx`)

At `/models`, a filter bar filters by `provider`, `env` (checking `allowed_envs`) and search text `q`. Cards and table rows show the logical `model://` URI (with a Copy URI button), provider badge, `pinned_model_id`, `endpoint.kind`, offline input/cached/output USD prices per 1M tokens, allowed environment chips, `data_classification_max` badge and observed run count. A **Register Model** drawer opens a creation form.

At `/models/{org}/{domain}/{env}/{provider}/{name}`, the header shows the logical URI, a version selector (`?at=commit:...`), a Copy URI button and an **Edit Manifest** toggle. Four URL-addressed tabs split the details:

1. `overview` renders structured cards for Endpoint (`kind`, `base_url`, `region`, `deployment_name`, `credential_ref` badge), Limits (`max_context_tokens`, `max_output_tokens`), Pricing (`input`, `cached_input`, `output`) and Policy (`allowed_envs`, `data_classification_max`).
2. `yaml` hosts a commit-on-save structured and raw `model.yaml` editor with inline validation (blocking raw secrets in `credential_ref`) and a commit message field.
3. `runs` renders reverse lineage tables separating exact `model_uri` matches from org/env-scoped `pinned_model_id` matches, with clickable links to `/runs/{run_id}`.
4. `permissions` renders the live `PermissionBroker.effective_permissions()` matrix and scope metadata.

### 2. Agents view (`AgentsView.tsx`)

At `/agents`, two URL-synced tabs separate cataloged and observed agents:

1. `catalog` (default) lists registered `agent://` manifests with logical URI, model reference badge (pinned, moving or literal), tool count, skill count and commit SHA, plus a **Register Agent** editor.
2. `observed` lists SQLite agent classes (`provevi_agent_versions`) with version count, total runs and links to `/agents/observed/{name}`.

At `/agents/{org}/{domain}/{env}/{name}`, a version selector (`?at=commit:...`) controls five tabs:

1. `overview` shows cards for model, system prompt, tools, output schema presence and limits, plus a **Launch Run** button that pre-fills `RunLauncher`.
2. `graph` renders a dependency tree linking `agent://` to its `model://`, `prompt://` and `skill://` nodes with `pinned`, `unpinned`, `literal`, `missing` or `redacted` badges. Clicking any allowed catalog node navigates to its detail URL.
3. `yaml` hosts a commit-on-save `agent.yaml` editor with inline schema checks and authoring warnings.
4. `runs` lists runs executed with this agent URI or class and links to `/runs/{run_id}`.
5. `permissions` renders the live broker permissions matrix.

At `/agents/observed/{name...}`, the page lists all observed `spec_sha256` versions with run counts and timestamps. Two version selectors (`?left=<sha>&right=<sha>`) render a side-by-side field diff (`backend`, `model`, `mode`, `tools`, `limits`, plus `instructions`, `settings`, `output_schema` and `stream` when `evidence.bodies` is granted, or an inline redacted notice otherwise).

### 3. Profiles view (`ProfilesView.tsx`)

At `/profiles`, a filter bar filters by `lifecycle_status` (`base_profile`, `draft`, `approved`, `deprecated`), authority tier (`L0_RETRIEVE` to `L5_AUTONOMOUS_HIGH_IMPACT`) and search text `q`. Rows show the logical `profile://` URI, display name, lifecycle badge, authority badge, parent profile link, `override_policy` and bound app count, alongside a **New Profile** button.

At `/profiles/{org}/{domain}/{env}/{name}`, the header shows the logical URI, lifecycle badge, version selector (`?at=commit:...`), Copy URI button and control-loosening warning count. Five URL-addressed tabs split the details:

1. `overview` renders governance cards for Identity & Metadata, Surfaces, Authority (`default_level`, allowed/approval/prohibited actions), Access & Hooks, Data Classification, Sandbox and Evidence requirements.
2. `inheritance` renders the ancestor chain strip (`root -> ... -> child`), a **Control-Loosening Warnings** alert banner when `warnings.length > 0`, and a field-by-field origin table showing dotted field path, parent value, child value, resolved value and origin pill (`inherited`, `overridden`, `added`), with a toggle for "Show overrides and warnings only".
3. `yaml` hosts a commit-on-save `profile.yaml` editor with a **Preview Resolution** button calling `POST /api/v1/profiles/preview` before committing.
4. `bindings` lists every `provevi_apps` row bound to this profile (noting pin drift) and runs recorded with `profile_pin`.
5. `permissions` renders the live broker permissions matrix.

### 4. Apps view (`UserAppsView.tsx`)

At `/apps`, a filter bar filters by `project`, `status` (`draft`, `active`, `paused`, `retired`), `surface` (`react_app`, `reviewer_workbench`, `api`, `batch`, `hitl_console`) and search text `q`. Cards and rows show the 5-segment `app://org/domain/env/project/app_name` URI, display name, lifecycle status pill, owning `project://` link, bound `profile://` link, surface badges and entrypoint chips, plus a **Register App** drawer. On `/projects/{org}/{domain}/{env}/{name}/apps` (`AppsView.tsx`), each linked app card navigates directly to `/apps/{org}/{domain}/{env}/{project}/{app_name}`.

At `/apps/{org}/{domain}/{env}/{project}/{app_name}`, the header shows the logical `app://` URI, status pill, owning project breadcrumb, **Edit App** toggle and **Delete** action (with confirmation). Four path-addressed tabs split the details:

1. `overview` shows surfaces, entrypoints, owner, description, timestamps and links to the owning project's experiments and scoped assets.
2. `profile` shows bound `profile_uri` and `profile_pin`, plus a **Pin Drift** indicator when a newer profile commit exists (with a one-click **Update Pin** action when writable). It also displays the resolved governance summary and any control-loosening warnings, or an inline redacted placeholder when the user lacks `catalog.read` on the profile.
3. `runs` lists runs executed under this `app_uri` (`store.runs_of_app`), shows each run's status and `profile_pin`, and links to `/runs/{run_id}`.
4. `permissions` renders the live broker permissions matrix for both `app://` and its owning `project://`.

### 5. Split Evaluation Config and Saved-Filter control sync (`EvalWorkbenchView.tsx`)

Inside `/evaluations/{org}/{domain}/{env}/{project}/{name}/config`, Phase 5C-3 splits the combined config editor into two URL-addressed sub-views:

1. **Experiment (`/config/experiment`, default on `/config`).** A structured and raw YAML editor handles `experiment.yaml` (`kind`, `description`, `project`, compatibility `type`, declared `inputs`, `metrics`) with commit-on-save.
2. **Sweep (`provrun`) (`/config/sweep`).** A structured and raw YAML editor handles `sweep.yaml` with **Agent (`agent://`)** and **Model (`model://`)** registry pickers populated from `/api/v1/agents/manifests` and `/api/v1/models`, a question DAG builder (`depends_on`, `prompt://`, `dataset://`), live `POST /api/v1/evals/lint` validation, commit-on-save and a one-click **Run Sweep** shortcut. Quick links at the top jump straight to **Judges**, **Prompts**, **Skills** and **Answers** so execution config stays separated from prompts and grading criteria.
3. **Saved-Filter control sync (`nynpsmws`).** Hydrating `?saved_filter=<name>` on initial load pre-fills the visible filter dropdowns and inputs in `EvalWorkbenchView`, and editing any filter control clears the `saved_filter` query parameter so the URL and controls stay in sync.

## Demo seed fixtures (`provui.demo.seed_demo`)

`packages/provui/src/provui/demo.py` updates `seed_demo()` while keeping existing baseline run counts intact (`verified_count == 7` in `test_noun_api_and_demo.py`, `total_runs == 6` in `test_eval_workbench_phase5.py`):

1. Fix the `profile` scheme `target` to include `{org}` (`s3-demo://{profile_bucket}/{ref}/{org}/{domain}/{env}/{path}`) and capture `child_profile_pin` returned by `write_profile()`.
2. Add `model://` and `agent://` schemes backed by versioned demo buckets.
3. Commit two sample `model.yaml` manifests (`model://{org}/eval/{env}/openai/gpt-4o-mini` and `model://{org}/eval/{env}/anthropic/claude-haiku-4-5`) and one sample `agent.yaml` manifest (`agent://{org}/risk/{env}/revenue-analyst`) referencing the pinned `gpt-4o-mini` model manifest.
4. Register one draft `provevi_apps` row (`app://{org}/risk/{env}/credit-qa/portal` under `project://{org}/risk/{env}/credit-qa`, bound to `child_profile_pin` with surfaces `["react_app", "api"]` and entrypoints `["POST /api/v1/runs"]`) and include `models`, `agents` and `user_apps` keys in the returned summary dict.

## Scope

### In scope

- Package helpers in `provrun.models` (`parse_model_manifest`, `parse_agent_manifest`, `write_model`, `write_agent`), `provrun.sweep` (`SweepSetup.agent` resolution and lint), `provevi.profiles` (`read_profile_chain`, case-insensitive `.yaml`/`.yml`, folder-normalized cycle key, strict `inheritance.parent` validation) and `provevi.sqlite` (`upsert_app` 5-segment + status enum checks, `apps(profile_uri=...)`, `runs_of_profile`, `runs_of_model`, `model_usage`).
- Recursive manifest discovery (`_discover_manifest_folders`) and backend API endpoints for `models`, `agents/manifests`, `agents/diff`, `profiles/show`, `profiles/preview` and `projects/apps/show`, plus `_domain_errors()` path scrubbing and broker consistency across observed `/agents*`.
- Four dedicated React views (`ModelsView.tsx`, `AgentsView.tsx`, `ProfilesView.tsx`, `UserAppsView.tsx`), grouped **Registries** sidebar section, split `/evaluations/.../config/experiment` and `/config/sweep` views with `agent://`/`model://` pickers, full `pushState` deep links, breadcrumbs and `web_guard.py` parity.
- Remaining `nynpsmws` eval polish (`?project=` on eval summary/leaderboard/runs, numeric kappa normalization, `noun_api` `show_experiment` `project` key and `EvalWorkbenchView` saved-filter dropdown sync).
- Demo seed updates in `provui.demo.seed_demo`.
- Documentation updates in `docs/provui.md`, `docs/provevi.md`, `docs/provrun.md`, `docs/api/index.md` and `internal_docs/ui-spec.md`.

### Out of scope

- Live cloud model adapters (AWS Bedrock, Azure AI Foundry, GCP Vertex) behind `model://` (Phase 7).
- Live API-driven user-facing App runtime or external entry UI server (Phase 7).
- Persistent ACL rule editor or `EntraAuthProvider` (Phase 7).
- Five Stakeholder Role Panes on `/` (Phase 6).

## Acceptance criteria

1. **Models registry.** `/models` lists registered `model://` manifests with provider, `pinned_model_id`, endpoint kind, prices, allowed environments and broker-filtered run counts and spend. `/models/{org}/{domain}/{env}/{provider}/{name}` displays structured cards, commit history, reverse lineage runs (separating exact URI matches from org/env-scoped `pinned_model_id` matches) and a commit-on-save editor rejecting raw secrets in `credential_ref` with HTTP 400.
2. **Agents registry and diff.** `/agents` switches between cataloged `agent://` manifests (`catalog`) and SQLite observed classes (`observed`). `/agents/{org}/{domain}/{env}/{name}` displays the dependency graph (`model://`, `prompt://`, `skill://`, plus literal strings) with `pinned`, `unpinned`, `literal`, `missing` or `redacted` badges and clickable links. `/agents/observed/{name}?left=<sha1>&right=<sha2>` renders a field-by-field diff of the two `spec_sha256` versions and gates body-tier fields on `evidence.bodies`.
3. **Profiles inheritance view.** `/profiles` lists cataloged `profile://` contracts with lifecycle, authority tier and broker-filtered bound app counts. `/profiles/{org}/{domain}/{env}/{name}?tab=inheritance` displays the full ancestor chain, per-field origin badges (`inherited`, `overridden`, `added`), multi-hop control-loosening warnings and a commit-on-save editor with live dry-run preview (`POST /api/v1/profiles/preview`).
4. **User-facing Apps registry.** `/apps` lists all `provevi_apps` records filterable by project, status and surface, and every app card on `/projects/.../apps` links directly to `/apps/{org}/{domain}/{env}/{project}/{app_name}`. The app detail page displays surfaces, entrypoints, the resolved bound profile with pin-drift detection (or inline redaction when denied) and app-scoped runs.
5. **Split Evaluation Config and `SweepSetup.agent`.** `/evaluations/.../config/experiment` edits `experiment.yaml` and `/evaluations/.../config/sweep` edits `sweep.yaml` with `agent://` and `model://` pickers. `SweepSetup.agent` resolves registered `agent://` manifests inside `DagRunExecutor` and `lint_sweep_spec()`, and `?saved_filter=` syncs UI filter dropdowns cleanly.
6. **Security and confinement.** Every new web route and API endpoint checks `PermissionBroker` on selectorless canonical URIs (folder and manifest file) before store resolution. Each endpoint replaces unrooted `file://` stores with `_BlockedFileStore`, filters runs and apps per item, redacts denied dependencies inline without leaking existence and rejects raw secret writes.
7. **Verification and docs.** Full `just check` passes with 100% diff coverage, and `tsc --noEmit && vite build` passes. `smalldocs render docs --strict && smalldocs check docs` reports 0 issues, `nossaifd` reports 0 hard issues and adversarial review ends with 0 MUST-FIX findings.

## Decisions locked in

1. **Sidebar grouping.** **Models**, **Agents** and **Profiles** sit in a dedicated **Registries** group below the primary workspace nav.
2. **Dedicated `/apps` namespace.** Bare `/apps` and `/apps/{org}/{domain}/{env}/{project}/{app_name}[/{tab}]` strictly address `provevi_apps` user-facing apps (always associated with a project and reachable from `/projects/.../apps`), with no legacy 4-segment `/apps` project fallback needed.
3. **Commit-on-save editors included.** Each registry (`model://`, `agent://`, `profile://` and `provevi_apps`) ships with both structured inspection views and commit-on-save metadata editors gated by `PermissionBroker` (`catalog.write` / `catalog.delete`), with fine-grained ACL enforcement deferred to Phase 7.
4. **Split Evaluation Config and `nynpsmws` sweep-up.** `/evaluations/.../config` splits into `/config/experiment` and `/config/sweep` (with `SweepSetup.agent` support and registry pickers), and Phase 5C-3 folds in the remaining `nynpsmws` evaluation polish items.

## References

- [Unified web UI specification](ui-spec.md)
- [Catalog of everything specification](catalog-of-everything-spec.md)
- [Evaluation workbench specification](eval-workbench-spec.md)
- `packages/provrun/src/provrun/models.py` (`ModelManifest`, `AgentManifest`, `ModelResolver`)
- `packages/provrun/src/provrun/sweep.py` (`SweepSetup`, `SweepSpec`, `lint_sweep_spec`)
- `packages/provevi/src/provevi/profiles.py` (`ProfileResolution`, `read_profile`, `resolve_profile`, `write_profile`)
- `packages/provevi/src/provevi/sqlite.py` (`provevi_apps` Schema v6 table and CRUD)
- `packages/provui/src/provui/web_guard.py` and `packages/provui/frontend/src/urlState.ts`
- Gest outline task `spyrqvxo` and Phase 5C-2 follow-ups task `nynpsmws`
