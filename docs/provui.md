---
title: provui
---

`provui` is the unified web server and browser interface for MahaCata. It sits in its own workspace package (`packages/provui`) so web and authentication dependencies stay out of `provcat`, `provrun` and `provevi`.

Phase 1 covers the FastAPI server, the React and TypeScript frontend, authentication, the permission broker, the `@require(...)` route guard and the `provu` CLI. Phase 2 adds the noun-first UI (`/apps`, `/experiments`, `/experiments/compare`, `/data`, `/runs/{run_id}`, `/audit` and `/systems`) with breadcrumbs, the config-backed `apps:` registry, experiment and run inspection, the live Permissions panel, reverse lineage and `provu seed-demo` to bootstrap a workspace from scratch.

## Architecture

The Python server exposes versioned JSON endpoints under `/api/v1`, authentication routes under `/auth` and a History API fallback for bookmarkable frontend paths. The frontend in `packages/provui/frontend` uses React, TypeScript, Vite and Tailwind with path-based routes (`/`, `/apps/...`, `/experiments/...`, `/experiments/compare`, `/data/...`, `/runs/{run_id}`, `/audit`, `/systems`) and clickable breadcrumbs on every page. Tutorials and tours are registered as cataloged apps whose experiments have `type: tutorial` or `type: tour`, so tutorial views load directly from the evidence database. Data pages show datasets, folders, previews and lineage. Physical store URIs, `files://` paths and resolution traces appear in an **Implementation** tab and under `/systems`.

- **`AuthProvider` and `PasswordFileAuthProvider`** verify credentials and turn an HTTP request into a `Principal`. Stored passwords use `scrypt` with a random per-user salt, and the server rejects plaintext passwords at startup.
- **`PermissionBroker` and `AllowAllBroker`** evaluate every protected API action and return a `provrun.access.Grant`. `AllowAllBroker` grants all authenticated actions, writes a structured entry to the audit log and delegates run-time URI grants to `provrun.access.StubBroker`.
- **`@require(...)` and `GuardedAPIRoute`** run authentication and broker authorization before endpoint dependencies. At startup, `verify_route_guards()` checks every route under `/api/v1` and raises `RouteGuardError` if any route has no active guard.
- **Safety controls for the catalog** redact secret-like store options, URL credentials and root paths on the host filesystem from API responses. The web API blocks direct access to `file://` stores with no root, rejects new `driver: file` stores and rejects `${...}` interpolations in edited configuration fields.

## Stakeholder roles

Every `Principal` has one or more roles from `ROLES`.

| Role | Default focus |
|---|---|
| `researcher` | Experiments, version diffs, active runs, pinned inputs and token metrics. |
| `user` | Ready-to-run agents, simple run launcher, recent answers and cited inputs. |
| `systems` | Configured stores, cache stats, active jobs, telemetry routes and library versions. |
| `compliance` | Verification health, tamper alerts, access grants and denials, and reverse lineage. |
| `executive` | Cross-project run counts, completion and verification rates, and usage rollups. |

## Manage users with `provu`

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

Use `provu user passwd` to rotate a password. `provu user list` lists accounts and does not print hashes.

```bash
uv run provu user passwd --file /tmp/provui-users.yaml --id alice
uv run provu user list --file /tmp/provui-users.yaml
```

`provu` saves user files atomically with `0600` permissions, and the server reloads the file when it changes on disk.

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

The command writes `provcat.yaml`, seeds baseline, canary, standalone same-type, `tutorial` and `tour` experiments, executes real runs, writes them to `evidence.db` and checks every run with `verify_run()`.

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
| `PROVUI_EVIDENCE_DB` | unset | Read-only path to a `provevi` SQLite database for reverse lineage. |

## HTTP routes

### Core and authentication

- `GET /healthz` returns `{"status": "ok"}` without authentication.
- `POST /auth/login`, `POST /auth/token`, `POST /auth/logout` and `GET /auth/me` handle session cookies and bearer tokens.
- `GET /api/v1/system/health` (`policy.read`) returns server status, active providers, the status of the catalog source and grant metadata.
- `GET /api/v1/dashboard/{role}` (`dashboard.read`) returns view metadata for any stakeholder role in `ROLES`.
- `GET /api/v1/tours` and `GET /api/v1/tours/{tour_id}` (`tour.read`) list the allowlisted repository tutorials and tours. Out-of-process execution through the job queue comes in Phase 3.

### Catalog, applications and lineage

- `GET /api/v1/catalog/items` (`catalog.read`) lists discovered datasets, files and folders across configured data schemes, entries and stages (excluding `app` config).
- `GET /api/v1/catalog/config` (`catalog.read`) lists configured stores, schemes, entries, stages, tenant views and active hooks.
- `GET /api/v1/catalog/resolve` (`catalog.resolve`) resolves a logical or physical URI, returns its `via` trace and pins it when `pin=true`.
- `GET /api/v1/catalog/ls`, `GET /api/v1/catalog/stat` and `GET /api/v1/catalog/cat` (`catalog.read`) list folders, inspect metadata with commit logs and return bounded file previews.
- `GET /api/v1/catalog/permissions` (`catalog.read`) evaluates live effective permissions from `PermissionBroker.effective_permissions()`, lists scope and boundary metadata, and includes the Phase 6 ACL placeholder.
- `POST /api/v1/catalog/elements` (`catalog.write`) and `DELETE /api/v1/catalog/elements` (`catalog.delete`) add or delete config elements (with impact previews when `dry_run=true`) and write or delete stored objects.
- `POST /api/v1/catalog/commit`, `POST /api/v1/catalog/branch` and `POST /api/v1/catalog/merge` (`catalog.write`) commit folders, create branches and merge branches on supported stores.
- `GET /api/v1/apps`, `GET /api/v1/apps/show` (`catalog.read`), `POST /api/v1/apps` (`catalog.write`) and `DELETE /api/v1/apps` (`catalog.delete`) list, inspect, write and remove application records in provcat's `apps` configuration (YAML or etcd). `GET /api/v1/apps/runs` (`run.read`) lists runs and experiments for an application. Each record can set `default_experiment`, `canary_experiments`, `entrypoint` and `supports_online`.
- `POST /api/v1/apps/tours` (`catalog.write`) registers MahaCata's allowlisted tutorials and tours in provcat's `apps` configuration (`kind: agent` for agent walkthroughs and `kind: workflow` for pure catalog walkthroughs).
- `GET /api/v1/experiments` (`run.read`) lists experiments with `app` and `type` filters and returns distinct `types` in the store. `GET /api/v1/experiments/show` shows experiment versions, runs and comparable experiments, and `GET /api/v1/experiments/compare` compares runs across compatible experiments with `SqliteStore.runs_of_experiments()`.
- `GET /api/v1/runs` (`run.read`) lists runs from SQLite. `GET /api/v1/runs/{run_id}` (`evidence.read`) returns one run's summary, events, inputs and access decisions, and `POST /api/v1/runs/{run_id}/verify` (`evidence.verify`) runs `verify_run()`.
- `GET /api/v1/evidence/lineage` (`evidence.read`) queries `SqliteStore.runs_reading()` to list runs that staged a URI or a pinned version of it.
