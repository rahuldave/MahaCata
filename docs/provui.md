---
title: provui
---

`provui` is the unified web server and browser interface for MahaCata. It sits in its own workspace package (`packages/provui`) so web and authentication dependencies stay out of `provcat`, `provrun` and `provevi`.

Phase 1 includes the FastAPI server, the React and TypeScript frontend scaffold, abstract authentication and permission interfaces, the `@require(...)` route guard and the `provu` CLI.

## Architecture

The Python server exposes versioned JSON endpoints under `/api/v1` and authentication routes under `/auth`. A React, TypeScript, Vite and Tailwind frontend lives in `packages/provui/frontend` and stores navigation state (`section`, `role` and search query) in URL query parameters.

- **`AuthProvider` and `PasswordFileAuthProvider`** verify credentials and turn an HTTP request into a `Principal`. Passwords use `scrypt` with a random per-user salt, and the server rejects plaintext passwords at startup.
- **`PermissionBroker` and `AllowAllBroker`** evaluate every protected API action and return a `provrun.access.Grant`. `AllowAllBroker` grants all authenticated actions, writes a structured audit log entry and delegates run-time URI grants to `provrun.access.StubBroker`.
- **`@require(...)` and `GuardedAPIRoute`** run authentication and broker authorization before endpoint dependencies. At startup, `verify_route_guards()` checks every route under `/api/v1` and raises `RouteGuardError` if any route lacks an active guard.

## Stakeholder roles

Every `Principal` holds one or more roles from `ROLES`.

| Role | Default focus |
|---|---|
| `researcher` | Experiments, version diffs, active runs, pinned inputs and token metrics. |
| `user` | Ready-to-run agents, simple run launcher, recent answers and cited inputs. |
| `systems` | Configured stores, cache stats, active jobs, telemetry routes and library versions. |
| `compliance` | Verification health, tamper alerts, access grants and denials, and reverse lineage. |
| `executive` | Cross-project run counts, completion and verification rates, and usage rollups. |

## Manage users with `provu`

Create a password file and add a user with `provu user add`.

```bash
uv run provu user add \
  --file /tmp/provui-users.yaml \
  --id alice \
  --actor alice@example.com \
  --name "Alice Researcher" \
  --org acme \
  --roles researcher,systems
```

Rotate a password with `provu user passwd`. List accounts with `provu user list`, which does not print hashes.

```bash
uv run provu user passwd --file /tmp/provui-users.yaml --id alice
uv run provu user list --file /tmp/provui-users.yaml
```

`provu` saves user files atomically with `0600` permissions, and the server reloads the file automatically when it changes on disk.

## Run the server and frontend

Set `PROVUI_USERS_FILE` and `PROVUI_SESSION_SECRET` (at least 16 bytes), then start the API server.

```bash
export PROVUI_USERS_FILE=/tmp/provui-users.yaml
export PROVUI_SESSION_SECRET="replace-with-a-long-random-secret"
uv run provu serve --port 8000
```

Start the Vite development server in another terminal. It proxies `/auth`, `/api` and `/healthz` to port 8000. Or build a production bundle and point `PROVUI_FRONTEND_DIST` at `packages/provui/frontend/dist`.

```bash
just provui ui-install
just provui ui-dev
```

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
| `PROVUI_PORT` | `8000` | Bind port for `provu serve`. |

## Phase 1 HTTP routes

- `GET /healthz` returns `{"status": "ok"}` without authentication.
- `POST /auth/login`, `POST /auth/token`, `POST /auth/logout` and `GET /auth/me` handle session cookies and bearer tokens.
- `GET /api/v1/system/health` (`policy.read`) returns server status, active auth provider, broker name and grant metadata.
- `GET /api/v1/dashboard/{role}` (`dashboard.read`) returns stakeholder view metadata for any role in `ROLES`.
- `GET /api/v1/tours` and `GET /api/v1/tours/{tour_id}` (`tour.read`) list the allowlisted repository tutorials and tours. Phase 3 adds out-of-process execution through the job queue.
