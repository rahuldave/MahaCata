---
title: External app integration
---

External web applications and CLI tools run on MahaCata without importing `provcat`, `provevi`, `provrun` or `provui`. They talk to `provui` over HTTP and Server-Sent Events using the thin `httpx`-only `provclient` SDK.

Every user interaction executes inside an isolated MahaCata worker, inherits the governance profile pinned on its `app://` registration, records hash-chained evidence under an online `experiment://` and commits a verifiable `run://` bundle.

## Integration pattern

An external application connects to MahaCata through four pieces.

1. **Governance nouns in the catalog** define what the application is allowed to run. A 4-segment `project://` owns one or more `experiment://` folders, a 5-segment `app://` declares lifecycle status, allowed access surfaces (`react_app`, `api`, `cli`), linked experiments and a committed `profile://` pin.
2. **A cataloged code package (`code+pkg://`)** runs isolated under `provrun`. Each package stores a `code.yaml` manifest in the catalog pinning its source commit and runtime. `WorkflowBackend` (`backend: workflow`) launches the package inside a Linux `bwrap` or macOS `sandbox-exec` sandbox with a cached `uv` environment, or inside a hardened OCI container through `LocalDockerOrchestrator` (`--runtime docker`). It passes `/input/_request.json`, imports `provrun-worker-v1` NDJSON events into `provevi` (`confidence="parsed"`), and checks every reported tool step against `ProfilePolicy`. Worker code imports zero MahaCata packages.
3. **A thin stateless adapter** calls `provui` exclusively through `provclient.AsyncPlatformClient` (or `PlatformClient`). It authenticates callers against `POST /auth/token`, submits runs to `POST /api/v1/runs` with `app`, `surface`, `session_id` and `parent_run`, streams SSE progress, downloads `/output/response.json` and checks integrity via `verify_run(require_bundle=True)`.
4. **Evidence and multi-turn history** live solely in MahaCata's SQLite evidence store (`provevi` Schema v8) and committed `run://` catalog bundles. The external app keeps no shadow database.

## Worked example (Benefits Navigator)

`examples/benefits_navigator/` implements a complete public-safe staging application (`app://acme/benefits/staging/navigator/web`) that checks physical-therapy coverage across synthetic CSV tables and plan summary documents. For a visual step-by-step walkthrough with live screenshots of both the app and `provui`, read the [Benefits Navigator app tour](benefits-navigator-tour.md).

| MahaCata noun | URI |
|---|---|
| Project | `project://acme/benefits/staging/navigator` |
| App surface | `app://acme/benefits/staging/navigator/web` |
| Online staging experiment | `experiment://acme/benefits/staging/navigator/online-staging` |
| Canary experiment | `experiment://acme/benefits/staging/navigator/canary-staging` |
| Governance profile | `profile://acme/benefits/staging/navigator-app` (inherits `base-app`) |
| Code package | `code+pkg://acme/benefits/staging/benefits-v1` (`provrun-worker-v1` in `bwrap` or hardened Docker) |

### Bootstrap and run locally

1. Seed the staging catalog, synthetic tables, plan docs, profiles, experiments, app registration and scrypt `users.yaml`.

   ```bash
   uv run python -m benefits_navigator.bootstrap --dir /tmp/mahacata-benefits-demo
   ```

2. Build the `provui` frontend bundle once (if `packages/provui/frontend/dist` is not built yet), then start `provui` against the bootstrapped workspace.

   ```bash
   just provui ui-install && just provui ui-build
   export PROVUI_USERS_FILE=/tmp/mahacata-benefits-demo/users.yaml
   export PROVUI_SESSION_SECRET="benefits-navigator-demo-secret-0123456789"
   uv run provu serve --host 127.0.0.1 --port 8765 \
     --frontend-dist packages/provui/frontend/dist \
     --catalog /tmp/mahacata-benefits-demo/provcat.yaml --catalog-writable \
     --catalog-cache /tmp/mahacata-benefits-demo/cache \
     --evidence-db /tmp/mahacata-benefits-demo/evidence.db \
     --executions-db /tmp/mahacata-benefits-demo/executions.db \
     --runs-root /tmp/mahacata-benefits-demo/runs
   ```

3. Start the stateless Benefits Navigator web adapter in a second terminal.

   ```bash
   export PROVUI_URL=http://127.0.0.1:8765
   uv run uvicorn benefits_navigator.web.app:app --host 127.0.0.1 --port 8010
   ```

4. Open `http://127.0.0.1:8010` and sign in as `nav_user` (`demo-nav-pass-123`).

### Scenarios recorded in staging

Every submission runs in `staging` (`strict` evidence mode), requires a committed `run://` bundle and verifies it before returning.

- **Gold PPO in-network (`M001`, `P001`)** returns `coverage: "conditional"` with a `$35` per-visit copay estimate, 20-visit limit, cited plan excerpt and zero escalation issues.
- **Silver HMO out-of-network (`M002`, `P002`)** returns `coverage: "not_covered"` because routine out-of-network physical therapy is excluded.
- **Bronze HDHP copay conflict (`M003`, `P001`)** detects that the structured table lists `$45` while the plan document states `$60`, flags `conflicting_structured_and_document_data` and recommends escalation.
- **Platinum EPO prior authorization (`M004`, `P001`)** returns `coverage: "conditional"` with `prior_authorization_not_verified` escalation.

Follow-up queries in the same browser session automatically reuse `session_id` and chain `parent_run` to the previous turn. The browser reads thread history from `GET /api/v1/sessions/{session_id}/runs` and links every turn straight to `/runs/{run_id}` in `provui`.

### Governance enforcement

Because `app://acme/benefits/staging/navigator/web` binds `profile://acme/benefits/staging/navigator-app`, `provui` and `provrun` enforce every control automatically.

- Submitting with an undeclared surface such as `cli` fails preflight with HTTP `400`.
- Targeting an experiment not linked to the app fails with HTTP `400`.
- Retiring the app (`status: retired`) blocks new submissions immediately.
- Calling without a valid bearer token returns HTTP `401`.
