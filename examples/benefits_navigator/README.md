# Benefits Navigator Example App

Benefits Navigator is a reference external web application built on MahaCata.

Every browser submission runs through a stateless FastAPI web adapter (`benefits_navigator.web`) that calls `provui` exclusively over HTTP and Server-Sent Events using `provclient.AsyncPlatformClient`. The web adapter has no local database and never imports `provcat`, `provevi`, `provrun` or `provui`.

Each interaction runs an isolated cataloged `code+pkg://` workflow in `staging` (`strict` evidence mode). v1 runs `code+pkg://acme/benefits/staging/benefits-v1`, while v2 runs `code+pkg://acme/benefits/staging/benefits-v2` with `provcat-ro` demand paging, brokered `mcp://acme/benefits/staging/provider-lookup`, and human-in-the-loop (HITL) reviewer overrides (`provrun_tools.human.ask()` with `OverrideReviewForm` and `OVERRIDE_REVIEW_UI_DOC`). Every run records hash-chained `tool_called` steps under `experiment://acme/benefits/staging/navigator/online-staging`, commits an immutable `run://` bundle and verifies it with `verify_run(require_bundle=True)`. A port-free CLI (`uv run python -m benefits_navigator.cli`) also supports `--mode api` (`provclient.PlatformClient`, `surface="cli"`) and `--mode direct`.

## High-value override (cross-surface HITL)

In the v2 `high_value_override` scenario, `worker_v2.py` runs without importing MahaCata. When `override_threshold_usd` is set and either the estimated copay exceeds it or escalation is recommended, `worker_v2.py` pauses through `provrun_tools.human.ask()` and exits with code `75`. The stateless `:8010` FastAPI adapter receives `waiting_human` from `provclient.AsyncPlatformClient.submit_and_wait(..., on_wait="return")` and returns HTTP `202` with the wait payload. It streams `/api/waits/events` through `client.stream_waits()` and renders the override form inline. Open both `http://127.0.0.1:8010` and `http://127.0.0.1:8765/waits`. When you resolve the wait on either surface, the other tab dismisses the open card live, and the `:8010` tab loads the resumed verified bundle through `/api/executions/{execution_id}/result`.

## Quick start

1. Bootstrap the synthetic `staging` workspace:

   ```bash
   uv run python -m benefits_navigator.bootstrap --dir /tmp/mahacata-benefits-demo
   ```

2. Build the `provui` frontend bundle once (if `packages/provui/frontend/dist` does not exist yet), then start `provui` against the bootstrapped workspace:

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

3. Start the Benefits Navigator web app in a second terminal:

   ```bash
   export PROVUI_URL=http://127.0.0.1:8765
   uv run uvicorn benefits_navigator.web.app:app --host 127.0.0.1 --port 8010
   ```

4. Open `http://127.0.0.1:8010`, sign in as `nav_user` (`demo-nav-pass-123`) and run any scenario. Click **Inspect run in provui** on any result to view the recorded evidence, steps and verified bundle.

## Walkthrough

Read [Benefits Navigator app tour](../../docs/benefits-navigator-tour.md) for a step-by-step visual guide with live screenshots of the app, canary routing, governance enforcement and `provui` audit views, and [Benefits Navigator migration tour](../../docs/benefits-migration-tour.md) for the v1-to-v2 migration and port-free CLI. See [External app integration](../../docs/app-integration.md) for the platform contract.
