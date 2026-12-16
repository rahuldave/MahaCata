---
title: Benefits Navigator app tour
---

This tour follows a stateless external web application on MahaCata from local startup through verified multi-turn browser queries. It then exercises canary routing and governance denials, and inspects the evidence audits in `provui`. Every screenshot below comes from a live local instance of [Benefits Navigator](app-integration.md) in strict staging mode. To migrate this app from upfront staging (`benefits-v1`) to `NodeBlobCache`, `provcat-ro` demand paging, host-brokered `mcp://` tools and a port-free CLI (`benefits-v2`), continue with the [Benefits Navigator v1 to v2 migration tour](benefits-migration-tour.md).

Benefits Navigator answers questions about outpatient physical therapy coverage for synthetic health plans. The web adapter keeps no database and imports none of `provcat`, `provevi`, `provrun`, or `provui`. It talks to `provui` only over HTTP and Server-Sent Events through the thin `provclient` SDK, so every click leaves an auditable record in MahaCata.

## Start the app locally

Run these three commands from the repository root to bootstrap the staging workspace, start `provui`, and start Benefits Navigator.

### 1. Bootstrap the staging workspace

```bash
uv run python -m benefits_navigator.bootstrap --dir /tmp/mahacata-benefits-demo
```

The bootstrap command writes `provcat.yaml` with a versioned local catalog store. It commits five synthetic CSV tables, four plan summary documents, and two governance profiles (`base-app` and `navigator-app`). It also registers `project://acme/benefits/staging/navigator`, two linked experiments (`online-staging` and `canary-staging`), and `app://acme/benefits/staging/navigator/web`. Finally, it creates `evidence.db` and `executions.db`, and writes a mode-`0600` scrypt `users.yaml` with two demo accounts (`nav_user` for the web app and `operator` for `provui`).

### 2. Start `provui` against the workspace

If `packages/provui/frontend/dist` does not exist yet, build the `provui` web bundle once. Then start the server in your first terminal.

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

### 3. Start the Benefits Navigator web adapter

Start the stateless FastAPI adapter in a second terminal and point `PROVUI_URL` at your local `provui` server.

```bash
export PROVUI_URL=http://127.0.0.1:8765
uv run uvicorn benefits_navigator.web.app:app --host 127.0.0.1 --port 8010
```

Open `http://127.0.0.1:8010` in a browser to use the app, and open `http://127.0.0.1:8765` to inspect the evidence trail in `provui`.

## 1. Sign in to the stateless web app

When the Benefits Navigator page loads, the toolbar shows the bound app URI (`app://acme/benefits/staging/navigator/web`), the default online experiment (`experiment://acme/benefits/staging/navigator/online-staging`), and a link to `provui`. Four synthetic scenario buttons prefill the form with member, provider, and date inputs.

Sign in with `nav_user` and `demo-nav-pass-123`. The adapter calls `provui` `POST /auth/token` and returns a signed bearer token that stays in browser memory. Unauthenticated submissions to `/api/check` fail immediately with HTTP `401`.

![Benefits Navigator initial sign-in page showing the bound app and online-staging experiment URIs, nav_user sign-in form, and four synthetic scenario buttons.](assets/benefits-navigator-tour/01-app-signin.png)

## 2. Turn 1 in the browser (Gold PPO copay check)

Click **Gold PPO in-network ($35 copay)** (`M001`, `P001`, as-of `2026-11-04`) and press **Run verified staging check**. The adapter sends a strict `staging` run to `provui` through `provclient.AsyncPlatformClient` for `code+pkg://acme/benefits/staging/benefits-v1` (which replaced the earlier in-process `workflow:benefits_v1` plugin shown in the historical screenshots below) on `surface: "react_app"`. It streams progress over Server-Sent Events, downloads `/output/response.json`, and calls `verify_run(require_bundle=True)` before it replies.

The result card shows `Coverage: conditional`, a green `Bundle verified` badge, and a `$35.00` per-visit copay estimate with a 20-visit annual limit. It also lists all nine recorded workflow steps from `lookup_members` through `deterministic_benefits_composer`. Open **Plan citations** to read the exact excerpt from `acme_gold_ppo_2026.txt`. At the bottom left, the app shows session `nav-5c341f87a4a5` and lists Turn 1 (`run-20261210T222300Z-5c5d188a`, bundle commit `304dc319`) in **Session run history**. The app fetches that history straight from MahaCata's evidence store.

![Benefits Navigator showing Turn 1 Gold PPO verified result with $35.00 copay, nine workflow steps, expanded plan citation, pinned bundle commit, and Turn 1 in Session run history.](assets/benefits-navigator-tour/02-app-gold-ppo.png)

## 3. Turn 2 in the same session (copay conflict and escalation)

Without clicking **New session**, select **Bronze HDHP document conflict (escalates)** (`M003`, `P001`) and submit. Because the browser keeps the active `session_id` (`nav-5c341f87a4a5`), the adapter passes `session_id` and sets `parent_run` to Turn 1 (`run-20261210T222300Z-5c5d188a`).

During `document_consistency_checks`, the `benefits-v1` worker compares the structured `benefit_config.csv` table (`$45` in-network copay) against the plan summary text in `acme_bronze_hdhp_2026.txt` (`$60` per visit). Because the two sources disagree, the workflow does not return a dollar figure. The UI switches to `Coverage: needs_review`, shows **No dollar estimate**, flags `Escalation recommended: conflicting_structured_and_document_data`, and confirms `Bundle verified` on Turn 2 (`run-20261210T222302Z-d7923275`, bundle commit `c1bc0112`). **Session run history** now lists both chained turns, and each entry links straight to its `provui` audit page.

A third check in the same session with **Silver HMO out-of-network (excluded)** (`M002`, `P002`) adds Turn 3 (`run-20261210T222304Z-1107d0f3`), chained to Turn 2. Together, those three turns record a complete conversation thread of verified runs in `online-staging`.

![Benefits Navigator showing Turn 2 Bronze HDHP conflict result with needs_review badge, no dollar estimate, conflicting_structured_and_document_data escalation, expanded $60 citation, and two chained runs in Session run history.](assets/benefits-navigator-tour/03-app-conflict-session.png)

## 4. Route canary traffic and test governance denials

The `web` app registration binds a second experiment, `experiment://acme/benefits/staging/navigator/canary-staging`, alongside `online-staging`. Callers on the `api` surface can route a canary cohort to `canary-staging` under the same governance profile and strict bundle verification.

```bash
TOKEN=$(curl -sS -X POST http://127.0.0.1:8010/api/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"nav_user","password":"demo-nav-pass-123"}' | jq -r .access_token)

curl -sS -X POST http://127.0.0.1:8010/api/check \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "question": "Does Platinum EPO require prior authorization for physical therapy?",
    "inputs": {"member_id": "M004", "provider_id": "P001", "as_of_date": "2026-11-04"},
    "experiment": "experiment://acme/benefits/staging/navigator/canary-staging",
    "surface": "api"
  }'
```

That call returns HTTP `201` with `run-20261210T222306Z-5d0bdd46`. It records a `prior_authorization_not_verified` escalation inside `canary-staging` and keeps canary traffic separate from `online-staging`.

If a caller tries to bypass the app's declared boundary, `provui` rejects the request before any worker starts.

- A request with `"surface": "cli"` returns HTTP `400` (`app app://acme/benefits/staging/navigator/web does not allow surface 'cli'; allowed: ['react_app', 'api']`).
- A request with `"experiment": "experiment://acme/benefits/staging/navigator/unlinked-exp"` returns HTTP `400` (`experiment 'experiment://acme/benefits/staging/navigator/unlinked-exp' is not linked to app app://acme/benefits/staging/navigator/web; allowed: ['experiment://acme/benefits/staging/navigator/canary-staging', 'experiment://acme/benefits/staging/navigator/online-staging']`).

## 5. Inspect project and app governance in `provui`

Open `http://127.0.0.1:8765/login` and sign in as `operator` (`demo-ops-pass-123`), who has the `researcher`, `systems`, and `compliance` roles.

Open `/projects/acme/benefits/staging/navigator` (`sha256: 9e1473ac9a18`). The **Production & Canary Deployments** card separates the baseline `online-staging` experiment from the linked `canary-staging` experiment and includes a **Compare vs. Baseline** button. Beside it, **Experiments & Entrypoint** shows live run counts (`3 runs` for `online-staging` and `1 run` for `canary-staging`). Below, the **Runs (4)** table lists all four completed `code+pkg://acme/benefits/staging/benefits-v1` runs recorded by the external app (the historical screenshots below show the earlier `workflow:benefits_v1` label).

![Project view for project://acme/benefits/staging/navigator showing baseline online-staging, canary-staging with Compare vs. Baseline, live run counts, and all four completed runs (showing historical workflow:benefits_v1 label).](assets/benefits-navigator-tour/04-provui-project.png)

Open **Apps** and select `app://acme/benefits/staging/navigator/web` (`status: active`, `Config SHA: 5ba95e14e6b0`). The **Overview** tab shows the two allowed surfaces (`react_app` and `api`), the web entrypoint (`benefits_navigator.web.app:app`), the baseline `Default experiment`, and the registered canary experiment.

![App Overview tab for app://acme/benefits/staging/navigator/web showing active status, react_app and api surfaces, entrypoint, default experiment, and canary experiment.](assets/benefits-navigator-tour/05-provui-app-overview.png)

Switch to the **Profile** tab (`/apps/acme/benefits/staging/navigator/web/profile`) to inspect the immutable governance profile pinned on the app (`profile://acme/benefits/staging/navigator-app?at=commit:204ab9fb...`), which inherits from `profile://acme/benefits/staging/base-app?at=commit:408b2b0e...`. Every run triggered by Benefits Navigator inherits these controls automatically.

- `network_mode: "none"` prevents outbound network calls from the worker sandbox.
- `access_broker_required: true` and `ambient_credentials_allowed: false` block unscoped host secrets and require the access broker.
- `bundle_required: true` requires a committed `run://` bundle as an evidence seal before a run completes.
- `allowed_backends: ["workflow"]`, `allowed_code_uris: ["code+pkg://acme/benefits/staging/benefits-v1"]`, `allowed_runtimes` (`bwrap` / `single_container`), and the nine named workflow tools block unapproved code packages, runtimes, or tools (the historical screenshot below shows the earlier `allowed_models: ["workflow:benefits_v1"]` field).

![App Profile tab showing the pinned navigator-app governance profile inheriting base-app with network_mode none, broker required, bundle required, and workflow allowlists.](assets/benefits-navigator-tour/06-provui-app-profile.png)

## 6. Compare online staging and canary staging experiments

Open `experiment://acme/benefits/staging/navigator/online-staging` (pinned at `commit: 5850ba8753e3`, `sha256: 8bf7b6b34215`). The page shows all nine declared input files (five CSV tables and four plan summaries) and the tracked metrics (`coverage`, `escalation_recommended`, `verified`). Below them, it links to `canary-staging` under **Comparable Experiments** and lists the three runs from the browser session on this experiment commit.

![Experiment view for online-staging showing nine declared inputs, tracked metrics, Comparable Experiments link to canary-staging, and three completed browser runs.](assets/benefits-navigator-tour/07-provui-online-exp.png)

Open `experiment://acme/benefits/staging/navigator/canary-staging` (pinned at `commit: 4c835bd5f4fc`, `sha256: ff3b116a0d9f`). The canary cohort's run (`run-20261210T222306Z-5d0bdd46`) appears here on its own experiment commit, separate from baseline traffic, with a **Compare** button back to `online-staging`. Teams can test updated benefit tables or rule logic in `canary-staging`, compare escalation rates against `online-staging`, and promote the new commit once checks pass.

![Experiment view for canary-staging isolating the Platinum EPO canary run under commit 4c835bd5f4fc with a Compare link back to online-staging.](assets/benefits-navigator-tour/08-provui-canary-exp.png)

## 7. Audit the evidence trail from a browser click

Open Turn 2 (`run-20261210T222302Z-d7923275`, the Bronze HDHP conflict) from **Inspect run in provui** or the `online-staging` run list. Then click **Verify Evidence**.

The header shows `mode: strict`, the workflow target (`code+pkg://acme/benefits/staging/benefits-v1`, shown as `workflow:benefits_v1` in the historical screenshot), `98 events`, `48 spans`, and actor `nav-user@acme.example`. The green banner (`Verified: hash chain, outputs, bundle and pinned experiment match.`) confirms that `provevi.verify_run()` checked the SQLite event chain, the committed `run://` bundle (`commit: c1bc0112...`), and the pinned `online-staging` commit (`commit: 5850ba87...`). In the bottom right, **Run Lineage Tree** rebuilds the multi-turn thread from `parent_run` links. It connects Turn 2 upward to Turn 1 (`run-20261210T222300Z-5c5d188a`) and downward to Turn 3 (`run-20261210T222304Z-1107d0f3`).

![Run Overview tab for Turn 2 showing mode strict, 98 events, 48 spans, green Verified evidence banner, Run Metadata, and Run Lineage Tree linking Turn 1 parent and Turn 3 child.](assets/benefits-navigator-tour/09-provui-run-overview.png)

Switch to **Timeline & Payloads** (`/runs/{run_id}/events`) to see how the `benefits-v1` worker caught the conflict inside the sandbox. Every workflow step leaves three linked records in the hash chain. For event `#81` (`document_consistency_checks`), `ResourceBroker` logs `#79 access_requested` and `#80 access_granted` before `WorkflowBackend` records `#81 tool_called` (`prev: d2ec1aefa2da8978`, `Payload SHA-256: eb0f22f27e8b...`). Click **Load Verified Payload** to verify the step payload against its SHA-256 hash and view `"result": ["conflicting_structured_and_document_data"]`.

![Timeline and Payloads tab showing ResourceBroker access events and expanded #81 tool_called event for document_consistency_checks with verified JSON payload.](assets/benefits-navigator-tour/10-provui-run-events.png)

Switch to **Inputs & Outputs** (`/runs/{run_id}/io`) to inspect the exact bytes that the worker read and wrote. On the left, all nine staged inputs show green `input_verified` badges. Those badges confirm that `provrun` re-hashed each file against its catalog commit (`commit: 5ad58b39...`) before it sealed the manifest. One of those staged inputs is `benefit_config.csv` (`sha256: 7e136d4b65eed7b6`). On the right, both sealed output artifacts appear with preview and download buttons. They are `/output/response.json` (`1936 bytes`, `sha256: e5980d0c8c956351`) and `/output/response.txt` (`51 bytes`, `sha256: bb30f8d1b92f16ff`).

![Inputs and Outputs tab showing nine green input_verified staged CSV and plan files at commit 5ad58b39 and two sealed output artifacts response.json and response.txt.](assets/benefits-navigator-tour/11-provui-run-io.png)

## 8. Trace reverse lineage across online and canary runs

Suppose benefits administration finds that the `$45` Bronze HDHP row in `benefit_config.csv` was stale and asks which user answers relied on that file. Open `/data/data/acme/benefits/staging/tables/benefit_config.csv?tab=lineage`.

The **Lineage & Runs** tab queries `SqliteStore.runs_reading()` and lists all four completed runs that staged `commit: 5ad58b39...` (`7e136d4b65`). That list covers the three `online-staging` browser turns (`5c5d188a`, `d7923275`, `1107d0f3`) and the `canary-staging` API run (`5d0bdd46`). Each row shows the actor (`nav-user@acme.example`) and links directly to the run's audit workspace. Compliance teams can answer blast-radius questions across baseline and canary cohorts without scanning application logs or keeping a second database.

![Data Lineage and Runs tab for benefit_config.csv listing all four completed online-staging and canary-staging runs that staged commit 5ad58b39.](assets/benefits-navigator-tour/12-provui-data-lineage.png)
