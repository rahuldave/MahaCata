---
title: Benefits Navigator v1 to v2 migration tour
---

This tutorial migrates [Benefits Navigator](benefits-navigator-tour.md) from **v1** (upfront staging of all nine files into `/input/`) to **v2** (lock-free `NodeBlobCache` staging of five CSV tables, on-demand `provcat-ro` plan paging into `/paged/<sha256>`, and a host-brokered `mcp://` clinic directory). Both versions stay registered side by side so you can switch between them live in the web UX or CLI and compare their evidence records in `provui`.

## Separation of surfaces: Customer UX, CLI, Control Plane and Sandbox

MahaCata does not render end-user product UIs. Your product team owns its web app and CLI. `provui` is the **platform control-plane API and operator console**, and the isolated worker runs air-gapped behind the host `BrokerGateway`.

```mermaid
flowchart LR
  subgraph Clients["External Product Surfaces (owned by app team)"]
    UX["Web UX (:8010)<br/>FastAPI + HTML/JS<br/>provclient only"]
    CLIAPI["Port-free CLI (--mode api)<br/>no listening port<br/>provclient only"]
  end

  subgraph ControlPlane["MahaCata Control Plane & Operator Console"]
    PROVUI["provui (:8765)<br/>HTTP/SSE API + Operator UI<br/>NodeBlobCache + preflight_isolated_run"]
    GW["Host BrokerGateway<br/>Unix socket + SecretsManager<br/>provcat-ro + mcp:// guardrails"]
  end

  subgraph Sandbox["Air-Gapped Worker (bwrap --unshare-net / Docker --network=none)"]
    W["benefits-v2 (pure stdlib)<br/>/input (5 CSVs) + /paged (1 plan)<br/>/tools/bin/mcp-call"]
  end

  MCP["Clinic MCP (:8020)<br/>host-injected Bearer token"]
  CLIDIR["Standalone CLI (--mode direct)<br/>no provui server; calls provrun directly<br/>(dev / educational)"]

  UX -- "HTTP + SSE (surface=react_app)" --> PROVUI
  CLIAPI -- "HTTP + SSE (surface=cli)" --> PROVUI
  PROVUI -- "spawn + bind /run/mahacata/broker.sock" --> W
  W -- "mcp-call over UDS" --> GW
  GW -- "host-only Bearer + max_rows=2" --> MCP
  CLIDIR -. "same NodeBlobCache + BrokerGateway" .-> W
```

| Surface | Port | Imports | Role |
|---|---|---|---|
| Benefits Navigator UX (`benefits_navigator.web.app`) | `:8010` | `provclient` only | End-user web app with live `v1` / `v2` architecture switcher and deep links into `provui`. |
| Benefits CLI (`python -m benefits_navigator.cli --mode api`) | None | `provclient` only | Port-free terminal client submitting `surface="cli"` runs over HTTP and SSE to `provui`. |
| Standalone CLI (`--mode direct`) | None | `provcat`, `provevi`, `provrun` | Local on-machine runner with no `provui` server. Enforces the same profile, sandbox and gateway rules. |
| MahaCata `provui` (`provu serve`) | `:8765` | MahaCata core | Control-plane API, pre-lease preflight, worker launcher and operator audit console. |

## What changes from v1 to v2

| Dimension | Benefits Navigator v1 (`benefits-v1`) | Benefits Navigator v2 (`benefits-v2`) |
|---|---|---|
| Code package | `code+pkg://acme/benefits/staging/benefits-v1` | `code+pkg://acme/benefits/staging/benefits-v2` |
| App & profile | `app://.../web` (`navigator-app`) | `app://.../web-v2` (`navigator-app-v2`, adds `mcp` scheme, `cli` surface and MCP allowlists) |
| Upfront `/input/` files | 9 files (5 CSVs + all 4 plan `.txt` docs) | 5 files (5 CSV tables only, CoW-cloned from `NodeBlobCache`) |
| Plan document read | Pre-staged in `/input/<plan>.txt` | Demand-paged via `/tools/bin/mcp-call provcat-ro provcat.stage` into `/paged/<sha256>` (`role="paged"`) |
| External clinic lookup | None | Brokered `mcp://acme/benefits/staging/provider-lookup` (`max_rows=2`, host-only `BENEFITS_CLINIC_TOKEN`) |
| Evidence confidence | 9 `parsed` workflow steps | 2 host-verified `observed` MCP tool calls + 9 `parsed` workflow steps |

## Run the full migration tour

Run the self-contained script from the repository root. It bootstraps both `v1` and `v2`, starts the local clinic MCP server (`:8020`), `provui` (`:8765`, with `--node-cache` and `--allow-loopback-mcp`) and the stateless UX (`:8010`), runs all five steps, and stops the servers on exit.

```bash
bash tours/benefits-migration/run.sh
```

To keep all three services running while you click around in your browser, start them directly and stop them later:

```bash
bash tours/benefits-migration/start.sh /tmp/mahacata-benefits-migration
# Open http://127.0.0.1:8010 (Benefits UX) and http://127.0.0.1:8765 (provui Control Plane)
bash tours/benefits-migration/stop.sh /tmp/mahacata-benefits-migration
```

## Step 1: Run v1 baseline in the stateless UX (`:8010`)

Bootstrap seeds both `benefits-v1` and `benefits-v2` into one staging workspace. Select **v1: Upfront /input/ (9 files)**, sign in as `nav_user` (`demo-nav-pass-123`), pick **Gold PPO in-network ($35 copay)** (`M001`, `P001`), and submit.

```json
{
  "app_uri": "app://acme/benefits/staging/navigator/web",
  "arch_mode": "v1",
  "code_pkg": "code+pkg://acme/benefits/staging/benefits-v1",
  "coverage": "conditional",
  "estimate": {
    "amount": "35",
    "basis": "per_visit_copay_only",
    "currency": "USD"
  },
  "run_id": "run-20261215T120423Z-ec28c094",
  "step_count": 9,
  "verified": true
}
```

In `v1`, all nine catalog files (five CSV tables plus all four plan summaries) are copied into `/input/` before the worker starts, and all nine recorded steps carry `[parsed]` confidence.

![Benefits Navigator UX running in v1 mode showing the active v1 Architecture Mode pill, Gold PPO $35 copay result, nine parsed workflow steps, and verified bundle commit.](assets/benefits-migration-tour/01-ux-v1-baseline.png)

## Step 2: Switch live to v2 (`NodeBlobCache` + `provcat-ro` + `BrokerGateway` MCP)

Click **v2: NodeBlobCache + provcat-ro + MCP** in the same browser session, pick **Bronze HDHP document conflict (escalates)** (`M003`, `P001`), and submit. The stateless UX switches the request to `app://acme/benefits/staging/navigator/web-v2`, sends only the five CSV tables in `agent.inputs`, and declares `mcp_servers: ["mcp://acme/benefits/staging/provider-lookup"]` and `provcat_ro_prefixes: ["data://acme/benefits/staging/plans"]`.

```json
{
  "app_uri": "app://acme/benefits/staging/navigator/web-v2",
  "arch_mode": "v2",
  "clinics_truncated": true,
  "code_pkg": "code+pkg://acme/benefits/staging/benefits-v2",
  "coverage": "needs_review",
  "escalation_recommended": true,
  "issues": [
    "conflicting_structured_and_document_data"
  ],
  "nearby_clinics": [
    "Pacific Bay PT & Sports",
    "Redwood Physical Therapy"
  ],
  "observed_mcp_tools": [
    "provcat.stage",
    "lookup_clinic"
  ],
  "paged_plan_path": "/paged/21dd094a2b5224653a47c268e8ae30158fe1042944a2ba1a7a8a829f0cd8c5e7",
  "paged_plan_uri": "data://acme/benefits/staging/plans/acme_bronze_hdhp_2026.txt",
  "parent_run": "run-20261215T120423Z-ec28c094",
  "run_id": "run-20261215T120424Z-80c252ae",
  "staged_input_count": 5,
  "verified": true
}
```

Inside `bwrap --unshare-net`, `worker_v2.py` reads `members.csv` from `/input/`, discovers member `M003` holds `acme_bronze_hdhp_2026`, and invokes `/tools/bin/mcp-call provcat-ro provcat.stage` to demand-page only that one plan into `/paged/21dd094a...`. It then calls `/tools/bin/mcp-call provider-lookup lookup_clinic` for region `west`. The host `BrokerGateway` injects `BENEFITS_CLINIC_TOKEN` on the host (never inside the sandbox), caps the three upstream clinics to two rows (`max_rows=2`), and emits two green `[observed]` tool events alongside the nine `[parsed]` workflow steps.

![Benefits Navigator UX running in v2 mode showing the Spec 2 Runtime Evidence panel with 5 upfront CSVs, demand-paged Bronze HDHP plan under /paged/, 2 max_rows-capped nearby clinics, and green observed MCP step pills.](assets/benefits-migration-tour/02-ux-v2-migrated.png)

## Step 3: Compare v1 vs v2 evidence, `role="paged"`, reverse lineage and reruns in `provui`

Run the comparison helper against `evidence.db` to inspect the exact difference between the `v1` and `v2` runs:

```bash
uv run python tours/benefits-migration/tour_steps.py compare /tmp/mahacata-benefits-migration
```

```json
{
  "rerun_v2_inputs": [
    "members.csv",
    "benefit_config.csv",
    "eligibility.csv",
    "provider_directory.csv",
    "accumulators.csv"
  ],
  "rerun_v2_mcp_servers": [
    "mcp://acme/benefits/staging/provider-lookup"
  ],
  "rerun_v2_provcat_ro_prefixes": [
    "data://acme/benefits/staging/plans"
  ],
  "runs_reading_bronze_includes_v1": true,
  "runs_reading_bronze_includes_v2": true,
  "v1_run_id": "run-20261215T120423Z-ec28c094",
  "v1_upfront_input_count": 9,
  "v2_observed_mcp_calls": [
    {
      "confidence": "observed",
      "server": "provcat-ro",
      "tool": "provcat.stage"
    },
    {
      "confidence": "observed",
      "server": "provider-lookup",
      "tool": "lookup_clinic"
    }
  ],
  "v2_paged_inputs": [
    {
      "agent_path": "/paged/21dd094a2b5224653a47c268e8ae30158fe1042944a2ba1a7a8a829f0cd8c5e7",
      "role": "paged",
      "uri": "data://acme/benefits/staging/plans/acme_bronze_hdhp_2026.txt"
    }
  ],
  "v2_run_id": "run-20261215T120424Z-80c252ae",
  "v2_upfront_input_count": 5
}
```

Open the `v2` run in `provui` (`:8765`, signed in as `operator` / `demo-ops-pass-123`):

1. **Tab 5 (Inputs & Outputs)** lists only the five CSV tables with green `input_verified` badges under `/input/`, followed by `acme_bronze_hdhp_2026.txt` with an amber `paged` badge at `/paged/21dd094a...`. Reverse lineage (`runs_reading(bronze_uri)`) still finds the `v2` run, while `build_rerun_spec()` excludes `role="paged"` rows and preserves `mcp_servers` and `provcat_ro_prefixes`.

![provui Tab 5 Inputs and Outputs on the v2 run showing five CSV tables staged under /input/ with input_verified badges and the sixth entry acme_bronze_hdhp_2026.txt marked with an amber paged badge at /paged/.](assets/benefits-migration-tour/03-provui-v2-inputs-paged.png)

2. **Tab 2 (Timeline & Payloads)** records every broker grant (`#40` to `#43` for `provider-lookup` and `provcat-ro`), `#50 input_staged ProvcatReadOnlyMcp`, `#51 tool_called mcp:provcat-ro` (`observed`), and the worker's `TraceImporter` (`parsed`) steps.

![provui Tab 2 Timeline and Payloads on the v2 run showing ResourceBroker grants for provider-lookup and provcat-ro, ProvcatReadOnlyMcp input_staged, host-observed mcp:provcat-ro tool_called, and TraceImporter parsed steps.](assets/benefits-migration-tour/04-provui-v2-timeline-observed.png)

3. **Apps -> `web-v2` -> Profile** displays `profile://acme/benefits/staging/navigator-app-v2` inheriting `base-app-v2`. It sets `network_mode: "none"`, includes `mcp` in `allowed_schemes`, allows the exact `mcp://acme/benefits/staging/provider-lookup` and `mcp://acme/benefits/staging/provcat-ro` URIs in `allowed_mcp_servers`, lists both `benefits-v1` and `benefits-v2` in `allowed_code_uris`, and allows `react_app`, `api` and `cli` surfaces.

![provui App Profile view for app://acme/benefits/staging/navigator/web-v2 showing profile://acme/benefits/staging/navigator-app-v2 with network_mode none, mcp scheme, provider-lookup and provcat-ro allowlists, and benefits-v1 and benefits-v2 code URIs.](assets/benefits-migration-tour/05-provui-v2-app-profile.png)

## Step 4: Port-free CLI via the control-plane API (`--mode api`)

Not every product surface runs on a web port. A CLI client talks to `provui` through `provclient.PlatformClient` with `surface="cli"` and opens no local listening port:

```bash
uv run python -m benefits_navigator.cli \
  --mode api \
  --arch v2 \
  --provui-url http://127.0.0.1:8765 \
  --member M001 \
  --provider P001 \
  --question "Is physical therapy covered in-network and what clinics are nearby?"
```

Real output from the tour:

```text
Mode:        api (surface=cli, arch=v2)
Run ID:      run-20261215T120425Z-e2ff0b74
App:         app://acme/benefits/staging/navigator/web-v2
Verified:    True (local:///runs/acme/benefits/staging/navigator/online-staging/run-20261215T120425Z-e2ff0b74?at=commit:d0c3b6a02125f55447b926fdd3142fc41ec06c9f83c0e4bfbd3da6c57f58fe09)
Coverage:    conditional (escalation=False)
Answer:      The structured rule lists a $35 in-network copay and a 20-visit annual limit. Plan terms and remaining visits must still be verified.
Paged plan:  /paged/c6cb2403a1ecd8090700d314035329bf7dd5e12b7ac4468dc4aac2663b020030 (data://acme/benefits/staging/plans/acme_gold_ppo_2026.txt)
Clinics:     Acme Metro PT — Midtown, Harbor Spine & Rehab [capped by max_rows=2]
Audit URL:   http://127.0.0.1:8765/runs/run-20261215T120425Z-e2ff0b74
```

Notice that `app://acme/benefits/staging/navigator/web` (`v1`) still rejects `surface="cli"` because its profile allows only `react_app` and `api`, while `web-v2` explicitly opts into `cli` alongside `react_app` and `api`.

## Step 5: Standalone on-machine CLI without `provui` (`--mode direct`)

In production, CLIs talk to the remote `provui` control plane (`--mode api`). For local debugging or understanding how the stack works without an HTTP control-plane server, `--mode direct` calls `provrun.run_agent()` directly against the local workspace with `NodeBlobCache`, `BrokerGateway`, `provcat-ro`, and `verify_run()`:

```bash
BENEFITS_CLINIC_TOKEN=benefits-clinic-host-secret-42 \
uv run python -m benefits_navigator.cli \
  --mode direct \
  --arch v2 \
  --workspace /tmp/mahacata-benefits-migration \
  --member M004 \
  --provider P001 \
  --question "Does Platinum EPO require prior authorization for physical therapy?"
```

Real output from the tour:

```text
Mode:        direct (surface=cli, arch=v2)
Run ID:      run-20261215T120426Z-c8a00072
App:         app://acme/benefits/staging/navigator/web-v2
Verified:    True (local:///runs/acme/benefits/staging/navigator/online-staging/run-20261215T120426Z-c8a00072?at=commit:a55d71d3d9cdb22a0d092c969226526a2aa8626ca7058b8c9fd1d6a950351373)
Coverage:    conditional (escalation=True)
Answer:      A physical therapy benefit exists, but prior authorization must be verified.
Paged plan:  /paged/ba1ab19dae64312bf79e1aa6889207b5acdba66a5ce927272ae244f97eb7a1d6 (data://acme/benefits/staging/plans/acme_platinum_epo_2026.txt)
Clinics:     Peachtree PT Associates, Magnolia Rehab & Spine [capped by max_rows=2]
```

Even with no `provui` server running, the exact same governance profile (`navigator-app-v2`), `bwrap --unshare-net` sandbox, `provcat-ro` pager, host `BrokerGateway` (`max_rows=2`), and strict bundle verification run locally and write to the same `evidence.db`.

## Running `benefits-v2` in Docker

The same `examples/benefits_navigator/Dockerfile` copies both `worker.py` (`v1`) and `worker_v2.py` (`v2`). Pass either a cataloged `image://` URI or a digest-pinned OCI reference (`<image>@sha256:...`) to `benefits_navigator.bootstrap --container-image` and `benefits-v2` runs in `single_container` mode (`--network=none`, `--read-only`, `--cap-drop=ALL`) with the same `/run/mahacata/broker.sock`, `/tools/bin/mcp-call`, and `/paged` mounts. See [Cataloged container images](images.md).

## Where each migration piece lives

| Component | File |
|---|---|
| Shared `v1` and `v2` URI constants | `examples/benefits_navigator/src/benefits_navigator/schema.py` |
| Pure-stdlib `benefits-v2` worker (`provcat-ro` + `provider-lookup`) | `examples/benefits_navigator/src/benefits_navigator/worker_v2.py` |
| Local clinic directory MCP server (`max_rows=2` + Bearer auth) | `examples/benefits_navigator/src/benefits_navigator/clinic_mcp.py` |
| Dual `v1` + `v2` workspace bootstrapper (`NodeBlobCache` + `mcp.yaml`) | `examples/benefits_navigator/src/benefits_navigator/bootstrap.py` |
| Stateless UX with live `v1`/`v2` switcher (`provclient` only) | `examples/benefits_navigator/src/benefits_navigator/web/app.py`, `index.html`, `ui.js` |
| Port-free CLI (`--mode api` and `--mode direct`) | `examples/benefits_navigator/src/benefits_navigator/cli.py` |
| Runnable migration tour and regression tests | `tours/benefits-migration/run.sh`, `tour_steps.py`, `packages/provrun/tests/test_benefits_migration_tour.py` |
