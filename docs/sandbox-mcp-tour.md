---
title: A runnable tour of sandboxes, brokered MCP and demand paging
---

This tour runs the Benefits Navigator worker inside Linux `bwrap` and hardened Docker without host workflow plugins. It registers a Model Context Protocol (MCP) service behind the host broker gateway and calls it from a network-isolated worker. It then demand-pages plan documents through the built-in `provcat-ro` service and checks reverse lineage and rerun isolation. Steps 1, 2, 4, 5 and 6 run offline with no model key and no Docker daemon. Step 3 is optional and runs the same worker inside a local Docker image.

A script, `tours/sandbox-mcp/run.sh`, runs the steps and prints each command before its output. The output below comes from that script with `--docker`. Run IDs and commit hashes differ on each run. [The provrun tour](provrun-tour.md) covers catalog snapshots, evidence chains and telemetry first, and [Benefits Navigator tour](benefits-navigator-tour.md) walks through the web interface and operator views.

## Terms

| Term | Meaning |
|---|---|
| code package (`code+pkg://`) | A versioned catalog folder holding worker source code and a `code.yaml` manifest that declares how `provrun` launches it. |
| `provrun-worker-v1` | The file-based wire protocol between `provrun` and an isolated worker: `/input/_request.json` in, `/output/response.json` and NDJSON step events out. |
| `NodeBlobCache` | A lock-free, content-addressed cache on a worker host that stores immutable blobs and trees without sharing inodes with run folders. |
| copy-on-write staging | Copying staged input files from the cache into `/input/` with distinct inodes (reflink where the filesystem supports it, full copy otherwise, never hardlinks) and `0444` permissions. |
| `bwrap` (`bubblewrap`) | The Linux user-namespace sandbox that isolates the worker filesystem and drops network access with `--unshare-net`. |
| `sandbox-exec` (Seatbelt) | The macOS sandbox launcher that uses a Seatbelt profile to restrict filesystem writes and network access for local development. |
| `BrokerGateway` | The host-side HTTP server bound to a Unix domain socket inside the sandbox at `/run/mahacata/broker.sock`. It checks policy, injects credentials and logs observed tool events. |
| `mcp-call` | The pure-stdlib helper staged at `/tools/bin/mcp-call` inside a sandbox so isolated workers can call brokered MCP tools over `/run/mahacata/broker.sock`. |
| `provcat-ro` | The built-in read-only MCP handler that lists, searches, reads line ranges from, and stages catalog files into `/paged/<digest>`. |
| `role="paged"` | The marker saved in `provevi_events.data` for `input_staged` events written during `provcat-ro` demand paging and returned by `SqliteStore.inputs()`. Reverse lineage includes it; rerun specs and sweep gap-fill ignore it. |

## Before you start

You need Python 3.13, [uv](https://docs.astral.sh/uv/), `bash` and Linux `bwrap` (`bubblewrap`). For optional Step 3, you also need Docker and a built local worker image.

1. Clone the repository and enter its top folder. Run every command from there.

   ```bash
   git clone https://github.com/rahuldave/MahaCata
   cd MahaCata
   ```

2. Install the packages.

   ```bash
   uv sync
   ```

3. Build the Benefits Navigator worker image only if you want to run Step 3 with `--docker`.

   ```bash
   docker build -t mahacata/benefits-navigator-worker:local examples/benefits_navigator
   ```

## Run the whole tour

Run the offline script (Steps 1, 2, 4, 5 and 6). It takes about 5 seconds.

```bash
bash tours/sandbox-mcp/run.sh
```

Add `--docker` to include Step 3, which executes the same worker inside a hardened Docker container.

```bash
bash tours/sandbox-mcp/run.sh --docker
```

The script creates a fresh scratch directory, runs each step in order, and deletes the scratch directory on exit.

## Or run it step by step

1. Start the tour in your shell.

   ```bash
   source tours/sandbox-mcp/start.sh
   ```

   The script does these things:

   - It creates `/tmp/sandbox-mcp-tour`, or the folder named in `TOUR_DIR`. It stops with an error if the folder already exists or if you already started the tour in the same shell.
   - It clears catalog and telemetry environment variables (`PROVCAT_*`, `PROVRUN_*`, `OTEL_*`, `LOGFIRE_*`, `MLFLOW_*`) so your host setup does not affect the tour.
   - It saves the old values in an unexported shell variable so `stop.sh` can restore them cleanly.

2. Copy each command from Steps 1 through 6 into the same shell, in order. Copy only the text after `$ `.

3. Stop the tour in the same shell when you finish.

   ```bash
   source tours/sandbox-mcp/stop.sh
   ```

   It restores the saved environment variables and removes the scratch folder, even when staged files carry mode `0444`.

## The tour's files

| File | What it is |
|---|---|
| `tours/sandbox-mcp/run.sh` | Runs the tour from start to finish and prints each command before its output. Accepts `--docker` for Step 3. |
| `tours/sandbox-mcp/start.sh`, `stop.sh` | Set up and tear down the scratch folder and clean environment for interactive runs. |
| `tours/sandbox-mcp/tour_steps.py` | Implements the six tour subcommands (`bootstrap`, `run-bwrap`, `run-docker`, `broker-mcp`, `provcat-ro`, `lineage`) against the real `examples/benefits_navigator` package. |
| `examples/benefits_navigator/Dockerfile` | Minimal non-root Python 3.13 container image for Step 3 (`mahacata/benefits-navigator-worker:local`). |

## Step 1: Bootstrap Benefits Navigator and inspect code+pkg://

Bootstrap a fresh Benefits Navigator workspace with both local sandbox (`local_uv`) and container (`container`) runtime targets in `code.yaml`. The Benefits Navigator package registers no `provrun.workflows` entry point on the host. `provrun` resolves its code from the catalog instead.

```
$ uv run python tours/sandbox-mcp/tour_steps.py bootstrap "$TOUR_DIR"
{
  "benefits_v1_in_host_entry_points": false,
  "code_pkg_pin": "code+pkg://acme/benefits/staging/benefits-v1?at=commit:4bfe8fee4ba58be6b7347279593e212ce4c30b79d3eeda5b56202f5b732a44f2",
  "container_attestation": "mounted_source",
  "container_image": "mahacata/benefits-navigator-worker:local",
  "local_uv_sandbox": "bwrap",
  "members_snapshot_sha256": "601a43d9a047202a...",
  "node_blob_cache_snapshots": 2,
  "wire_protocol": "provrun-worker-v1"
}
```

**What happened:**
- `bootstrap_workspace` committed the Benefits Navigator tables, plan documents, governance profiles, and `code+pkg://acme/benefits/staging/benefits-v1` (source tree plus `code.yaml`) into a versioned local catalog.
- `benefits_v1_in_host_entry_points` is `false`: `provrun` holds no host-side plugin code for Benefits Navigator.
- `code.yaml` declares `local_uv.sandbox: bwrap`, `container.image: mahacata/benefits-navigator-worker:local` (with `attestation: mounted_source`), and `wire_protocol: provrun-worker-v1`.
- Reading `code.yaml` and taking a snapshot of `members.csv` through `NodeBlobCache` stored 2 immutable file snapshots in the lock-free host cache.

## Step 2: Run the Benefits Navigator worker in Linux bwrap

Execute a strict run of `code+pkg://acme/benefits/staging/benefits-v1` through `run_agent(..., runtime="bwrap", backend=WorkflowBackend())`. The worker checks Physical Therapy coverage for member `M001` with provider `P001` on `2026-11-04`, offline inside `bwrap --unshare-net`.

```
$ uv run python tours/sandbox-mcp/tour_steps.py run-bwrap "$TOUR_DIR"
{
  "bundle_verified": true,
  "coverage": "conditional",
  "distinct_inodes_verified": true,
  "escalation_recommended": false,
  "estimate": {
    "amount": "35",
    "basis": "per_visit_copay_only",
    "currency": "USD"
  },
  "input_mode_octal": "0o444",
  "parsed_worker_steps": [
    "lookup_members",
    "lookup_benefits",
    "lookup_eligibility",
    "lookup_provider",
    "lookup_accumulator",
    "structured_record_checks",
    "plan_document_retrieval",
    "document_consistency_checks",
    "deterministic_benefits_composer"
  ],
  "run_id": "run-20261213T213930Z-2138e75f",
  "runtime": "bwrap (--unshare-net)",
  "status": "completed"
}
```

**What happened:**
- `WorkflowBackend` resolved the pinned `code+pkg://` manifest and copied inputs from `NodeBlobCache` into `/input/` with distinct inodes (`distinct_inodes_verified: true`, mode `0o444`).
- `bwrap --unshare-net` mounted `/code`, `/input`, `/output` and `/scratch` with no network interfaces. Optional `/paged` and `/tools/bin` mounts stay absent until a run enables demand paging or brokered MCP (Steps 4 and 5).
- The pure-stdlib worker imported nothing from `provcat`, `provevi` or `provrun`. It wrote `/output/response.json` (`coverage: "conditional"`, `$35` per-visit copay) and 9 `provrun-worker-v1` step events.
- The host ingested those NDJSON events as `confidence: "parsed"` `tool_called` events, sealed the run bundle into `run://`, and verified the evidence chain (`bundle_verified: true`).

### Differences on macOS (`sandbox-exec`)

Linux hosts run `local_uv` workers in `bwrap` (`bubblewrap`). macOS hosts lack Linux user namespaces. When a package declares `local_uv.sandbox: sandbox_exec` in `code.yaml` (or a lenient run sets `settings={"sandbox": "sandbox_exec"}`), `provrun` checks `probe_sandbox_exec()` as a preflight and runs the worker under macOS `sandbox-exec` (Seatbelt):

| Aspect | Linux `bwrap` | macOS `sandbox-exec` (Seatbelt) |
|---|---|---|
| Filesystem view | Mount namespace remaps run folders to `/code`, `/input`, `/output` and `/scratch` (plus `/paged` and `/tools/bin` when enabled). | Host paths stay visible for read-only system libraries; the Seatbelt profile allows `file-write*` to `output`, `scratch`, optional `workspace_dir` and `/dev/null`, plus `file-write-data` on `events.ndjson`, and denies `file-read-data` outside approved prefixes. |
| Network isolation | `--unshare-net` creates an empty network namespace with no external interfaces. | `(deny network*)` blocks outbound TCP and UDP while permitting the Unix domain socket for `BrokerGateway`. |
| Broker socket access | Host binds the socket at `/run/mahacata/broker.sock` inside the mount namespace. | Seatbelt allows `network-outbound` to the host Unix socket path passed in `PROVRUN_BROKER_SOCKET`. |
| Production parity | Strict local dev sandbox on Linux; identical mount layout to Docker. | Convenient local dev sandbox on macOS; use Docker (Step 3) for container rootfs and Linux kernel parity. |

## Step 3: Run the same worker in hardened Docker

Run the identical `code+pkg://` manifest and prompt inside a hardened Docker container (`--read-only --cap-drop=ALL --security-opt=no-new-privileges:true --pids-limit=256 --network=none --user 1000:1000`). This step runs when you pass `--docker` to `run.sh`. Because the local image uses a mutable tag (`:local`) rather than a registry `@sha256:` digest, the step sets `mode="lenient"`. It still enforces every container flag and verifies the sealed bundle.

```
$ uv run python tours/sandbox-mcp/tour_steps.py run-docker "$TOUR_DIR"
{
  "bundle_verified": true,
  "coverage": "conditional",
  "image": "mahacata/benefits-navigator-worker:local",
  "matches_bwrap_output": true,
  "run_id": "run-20261213T213930Z-4fa94d53",
  "runtime": "docker (--read-only --cap-drop=ALL --network=none)",
  "status": "completed"
}
```

**What happened:**
- `run_agent(..., runtime="docker")` mapped `docker` to `single_container` and delegated to `run_container_worker`.
- The container mounted the same `/code`, `/input`, `/output` and `/scratch` paths with no network interface and a read-only root filesystem.
- The worker wrote byte-for-byte identical `/output/response.json` (`matches_bwrap_output: true`) and a verified evidence bundle (`bundle_verified: true`).

## Step 4: Call a brokered MCP service via BrokerGateway and mcp-call

Register a catalog manifest at `mcp://acme/benefits/staging/provider-lookup` with `allowed_tools: ("lookup_clinic",)`, `max_rows: 2`, and a host-only bearer credential (`env:TOUR_CLINIC_API_KEY`). Then start a `--unshare-net` `bwrap` worker that calls `/tools/bin/mcp-call` over `/run/mahacata/broker.sock`.

```
$ uv run python tours/sandbox-mcp/tour_steps.py broker-mcp "$TOUR_DIR"
{
  "discovered_mcps": [
    "mcp://acme/benefits/staging/provider-lookup"
  ],
  "forbidden_tool_exit": 1,
  "host_injected_auth_header": true,
  "observed_tool_events": [
    "lookup_clinic"
  ],
  "rows_returned": 2,
  "total_rows_before_cap": 3,
  "truncated_by_max_rows": true,
  "upstream_secret_in_sandbox_env": false
}
```

**What happened:**
- `write_mcp` saved `mcp.yaml` under `mcp://acme/benefits/staging/provider-lookup`, and `list_mcps` discovered it from the catalog.
- Even though the worker ran with `--unshare-net`, `/tools/bin/mcp-call` reached the host `BrokerGatewayServer` over the bind-mounted Unix socket `/run/mahacata/broker.sock`.
- `BrokerGateway` checked the per-execution bearer token and verified the caller against `allowed_callers`. It injected `Authorization: Bearer host-only-secret-token-99` on the host (`upstream_secret_in_sandbox_env: false`, `host_injected_auth_header: true`), and capped the upstream response from 3 rows to 2 (`truncated_by_max_rows: true`).
- A call to `admin_delete` returned HTTP 403 (`forbidden_tool_exit: 1`) because the manifest only permits `lookup_clinic`.
- `BrokerGateway` recorded `lookup_clinic` in `provevi` as `confidence: "observed"` (host-verified, unlike worker self-reports).

## Step 5: Demand-page plans through provcat-ro into /paged/<digest>

Stage only `members.csv` up front into `/input/`, and expose the four plan documents under `data://acme/benefits/staging/plans` through the built-in `provcat-ro` handler. A restricted file at `data://acme/benefits/staging/restricted/salaries.txt` sits outside the permitted prefix list.

```
$ uv run python tours/sandbox-mcp/tour_steps.py provcat-ro "$TOUR_DIR"
{
  "grep_matches": 1,
  "input_files": [
    "_request.json",
    "members.csv"
  ],
  "paged_writable": false,
  "plans_listed": 4,
  "read_range_lines": 4,
  "restricted_denied_exit": 1,
  "run_id": "run-20261213T213933Z-15f65c71",
  "staged_agent_path": "/paged/21dd094a2b5224653a47c268e8ae30158fe1042944a2ba1a7a8a829f0cd8c5e7",
  "staged_line_count": 6
}
```

**What happened:**
- The worker started with only `_request.json` and `members.csv` in `/input/`.
- Through `/tools/bin/mcp-call provcat-ro ...`, it called `provcat.list` (4 plans), `provcat.grep` (1 match for `$60`) and `provcat.read_range` (4 lines from the Bronze plan).
- `provcat.stage` copied the Bronze plan atomically into `/paged/<sha256>` with mode `0444`.
- The worker read all 6 lines from `/paged/<sha256>`, and a write to that file failed (`paged_writable: false`).
- A request to stage `restricted/salaries.txt` outside the permitted prefix failed with exit code 1 (`restricted_denied_exit: 1`).

## Step 6: Verify reverse lineage and rerun or sweep isolation

Query `SqliteStore` for blast-radius lineage (`runs_reading`), inspect `role` returned by `SqliteStore.inputs()` and build a rerun spec (`build_rerun_spec`). Then match the run in sweep gap-fill.

```
$ uv run python tours/sandbox-mcp/tour_steps.py lineage "$TOUR_DIR"
{
  "paged_run_id": "run-20261213T213933Z-15f65c71",
  "recorded_input_roles": [
    {
      "agent_path": "/input/members.csv",
      "role": null
    },
    {
      "agent_path": "paged:grep",
      "role": "paged"
    },
    {
      "agent_path": "paged:read_range",
      "role": "paged"
    },
    {
      "agent_path": "/paged/21dd094a2b5224653a47c268e8ae30158fe1042944a2ba1a7a8a829f0cd8c5e7",
      "role": "paged"
    }
  ],
  "rerun_spec_inputs": [
    "members.csv"
  ],
  "runs_reading_bronze_includes_paged_run": true,
  "runs_reading_members_includes_paged_run": true,
  "sweep_gap_fill_matched_run": "run-20261213T213933Z-15f65c71"
}
```

**What happened:**
- `runs_reading(bronze_uri)` returned the paged run even though the Bronze plan was never in `/input/`. Every `provcat.grep`, `provcat.read_range` and `provcat.stage` call recorded an `input_staged` event with `role="paged"` in `provevi_events.data`, which the `provevi_inputs` view exposes to reverse lineage.
- `build_rerun_spec` included only `members.csv` and skipped `role="paged"` entries (keeping logical URIs in `staging`, or `?at=` pins in `dev`). So a rerun starts from the declared inputs rather than pre-staged demand-paged files.
- Sweep gap-fill matched the recorded run against `members.csv` with no false cache misses from mid-run `provcat-ro` reads.

## Using this wiring from run files, `provr` and `provui`

The tour steps above construct `BrokerGatewayServer` and `ProvcatReadOnlyMcp` directly so you can inspect every wire message. In normal runs, declare `mcp_servers` and `provcat_ro_prefixes` on `agent` in your run file (or `AgentSpec`) and let `run_agent()`, `provr run` or `provu serve` wire the gateway automatically:

```bash
uv run provr run run.yaml \
  --config provcat.yaml \
  --node-cache ./node-cache \
  --surface cli \
  --isolated \
  --allow-loopback-mcp
```

Both `provr run --isolated` and `provu serve --node-cache ./node-cache --allow-loopback-mcp` run the shared `preflight_isolated_run()` check before leasing `model://` or `mcp://` secrets, start `BrokerGatewayServer` with `/tools/bin/mcp-call` and `/paged` automatically, and render `role="paged"` badges in `provui`'s Inputs & Outputs tab.

## Where each step lives in the code

| Step | File |
|---|---|
| `code+pkg://` manifests and `code.yaml` validation | `packages/provrun/src/provrun/code_pkg.py` |
| Lock-free `NodeBlobCache` and copy-on-write staging | `packages/provcat/src/provcat/node_cache.py` and `packages/provrun/src/provrun/stagers.py` |
| Linux `bwrap` and macOS `sandbox-exec` launchers | `packages/provrun/src/provrun/sandbox_uv.py` |
| Hardened Docker worker runner | `packages/provrun/src/provrun/docker_orchestrator.py` |
| `mcp://` manifests, `BrokerGateway` and `/tools/bin/mcp-call` | `packages/provcat/src/provcat/mcp.py`, `packages/provrun/src/provrun/mcp_gateway.py` and `packages/provrun/src/provrun/mcp_cli.py` |
| Built-in `provcat-ro` demand-paging handler | `packages/provrun/src/provrun/provcat_mcp.py` |
| Automatic gateway wiring and shared pre-lease preflight | `packages/provrun/src/provrun/runner.py`, `packages/provrun/src/provrun/cli.py` and `packages/provui/src/provui/jobs_api.py` |
| `role="paged"` storage, `provui` badge, reverse lineage, reruns and sweeps | `packages/provevi/src/provevi/sqlite.py`, `packages/provrun/src/provrun/spec.py`, `packages/provrun/src/provrun/sweep.py` and `packages/provui/frontend/src/components/EvidenceWorkspace.tsx` |
| The Benefits Navigator worker and Dockerfile | `examples/benefits_navigator/src/benefits_navigator/worker.py` and `examples/benefits_navigator/Dockerfile` |
| The tour and its regression tests | `tours/sandbox-mcp/run.sh`, `tours/sandbox-mcp/tour_steps.py` and `packages/provrun/tests/test_sandbox_mcp_tour.py` |
