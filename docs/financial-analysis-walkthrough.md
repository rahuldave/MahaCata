---
title: Financial analysis walkthrough
---

This walkthrough follows one seeded evaluation from raw filings to a verified model decision in `provui`. Every screenshot below comes from a live local instance seeded with `provu seed-demo --profile tutorial`.

The workspace comes from the [Financial analysis tutorials](financial-analysis-tutorial.md). Two financial analyst setups answer four linked questions about the Acme Widgets and Globex Corporation FY2025 annual reports. You compare scalar averages against blind pairwise wins, run zero-trust verification over every byte of a run, and trace compliance blast-radius questions through reverse lineage.

## Reproduce this workspace locally

Start a local versioned S3 mock, seed the tutorial workspace, add a local user, and run `provu serve`.

```bash
export AWS_ACCESS_KEY_ID=demo
export AWS_SECRET_ACCESS_KEY=demo
export AWS_DEFAULT_REGION=us-east-1
uv run moto_server -p 5055 &
uv run provu seed-demo --dir /tmp/mahacata-tutorial --s3-endpoint http://127.0.0.1:5055 --profile tutorial
uv run provu user add --file /tmp/mahacata-tutorial/users.yaml \
  --id alice --actor alice@acme.example --name "Alice Analyst" --org acme \
  --roles researcher,systems,compliance,executive,user
export PROVUI_USERS_FILE=/tmp/mahacata-tutorial/users.yaml
export PROVUI_SESSION_SECRET="replace-with-a-long-random-secret"
uv run provu serve --port 8000 \
  --catalog /tmp/mahacata-tutorial/provcat.yaml --catalog-writable \
  --catalog-cache /tmp/mahacata-tutorial/cache \
  --evidence-db /tmp/mahacata-tutorial/evidence.db \
  --runs-root /tmp/mahacata-tutorial/runs
```

`provu seed-demo --profile tutorial` writes `provcat.yaml` and commits the annual reports, prompts, skills, reference answers, and manifests to versioned storage. It then runs the four-question diamond sweep, invokes automated judges, and checks every run with `verify_run()`.

## 1. Project and app workspace with the Footnote 1 filing

Every workflow in MahaCata starts inside a 4-segment `project://` workspace. Open `/projects/acme/finance/dev/annual-report-analysis` to view the project root and its config digest (`sha256: c407ec11606b`). The page shows scoped tabs for **Apps**, **Prompts**, **Skills**, and **Answers**, plus the four progressive tutorial experiments linked underneath.

![Project view for project://acme/finance/dev/annual-report-analysis showing linked tutorial experiments and scoped asset tabs.](assets/financial-walkthrough/01-project.png)

The project contains a 5-segment user-facing app at `app://acme/finance/dev/annual-report-analysis/workbench`. An app separates what end users invoke from the candidate experiments that researchers compare. It binds an immutable governance `profile_pin`, declares allowed surfaces (`react_app` and `cli`), and points steady-state runs at `default_experiment` (`tutorial-dag`).

![App Overview tab for app://acme/finance/dev/annual-report-analysis/workbench showing active status, surfaces and entrypoints, default experiment, and linked experiments.](assets/financial-walkthrough/02-app.png)

The catalog stores source documents under `data://` with content-addressed commits. Open `data://acme/finance/dev/reports/acme_annual_report.txt` (`9,098 bytes`, `sha256: 1a2a9deace42ce9b`, commit `43a4ccb0`) to inspect the Footnote 1 discrepancy in the filing.

The CEO letter says revenue "crossed $142 million," and Financial Highlights round FY2025 revenue to `$142.3M`. Audited Footnote 1 restates exact FY2025 revenue to `$142.28M` (and Globex's report has the same split between `$287.6M` and `$287.64M`). That two-hundredths difference shifts Acme's operating margin (`$21.7M` divided by revenue) from `15.2%` to the reported `15.3%`.

![Data preview of data://acme/finance/dev/reports/acme_annual_report.txt showing file size, SHA-256 digest, and the opening CEO letter of the Acme FY2025 filing.](assets/financial-walkthrough/03-filing.png)

## 2. Diamond DAG sweep and versioned skills

`tutorial-dag` links four questions into a diamond dependency graph in `sweep.yaml`. Open `/evaluations/acme/finance/dev/annual-report-analysis/tutorial-dag/config/sweep` to inspect the pinned `agent://` setups (`analyst-v1` and `analyst-v2`). The page also shows the green `Lint passed.` banner from `lint_sweep_spec()` and the live three-wavefront DAG preview.

- **Wavefront 1:** `company_overview` and `product_segments` run in parallel over both annual reports.
- **Wavefront 2:** `revenue_analysis` depends on `company_overview` and stages its committed output artifact as a pinned `run://` input.
- **Wavefront 3:** `strategic_outlook` joins both `revenue_analysis` and `product_segments` to synthesize growth and risk.

![Sweep configuration editor showing Lint passed banner, pinned sweep.yaml setups, and the 4-node 3-wavefront Live Sweep DAG Preview.](assets/financial-walkthrough/04-sweep-dag.png)

`analyst-v1` runs `openai/gpt-4o-mini` with no skills. `analyst-v2` runs `anthropic/claude-sonnet-4` with two versioned `skill://` folders (`numerical-verification` and `financial-calculator`) staged read-only at `/skills/` inside every run. Inspect `skill://acme/finance/dev/annual-report-analysis/tutorial-dag/financial-calculator/SKILL.md` (`1,529 bytes`, `sha256: a2905c03d5a8593c`) for the ratio guidelines. They instruct the agent to verify both `$142.3M` and Footnote 1's `$142.28M` rather than guessing in prose.

![Preview of skill://acme/finance/dev/annual-report-analysis/tutorial-dag/financial-calculator/SKILL.md showing parameters and ratio guidelines.](assets/financial-walkthrough/05-skills.png)

## 3. Eval Workbench scores and pairwise wins

Open the Eval Workbench **Info** tab at `/evaluations/acme/finance/dev/annual-report-analysis/tutorial-dag/info`. It summarizes all 8 completed runs (4 per setup), with `78ms` p50 and `83ms` p95 latency. Total offline USD cost is `$0.001374`, computed from pinned `model.yaml` rates.

On the leaderboard, `analyst-v1` (`$0.000054`) edges `analyst-v2` (`$0.001320`) on scalar composite score (`78.0%` vs `77.1%`). In the Pairwise Win Matrix below it, `analyst-v2` sweeps `analyst-v1` `3W-0L` (`1543.8` vs `1456.3` Elo). Click any DAG node or win-matrix cell to filter the run list and inspect the gap.

![Eval Workbench Info tab showing 8 runs, $0.001374 total cost, analyst-v1 vs analyst-v2 leaderboard, Question Workflow DAG, and 3W-0L Pairwise Win Matrix.](assets/financial-walkthrough/06-eval-info.png)

Switch to **Runs & Stepper** (`/evaluations/.../tutorial-dag/runs`) to list all 8 child runs. Each row shows the pinned model commit, composite percentage, per-run USD cost, purple `1 Elo` badges, and amber `disagree` pills. The two `disagree` pills mark the cells where a human reviewer and the automated LLM judge scored differently (`v2.strategic_outlook` and `v1.product_segments`).

![Eval Workbench Runs tab listing all 8 tutorial-dag runs with pinned model commits, composite scores, cost, latency, Elo badges, and disagree flags.](assets/financial-walkthrough/07-eval-runs.png)

Click `revenue_analysis` for `analyst-v2` to open the Run Detail Stepper. The top left lists all 5 pinned inputs (both annual reports, the upstream `company_overview` response, and both skills). Below the inputs, the rendered answer cites `$142.3M (audited restated figure $142.28M per Footnote 1)` and a `15.3%` operating margin.

Four assessments appear on the right. They are `has_exact_figures = 1` (deterministic code check), `accuracy = 1` (human), `accuracy = 1` (LLM judge, marked `Agree`), and `reference_f1 = 0.4141` against the committed `answer://` gold text. Expand **Judge Trace (1)** at the bottom left to audit the evaluator run. `financial-accuracy-judge` ran as its own `provevi` run (`run-20261210T133518Z-5834d8be`), with its own timeline, model, token counts, and `$0.000330` cost.

![Run Detail Stepper for analyst-v2 revenue_analysis showing 5 pinned inputs, rendered Footnote 1 output, 4 stacked assessments, and expanded Judge Trace.](assets/financial-walkthrough/08-judge-trace.png)

## 4. Zero-trust verification and catalog-first replay

From any run in the stepper, open the seven-tab Run Evidence Workspace (`/runs/{run_id}/overview`). Click **Verify Evidence** to run `provevi.verify_run()` against the run's hash chain, local outputs, committed `s3-demo://` catalog bundle, and pinned `experiment.yaml` commit. The green banner (`Verified: hash chain, outputs, bundle and pinned experiment match.`) confirms that none of those checked artifacts changed since the run closed. Below it, the Run Lineage Tree links upward to the DAG coordinator and downward to the child judge run.

![Run Overview tab showing the green Verified banner from verify_run(), Run Metadata, and the Run Lineage Tree linking parent DAG and child judge runs.](assets/financial-walkthrough/09-verify.png)

Tab 3 (**Span Waterfall**) reconstructs all `47` events and `23` OpenTelemetry spans across `79.8 ms` from `evidence.db`. Each `ProvcatResolver` `context_resolved` (`0.1 ms`) and `snapshot_materialized` (`1.5` to `1.8 ms`) span appears in sequence, and you do not need an external APM vendor.

![Span Waterfall tab showing 23 spans across 79.8 ms including RunContext and per-input ProvcatResolver timings.](assets/financial-walkthrough/10-spans.png)

Tab 5 (**Inputs & Outputs**) shows the bytes staged into the sandbox and sealed on exit. All 5 staged inputs carry green `input_verified` badges confirming that `provrun` re-hashed every file before it sealed `manifest.json`. Item 3 is the upstream DAG handoff. `revenue_analysis` staged `company_overview`'s committed `output/response.txt` at its immutable commit pin (`a6f038b2`), alongside `/output/response.txt` (`318 bytes`, `sha256: e0c4de6db5d871ec`).

![Inputs and Outputs tab showing 5 green input_verified staged inputs including upstream DAG output and skills, plus the 318-byte output artifact.](assets/financial-walkthrough/11-io.png)

Tab 7 (**Filtered Replay**) loads all `48` verified items from `provevi.live.replay()` at `names`, `usage`, or `bodies` visibility, gated by `PermissionBroker` (`evidence.read` and `evidence.bodies`). If you delete the local worker directories, `provui` still reconstructs the full verified replay from the committed `pinned_bundle` in `provcat`. Click **Reproduce / Re-run** to generate a pinned `run.yaml` for exact re-execution.

![Filtered Replay tab showing 48 of 48 verified items at usage visibility level with names, usage, and bodies toggles.](assets/financial-walkthrough/12-replay.png)

## 5. Reverse lineage for restated filings

Suppose Acme restates Footnote 1 in its annual report next quarter and compliance asks which agent outputs relied on the old numbers. Open `/data/data/acme/finance/dev/reports/acme_annual_report.txt?tab=lineage` to run `SqliteStore.runs_reading()` for `data://acme/finance/dev/reports/acme_annual_report.txt`.

The **Lineage & Runs** tab lists all 8 DAG runs (`4` for `analyst-v1` and `4` for `analyst-v2`). Each row shows the actor, experiment, and staged commit (`commit: 43a4ccb0`, `sha256: 1a2a9deace`). Every row also links to its Run Evidence Workspace so teams can inspect or re-sweep affected answers without grepping log buckets.

![Data Lineage and Runs tab for acme_annual_report.txt listing all 8 completed runs that staged commit 43a4ccb0.](assets/financial-walkthrough/13-lineage.png)

## 6. Judge agreement and the blind Pairwise Arena

Open **Judges & Agreement** (`/evaluations/.../tutorial-dag/judges`) to check judge calibration against human reviewers. **Judge Version Progression** lists all three automated judge modes:

- `has_exact_figures` (`precision_checker`, code) scored `8/8` runs with a `100.0%` mean.
- `reference_f1` (token F1 against pinned `answer://`) scored `2` runs with a `41.4%` mean.
- `accuracy` (`anthropic/claude-sonnet-4`, LLM rubric judge) scored `8/8` runs with an `88.8%` mean.

At the top, the `3×3` confusion matrix compares human `accuracy` grades against the LLM judge across all 8 runs. Observed agreement is `75.0%` versus `31.3%` chance, for Cohen's `κ = 0.636` (substantial agreement). The two off-diagonal cells `(Human 1.0, Judge 0.8)` match the two `disagree` badges shown earlier.

![Judges and Agreement tab showing Cohen's kappa 0.636 across 8 runs, 3x3 confusion matrix, and Judge Version Progression table.](assets/financial-walkthrough/14-judges.png)

Open **Pairwise Arena** (`/evaluations/.../tutorial-dag/arena`) to see how blind comparison resolves the near-tied scalar composite. Reviewers compare `CANDIDATE A` and `CANDIDATE B` with model identities hidden and record a winner plus rationale.

1. On `company_overview`, the `claude-sonnet-4` Elo judge wrote *"Skilled v2 cites subsidiaries and executive names."*
2. On `revenue_analysis`, `reviewer@acme.example` wrote *"Skilled v2 cites audited Footnote 1 figure cleanly."*
3. On `strategic_outlook`, `reviewer@acme.example` wrote *"Stronger quantified risk synthesis."*

With a `3–0` blind sweep, `analyst-v2` reaches `1543.8` Elo over `analyst-v1` at `1456.3` Elo. Product owners can weigh that `+87.5` Elo gain in synthesis against a `24×` higher token cost per run (`$0.000330` vs `$0.0000135`). Each number links back to cryptographic run evidence.

![Pairwise Arena tab showing blind Candidate A vs Candidate B voting, Live Elo Rankings with analyst-v2 at 1543.8 over analyst-v1 at 1456.3, and recorded rationales.](assets/financial-walkthrough/15-arena.png)

## Where to go next

- Follow [Financial analysis tutorials](financial-analysis-tutorial.md) to run Tutorials 0 through 3 from the CLI and inspect custom `RunExecutor` subclasses (`CsvRetrieverExecutor` and `SummaryExecutor`).
- Read [Nouns and URIs](nouns-and-uris.md) for the complete URI resolution table and [provui](provui.md) for server configuration, roles, and API routes.
