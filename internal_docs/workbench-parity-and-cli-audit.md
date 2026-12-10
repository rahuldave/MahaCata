# Evaluation workbench parity, YAML decomposition, and CLI-to-GUI audit

## Summary

MahaCata implements the core evaluation engine, multi-backend execution, human assessment, pairwise Elo arena, and web workbench inspired by the prior evaluation workbench, while replacing the prior evaluation workbench's single `erun.yaml` file with cataloged, version-pinned manifests. Three gaps stand out before moving to Phase 6 role panes. First, none of the prior evaluation workbench's example suites (the four progressive tutorials, `csv_retriever`, or `summary_executor`) have been ported yet. Second, the prior evaluation workbench's graphical Mermaid workflow diagram for question `depends_on` graphs is not ported yet; `provui` currently shows only a numbered text list inside the sweep launcher. Third, an audit of `provc`, `provr`, `prove`, and `provu` against all 102 `provui` API routes found 22 GUI actions with missing or partial CLI commands. The audit also found 8 auto-visibility gaps where CLI-created objects or runs do not appear automatically in the GUI.

## the prior evaluation workbench feature parity

The table below compares each the prior evaluation workbench subsystem (checked against the prior evaluation workbench baseline) with its current state in MahaCata (checked at `main` commit `e227d99`).

| the prior evaluation workbench capability | Status in MahaCata | Where it lives in MahaCata | Remaining difference or gap |
|---|---|---|---|
| Multi-question DAG (`depends_on`) | Ported | `provrun.sweep.SweepSpec`, `DagRunExecutor` | Upstream outputs stage at `/input/` instead of `/workspace/answers/` |
| Standard LLM execution (`litellm`) | Ported | `provrun.backends.litellm` | Full hash-chained evidence bundle per cell |
| ReAct agent with filesystem tools (`pydantic-react`) | Ported | `provrun.backends.pydantic_ai` (`FileSystemToolset`) | Mounts `/input`, `/output`, `/scratch`, `/skills` instead of `/docs`, `/workspace` |
| Agent skills (`skills: true`, `skill_deps`) | Partial | `provrun.runner._stage_skills`, `skill://` URIs | Stages `SKILL.md` read-only at `/skills/<name>`; no `run_skill_script` subprocess tool (Python helpers register via `ToolRegistry`) |
| Prompt `{include}` and `{file_key}` templates | Not ported | `prompt://` stores raw files only | No `{include}` file expansion or front-matter stripping during run staging |
| Rubric LLM judge (`driver: standard`) | Ported | `provrun.executors.RubricJudge`, `provr judge --model` | CLI lacks multi-criterion rubric YAML and judge `comparison_group` |
| Code judge (`driver: code`) | Partial | `provrun.executors.CodeJudge` (Python), `provr judge --contains/--regex` | No CLI option to run a custom Python code judge file like `precision_checker/test.py` |
| Reference-answer judge (`reference_answers: true`) | Partial | `provrun.executors.ReferenceJudge`, `answer://` URIs | Exposed in Python and GUI worker, not exposed in `provr judge` CLI |
| Agentic judge (`agent_kwargs`) | Partial | `provrun.executors.AgenticJudge` | Exposed in Python and GUI worker, not exposed in `provr judge` CLI |
| Pairwise Elo judge (`driver: elo`) and human arena | Ported | `provrun.executors.EloJudge`, `prove pairwise`, `prove elo`, Arena tab | Weighted human-plus-judge Elo blending (`human: 0.6`, `elo-judge: 0.4`) and `sp_version` filter are not configurable yet |
| Composite weighted scoring (`scoring.weights`) | Partial | `eval_api.py` leaderboard weights query param | Weights are not persisted in `experiment.yaml` |
| Graphical Mermaid workflow DAG in Info tab | Not ported | Only a plain `<ol>` list exists in `EvalWorkbenchView.tsx` (Jobs tab) | `parseDagEdgesFromYaml` also misses multi-line YAML `depends_on:` lists |
| Prompt, skill, and reference-answer tabs in GUI | Ported | `EvalWorkbenchView.tsx` Prompts, Skills, Answers tabs | Supports version history and "Promote response to answer" |
| Split config editor in GUI | Ported | `EvalWorkbenchView.tsx` Config tab (`experiment.yaml` and `sweep.yaml`) | Split into manifest tabs; registry models and agents live on `/models` and `/agents` |
| Human evaluation, Cohen's kappa, and saved filters | Ported | `prove assess`, `prove summary`, Eval Workbench | Full parity for scoring and inter-rater agreement |
| MLflow export (`mlflow: local`) | Ported | `prove mlflow`, `POST /api/v1/evals/mlflow-batch` | Policy-gated export of verified runs |
| Custom `retriever:` / `executor:` dotted import paths | Intentionally different | `RunExecutor` subclasses and `ToolRegistry` in Python | YAML does not load arbitrary Python module paths for security |
| Example suites (`tutorial` 0 to 3, `csv_retriever`, `summary_executor`) | Not ported | `tours/` has minimal synthetic tours; `provu seed-demo --profile workbench` has a small demo | None of the Acme and Globex financial-report tutorials or custom retriever/executor examples are ported |

## How the prior evaluation workbench's `erun.yaml` breaks into MahaCata parts

the prior evaluation workbench puts project metadata, model definitions, agent setups, input files, prompts, questions, judges, scoring weights, and Elo settings into one `erun.yaml` file inside `experiments/<user>/<name>/`. MahaCata separates those concerns so governance, model serving, reusable agents, immutable data, and experiment runs version independently under `provcat` and index into `provevi`.

```mermaid
flowchart LR
    EP["the prior evaluation workbench erun.yaml"] --> P["provcat.yaml projects: (project://)"]
    EP --> M["model.yaml (model://)"]
    EP --> A["agent.yaml (agent://)"]
    EP --> G["profile.yaml (profile://)"]
    EP --> E["experiment.yaml (experiment://)"]
    EP --> S["sweep.yaml (experiment://.../sweep.yaml)"]
    EP --> R["Assets (data://, prompt://, skill://, answer://)"]
    EP --> J["Judge runs and votes (provr judge, prove assess, prove pairwise -> SQLite)"]
```

The figure above shows how one monolithic `erun.yaml` maps into eight versioned surfaces in MahaCata. The table below maps each section of `erun.yaml` to its exact MahaCata file, URI scheme, and owner.

| `erun.yaml` section | MahaCata location | URI scheme or store | Purpose and versioning |
|---|---|---|---|
| Folder `experiments/<user>/<name>/` | `projects:` section in `provcat.yaml` (or etcd) | `project://org/domain/env/name` | Groups related experiments, agents, and online apps under one team owner |
| Governance rules (new in MahaCata) | `profile.yaml` | `profile://org/domain/env/name` | Inheritable authority tier, sandbox, broker, and evidence policy |
| `models:` | `model.yaml` | `model://org/domain/env/provider/name` | Serving endpoint, pinned snapshot ID, backend, offline pricing, allowed envs |
| `setups:` (`pydantic-react`, skills, limits) | `agent.yaml` | `agent://org/domain/env/name` | Reusable agent binding one `model://`, system `prompt://`, `skill://` folders, tools, and limits |
| `experiment`, `description`, `eval_criteria` | `experiment.yaml` | `experiment://org/domain/env/project/name` | Stable research question, shared input URIs, metric names, optional `project` and `type` tag |
| `questions:` (`depends_on`), `files:`, `runners:` | `sweep.yaml` | `experiment://.../sweep.yaml` or local file | Execution matrix: `run:` settings, `setups:` referencing `agent://` or inline models, and `questions:` DAG |
| `incoming/*` | Cataloged files or tables | `data://` or `data+table://` | Immutable versioned inputs staged read-only at `/input/` |
| `system_prompts/*`, `user_prompts/*` | Cataloged prompt files | `prompt://org/domain/env/project/...` | Version-pinned prompts read by agents and sweeps |
| `skills/*` | Cataloged skill folders | `skill://org/domain/env/project/<name>` | Version-pinned folders staged read-only at `/skills/<name>` |
| `reference_answers/*` | Cataloged answer files | `answer://org/domain/env/project/<q>/<doc>.md` | Gold-standard answers read by `ReferenceJudge` and the Answers tab |
| `judges:`, human ratings, pairwise votes | `provr judge`, `prove assess`, `prove pairwise` | `provevi` SQLite (`assessments`, `pairwise_votes`) | Companion evaluation rows attached to immutable sealed run IDs |

## Create and run a new experiment

This sequence shows the exact steps to create and run a new multi-question experiment from scratch in MahaCata today, starting from an initialized catalog (`provcat.yaml`) and SQLite evidence store (`evidence.db`). Steps marked "(gap)" require raw `provc` writes or editing `provcat.yaml` until the CLI parity commands below are added.

1. Register the project container in `provcat.yaml` under `projects:` (gap, because no `prove project write` CLI exists yet).
2. Upload input documents to the catalog and commit them so they get an immutable pin:

   ```bash
   provc --config provcat.yaml put data://acme/finance/dev/reports/acme.txt ./acme_annual_report.txt
   provc --config provcat.yaml commit data://acme/finance/dev/reports -m "add annual reports"
   ```

3. Upload prompts, optional skills, and optional reference answers, then commit each folder:

   ```bash
   provc --config provcat.yaml put prompt://acme/finance/dev/tutorial/analyst.txt ./analyst.txt
   provc --config provcat.yaml commit prompt://acme/finance/dev/tutorial -m "add analyst prompt"
   provc --config provcat.yaml put skill://acme/finance/dev/tutorial/numerical-verification ./skills/numerical-verification
   provc --config provcat.yaml commit skill://acme/finance/dev/tutorial/numerical-verification -m "add skill"
   ```

4. Register reusable `model.yaml` and `agent.yaml` manifests using `provc put` and `provc commit` on `model://.../model.yaml` and `agent://.../agent.yaml` (gap, because no `provr model write` or `provr agent write` CLI exists yet).
5. Create `experiment.yaml` with `kind`, `description`, `inputs`, `metrics`, and `project`, then upload and commit it (gap, because no `prove experiment create` CLI exists yet).

   ```bash
   provc --config provcat.yaml put experiment://acme/finance/dev/tutorial/q1/experiment.yaml ./experiment.yaml
   provc --config provcat.yaml commit experiment://acme/finance/dev/tutorial/q1 -m "create experiment"
   ```

6. Write `sweep.yaml` defining `run:` settings (`org`, `domain`, `env`, `actor`, `store`), `experiment:`, `setups:` (pointing at `agent://...` or inline `backend` and `model`), and `questions:` with `inputs:` and `depends_on:`. Optionally store `sweep.yaml` beside `experiment.yaml` so `provui` loads it on the Config tab:

   ```bash
   provc --config provcat.yaml put experiment://acme/finance/dev/tutorial/q1/sweep.yaml ./sweep.yaml
   provc --config provcat.yaml commit experiment://acme/finance/dev/tutorial/q1 -m "add sweep"
   ```

7. Execute the sweep from the CLI (results write to `evidence.db` and appear in `provui` immediately after runs complete):

   ```bash
   provr --store sqlite:///evidence.db sweep ./sweep.yaml --config provcat.yaml
   ```

8. Score the completed runs with deterministic checks, LLM judges, human assessments, or blind pairwise votes:

   ```bash
   provr --store sqlite:///evidence.db judge --experiment experiment://acme/finance/dev/tutorial/q1 \
     --metric accuracy --model openai/gpt-4o --config provcat.yaml
   prove --store sqlite:///evidence.db assess add <RUN_ID> --name accuracy --value 1 --source human --created-by analyst@acme
   prove --store sqlite:///evidence.db pairwise add <RUN_A> <RUN_B> --question revenue_analysis --winner a \
     --experiment experiment://acme/finance/dev/tutorial/q1 --created-by analyst@acme
   ```

9. Inspect metrics, Elo ratings, and evidence integrity from the CLI or open `provui` pointed at the same `provcat.yaml` and `evidence.db`:

   ```bash
   prove --store sqlite:///evidence.db summary --experiment experiment://acme/finance/dev/tutorial/q1
   prove --store sqlite:///evidence.db elo --experiment experiment://acme/finance/dev/tutorial/q1
   prove --store sqlite:///evidence.db verify <RUN_ID> --config provcat.yaml
   ```

## Full-app CLI-to-GUI parity and auto-visibility audit

Auditing oracle: every action available in `provui` must have a first-class CLI equivalent across `provc`, `provr`, `prove`, or `provu`, and every object created or updated through the CLI must appear automatically in `provui` without manual database edits or server restarts.

We audited all 102 HTTP routes across `app.py`, `auth.py`, `catalog_api.py`, `eval_api.py`, `evidence_api.py`, `jobs_api.py`, and `noun_api.py` against `provc` (`provcat/cli.py`), `provr` (`provrun/cli.py`), `prove` (`provevi/cli.py`), and `provu` (`provui/cli.py`).

### Summary of audit counts

- **Full CLI parity and auto-visibility (passing).** Catalog object operations (`provc resolve/pin/stat/ls/cat/put/rm/commit/branch/merge/config`), single runs (`provr run`), DAG sweeps (`provr sweep`), basic judges (`provr judge --contains/--regex/--model`), and run checks (`prove verify`) all pass. Single-run MLflow export (`prove mlflow`), assessments CRUD (`prove assess`), pairwise voting (`prove pairwise`), Elo ranking (`prove elo`), summary statistics (`prove summary`), and user management (`provu user`) also pass.
- **Auto-visibility bugs (8 gaps).** CLI-created objects or runs fail to appear or work in `provui` until a workaround runs.
- **Missing or incomplete CLI commands (22 gaps across 8 domains).** GUI endpoints exist with no dedicated CLI command or missing flags.

### Critical auto-visibility gaps

1. **Experiments created via CLI (or GUI) with zero runs are invisible in `/experiments` and `/evals`.** `GET /api/v1/experiments` (`noun_api.py:258`) and `GET /api/v1/experiments/show` (`noun_api.py:310-312`, returning HTTP 404) query only `store.experiments()` in SQLite, which indexes experiments only when a run executes (`sqlite.py:586-620`). Even `POST /api/v1/experiments` (`jobs_api.py:885`) writes only `experiment.yaml` to `provcat`. Fix: merge `_discover_manifest_folders(cat, view, "experiment", "experiment.yaml")` with `store.experiments()` in `noun_api.py`, `eval_api.py`, and `prove experiments`.
2. **Default `FileStore` split hides CLI runs from `provui`.** `provr run` and `provr sweep` (`provrun/cli.py:42, 71-72`) default to `FileStore` on disk when `--store` and `run.store:` are omitted, whereas `provui` reads only `PROVUI_EVIDENCE_DB` SQLite (`provui/app.py:333-343`). Fix: support `PROVEVI_STORE` / `PROVUI_EVIDENCE_DB` fallback in `provr` and `prove` so CLI runs targeting a configured workspace land in the same SQLite store automatically.
3. **Catalog discovery blind spots (`_scheme_static_root` and `_BlockedFileStore`).** `_discover_catalog_items` and `_discover_manifest_folders` (`catalog_api.py:927-960, 1067-1111, 1182-1215`) descend `len(parts)` levels below `_scheme_static_root(spec)`. When a scheme omits a `parts` segment from `target` (as in `demo.py:139-145`) or places a placeholder in the authority (such as `lakefs://{org}-{domain}/...`), discovery misses CLI-written objects unless duplicated in `entries:`. Unrooted `file://` stores are also blocked in `provui` (`_BlockedFileStore`, HTTP 403).
4. **CLI `provr run --app` with a 5-segment user-facing app URI fails without `--project`.** `runner.py:323-343` calls `read_project(catalog, app)` against `provcat.yaml` when `--project` is omitted, which rejects 5-segment `app://org/domain/env/proj/app_name` entries stored in SQLite `provevi_apps`.
5. **`POST /api/v1/runs/{run_id}/verify` lacks `pinned_bundle` fallback.** `noun_api.py:521-536` checks only local `run_folder` and fails when a CLI run ran on another host or path, even when `pinned_bundle` is committed (unlike `evidence_api.py:894-922`).
6. **Span-level CLI assessments are hidden from the Eval Workbench grid.** `prove assess add <span_id> --target-kind span` writes to SQLite and `GET /api/v1/evals/assessments` returns it, but `EvalWorkbenchView.tsx:830` skips every row where `target_kind !== "run"`.
7. **CLI executions are absent from `jobs.db` and GUI cancel (resolved by single-store `executions.db`).** Keeping a separate `provui_jobs` store alongside `provrun`'s `executions.db` caused split-brain and duplicated routes. Phase 0C deletes `jobs.db`, `JobStore`, and `/api/v1/jobs*` completely, routing both `provr` and `provui` through `provrun`'s single `ExecutionStore` (`executions.db`), `Orchestrator`, and `/api/v1/executions*`. Core-first cleanup also consolidates duplicated web logic (`rerun-spec`, manifest discovery, run verification, trace waterfalls, Elo/summary rollups, and saved filters) back into core `provrun`/`provevi`/`provcat` helpers and removes `PROVUI_EVIDENCE_DB` fallbacks from core packages.
8. **Saved filters live in catalog files with silent drops and no CLI.** `GET/POST/DELETE /api/v1/evals/saved-filters` (`eval_api.py:2844-2852`) silently drops files under `saved_filters/` that fail `_FILTER_NAME_RE` or YAML dict parsing, and no CLI manages them.

### Missing and partial CLI commands by domain

| Domain | GUI action and route | Current CLI state | Gap classification | Proposed CLI command |
|---|---|---|---|---|
| Catalog config and history | Edit `entry`/`stage`/`scheme`/`store` (`POST/DELETE /api/v1/catalog/elements`), commit history (`cat.log`), recursive `find`, `rm --dry-run` | `provc config` has only `show` and `push`; no `log`, `find`, or `rm --dry-run` | Missing CLI | `provc config set/delete`, `provc log`, `provc find`, `provc rm --dry-run` |
| Runs and filters | Multi-axis `GET /api/v1/runs` and `/evals/runs`, `--profile-pin` (`runner.py:361`), `--mock-response`, `--dry-run` | `prove runs` rejects `>1` filter flag; `provr run/sweep` omit `--profile-pin` | Partial CLI | Combinable flags on `prove runs`; `--profile-pin` on `provr run/sweep` |
| Evidence replay and artifacts | Policy replay (`GET /evidence/runs/{id}/replay`), payloads and outputs download (`evidence_api.py:716-848`) | Python only (`provevi.live.replay`) | Missing CLI | `prove replay`, `prove outputs`, `prove payloads` |
| Users and tours | Update/delete users, inspect `PermissionBroker` grants, list/run tours (`provui/cli.py:37-60`, `app.py:230-267`) | `provu user` has only `add/passwd/list`; no `provu tours` | Partial CLI | `provu user update/delete`, `provu tours list/run` |
| Projects (`project://`) | List, show, create, update, delete (`GET/POST/DELETE /api/v1/projects`) | Manual YAML edit only | Missing CLI | `prove project list/show/write/delete` |
| User-facing apps (`provevi_apps`) | List, show, register, update, delete (`GET/POST/DELETE /api/v1/projects/apps`) | Python API only (`SqliteStore.register_app`) | Missing CLI | `prove app list/show/write/delete` |
| Models (`model://`) | List, show, create/update (`GET/POST /api/v1/models`) | Raw `provc put` + `provc commit` (no schema validation) | Partial CLI | `provr model list/show/write` |
| Agent manifests (`agent://`) | List, show, create/update (`GET/POST /api/v1/agents/manifests`) | Raw `provc put` + `provc commit` (no schema validation) | Partial CLI | `provr agent list/show/write` |
| Profiles (`profile://`) | List, show, resolve chain, preview diff, write (`GET/POST /api/v1/profiles*`) | Python API only (`write_profile`, `resolve_profile`) | Missing CLI | `prove profile list/show/resolve/write` |
| Experiments (`experiment://`) | Create/update `experiment.yaml` (`POST /api/v1/experiments`), diff versions (`GET /api/v1/experiments/diff`), compare (`GET /api/v1/experiments/compare`) | Only `prove experiments` and `prove experiment show` exist | Missing CLI | `prove experiment write/diff/compare` |
| Experiment config (`sweep.yaml`) | Save `experiment.yaml` + `sweep.yaml` (`PUT /api/v1/evals/config`) | Raw `provc put` + `provc commit` | Partial CLI | `provr sweep lint` + `provc put/commit` (documented) |
| Sweep linter | Lint sweep YAML before running (`POST /api/v1/evals/lint`) | Python only (`lint_sweep_spec`) | Missing CLI | `provr sweep --lint` or `provr lint <sweep.yaml>` |
| Code judge (Python file) | Run custom Python code judge (`CodeJudge`) | `provr judge` only accepts `--contains` or `--regex` | Partial CLI | `provr judge --code-file <path.py>` |
| Reference-answer judge | Run `ReferenceJudge` against `answer://` (`POST /api/v1/evals/judges`) | Python and GUI worker only | Missing CLI | `provr judge --kind reference --answers-prefix answer://...` |
| Agentic judge | Run `AgenticJudge` with sandbox tools (`POST /api/v1/evals/judges`) | Python and GUI worker only | Missing CLI | `provr judge --kind agentic --model ...` |
| Pairwise Elo judge | Run `EloJudge` over run pairs (`POST /api/v1/evals/judges`) | Python and GUI worker only | Missing CLI | `provr judge --kind elo --model ...` |
| Eval leaderboard and progression | Leaderboard matrix (`GET /api/v1/evals/leaderboard`), judge progression (`GET /api/v1/evals/judges/progression`) | Only `prove summary` exists (no per-question matrix or progression) | Missing CLI | `prove leaderboard` and `prove progression` |
| Promote run output to reference answer | Promote `output/response.txt` to `answer://` (`POST /api/v1/evals/answers/from-run`) | Manual `cat` + `provc put` + `provc commit` | Missing CLI | `prove answer promote <run_id> <answer_uri>` |
| Batch MLflow export | Export all verified runs of an experiment (`POST /api/v1/evals/mlflow-batch`) | `prove mlflow <run>` handles only one run at a time | Partial CLI | `prove mlflow --experiment <uri>` |
| Trace inspection | Run trace and judge trace (`GET /api/v1/evals/runs/{id}/trace`, `/traces`) | `prove show` dumps raw events, no structured trace tree | Partial CLI | `prove trace <run_id>` |
| Run diff and replay spec | Agent version diff (`GET /api/v1/agents/diff`), rerun spec (`GET /api/v1/runs/{id}/rerun-spec`), replay (`GET /api/v1/evidence/runs/{id}/replay`) | Python only | Missing CLI | `prove agent diff`, `provr rerun-spec <run_id>` |
| Saved eval filters | Create, list, delete saved filter presets (`GET/POST/DELETE /api/v1/evals/saved-filters`) | None | Missing CLI | `prove filter list/save/delete` |

### GUI-only operational routes that intentionally stay server-scoped

Authentication (`POST /login`, `/token`, `/logout`, `GET /me`), server health (`GET /system/health`), role dashboard aggregation (`GET /dashboard/{role}`), background job queue management (`GET/DELETE /jobs`), and SSE live streams (`GET /jobs/{id}/events`, `/runs/{id}/events`) are web-server infrastructure rather than data-plane actions. Running a tour (`POST /tours/{id}/run`) already has a direct CLI equivalent (`bash tours/<id>/run.sh`).

## Concrete porting and parity plan

Execute this work on a dedicated feature branch before starting Phase 6 stakeholder role panes ("the Glasses"), split into three cohesive slices.

### Slice 1: Port the prior evaluation workbench examples and financial-analysis tutorial suite

1. Add `examples/financial_analysis/` containing clean, public-safe ports of the prior evaluation workbench's tutorial assets:
   - Synthetic annual reports (`acme_annual_report.txt` and `globex_annual_report.txt`, stripped of any private org names).
   - System and user prompts (`analyst.txt`, `agent_analyst_skilled.txt` adapted to MahaCata's `/input/`, `/scratch/`, `/skills/` sandbox layout, `company_overview`, `revenue_analysis`, `product_segments`, `strategic_outlook`, judge prompts).
   - Skills (`skills/numerical-verification/SKILL.md` and `skills/financial-calculator/SKILL.md` plus a `ToolRegistry` Python tool `financial_calculator` matching `calculator.py` ratios).
   - Reference answers (`reference_answers/`) and the `precision_checker` code judge (`judges/precision_checker.py`).
   - Progressive MahaCata manifests that show the YAML split clearly, covering `provcat.yaml`, `models/*.yaml`, `agents/*.yaml`, `experiment.yaml`, and four sweep files (`sweep_quickstart.yaml`, `sweep_dag.yaml`, `sweep_agents_skills.yaml`, `sweep_eval_full.yaml`).
   - One runnable CLI bootstrap script (`examples/financial_analysis/run.sh`) plus a `provu seed-demo --profile tutorial` option. That command loads the Acme and Globex workflow (4-question DAG, PydanticAI skilled agent runs, code judge, reference judge, rubric judge, and Elo votes) offline with mock responses or live with real keys, and it appears automatically in `provui`.
2. Add `examples/custom_executors/` demonstrating MahaCata's safe Python equivalents of `csv_retriever` (as a `ToolRegistry` CSV formatting tool + staged input) and `summary_executor` (as a two-step `depends_on` DAG sweep and a custom `RunExecutor` subclass).

### Slice 2: Port the graphical Mermaid workflow DAG diagram

1. Upgrade `parseDagEdgesFromYaml` in `packages/provui/frontend/src/components/EvalWorkbenchView.tsx` to parse both inline `depends_on: [a, b]` and multi-line YAML block lists (`depends_on:\n  - a\n  - b`), and also accept structured question nodes from `GET /api/v1/evals/config`.
2. Build a reusable `WorkflowDagDiagram` React component that renders:
   - A clean, offline layered SVG flowchart (zero CDN calls, color-coded green roots, blue dependent nodes, slate standalone nodes, directed arrows, and click-to-filter by question ID) matching the prior evaluation workbench's DAG readability.
   - A toggleable "Mermaid source" drawer with one-click copy of the exact Mermaid `flowchart TD` definition (matching the prior evaluation workbench's `buildDagDefinition()`).
3. Mount `WorkflowDagDiagram` side-by-side in three places:
   - Eval Workbench **Info & Matrices** tab (next to experiment metadata, just like the prior evaluation workbench's Info tab).
   - Eval Workbench **Config -> Sweep** sub-tab (live preview as you edit `sweep.yaml`).
   - Eval Workbench **Sweeps & Jobs** launcher tab (replacing the plain `<ol>` list).

### Slice 3: Close the CLI-to-GUI parity and auto-visibility gaps

1. Fix the critical auto-visibility gap first. Update `GET /api/v1/experiments` and `GET /api/v1/experiments/show` in `noun_api.py` and `eval_api.py` to merge catalog-discovered `experiment://` folders with SQLite experiment rows, so experiments created via CLI or GUI with zero runs appear immediately in `/experiments` and `/evals`.
2. Add the missing CLI commands across `prove` and `provr` with full unit and CLI integration tests verifying that every CLI write automatically appears in `provui`:
   - `prove project list|show|write|delete`
   - `prove app list|show|write|delete`
   - `prove profile list|show|resolve|write`
   - `prove experiment write|diff|compare`
   - `provr model list|show|write` and `provr agent list|show|write`
   - `provr lint <sweep.yaml>`
   - `provr judge` extensions: `--code-file`, `--kind reference --answers-prefix`, `--kind agentic`, and `--kind elo`
   - `prove answer promote <run_id> <answer_uri>`
   - `prove mlflow --experiment <uri>` (batch verified export)
   - `prove leaderboard` and `prove trace <run_id>`
   - `prove filter list|save|delete`
3. Add a CLI-to-GUI parity regression test suite (`packages/provui/tests/test_cli_gui_parity.py`) that executes each CLI create/mutate workflow against a shared `provcat.yaml` and `evidence.db` and asserts the created entities and runs appear automatically through the `provui` API without restarting the server.
