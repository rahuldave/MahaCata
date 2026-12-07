---
title: Evaluation workbench and runner sweeps specification
---

This specification defines Phase 5 of MahaCata's unified web UI (`provui`) and the additions in `provevi` and `provrun` that back it. It adapts the evaluation workbench patterns of the earlier runtime under MahaCata's provenance, catalog, broker and telemetry rules.

It is the build contract for Phase 5A (`provevi` and `provrun`) and Phase 5B (`provui` backend, worker jobs, multi-backend demo seed and React UI). It sits beside [the unified web UI specification](ui-spec.md), [the provrun plan](../docs/provrun-plan.md) and [the provevi design](../docs/provevi-design.md).

## Terms

| Term | Meaning |
|---|---|
| earlier runtime | The prior local evaluation tool whose runner, judge, cost and workbench ideas are adapted here without copying its folder or its mutable store. |
| sweep | A batch of immutable `provrun` runs across setups, models and a question DAG. |
| question DAG | A directed acyclic graph of questions where a downstream question declares `depends_on` to read an upstream question's sealed output. |
| gap-fill | Reusing already-completed matching runs in `SqliteStore` so re-running a sweep executes only missing cells. |
| assessment | A score, boolean check or categorical judgement recorded on a run or span in `provevi_assessments`. |
| pairwise vote | A blind A/B comparison between two runs answering the same question, recorded in `provevi_pairwise`. |
| Elo rating | A numeric skill rating computed over chronological pairwise votes for each agent, model or run. |
| Cohen's kappa | An inter-rater agreement statistic that compares human assessments against automated judge assessments beyond chance. |

## Capabilities adapted from the earlier runtime

Each adapted capability fits within MahaCata's boundaries. The table below maps each capability to the MahaCata component that owns it and states how MahaCata changes it.

| Earlier runtime capability | MahaCata home | How MahaCata changes it |
|---|---|---|
| Cartesian setups, models and questions runner | `provrun.sweep` (`SweepSpec`, `run_sweep`, `provr sweep`) | Every cell runs through immutable `run_agent()`, with hash-chained evidence and catalog-staged inputs. |
| Question dependencies (`depends_on`) | `topological_questions()` and `run_sweep()` | Upstream outputs are staged from the upstream run's pinned bundle URI (`/output/response.txt`) with `parent_run` linked in `provevi_runs`, never from raw `incoming/` folders. |
| Idempotent skip of finished cells | `_find_existing_cell_run()` in `provrun.sweep` | Matches completed runs in `SqliteStore` by agent class, `spec_sha256`, experiment, prompt and staged input URIs. |
| Token cache savings and USD cost tracking | `provrun.cost` (`extract_usage_details`, `estimate_call_cost`) | Computes `cost_usd`, `saved_cache_cost_usd`, `cached_tokens` and `reasoning_tokens` offline with zero network calls and writes them into `model_called` events. |
| Structured JSON output enforcement | `AgentSpec.output_schema` and `LiteLLMBackend` | Sends `response_format` when unset and records `output_schema_valid` in `model_called`. Leaves `spec_sha256` unchanged when `output_schema` is `None`. |
| Deterministic and LLM-as-judge evaluators | `run_judge_pass()` in `provrun.sweep` and `provui.worker` (`kind=judge`) | Runs either a Python evaluator (`source="code"`) or an immutable `run_agent()` judge (`source="judge"`, linked by `parent_run` and `judge_run_id` metadata) and writes rows to `provevi_assessments`. |
| Blind A/B voting and Elo rankings | `provevi_pairwise` (Schema v4), `record_pairwise()`, `elo_ratings()` and `provevi.evals.compute_elo()` | Keeps `provevi_runs` and `provevi_events` immutable so `verify_run()` stays valid after votes are added. |
| Composite scores, Cohen's kappa, confusion matrices and latency percentiles | `provevi.evals` and `SqliteStore.summary()` | Aggregates immutable run events and companion assessment rows in SQLite, feeding both Phase 5 leaderboards and Phase 6 executive dashboards. |
| MLflow traces and cost attributes | `provevi.mlflow_copy` (`_ATTRIBUTES`, `_metrics`) and `provui.worker` (`kind=mlflow_copy`) | Copies sealed runs post-run into one MLflow 3.17 store, mapping `cost_usd` to `mlflow.llm.cost` and cache/reasoning tokens to `gen_ai.usage.*` at `usage` level. |
| Evaluation workbench web UI | `provui.eval_api` (`/api/v1/evals/*`) and `EvalWorkbenchView.tsx` | Guarded by `@require(...)` and `PermissionBroker`, with direct links from every leaderboard row, assessment and A/B match into Phase 4's seven-tab Evidence workspace. |

## Patterns excluded from MahaCata

Four patterns from the earlier runtime conflict with MahaCata's guarantees and stay out:

1. **Live MLflow autologging (`mlflow.litellm.autolog()` and `mlflow.pydantic_ai.autolog()`).** Live autologging bypasses zero-leak isolation in `provrun.telemetry`, leaks prompt bodies into third-party clients and targets MLflow 3.9 instead of MahaCata's pinned MLflow 3.17. All MLflow exports run through `provevi.mlflow_copy` after a run seals.
2. **A separate mutable experiment database.** A second SQLite database outside `provevi` breaks single-source provenance. All runs live in `provevi_runs` and `provevi_events`, and mutable evaluations live in `provevi_assessments`, `provevi_assessment_meta` and `provevi_pairwise`.
3. **Unversioned local folder lookups (`incoming/` and file keys).** Every sweep input resolves through `provcat` as a pinned read-only snapshot, and every `depends_on` edge stages the sealed upstream `/output/response.txt`.
4. **Private datasets, deal names or internal endpoints.** The public repository holds only synthetic demo datasets and synthetic researcher identities. Any script that imports historical runs from a private workspace stays local and outside Git.

## Package design

### `provevi` schema version 4 and evaluation statistics

`provevi` raises `SCHEMA_VERSION` from 3 to 4 with two additive tables and two indexes. `provevi_assessments` keeps its original nine columns so current inserts and `mlflow_copy` stay compatible.

- **`provevi_assessment_meta(assessment_id, metadata)`** stores optional structured JSON metadata per assessment, such as `scale_min`, `scale_max`, `rubric` and `judge_run_id`.
- **`provevi_pairwise(id, experiment_id, question_key, run_a, run_b, winner, rationale, created_by, created_at)`** stores blind A/B votes (`winner` in `a`, `b`, `tie`, `both_bad`).
- **`provevi.evals`** defines `parse_assessment_value()`, `numeric_score()`, `percentile()`, `cohens_kappa()` and `compute_elo()`.
- **`SqliteStore`** adds `child_runs()`, `record_assessment()`, `assessments()`, `delete_assessment()`, `record_pairwise()`, `pairwise_votes()`, `elo_ratings()` and `summary()`.
- **`provevi.live` and `provevi.mlflow_copy`** add `cached_tokens`, `reasoning_tokens`, `cost_usd` and `saved_cache_cost_usd` at `usage` visibility level (`mlflow.llm.cost` and `gen_ai.usage.*`).

### `provrun` sweeps and offline cost tracking

- **`provrun.cost`** extracts `input_tokens`, `output_tokens`, `cached_tokens` and `reasoning_tokens` from LiteLLM and PydanticAI usage objects. It estimates `cost_usd` and `saved_cache_cost_usd` offline from a bundled model price table. It checks `litellm.model_cost` only when `litellm` is already loaded in `sys.modules`, and it never makes network calls.
- **`AgentSpec.output_schema`** accepts an optional JSON Schema mapping. `LiteLLMBackend` passes `response_format` when not already set and records `output_schema_valid` on `model_called`. When `output_schema` is `None`, `AgentSpec.to_dict()` omits the key so current agent version hashes stay unchanged.
- **`provrun.sweep`** defines `SweepQuestion`, `SweepSetup`, `SweepSpec`, `SweepCellResult`, `SweepResult`, `topological_questions()`, `run_sweep()`, `run_sweep_sync()` and `run_judge_pass()`.
- **`provr sweep SWEEPFILE`** exposes sweeps on the CLI with `--config`, `--tenant`, `--mode`, `--bundle-scheme`, `--policy`, `--app` and `--no-skip-existing`.
- **Evaluation CLIs (`provr judge`, `prove assess`, `prove pairwise`, `prove elo`, `prove summary`).** Phase 5B exposes deterministic and LLM judge passes, assessment CRUD, blind pairwise voting, Elo rankings and filtered run summaries directly from the terminal.

### `provui` worker jobs and evaluation workbench

Phase 5B adds the worker jobs, API routes, demo seed and React UI on top of Phase 5A:

- **Worker jobs (`provui.worker`, `provui.jobs`).** Activate the other three declared `JOB_KINDS` (`sweep`, `judge`, `mlflow_copy`) in out-of-process workers. They stream per-cell progress over the job SSE channel with cancellation and `reconcile_jobs()` crash recovery.
- **Guarded API (`provui.eval_api`).** Add `/api/v1/evals/*` routes behind `@require(...)`:

  | Route | Action | Purpose |
  |---|---|---|
  | `GET /api/v1/evals/summary` | `run.read` | Filtered tokens, USD cost, cache savings, latency p50/p95, group rollups and Cohen's kappa. |
  | `GET /api/v1/evals/leaderboard` | `run.read` | Ranked setups and models combining composite `[0, 1]` scores, Elo ratings, cost and latency. |
  | `GET /api/v1/evals/assessments`, `POST /api/v1/evals/assessments`, `DELETE /api/v1/evals/assessments/{id}` | `evidence.read` / `eval.write` | List, record and remove human or judge assessments. |
  | `GET /api/v1/evals/pairwise`, `POST /api/v1/evals/pairwise`, `GET /api/v1/evals/elo` | `evidence.read` / `eval.write` | Fetch unvoted pairs, record blind A/B votes and rank Elo ratings. |
  | `POST /api/v1/evals/sweeps`, `POST /api/v1/evals/judges`, `POST /api/v1/evals/mlflow-batch` | `run.create` / `eval.write` / `evidence.export` | Enqueue out-of-process worker jobs. |
- **Multi-backend synthetic workbench seed (`provu seed-demo --profile workbench`).** Populate synthetic experiments for multiple researchers and orgs across several `provcat` backends:
  - versioned `s3` (local `moto_server` or S3) for benchmark corpora, experiment specs and committed run bundles
  - rooted `file` store for local rubric and prompt templates
  - configured `lakefs` store entries for branch and commit time-travel when local lakeFS runs
  - read-only `github` and `hf` store entries for public dataset resolution
  - seeded `depends_on` sweep chains, offline cost and cache savings metrics, and blind pairwise votes with Elo ratings
  - human and judge assessments that yield non-trivial Cohen's kappa values and confusion matrices
- **React UI (`EvalWorkbenchView.tsx`).** Add an **Evaluations** top-level workspace with four tabs:
  1. **Leaderboard & Cost** shows composite scores, Elo ratings, USD cost, cache savings and p50/p95 latency by setup, model and experiment. Each cell links to its Phase 4 Evidence workspace.
  2. **Sweeps & DAGs** has a guided or YAML sweep launcher with a gap-fill toggle, `depends_on` graph preview and live SSE job progress.
  3. **Assessments & Agreement** shows a score grid of run outputs, inline human grading, a one-click control to start judge jobs, Cohen's kappa and a confusion matrix.
  4. **Pairwise Arena** shows blind side-by-side output A vs B comparisons, four-way vote controls (`A`, `B`, `Tie`, `Both bad`) and live Elo rankings.

## Delivery split

1. **Phase 5A:** Update the specifications (`eval-workbench-spec.md`, `ui-spec.md`, `provevi-design.md`, `provrun-plan.md`) and `docs/`. Implement `provevi` Schema v4 (`evals.py`, `sqlite.py`, `live.py`, `mlflow_copy.py`), `provrun` offline cost tracking, `output_schema`, `provrun.sweep` and `provr sweep`.
2. **Phase 5B:** Implement `provui.worker` (`sweep`, `judge`, `mlflow_copy`), `provui.eval_api`, `provu seed-demo --profile workbench`, `EvalWorkbenchView.tsx`, updated shell system smoke tests and docs.
