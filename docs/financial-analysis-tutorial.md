---
title: Financial analysis tutorials and custom executors
---

The `examples/financial_analysis/` and `examples/custom_executors/` folders provide progressive evaluation workflows built on `provcat`, `provrun`, `provevi` and `provui`. Tutorials 0, 1 and 3 run offline with deterministic mock responses (and run live when provider API keys are set), while Tutorial 2 demonstrates live PydanticAI runs with skills and a custom tool.

## Financial analysis tutorials (0 to 3)

Each tutorial analyzes two synthetic FY2025 annual reports stored in `examples/financial_analysis/data/` (`acme_annual_report.txt` and `globex_annual_report.txt`). Both reports include restated footnote figures, segment breakdowns and subsidiary revenue so judges can verify exact numerical precision and entity attribution.

| Tutorial | Manifest | What it adds |
|---|---|---|
| Tutorial 0 | `examples/financial_analysis/manifests/tutorial0_quickstart.yaml` | Single model running `company_overview` and `revenue_analysis` over the Acme report. |
| Tutorial 1 | `examples/financial_analysis/manifests/tutorial1_dag_sweep.yaml` | Full four-question diamond DAG comparing two models across Acme's report. |
| Tutorial 2 | `examples/financial_analysis/manifests/tutorial2_skilled_agent.yaml` | Live PydanticAI agents referencing cataloged `agent://` and `model://` manifests, `skill://` folders (`numerical-verification` and `financial-calculator`) and tools (`grep_file`, `add_note`, `financial_calculator` loaded via `ToolRegistry`). |
| Tutorial 3 | `examples/financial_analysis/manifests/tutorial3_evaluation.yaml` | Full four-question diamond DAG over both Acme and Globex reports paired with the deterministic precision-checker code judge, reference answers and blind pairwise voting. |

### Four-question diamond DAG

```mermaid
flowchart TD
    company_overview["company_overview"]
    revenue_analysis["revenue_analysis"]
    product_segments["product_segments"]
    strategic_outlook["strategic_outlook"]
    company_overview --> revenue_analysis
    revenue_analysis --> strategic_outlook
    product_segments --> strategic_outlook
```

Lint any manifest and inspect its Mermaid flowchart directly from the terminal.

```bash
uv run provr lint examples/financial_analysis/manifests/tutorial1_dag_sweep.yaml
uv run provr dag examples/financial_analysis/manifests/tutorial1_dag_sweep.yaml --format mermaid
```

### Skills, calculator tool and code judge

- `examples/financial_analysis/skills/numerical-verification/SKILL.md` guides agents through five source and arithmetic checks before reporting figures.
- `examples/financial_analysis/skills/financial-calculator/` ships `SKILL.md` and `calculator.py`, and `examples/financial_analysis/tools/financial_calculator.py` registers the same ratio calculator when loaded into `provrun.tools.ToolRegistry` (`ToolRegistry(folders=[Path("examples/financial_analysis/tools")])`). Note that Acme's rounded `$142.3M` highlight revenue yields `15.2%` operating margin (`21.7 / 142.3`), whereas the audited Footnote 1 revenue (`$142.28M`) yields `15.3%`.
- `examples/financial_analysis/judges/precision_checker.py` evaluates exact reported or audited revenue figures and word-count conciseness for `provrun.run_judge_pass()`.
- `examples/financial_analysis/reference_answers/` stores manual reference answers for every question and report pair.

## Seed the tutorial workspace in `provui`

Run `provu seed-demo --profile tutorial` against a local `moto_server` to load the full financial analysis tutorial workspace offline.

```bash
export AWS_ACCESS_KEY_ID=demo
export AWS_SECRET_ACCESS_KEY=demo
export AWS_DEFAULT_REGION=us-east-1
uv run moto_server -p 5055 &
uv run provu seed-demo --dir /tmp/mahacata-tutorial --s3-endpoint http://127.0.0.1:5055 --profile tutorial
```

The tutorial profile commits both annual reports, all system and question prompts under `prompt://`, both skills under `skill://` and all eight reference answers under `answer://`. It also commits `model://` and `agent://` manifests plus the four-question `sweep.yaml` so the Evaluation Workbench renders the interactive SVG and Mermaid DAG right away. It executes all eight DAG runs, scores them with the precision-checker code judge, records human and judge accuracy assessments plus blind pairwise votes, and verifies every run bundle with `verify_run()`.

## Custom executors

`examples/custom_executors/` shows two reusable subclasses of `provrun.executors.RunExecutor` that keep catalog pinning and hash-chained evidence intact.

- `examples/custom_executors/csv_retriever.py` defines `CsvRetrieverExecutor`, which reads a cataloged CSV URI with `Catalog.read()`, renders rows as Markdown, JSON or tab-separated text, and runs an agent via `run_agent()` with the original CSV URI staged in `inputs`.
- `examples/custom_executors/summary_executor.py` defines `SummaryExecutor`, which runs a dedicated summary model in Step 1 and links Step 2 via `parent_run` and the pinned Step 1 output bundle so both runs verify independently in `provevi`.
