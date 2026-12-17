# Financial analysis tutorials (0 to 3)

This example folder provides four progressive evaluation workflows built on `provcat`, `provrun`, `provevi` and `provui`. Each tutorial analyzes synthetic FY2025 annual reports for Acme Widgets Incorporated and Globex Corporation using pinned catalog inputs, a four-question diamond dependency graph, reusable skills, a registered calculator tool and a deterministic precision judge.

## Contents

- `data/` holds `acme_annual_report.txt` and `globex_annual_report.txt`.
- `prompts/` holds system prompts (`analyst.txt`, `agent_analyst_skilled.txt`, `agent_analyst_skilled_v2.txt`, `accuracy_judge.txt`) and the four question prompts (`company_overview`, `revenue_analysis`, `product_segments`, `strategic_outlook`).
- `skills/` holds `numerical-verification/SKILL.md`, `financial-calculator/SKILL.md` and `financial-calculator/calculator.py`.
- `tools/financial_calculator.py` registers `financial_calculator` for `provrun.tools.ToolRegistry`.
- `judges/precision_checker.py` scores exact revenue figures (`has_exact_figures`) and conciseness (`word_efficiency`) for `provrun.run_judge_pass()`.
- `reference_answers/` holds manual gold answers for every question and report pair.
- `code.yaml`, `image.yaml`, `Dockerfile` and `worker.py` package the pure-stdlib financial ratio worker (`code+pkg://acme/finance/dev/financial-analysis-v1` and `image://acme/finance/dev/financial-analysis-worker`) for `bwrap` and hardened Docker execution.
- `manifests/` holds progressive sweep specs from Tutorial 0 (`tutorial0_quickstart.yaml`) through Tutorial 3 (`tutorial3_evaluation.yaml`), plus `docker_code_eval_sweep.yaml` for a Docker `code+pkg://` + `image://` doc/question evaluation sweep.

## Question dependency graph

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

## Quick start with `provu seed-demo`

Seed a complete offline workspace with all reports, prompts, skills, reference answers, `model://` and `agent://` manifests, verified DAG runs, precision judge scores and blind pairwise votes.

```bash
export AWS_ACCESS_KEY_ID=demo
export AWS_SECRET_ACCESS_KEY=demo
export AWS_DEFAULT_REGION=us-east-1
uv run moto_server -p 5055 &
uv run provu seed-demo --dir /tmp/mahacata-tutorial --s3-endpoint http://127.0.0.1:5055 --profile tutorial
```

Lint any tutorial manifest and print its Mermaid diagram from the CLI.

```bash
uv run provr lint examples/financial_analysis/manifests/tutorial1_dag_sweep.yaml
uv run provr dag examples/financial_analysis/manifests/tutorial1_dag_sweep.yaml --format mermaid
```
