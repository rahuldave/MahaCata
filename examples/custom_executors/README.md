# Custom executors built on `provrun.executors.RunExecutor`

This folder shows how to extend `provrun.executors.RunExecutor` for custom retrieval and multi-step execution patterns without losing catalog pinning or hash-chained `provevi` evidence.

## Examples

- `csv_retriever.py` provides `CsvRetrieverExecutor`, which reads a cataloged `data://` CSV file through `Catalog.read()`, renders rows as a Markdown table, JSON array or tab-separated text (`format_csv_text()`), and invokes `run_agent()` with the original CSV URI staged in `inputs`.
- `summary_executor.py` provides `SummaryExecutor`, which splits long-document analysis into two linked runs. Step 1 summarizes the staged document with a dedicated summary model, and Step 2 answers the question using the summary (and optionally the original document) with `parent_run` linked to Step 1 and the pinned summary bundle staged in `inputs`.
- `sample_metrics.csv` provides a synthetic segment-revenue table for Acme Widgets and Globex Corporation.

## Usage

Both executors accept `mock_response` (or `summary_mock_response` and `answer_mock_response`) for offline testing and verification with `provevi.verify_run()`. Omit mock responses and pass any supported LiteLLM or PydanticAI model string to run against live providers.
