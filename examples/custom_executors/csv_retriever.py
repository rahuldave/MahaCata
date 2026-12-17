"""Custom CSV retriever executor built on provcat and provrun.RunExecutor.

Reads a cataloged CSV URI via ``Catalog.read()``, formats the rows as a markdown
table, JSON array or tab-separated text, and runs an agent via ``run_agent()``
while staging the original CSV URI so full catalog lineage is recorded in provevi.
"""

from __future__ import annotations

import csv
import json
from io import StringIO
from pathlib import Path
from typing import Any

from provcat import Catalog, StoreError
from provevi import SqliteStore
from provrun import AgentSpec, InputSpec, RunOutcome, run_agent
from provrun.executors import RunExecutor

__all__ = ["CsvRetrieverExecutor", "format_csv_text"]


def _escape_markdown_cell(value: str) -> str:
    """Escape pipes and collapse line breaks so a cell never breaks a Markdown table."""
    return value.replace("\r\n", " ").replace("\r", " ").replace("\n", " ").replace("|", r"\|")


def _escape_plain_cell(value: str) -> str:
    """Collapse tabs and line breaks so a cell never breaks tab-separated output."""
    return value.replace("\r\n", " ").replace("\r", " ").replace("\n", " ").replace("\t", " ")


def _to_markdown(headers: list[str], rows: list[dict[str, str]]) -> str:
    """Render parsed CSV rows as an aligned Markdown table."""
    safe_headers = [_escape_markdown_cell(h) for h in headers]
    safe_rows = [[_escape_markdown_cell(row.get(h, "")) for h in headers] for row in rows]
    widths = [len(h) for h in safe_headers]
    for safe_row in safe_rows:
        for idx, cell in enumerate(safe_row):
            widths[idx] = max(widths[idx], len(cell))
    header_line = "| " + " | ".join(h.ljust(widths[idx]) for idx, h in enumerate(safe_headers)) + " |"
    separator = "|-" + "-|-".join("-" * w for w in widths) + "-|"
    data_lines = [
        "| " + " | ".join(cell.ljust(widths[idx]) for idx, cell in enumerate(safe_row)) + " |" for safe_row in safe_rows
    ]
    return "\n".join([header_line, separator, *data_lines])


def _normalize_csv_rows(text: str, max_rows: int | None) -> tuple[list[str], list[dict[str, str]]]:
    """Parse CSV text with BOM stripping and deterministic extra_N headers for ragged rows."""
    clean_text = text.lstrip("\ufeff")
    reader = csv.DictReader(StringIO(clean_text))
    raw_rows = list(reader)
    if max_rows is not None and len(raw_rows) > max_rows:
        raw_rows = raw_rows[:max_rows]
    if not raw_rows:
        return [], []
    base_headers = [h for h in (reader.fieldnames or []) if h is not None]
    max_extra = max((len(r.get(None) or []) for r in raw_rows), default=0)
    used_headers = set(base_headers)
    extra_headers: list[str] = []
    next_extra = 1
    while len(extra_headers) < max_extra:
        cand = f"extra_{next_extra}"
        next_extra += 1
        if cand not in used_headers:
            used_headers.add(cand)
            extra_headers.append(cand)
    headers = [*base_headers, *extra_headers]
    normalized: list[dict[str, str]] = []
    for raw in raw_rows:
        extras = list(raw.get(None) or [])
        item = {h: str(raw.get(h) or "") for h in base_headers}
        for idx, eh in enumerate(extra_headers):
            item[eh] = str(extras[idx]) if idx < len(extras) and extras[idx] is not None else ""
        normalized.append(item)
    return headers, normalized


def format_csv_text(
    text: str,
    *,
    fmt: str = "markdown",
    max_rows: int | None = None,
) -> str:
    """Format raw CSV text as ``markdown``, ``json`` or ``plain`` tab-separated text."""
    if fmt not in {"markdown", "json", "plain"}:
        raise ValueError(f"unsupported CSV format {fmt!r}; expected 'markdown', 'json' or 'plain'")
    if max_rows is not None and max_rows < 1:
        raise ValueError("max_rows must be >= 1 when set")
    headers, rows = _normalize_csv_rows(text, max_rows)
    if not rows:
        return "(empty CSV file)"
    if fmt == "json":
        return json.dumps(rows, indent=2)
    if fmt == "plain":
        lines = ["\t".join(_escape_plain_cell(h) for h in headers)]
        for row in rows:
            lines.append("\t".join(_escape_plain_cell(row.get(h, "")) for h in headers))
        return "\n".join(lines)
    return _to_markdown(headers, rows)


class CsvRetrieverExecutor(RunExecutor):
    """Retrieve and format a cataloged CSV file, then answer a prompt with full provenance."""

    def __init__(
        self,
        *,
        catalog: Catalog,
        csv_uri: str,
        prompt: str,
        model: str,
        org: str,
        domain: str,
        env: str,
        actor: str,
        runs_root: Path,
        name: str = "csv-retriever-agent",
        backend: str = "litellm",
        instructions: str = "Answer concisely using the retrieved CSV table.",
        fmt: str = "markdown",
        max_rows: int | None = None,
        store: SqliteStore | None = None,
        experiment: str | None = None,
        bundle_scheme: str | None = None,
        mock_response: str | None = None,
    ) -> None:
        """Configure a CSV-retrieving RunExecutor targeting one cataloged CSV URI."""
        self.catalog = catalog
        self.csv_uri = csv_uri
        self.prompt = prompt
        self.model = model
        self.org = org
        self.domain = domain
        self.env = env
        self.actor = actor
        self.runs_root = runs_root
        self.name = name
        self.backend = backend
        self.instructions = instructions
        self.fmt = fmt
        self.max_rows = max_rows
        self.store = store
        self.experiment = experiment
        self.bundle_scheme = bundle_scheme
        self.mock_response = mock_response

    async def execute(self) -> RunOutcome:
        """Pin, read and format the CSV from provcat, then invoke run_agent() with the pinned URI."""
        target_uri = self.csv_uri
        try:
            pinned = self.catalog.pin(self.csv_uri)
        except StoreError:
            target_uri = self.csv_uri
        else:
            sel = str(pinned).partition("?")[2]
            base_uri = self.csv_uri.partition("?")[0]
            target_uri = f"{base_uri}?{sel}" if sel else self.csv_uri
        raw_text = self.catalog.read(target_uri).decode("utf-8-sig", errors="replace")
        formatted = format_csv_text(raw_text, fmt=self.fmt, max_rows=self.max_rows)
        full_prompt = f"## Retrieved CSV Data ({self.fmt})\n\n{formatted}\n\n## Question\n\n{self.prompt}"
        settings: dict[str, Any] = {}
        if self.mock_response is not None:
            settings["mock_response"] = self.mock_response
        spec = AgentSpec(
            name=self.name,
            backend=self.backend,
            model=self.model,
            instructions=self.instructions,
            prompt=full_prompt,
            inputs=(InputSpec(target_uri),),
            settings=settings,
        )
        return await run_agent(
            spec,
            catalog=self.catalog,
            runs_root=self.runs_root,
            org=self.org,
            domain=self.domain,
            env=self.env,
            actor=self.actor,
            store=self.store,
            experiment=self.experiment,
            bundle_scheme=self.bundle_scheme,
        )
