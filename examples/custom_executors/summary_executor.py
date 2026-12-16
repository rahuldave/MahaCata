"""Custom two-step summary-then-answer executor built on provrun.RunExecutor.

Step 1 summarizes a cataloged input document using a dedicated summary model
and seals the summary as an immutable provevi run. Step 2 answers the user's
question using the summary (and optionally the original document), linked to
Step 1 via ``parent_run`` and staged bundle inputs.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from provcat import Catalog
from provevi import SqliteStore
from provrun import AgentSpec, InputSpec, RunOutcome, run_agent
from provrun.executors import RunExecutor

__all__ = ["SummaryExecutor", "SummaryRunResult"]

DEFAULT_SUMMARY_PROMPT = (
    "You are a document summarizer. Produce a concise but comprehensive summary of the "
    "staged document. Preserve exact facts, figures, names, dates and relationships."
)


@dataclass(frozen=True)
class SummaryRunResult:
    """Linked outcomes produced by a two-step SummaryExecutor run."""

    summary_outcome: RunOutcome
    answer_outcome: RunOutcome | None
    summary_text: str


class SummaryExecutor(RunExecutor):
    """Two-step RunExecutor: summarize a cataloged document, then answer a question."""

    def __init__(
        self,
        *,
        catalog: Catalog,
        input_uri: str,
        prompt: str,
        model: str,
        org: str,
        domain: str,
        env: str,
        actor: str,
        runs_root: Path,
        summary_model: str | None = None,
        summary_instructions: str = DEFAULT_SUMMARY_PROMPT,
        answer_instructions: str = "Answer the question accurately using the document summary.",
        include_original: bool = False,
        dependency_response: str | None = None,
        name: str = "summary-executor",
        backend: str = "litellm",
        store: SqliteStore | None = None,
        experiment: str | None = None,
        bundle_scheme: str | None = None,
        summary_mock_response: str | None = None,
        answer_mock_response: str | None = None,
    ) -> None:
        """Configure a two-step summary-then-answer executor over one cataloged input URI."""
        self.catalog = catalog
        self.input_uri = input_uri
        self.prompt = prompt
        self.model = model
        self.summary_model = summary_model or model
        self.summary_instructions = summary_instructions
        self.answer_instructions = answer_instructions
        self.include_original = include_original
        self.dependency_response = dependency_response
        self.org = org
        self.domain = domain
        self.env = env
        self.actor = actor
        self.runs_root = runs_root
        self.name = name
        self.backend = backend
        self.store = store
        self.experiment = experiment
        self.bundle_scheme = bundle_scheme
        self.summary_mock_response = summary_mock_response
        self.answer_mock_response = answer_mock_response

    async def execute(self) -> SummaryRunResult:
        """Run Step 1 (summarize) and Step 2 (answer) as linked provevi runs."""
        step1_settings: dict[str, Any] = {}
        if self.summary_mock_response is not None:
            step1_settings["mock_response"] = self.summary_mock_response

        summary_spec = AgentSpec(
            name=f"{self.name}-summarizer",
            backend=self.backend,
            model=self.summary_model,
            instructions=self.summary_instructions,
            prompt="Summarize the staged input document while preserving all exact figures and names.",
            inputs=(InputSpec(self.input_uri),),
            settings=step1_settings,
        )
        summary_outcome = await run_agent(
            summary_spec,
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
        if summary_outcome.status != "completed":
            return SummaryRunResult(summary_outcome=summary_outcome, answer_outcome=None, summary_text="")

        run_dir = summary_outcome.folder.resolve()
        out_dir = summary_outcome.folder / "output"
        resp_file = out_dir / "response.txt"
        if out_dir.is_symlink() or resp_file.is_symlink():
            raise ValueError(f"refusing symlinked summary output under {summary_outcome.folder}")
        if resp_file.exists():
            resolved_resp = resp_file.resolve()
            if not resolved_resp.is_relative_to(run_dir) or not resolved_resp.is_file():
                raise ValueError(f"summary output escapes run folder: {resp_file}")
            summary_text = resolved_resp.read_text(encoding="utf-8")
        else:
            summary_text = ""

        step2_inputs: list[InputSpec] = []
        step2_allow: list[str] = []
        pinned_bundle = summary_outcome.bundle.pinned if summary_outcome.bundle is not None else None
        bundle_uri = summary_outcome.bundle.uri if summary_outcome.bundle is not None else None
        if pinned_bundle:
            base, sep, qs = pinned_bundle.partition("?")
            logical_base = bundle_uri or base
            summary_uri = f"{logical_base.rstrip('/')}/output/response.txt{sep}{qs}"
            step2_inputs.append(InputSpec(uri=summary_uri, name="document_summary.txt"))
            step2_allow.append(summary_uri)
        if self.include_original:
            step2_inputs.append(InputSpec(self.input_uri))

        prompt_sections = [f"## Document Summary\n\n{summary_text}"]
        if self.dependency_response:
            prompt_sections.append(f"## Context from Prior Questions\n\n{self.dependency_response}")
        prompt_sections.append(f"## Question\n\n{self.prompt}")

        step2_settings: dict[str, Any] = {}
        if self.answer_mock_response is not None:
            step2_settings["mock_response"] = self.answer_mock_response

        answer_spec = AgentSpec(
            name=f"{self.name}-analyst",
            backend=self.backend,
            model=self.model,
            instructions=self.answer_instructions,
            prompt="\n\n".join(prompt_sections),
            inputs=tuple(step2_inputs),
            settings=step2_settings,
        )
        answer_outcome = await run_agent(
            answer_spec,
            catalog=self.catalog,
            runs_root=self.runs_root,
            org=self.org,
            domain=self.domain,
            env=self.env,
            actor=self.actor,
            store=self.store,
            experiment=self.experiment,
            parent_run=summary_outcome.run_id,
            allow=step2_allow,
            bundle_scheme=self.bundle_scheme,
        )
        return SummaryRunResult(
            summary_outcome=summary_outcome,
            answer_outcome=answer_outcome,
            summary_text=summary_text,
        )
