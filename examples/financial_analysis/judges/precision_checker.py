"""Deterministic precision-checker code judge for the financial analysis tutorials.

Evaluates two criteria:
- ``has_exact_figures`` (boolean): verifies exact reported or audited revenue figures.
- ``word_efficiency`` (ordinal): classifies response length as Concise, Moderate or Verbose.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

__all__ = ["evaluate", "evaluate_precision", "infer_report_key", "make_precision_evaluator"]

_ACME_RE = re.compile(r"\bacme\b", re.IGNORECASE)
_GLOBEX_RE = re.compile(r"\bglobex\b", re.IGNORECASE)

_REPORT_PATTERNS: dict[str, tuple[re.Pattern[str], ...]] = {
    "acme_annual_report": (
        re.compile(r"\$142\.3\s*[Mm]\b"),
        re.compile(r"\$142\.28\s*[Mm]\b"),
        re.compile(r"\$142\.3\s*million\b", re.IGNORECASE),
        re.compile(r"\$142\.28\s*million\b", re.IGNORECASE),
    ),
    "globex_annual_report": (
        re.compile(r"\$287\.6\s*[Mm]\b"),
        re.compile(r"\$287\.64\s*[Mm]\b"),
        re.compile(r"\$287\.6\s*million\b", re.IGNORECASE),
        re.compile(r"\$287\.64\s*million\b", re.IGNORECASE),
    ),
}

_EXPECTED_LABELS: dict[str, str] = {
    "acme_annual_report": "Acme revenue figure ($142.3M or $142.28M)",
    "globex_annual_report": "Globex revenue figure ($287.6M or $287.64M)",
}


def infer_report_key(response: str, run_row: dict[str, Any] | None = None) -> str | None:
    """Infer whether a response targets Acme, Globex, or both annual reports."""
    if run_row and isinstance(run_row.get("report_key"), str) and run_row["report_key"]:
        return run_row["report_key"]
    has_acme = bool(_ACME_RE.search(response))
    has_globex = bool(_GLOBEX_RE.search(response))
    if has_acme and has_globex:
        return "both"
    if has_globex:
        return "globex_annual_report"
    if has_acme:
        return "acme_annual_report"
    return None


def evaluate_precision(response: str, report_key: str) -> dict[str, Any]:
    """Evaluate one response for exact revenue precision (single or both reports) and word efficiency."""
    if report_key == "both":
        acme_ok = any(p.search(response) for p in _REPORT_PATTERNS["acme_annual_report"])
        globex_ok = any(p.search(response) for p in _REPORT_PATTERNS["globex_annual_report"])
        has_figures = acme_ok and globex_ok
        if has_figures:
            figures_explanation = "Found exact Acme ($142.3M/$142.28M) and Globex ($287.6M/$287.64M) revenue figures"
        else:
            missing: list[str] = []
            if not acme_ok:
                missing.append(_EXPECTED_LABELS["acme_annual_report"])
            if not globex_ok:
                missing.append(_EXPECTED_LABELS["globex_annual_report"])
            figures_explanation = f"Missing exact {' and '.join(missing)}"
    else:
        patterns = _REPORT_PATTERNS.get(report_key)
        if patterns is None:
            has_figures = False
            figures_explanation = f"Unknown report key: {report_key}"
        else:
            has_figures = any(p.search(response) for p in patterns)
            label = _EXPECTED_LABELS[report_key]
            figures_explanation = f"Found exact {label}" if has_figures else f"Missing exact {label}"

    word_count = len(response.split())
    if word_count < 200:
        efficiency = "Concise"
    elif word_count <= 400:
        efficiency = "Moderate"
    else:
        efficiency = "Verbose"
    efficiency_explanation = f"{word_count} words"

    return {
        "acceptable": has_figures,
        "has_exact_figures": has_figures,
        "word_efficiency": efficiency,
        "word_count": word_count,
        "explanation": figures_explanation,
        "eval_criteria": {
            "has_exact_figures": {
                "value": has_figures,
                "explanation": figures_explanation,
            },
            "word_efficiency": {
                "value": efficiency,
                "explanation": efficiency_explanation,
            },
        },
    }


def make_precision_evaluator(
    report_key: str | None = None,
) -> Callable[[str, dict[str, Any]], tuple[float, str]]:
    """Build a provrun.run_judge_pass() evaluator scoring exact revenue figures and word efficiency."""

    def _evaluate(response: str, run_row: dict[str, Any]) -> tuple[float, str]:
        """Score one run response and return a (score, rationale) pair."""
        resolved_key = report_key or infer_report_key(response, run_row) or "acme_annual_report"
        result = evaluate_precision(response, resolved_key)
        score = 1.0 if result["has_exact_figures"] else 0.0
        rationale = f"{result['explanation']} ({result['word_efficiency']}: {result['word_count']} words)"
        return score, rationale

    return _evaluate


evaluate = make_precision_evaluator()
