"""MahaCata ToolRegistry tool wrapping the financial-calculator skill."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from typing import Any

from pydantic_ai import RunContext

from provrun.tools import RunDeps

__all__ = ["TOOLS", "financial_calculator"]

_CALC_PATH = Path(__file__).resolve().parent.parent / "skills" / "financial-calculator" / "calculator.py"


def _load_compute_ratios() -> Any:
    """Load compute_ratios from the sibling financial-calculator skill script."""
    spec = importlib.util.spec_from_file_location("financial_calculator_skill", _CALC_PATH)
    if spec is None or spec.loader is None:  # pragma: no cover - defensive import guard
        raise RuntimeError(f"cannot load calculator module at {_CALC_PATH}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.compute_ratios


_compute_ratios = _load_compute_ratios()


async def financial_calculator(
    ctx: RunContext[RunDeps],
    revenue: float | None = None,
    cogs: float | None = None,
    net_income: float | None = None,
    operating_income: float | None = None,
    prior_revenue: float | None = None,
    total_assets: float | None = None,
) -> str:
    """Compute financial ratios (margins, YoY growth, ROA) from figures in millions and log a citation."""
    ratios = _compute_ratios(
        revenue=revenue,
        cogs=cogs,
        net_income=net_income,
        operating_income=operating_income,
        prior_revenue=prior_revenue,
        total_assets=total_assets,
    )
    if not ratios:
        return json.dumps({"error": "No valid non-zero figure pairs provided"})
    ctx.deps.run.recorder.emit(
        "note_added",
        "agent",
        refs=["/skills/financial-calculator/SKILL.md"],
        data={"tool": "financial_calculator", "ratios": ratios},
    )
    return json.dumps(ratios)


TOOLS = [financial_calculator]
