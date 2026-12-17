#!/usr/bin/env python3
"""Financial ratio calculator for the financial-calculator tutorial skill.

Accepts extracted financial figures in millions as CLI arguments or through
``compute_ratios()`` and returns rounded percentage ratios as JSON.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Sequence


def _is_valid_number(value: float | None) -> bool:
    """Return True when value is a finite number."""
    return (
        value is not None and isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    )


def compute_ratios(
    *,
    revenue: float | None = None,
    cogs: float | None = None,
    net_income: float | None = None,
    operating_income: float | None = None,
    prior_revenue: float | None = None,
    total_assets: float | None = None,
) -> dict[str, float]:
    """Compute standard financial margin, growth and return ratios rounded to 1 decimal place."""
    results: dict[str, float] = {}

    def _record(key: str, raw: float) -> None:
        """Store a rounded ratio only when the computed float is finite."""
        if math.isfinite(raw):
            results[key] = round(raw, 1)

    if _is_valid_number(revenue) and revenue != 0:
        assert revenue is not None
        if _is_valid_number(cogs):
            assert cogs is not None
            _record("gross_margin_pct", (revenue - cogs) / revenue * 100.0)
        if _is_valid_number(net_income):
            assert net_income is not None
            _record("net_margin_pct", net_income / revenue * 100.0)
        if _is_valid_number(operating_income):
            assert operating_income is not None
            _record("operating_margin_pct", operating_income / revenue * 100.0)
    if _is_valid_number(revenue) and _is_valid_number(prior_revenue) and prior_revenue != 0:
        assert revenue is not None and prior_revenue is not None
        _record("yoy_growth_pct", (revenue - prior_revenue) / prior_revenue * 100.0)
    if _is_valid_number(net_income) and _is_valid_number(total_assets) and total_assets != 0:
        assert net_income is not None and total_assets is not None
        _record("return_on_assets_pct", net_income / total_assets * 100.0)
    return results


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI figure flags, compute ratios and print JSON to stdout."""
    parser = argparse.ArgumentParser(description="Compute financial ratios from figures in millions.")
    parser.add_argument("--revenue", type=float, help="Total revenue (millions)")
    parser.add_argument("--cogs", type=float, help="Cost of goods sold (millions)")
    parser.add_argument("--net_income", type=float, help="Net income (millions)")
    parser.add_argument("--operating_income", type=float, help="Operating income (millions)")
    parser.add_argument("--prior_revenue", type=float, help="Prior year revenue (millions)")
    parser.add_argument("--total_assets", type=float, help="Total assets (millions)")

    args = parser.parse_args(argv)
    results = compute_ratios(
        revenue=args.revenue,
        cogs=args.cogs,
        net_income=args.net_income,
        operating_income=args.operating_income,
        prior_revenue=args.prior_revenue,
        total_assets=args.total_assets,
    )
    if not results:
        print(json.dumps({"error": "No valid non-zero figure pairs provided"}))
        return 1
    print(json.dumps(results))
    return 0


if __name__ == "__main__":  # pragma: no cover - CLI script entry
    sys.exit(main())
