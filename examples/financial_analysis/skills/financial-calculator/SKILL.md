---
name: financial-calculator
description: Compute financial ratios from extracted figures using the financial_calculator tool
---

# Financial calculator

Use the `financial_calculator` tool to compute derived ratios after extracting raw figures from a staged annual report.

## When to call it

Call `financial_calculator` whenever a question asks for gross margin, operating margin, net margin, year-over-year revenue growth or return on assets. Pass all dollar figures in millions.

## Parameters

- `revenue`: total revenue in millions.
- `cogs`: cost of goods sold in millions.
- `net_income`: net income after tax in millions.
- `operating_income`: operating income in millions.
- `prior_revenue`: prior-year revenue in millions.
- `total_assets`: total assets in millions.

You only need to pass the figures relevant to the ratios you need. The tool computes every ratio supported by the provided values and returns JSON with `gross_margin_pct`, `net_margin_pct`, `operating_margin_pct`, `yoy_growth_pct` and `return_on_assets_pct`.

## Guidelines

- Verify every raw input against `/input/` before calling the tool.
- Include the tool's output in your answer under a **Computed ratios** section.
- If a rounded highlight figure gives a slightly different ratio than an audited footnote figure (for example, `21.7 / 142.3 = 15.2%` versus `21.7 / 142.28 = 15.3%`), cite the exact input you passed and note the footnote refinement.
- If the tool returns an error, report the error instead of estimating the ratio by hand.
