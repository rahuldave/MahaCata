#!/usr/bin/env python3
"""Standalone ``provrun-worker-v1`` financial analysis worker.

Reads staged annual report text files under ``PROVRUN_INPUT_DIR`` (for example
``acme_annual_report.txt`` or ``globex_annual_report.txt``), extracts headline
FY2025/FY2024 figures, computes standard financial ratios, streams
``step_completed`` NDJSON events to ``PROVRUN_EVENTS_OUT``, and writes
``response.json`` and ``response.txt`` under ``PROVRUN_OUTPUT_DIR``.

Uses only the Python standard library so it runs cleanly inside both ``bwrap``
and hardened ``--read-only --network=none`` Docker containers.
"""

from __future__ import annotations

import json
import math
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_ROW_PATTERNS: dict[str, re.Pattern[str]] = {
    "revenue": re.compile(r"Total\s+Revenue\s+\$([0-9]+(?:\.[0-9]+)?)M\s+\$([0-9]+(?:\.[0-9]+)?)M", re.IGNORECASE),
    "cogs": re.compile(
        r"Cost\s+of\s+(?:Goods\s+Sold|Revenue)\s+\$([0-9]+(?:\.[0-9]+)?)M\s+\$([0-9]+(?:\.[0-9]+)?)M",
        re.IGNORECASE,
    ),
    "operating_income": re.compile(
        r"Operating\s+Income\s+\$([0-9]+(?:\.[0-9]+)?)M\s+\$([0-9]+(?:\.[0-9]+)?)M",
        re.IGNORECASE,
    ),
    "net_income": re.compile(
        r"Net\s+Income(?:\s*\(after\s+tax\))?\s+\$([0-9]+(?:\.[0-9]+)?)M\s+\$([0-9]+(?:\.[0-9]+)?)M",
        re.IGNORECASE,
    ),
}


def _utc_now() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _emit_event(events_path: Path, seq: int, kind: str, data: dict[str, Any]) -> None:
    """Append one strict ``provrun-worker-v1`` NDJSON event line."""
    line = json.dumps(
        {
            "schema": "provrun-worker-v1",
            "seq": seq,
            "kind": kind,
            "ts": _utc_now(),
            "data": data,
        },
        ensure_ascii=False,
        allow_nan=False,
    )
    with events_path.open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")
        fh.flush()


def extract_financials(report_text: str) -> dict[str, Any]:
    """Extract headline company name and FY2025/FY2024 figures (in $M) from an annual report."""
    lines = [ln.strip() for ln in report_text.splitlines() if ln.strip()]
    company = lines[0] if lines else "UNKNOWN"
    figures: dict[str, float] = {}
    prior_revenue: float | None = None
    for key, pattern in _ROW_PATTERNS.items():
        match = pattern.search(report_text)
        if match:
            val = float(match.group(1))
            if not math.isfinite(val):
                raise ValueError(f"non-finite {key} figure extracted from annual report")
            figures[key] = val
            if key == "revenue":
                prior_val = float(match.group(2))
                if not math.isfinite(prior_val):
                    raise ValueError("non-finite prior_revenue figure extracted from annual report")
                prior_revenue = prior_val
    if prior_revenue is not None:
        figures["prior_revenue"] = prior_revenue
    return {"company": company, "figures_millions": figures}


def compute_ratios(figures: dict[str, float]) -> dict[str, float]:
    """Compute standard financial margin and YoY growth ratios rounded to 1 decimal place."""
    rev = figures.get("revenue")
    cogs = figures.get("cogs")
    op_inc = figures.get("operating_income")
    net_inc = figures.get("net_income")
    prior_rev = figures.get("prior_revenue")

    def _ok(val: float | None) -> bool:
        """Return True when val is a finite numeric value."""
        return val is not None and math.isfinite(val)

    ratios: dict[str, float] = {}
    if _ok(rev) and rev != 0:
        assert rev is not None
        if _ok(cogs):
            assert cogs is not None
            ratios["gross_margin_pct"] = round((rev - cogs) / rev * 100.0, 1)
        if _ok(op_inc):
            assert op_inc is not None
            ratios["operating_margin_pct"] = round(op_inc / rev * 100.0, 1)
        if _ok(net_inc):
            assert net_inc is not None
            ratios["net_margin_pct"] = round(net_inc / rev * 100.0, 1)
    if _ok(rev) and _ok(prior_rev) and prior_rev != 0:
        assert rev is not None and prior_rev is not None
        ratios["yoy_growth_pct"] = round((rev - prior_rev) / prior_rev * 100.0, 1)
    return ratios


def _find_report_file(input_dir: Path, request: dict[str, Any]) -> Path:
    """Locate the target annual report text file under the staged input directory."""
    raw_settings = request.get("settings")
    if raw_settings is not None and not isinstance(raw_settings, dict):
        raise ValueError("request.settings must be a JSON object")
    settings = raw_settings or {}
    raw_target = settings.get("report_file")
    if raw_target is not None:
        if not isinstance(raw_target, str) or not raw_target.strip():
            raise ValueError("settings.report_file must be a non-empty relative path")
        target = raw_target.strip()
        if target.startswith(("/", "\\")) or "\x00" in target:
            raise ValueError(f"invalid report_file path {raw_target!r}")
        rel = Path(target)
        if any(part in ("", ".", "..") for part in rel.parts) or rel.name == "_request.json":
            raise ValueError(f"disallowed report_file path {raw_target!r}")
        cur = input_dir
        for part in rel.parts:
            cur = cur / part
            if cur.is_symlink():
                raise ValueError(f"report_file path traverses a symlink: {raw_target!r}")
        cand = (input_dir / rel).resolve()
        if cand.is_file() and cand.is_relative_to(input_dir.resolve()):
            return cand
        raise FileNotFoundError(f"requested report_file {target!r} not found under {input_dir}")
    for entry in sorted(input_dir.iterdir()):
        if (
            not entry.is_symlink()
            and entry.is_file()
            and entry.name != "_request.json"
            and entry.suffix.lower() in (".txt", ".md")
        ):
            return entry
    raise FileNotFoundError(f"no annual report .txt/.md file found under {input_dir}")


def run_worker() -> int:
    """Execute one ``provrun-worker-v1`` financial analysis request."""
    input_dir = Path(os.environ.get("PROVRUN_INPUT_DIR", "/input"))
    output_dir = Path(os.environ.get("PROVRUN_OUTPUT_DIR", "/output"))
    request_path = Path(os.environ.get("PROVRUN_REQUEST_PATH", str(input_dir / "_request.json")))
    events_path = Path(os.environ.get("PROVRUN_EVENTS_OUT", "/run/provrun-events/events.ndjson"))

    request = json.loads(request_path.read_text(encoding="utf-8"))
    seq = 1

    t0 = time.monotonic()
    report_path = _find_report_file(input_dir, request)
    report_text = report_path.read_text(encoding="utf-8")
    extracted = extract_financials(report_text)
    if "revenue" not in extracted["figures_millions"]:
        raise ValueError(f"no financial highlights extracted from {report_path.name}")
    t1 = time.monotonic()
    _emit_event(
        events_path,
        seq,
        "step_completed",
        {
            "step": "extract_financials",
            "source_file": report_path.name,
            "company": extracted["company"],
            "figures_millions": extracted["figures_millions"],
            "duration_ms": round((t1 - t0) * 1000.0, 2),
        },
    )
    seq += 1

    t2 = time.monotonic()
    ratios = compute_ratios(extracted["figures_millions"])
    t3 = time.monotonic()
    _emit_event(
        events_path,
        seq,
        "step_completed",
        {
            "step": "compute_ratios",
            "ratios": ratios,
            "duration_ms": round((t3 - t2) * 1000.0, 2),
        },
    )

    figs = extracted["figures_millions"]
    summary = (
        f"{extracted['company']} ({report_path.name}): "
        f"Revenue ${figs.get('revenue', 0.0):.1f}M "
        f"(YoY {ratios.get('yoy_growth_pct', 0.0):+.1f}%), "
        f"Gross Margin {ratios.get('gross_margin_pct', 0.0):.1f}%, "
        f"Operating Margin {ratios.get('operating_margin_pct', 0.0):.1f}%, "
        f"Net Margin {ratios.get('net_margin_pct', 0.0):.1f}%."
    )
    payload = {
        "company": extracted["company"],
        "source_file": report_path.name,
        "figures_millions": figs,
        "ratios": ratios,
        "summary": summary,
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "response.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    (output_dir / "response.txt").write_text(summary + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":  # pragma: no cover - CLI entry
    sys.exit(run_worker())
