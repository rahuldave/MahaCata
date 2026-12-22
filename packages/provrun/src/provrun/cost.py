"""Offline token extraction and USD cost estimation for provrun model calls.

Cost lookup never makes a network request and never imports LiteLLM. When LiteLLM is
already loaded in ``sys.modules``, its in-memory price table is consulted first; otherwise
a bundled local price table for common models is used. Unknown models return no cost keys
rather than fabricating zero.
"""

from __future__ import annotations

import math
import sys
from collections.abc import Mapping
from typing import Any

__all__ = [
    "BUNDLED_MODEL_PRICES",
    "estimate_call_cost",
    "extract_usage_details",
    "lookup_model_prices",
]

#: Bundled offline prices in USD per 1,000,000 tokens (input, output, cached_input, reasoning).
BUNDLED_MODEL_PRICES: dict[str, dict[str, float]] = {
    "gpt-4o": {"input": 2.50, "output": 10.00, "cached_input": 1.25},
    "gpt-4o-mini": {"input": 0.15, "output": 0.60, "cached_input": 0.075},
    "gpt-4.1": {"input": 2.00, "output": 8.00, "cached_input": 0.50},
    "gpt-4.1-mini": {"input": 0.40, "output": 1.60, "cached_input": 0.10},
    "gpt-4.1-nano": {"input": 0.10, "output": 0.40, "cached_input": 0.025},
    "o3-mini": {"input": 1.10, "output": 4.40, "cached_input": 0.55, "reasoning": 4.40},
    "o4-mini": {"input": 1.10, "output": 4.40, "cached_input": 0.275, "reasoning": 4.40},
    "claude-3-5-sonnet": {"input": 3.00, "output": 15.00, "cached_input": 0.30, "cache_write": 3.75},
    "claude-3-7-sonnet": {"input": 3.00, "output": 15.00, "cached_input": 0.30, "cache_write": 3.75},
    "claude-sonnet-4": {"input": 3.00, "output": 15.00, "cached_input": 0.30, "cache_write": 3.75},
    "claude-3-5-haiku": {"input": 0.80, "output": 4.00, "cached_input": 0.08, "cache_write": 1.00},
    "gemini-2.0-flash": {"input": 0.10, "output": 0.40, "cached_input": 0.025},
    "gemini-2.5-flash": {"input": 0.15, "output": 0.60, "cached_input": 0.0375, "reasoning": 3.50},
    "gemini-2.5-pro": {"input": 1.25, "output": 10.00, "cached_input": 0.3125, "reasoning": 10.00},
}


def _nonneg_int(value: Any) -> int:
    """Return a non-negative int from value, or 0 for None, bool or invalid types."""
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return 0


def _read_attr_or_key(obj: Any, name: str) -> Any:
    """Read an attribute or mapping key from obj, returning None if absent."""
    if obj is None:
        return None
    if isinstance(obj, Mapping):
        return obj.get(name)
    return getattr(obj, name, None)


def extract_usage_details(
    usage: Any,  # Usage object or mapping from LiteLLM or PydanticAI
) -> dict[str, int]:  # Token counts: input_tokens, output_tokens, cached_tokens, reasoning_tokens
    """Extract standard input, output, cached and reasoning token counts from a backend usage object."""
    in_tok = _nonneg_int(_read_attr_or_key(usage, "prompt_tokens")) or _nonneg_int(
        _read_attr_or_key(usage, "input_tokens")
    )
    out_tok = _nonneg_int(_read_attr_or_key(usage, "completion_tokens")) or _nonneg_int(
        _read_attr_or_key(usage, "output_tokens")
    )

    prompt_details = _read_attr_or_key(usage, "prompt_tokens_details")
    comp_details = _read_attr_or_key(usage, "completion_tokens_details")
    details = _read_attr_or_key(usage, "details")

    cached_tok = (
        _nonneg_int(_read_attr_or_key(prompt_details, "cached_tokens"))
        or _nonneg_int(_read_attr_or_key(usage, "cache_read_input_tokens"))
        or _nonneg_int(_read_attr_or_key(usage, "cache_read_tokens"))
        or _nonneg_int(_read_attr_or_key(details, "cached_tokens"))
    )
    reasoning_tok = (
        _nonneg_int(_read_attr_or_key(comp_details, "reasoning_tokens"))
        or _nonneg_int(_read_attr_or_key(usage, "output_reasoning_tokens"))
        or _nonneg_int(_read_attr_or_key(usage, "reasoning_tokens"))
        or _nonneg_int(_read_attr_or_key(details, "reasoning_tokens"))
    )
    return {
        "input_tokens": in_tok,
        "output_tokens": out_tok,
        "cached_tokens": cached_tok,
        "reasoning_tokens": reasoning_tok,
    }


def _model_candidates(model: str) -> list[str]:
    """Generate normalized lookup keys from exact model string down to provider-stripped model name."""
    raw = model.strip()
    candidates = [raw, raw.lower()]
    if "/" in raw:
        tail = raw.split("/", 1)[1].strip()
        if tail:
            candidates.extend([tail, tail.lower()])
    elif ":" in raw:
        tail = raw.split(":", 1)[1].strip()
        if tail:
            candidates.extend([tail, tail.lower()])
    seen: set[str] = set()
    ordered: list[str] = []
    for item in candidates:
        if item not in seen:
            seen.add(item)
            ordered.append(item)
    return ordered


def _price_entry_from_litellm(entry: Mapping[str, Any]) -> dict[str, float] | None:
    """Convert a per-token LiteLLM model_cost entry into USD per 1M tokens."""
    p_in = entry.get("input_cost_per_token")
    p_out = entry.get("output_cost_per_token")
    if not isinstance(p_in, (int, float)) or not isinstance(p_out, (int, float)):
        return None
    if isinstance(p_in, bool) or isinstance(p_out, bool) or not (math.isfinite(p_in) and math.isfinite(p_out)):
        return None
    out: dict[str, float] = {
        "input": float(p_in) * 1_000_000.0,
        "output": float(p_out) * 1_000_000.0,
    }
    p_cache = entry.get("cache_read_input_token_cost")
    if isinstance(p_cache, (int, float)) and not isinstance(p_cache, bool) and math.isfinite(p_cache):
        out["cached_input"] = float(p_cache) * 1_000_000.0
    p_write = entry.get("cache_creation_input_token_cost")
    if isinstance(p_write, (int, float)) and not isinstance(p_write, bool) and math.isfinite(p_write):
        out["cache_write"] = float(p_write) * 1_000_000.0
    return out


def _valid_price(val: Any) -> float | None:
    """Return a finite non-negative float price, or None for invalid or boolean values."""
    if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val) and val >= 0.0:
        return float(val)
    return None


def lookup_model_prices(
    model: str,  # Model name, with or without provider prefix (e.g. openai/gpt-4o-mini)
    *,
    custom_prices: Mapping[str, Mapping[str, float]] | None = None,  # Optional caller price table (USD per 1M tokens)
) -> dict[str, float] | None:  # Price mapping (input, output, optional cached_input, reasoning) or None
    """Look up offline per-million-token USD prices for model without making network requests."""
    if not isinstance(model, str) or not model.strip():
        return None
    candidates = _model_candidates(model)

    if custom_prices:
        for cand in candidates:
            if cand in custom_prices and isinstance(custom_prices[cand], Mapping):
                entry = custom_prices[cand]
                p_in = _valid_price(entry.get("input"))
                p_out = _valid_price(entry.get("output"))
                if p_in is not None and p_out is not None:
                    parsed: dict[str, float] = {"input": p_in, "output": p_out}
                    for opt in ("cached_input", "reasoning", "cache_write"):
                        opt_v = _valid_price(entry.get(opt))
                        if opt_v is not None:
                            parsed[opt] = opt_v
                    return parsed

    # Only read LiteLLM's price table if LiteLLM is already imported in this process.
    litellm_mod = sys.modules.get("litellm")
    model_cost = getattr(litellm_mod, "model_cost", None) if litellm_mod is not None else None
    if isinstance(model_cost, Mapping):
        for cand in candidates:
            raw_entry = model_cost.get(cand)
            if isinstance(raw_entry, Mapping):
                parsed = _price_entry_from_litellm(raw_entry)
                if parsed is not None:
                    return parsed

    for cand in candidates:
        if cand in BUNDLED_MODEL_PRICES:
            return dict(BUNDLED_MODEL_PRICES[cand])
    return None


def estimate_call_cost(
    model: str,  # Model name
    *,
    input_tokens: int,  # Total input/prompt tokens (including cached and cache-write tokens)
    output_tokens: int,  # Total output/completion tokens
    cached_tokens: int = 0,  # Subset of input tokens served from prompt cache
    reasoning_tokens: int = 0,  # Reasoning tokens billed on reasoning models
    cache_write_tokens: int = 0,  # Subset of input tokens written to prompt cache (e.g. Anthropic cache creation)
    custom_prices: Mapping[str, Mapping[str, float]] | None = None,  # Optional override price table
) -> dict[str, float]:  # Dict with cost_usd and optional saved_cache_cost_usd, or empty when unknown
    """Estimate offline USD cost and prompt-cache savings for one model call."""
    prices = lookup_model_prices(model, custom_prices=custom_prices)
    if prices is None:
        return {}
    p_in = prices["input"] / 1_000_000.0
    p_out = prices["output"] / 1_000_000.0
    p_cached = prices.get("cached_input", prices["input"]) / 1_000_000.0
    p_cache_write = prices.get("cache_write", prices["input"]) / 1_000_000.0
    p_reason = prices.get("reasoning", prices["output"]) / 1_000_000.0

    in_tok = _nonneg_int(input_tokens)
    out_tok = _nonneg_int(output_tokens)
    cache_tok = min(in_tok, _nonneg_int(cached_tokens))
    write_tok = min(max(0, in_tok - cache_tok), _nonneg_int(cache_write_tokens))
    reas_tok = min(out_tok, _nonneg_int(reasoning_tokens))

    uncached_in = max(0, in_tok - cache_tok - write_tok)
    non_reas_out = max(0, out_tok - reas_tok)
    cost = (
        (uncached_in * p_in)
        + (cache_tok * p_cached)
        + (write_tok * p_cache_write)
        + (non_reas_out * p_out)
        + (reas_tok * p_reason)
    )
    result: dict[str, float] = {"cost_usd": round(cost, 8)}
    if cache_tok > 0 and p_in > p_cached:
        result["saved_cache_cost_usd"] = round(cache_tok * (p_in - p_cached), 8)
    return result
