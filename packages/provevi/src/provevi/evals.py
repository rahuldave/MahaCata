"""Evaluation metrics, score normalization, Cohen's kappa and Elo ratings for provevi."""

from __future__ import annotations

import json
import math
from typing import Any

__all__ = [
    "ASSESSMENT_SOURCES",
    "PAIRWISE_WINNERS",
    "cohens_kappa",
    "compute_elo",
    "numeric_score",
    "parse_assessment_value",
    "percentile",
]

#: Valid assessment provenance sources recorded in provevi_assessments.
ASSESSMENT_SOURCES = ("human", "judge", "code", "imported")

#: Valid winner outcomes recorded in provevi_pairwise.
PAIRWISE_WINNERS = ("a", "b", "tie", "both_bad")


def parse_assessment_value(
    raw: str | None,  # Raw text stored in provevi_assessments.value
) -> Any:  # Decoded JSON scalar/object, or raw string if not JSON
    """Decode a stored assessment value from JSON, falling back to plain text."""
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return raw


def numeric_score(
    value: Any,  # Decoded assessment value (bool, int, float, or string label)
    *,
    scale_min: float = 0.0,  # Lower bound of the raw numeric scale
    scale_max: float = 1.0,  # Upper bound of the raw numeric scale
) -> float | None:  # Normalized score in [0.0, 1.0], or None if non-numeric
    """Convert a scalar assessment value into a normalized [0.0, 1.0] score."""
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        num = float(value)
        if not math.isfinite(num):
            return None
        if scale_max > scale_min:
            norm = (num - scale_min) / (scale_max - scale_min)
            return max(0.0, min(1.0, norm))
        return max(0.0, min(1.0, num))
    if isinstance(value, str):
        low = value.strip().lower()
        if low in {"true", "pass", "passed", "yes"}:
            return 1.0
        if low in {"false", "fail", "failed", "no"}:
            return 0.0
        try:
            num = float(low)
        except ValueError:
            return None
        return numeric_score(num, scale_min=scale_min, scale_max=scale_max)
    return None


def percentile(
    values: list[float],  # Finite numeric samples
    p: float,  # Percentile in [0.0, 100.0]
) -> float | None:  # Linearly interpolated percentile, or None if values is empty
    """Compute the linearly interpolated p-th percentile of values."""
    clean = sorted(v for v in values if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v))
    if not clean:
        return None
    if len(clean) == 1:
        return round(float(clean[0]), 3)
    clamped = max(0.0, min(100.0, float(p)))
    pos = (clamped / 100.0) * (len(clean) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return round(float(clean[lo]), 3)
    frac = pos - lo
    return round(float(clean[lo] + (clean[hi] - clean[lo]) * frac), 3)


def cohens_kappa(
    pairs: list[tuple[str, str]],  # Paired (rater_a, rater_b) categorical labels
) -> dict[str, Any]:  # Agreement stats: n, labels, observed_agreement, expected_agreement, kappa, confusion_matrix
    """Compute Cohen's kappa and a confusion matrix for paired categorical ratings."""
    n = len(pairs)
    if n == 0:
        return {
            "n": 0,
            "labels": [],
            "observed_agreement": None,
            "expected_agreement": None,
            "kappa": None,
            "confusion_matrix": {},
        }
    labels = sorted({label for pair in pairs for label in pair})
    matrix: dict[str, dict[str, int]] = {a: {b: 0 for b in labels} for a in labels}
    for left, right in pairs:
        matrix[left][right] += 1
    agree = sum(matrix[lbl][lbl] for lbl in labels)
    p_obs = agree / n
    p_exp = sum((sum(matrix[lbl].values()) / n) * (sum(matrix[row][lbl] for row in labels) / n) for lbl in labels)
    if abs(1.0 - p_exp) < 1e-12:
        kappa = 1.0 if abs(p_obs - 1.0) < 1e-12 else 0.0
    else:
        kappa = (p_obs - p_exp) / (1.0 - p_exp)
    return {
        "n": n,
        "labels": labels,
        "observed_agreement": round(p_obs, 4),
        "expected_agreement": round(p_exp, 4),
        "kappa": round(kappa, 4),
        "confusion_matrix": matrix,
    }


def compute_elo(
    matches: list[dict[str, Any]],  # Chronological match dicts with player_a, player_b and winner
    *,
    initial: float = 1500.0,  # Starting Elo rating for every unseen player
    k_factor: float = 32.0,  # Maximum per-match Elo update step
) -> list[dict[str, Any]]:  # Sorted leaderboard rows (highest rating first)
    """Compute standard Elo ratings and match tallies from pairwise comparison votes."""
    stats: dict[str, dict[str, Any]] = {}

    def _ensure(player: str) -> dict[str, Any]:
        """Return or initialize the Elo tracking record for player."""
        if player not in stats:
            stats[player] = {
                "player": player,
                "rating": float(initial),
                "matches": 0,
                "wins": 0,
                "losses": 0,
                "ties": 0,
                "both_bad": 0,
            }
        return stats[player]

    for match in matches:
        pa = str(match["player_a"])
        pb = str(match["player_b"])
        winner = str(match["winner"])
        if pa == pb or winner not in PAIRWISE_WINNERS:
            continue
        sa = _ensure(pa)
        sb = _ensure(pb)
        exp_a = 1.0 / (1.0 + 10.0 ** ((sb["rating"] - sa["rating"]) / 400.0))
        exp_b = 1.0 - exp_a
        if winner == "a":
            score_a, score_b = 1.0, 0.0
            sa["wins"] += 1
            sb["losses"] += 1
        elif winner == "b":
            score_a, score_b = 0.0, 1.0
            sa["losses"] += 1
            sb["wins"] += 1
        elif winner == "tie":
            score_a, score_b = 0.5, 0.5
            sa["ties"] += 1
            sb["ties"] += 1
        else:
            score_a, score_b = 0.5, 0.5
            sa["both_bad"] += 1
            sb["both_bad"] += 1
        sa["matches"] += 1
        sb["matches"] += 1
        sa["rating"] += k_factor * (score_a - exp_a)
        sb["rating"] += k_factor * (score_b - exp_b)

    out: list[dict[str, Any]] = []
    for row in stats.values():
        m = row["matches"]
        win_rate = round(row["wins"] / m, 4) if m > 0 else 0.0
        out.append(
            {
                "player": row["player"],
                "rating": round(row["rating"], 2),
                "matches": m,
                "wins": row["wins"],
                "losses": row["losses"],
                "ties": row["ties"],
                "both_bad": row["both_bad"],
                "win_rate": win_rate,
            }
        )
    out.sort(key=lambda r: (-r["rating"], -r["wins"], r["player"]))
    return out
