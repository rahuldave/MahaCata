"""Evaluation metrics, score normalization, Cohen's kappa and Elo ratings for provevi."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import datetime, timezone
import json
import math
from typing import TYPE_CHECKING, Any

from .errors import ProveviError

if TYPE_CHECKING:
    from .store import QueryableEvidenceStore

__all__ = [
    "ASSESSMENT_SOURCES",
    "PAIRWISE_WINNERS",
    "cohens_kappa",
    "compute_elo",
    "elo_ratings_from_votes",
    "numeric_score",
    "parse_assessment_value",
    "percentile",
    "run_model_name",
    "summarize_eval_runs",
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


def run_model_name(
    store: QueryableEvidenceStore,  # Evidence store holding the run events
    run_id: str,  # Run identifier to inspect
) -> str:  # Model identifier from run_created or model_called, or "unknown"
    """Return the model name recorded in ``run_created`` or ``model_called`` events for ``run_id``."""
    try:
        for line in store.read_run(run_id).lines():
            try:
                ev = json.loads(line)
            except ValueError:  # pragma: no cover - corrupt event line guard
                continue
            data = ev.get("data") or {}
            if ev.get("type") == "run_created":
                spec_model = (data.get("spec") or {}).get("model")
                if isinstance(spec_model, str) and spec_model:
                    return spec_model
            elif ev.get("type") == "model_called":
                m = data.get("model")
                if isinstance(m, str) and m:
                    return m
    except ProveviError:  # pragma: no cover - defensive read fallback
        pass
    return "unknown"


def elo_ratings_from_votes(
    store: QueryableEvidenceStore,  # Evidence store used to resolve agent or model player names
    votes: Sequence[dict[str, Any]],  # Pairwise vote rows containing run_a, run_b and winner
    *,
    group_by: str = "agent",  # Grouping key: "agent", "model" or "run"
    model_resolver: Callable[[QueryableEvidenceStore, str], str] | None = None,  # Optional custom model lookup
) -> list[dict[str, Any]]:  # Sorted Elo leaderboard rows
    """Compute Elo ratings over a pre-filtered list of pairwise comparison votes."""
    if group_by not in ("agent", "model", "run"):
        raise ProveviError(f"group_by must be one of 'agent', 'model', 'run', got {group_by!r}")
    resolve_model = model_resolver or run_model_name
    matches: list[dict[str, str]] = []
    model_cache: dict[str, str] = {}

    def _player(rid: str) -> str:
        """Resolve the Elo player identifier for one run ID."""
        if group_by == "run":
            return rid
        if group_by == "model":
            if rid not in model_cache:
                model_cache[rid] = resolve_model(store, rid)
            return model_cache[rid]
        row = store.run(rid)
        return str((row or {}).get("agent_id") or rid)

    for v in votes:
        matches.append({"player_a": _player(v["run_a"]), "player_b": _player(v["run_b"]), "winner": v["winner"]})
    return compute_elo(matches)


def _finite_bound(raw: Any, default: float) -> float:
    """Return a finite numeric scale bound excluding booleans."""
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isfinite(raw):
        return float(raw)
    return default


def _agreement_label(val: Any) -> str:
    """Normalize an assessment value to a categorical label for Cohen's kappa."""
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, (int, float)):
        return f"{float(val):g}"
    text = str(val).strip()
    low = text.lower()
    return low if low in ("true", "false") else text


def summarize_eval_runs(
    store: QueryableEvidenceStore,  # Evidence store holding run events and assessments
    rows: Sequence[dict[str, Any]],  # Pre-filtered run row dicts to aggregate
    *,
    experiment: str | None = None,  # Optional experiment URI scope for loading assessments
    model_resolver: Callable[[QueryableEvidenceStore, str], str] | None = None,  # Optional custom model lookup
) -> dict[str, Any]:  # Summary dict matching QueryableEvidenceStore.summary()
    """Aggregate status counts, tokens, cost, latency, metric means and kappa over selected runs."""
    allowed_ids = {r["run_id"] for r in rows}
    if not allowed_ids:
        return {
            "total_runs": 0,
            "status_counts": {},
            "tokens": {"input_tokens": 0, "output_tokens": 0, "cached_tokens": 0, "reasoning_tokens": 0},
            "cost": {"total_cost_usd": 0.0, "saved_cache_cost_usd": 0.0},
            "latency_ms": {"p50": None, "p95": None, "mean": None, "count": 0},
            "by_group": [],
            "agreement": {},
        }
    resolve_model = model_resolver or run_model_name
    scores_by_run: dict[str, dict[str, list[float]]] = {}
    human_labels: dict[tuple[str, str], str] = {}
    judge_labels: dict[tuple[str, str], str] = {}
    for a in store.assessments(target_kind="run", experiment=experiment):
        tid = str(a["target_id"])
        if tid not in allowed_ids:
            continue
        val = a["value"]
        meta = a.get("metadata") or {}
        s_min = _finite_bound(meta.get("scale_min"), 0.0)
        s_max = _finite_bound(meta.get("scale_max"), 1.0)
        num = numeric_score(val, scale_min=s_min, scale_max=s_max)
        if num is not None:
            scores_by_run.setdefault(tid, {}).setdefault(a["name"], []).append(num)
        if val is not None:
            lbl = _agreement_label(val)
            if a["source"] == "human":
                human_labels[(tid, a["name"])] = lbl
            elif a["source"] == "judge":
                judge_labels[(tid, a["name"])] = lbl

    status_counts: dict[str, int] = {}
    all_lat: list[float] = []
    tot_tok = {"input_tokens": 0, "output_tokens": 0, "cached_tokens": 0, "reasoning_tokens": 0}
    tot_cost = 0.0
    tot_saved = 0.0
    groups: dict[tuple[str | None, str | None, str], dict[str, Any]] = {}
    for r in rows:
        rid = r["run_id"]
        st = str(r.get("status") or "unknown")
        status_counts[st] = status_counts.get(st, 0) + 1
        model_name = resolve_model(store, rid)
        in_t = out_t = cache_t = reas_t = 0
        c_usd = s_usd = 0.0
        for line in store.read_run(rid).lines():
            try:
                ev = json.loads(line)
            except ValueError:  # pragma: no cover - corrupt event line guard
                continue
            if ev.get("type") == "model_called":
                d = ev.get("data") or {}
                for k, tgt in (
                    ("input_tokens", "in"),
                    ("output_tokens", "out"),
                    ("cached_tokens", "cache"),
                    ("reasoning_tokens", "reas"),
                ):
                    v = d.get(k)
                    if isinstance(v, int) and not isinstance(v, bool):
                        if tgt == "in":
                            in_t += v
                        elif tgt == "out":
                            out_t += v
                        elif tgt == "cache":
                            cache_t += v
                        else:
                            reas_t += v
                cv = d.get("cost_usd")
                if isinstance(cv, (int, float)) and not isinstance(cv, bool) and math.isfinite(cv):
                    c_usd += float(cv)
                sv = d.get("saved_cache_cost_usd")
                if isinstance(sv, (int, float)) and not isinstance(sv, bool) and math.isfinite(sv):
                    s_usd += float(sv)
        tot_tok["input_tokens"] += in_t
        tot_tok["output_tokens"] += out_t
        tot_tok["cached_tokens"] += cache_t
        tot_tok["reasoning_tokens"] += reas_t
        tot_cost += c_usd
        tot_saved += s_usd
        dur: float | None = None
        if r.get("started_at") and r.get("ended_at"):
            try:
                t0 = datetime.fromisoformat(str(r["started_at"]).replace("Z", "+00:00"))
                t1 = datetime.fromisoformat(str(r["ended_at"]).replace("Z", "+00:00"))
                t0 = t0 if t0.tzinfo else t0.replace(tzinfo=timezone.utc)
                t1 = t1 if t1.tzinfo else t1.replace(tzinfo=timezone.utc)
                dur = max(0.0, (t1 - t0).total_seconds() * 1000.0)
                all_lat.append(dur)
            except ValueError:  # pragma: no cover - malformed timestamp guard
                pass
        gkey = (r.get("experiment_id"), r.get("agent_id"), model_name)
        grp = groups.setdefault(
            gkey,
            {
                "experiment_id": r.get("experiment_id"),
                "agent_id": r.get("agent_id"),
                "model": model_name,
                "runs": 0,
                "completed": 0,
                "failed": 0,
                "input_tokens": 0,
                "output_tokens": 0,
                "cached_tokens": 0,
                "reasoning_tokens": 0,
                "cost_usd": 0.0,
                "saved_cache_cost_usd": 0.0,
                "_lat": [],
                "_scores": {},
            },
        )
        grp["runs"] += 1
        if st == "completed":
            grp["completed"] += 1
        elif st in ("failed", "cancelled", "incomplete"):
            grp["failed"] += 1
        grp["input_tokens"] += in_t
        grp["output_tokens"] += out_t
        grp["cached_tokens"] += cache_t
        grp["reasoning_tokens"] += reas_t
        grp["cost_usd"] += c_usd
        grp["saved_cache_cost_usd"] += s_usd
        if dur is not None:
            grp["_lat"].append(dur)
        for m_name, vals in scores_by_run.get(rid, {}).items():
            grp["_scores"].setdefault(m_name, []).extend(vals)

    by_group: list[dict[str, Any]] = []
    for grp in groups.values():
        means = {k: round(sum(v) / len(v), 4) for k, v in sorted(grp["_scores"].items()) if v}
        comp = round(sum(means.values()) / len(means), 4) if means else None
        by_group.append(
            {
                "experiment_id": grp["experiment_id"],
                "agent_id": grp["agent_id"],
                "model": grp["model"],
                "runs": grp["runs"],
                "completed": grp["completed"],
                "failed": grp["failed"],
                "input_tokens": grp["input_tokens"],
                "output_tokens": grp["output_tokens"],
                "cached_tokens": grp["cached_tokens"],
                "reasoning_tokens": grp["reasoning_tokens"],
                "cost_usd": round(grp["cost_usd"], 8),
                "saved_cache_cost_usd": round(grp["saved_cache_cost_usd"], 8),
                "latency_p50_ms": percentile(grp["_lat"], 50.0),
                "latency_p95_ms": percentile(grp["_lat"], 95.0),
                "scores": means,
                "composite_score": comp,
            }
        )
    by_group.sort(
        key=lambda x: (
            -(x["composite_score"] if x["composite_score"] is not None else -1.0),
            x["cost_usd"],
            x["experiment_id"] or "",
            x["agent_id"] or "",
        )
    )
    pairs_by_metric: dict[str, list[tuple[str, str]]] = {}
    for key, h_lbl in human_labels.items():
        if key in judge_labels:
            pairs_by_metric.setdefault(key[1], []).append((h_lbl, judge_labels[key]))
    agreement = {m: cohens_kappa(ps) for m, ps in sorted(pairs_by_metric.items()) if ps}
    return {
        "total_runs": len(rows),
        "status_counts": status_counts,
        "tokens": tot_tok,
        "cost": {"total_cost_usd": round(tot_cost, 8), "saved_cache_cost_usd": round(tot_saved, 8)},
        "latency_ms": {
            "p50": percentile(all_lat, 50.0),
            "p95": percentile(all_lat, 95.0),
            "mean": round(sum(all_lat) / len(all_lat), 3) if all_lat else None,
            "count": len(all_lat),
        },
        "by_group": by_group,
        "agreement": agreement,
    }
