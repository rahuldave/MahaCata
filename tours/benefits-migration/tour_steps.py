"""Runnable step helpers for the Benefits Navigator v1 -> v2 migration tour."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import httpx

from provevi import SqliteStore, read_events
from provrun import build_rerun_spec


def _state_path(tour_dir: Path) -> Path:
    """Return the path to the tour run-state JSON file inside tour_dir."""
    return tour_dir / "tour_state.json"


def _load_state(tour_dir: Path) -> dict[str, Any]:
    """Load persisted tour state JSON from tour_dir if present."""
    p = _state_path(tour_dir)
    return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else {}


def _save_state(tour_dir: Path, state: dict[str, Any]) -> None:
    """Write tour state JSON atomically into tour_dir."""
    _state_path(tour_dir).write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _ux_check(
    web_url: str,
    *,
    arch_mode: str,
    member_id: str,
    provider_id: str,
    question: str,
    session_id: str,
    parent_run: str | None = None,
) -> dict[str, Any]:
    """Authenticate against the stateless Benefits UX (:8010) and run one check."""
    with httpx.Client(base_url=web_url.rstrip("/"), timeout=90.0) as client:
        login = client.post("/api/login", json={"username": "nav_user", "password": "demo-nav-pass-123"})
        login.raise_for_status()
        token = login.json()["access_token"]
        payload: dict[str, Any] = {
            "question": question,
            "inputs": {
                "member_id": member_id,
                "provider_id": provider_id,
                "as_of_date": "2026-11-04",
                "service_category": "Physical Therapy",
            },
            "session_id": session_id,
            "arch_mode": arch_mode,
        }
        if parent_run:
            payload["parent_run"] = parent_run
        resp = client.post("/api/check", headers={"Authorization": f"Bearer {token}"}, json=payload)
        resp.raise_for_status()
        return resp.json()


def cmd_ux_v1(tour_dir: Path, web_url: str) -> int:
    """Run Scenario 1 (Gold PPO) in v1 mode through the stateless UX."""
    res = _ux_check(
        web_url,
        arch_mode="v1",
        member_id="M001",
        provider_id="P001",
        question="Is physical therapy covered in-network and what is the copay?",
        session_id="mig-session-01",
    )
    if not res.get("verified"):
        raise RuntimeError(f"v1 run {res.get('run_id')} failed bundle verification")
    state = _load_state(tour_dir)
    state["v1_run_id"] = res["run_id"]
    state["v1_session_id"] = res["session_id"]
    _save_state(tour_dir, state)
    summary = {
        "arch_mode": res["arch_mode"],
        "app_uri": res["app_uri"],
        "code_pkg": res["code_pkg"],
        "run_id": res["run_id"],
        "verified": res["verified"],
        "coverage": res["output"]["coverage"],
        "estimate": res["output"]["estimate"],
        "step_count": len(res["steps"]),
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def cmd_ux_v2(tour_dir: Path, web_url: str) -> int:
    """Run Scenario 3 (Bronze HDHP conflict) in v2 mode through the stateless UX."""
    state = _load_state(tour_dir)
    res = _ux_check(
        web_url,
        arch_mode="v2",
        member_id="M003",
        provider_id="P001",
        question="Check whether the plan document matches the table copay for M003.",
        session_id="mig-session-01",
        parent_run=state.get("v1_run_id"),
    )
    if not res.get("verified"):
        raise RuntimeError(f"v2 run {res.get('run_id')} failed bundle verification")
    state["v2_run_id"] = res["run_id"]
    _save_state(tour_dir, state)
    out = res["output"]
    observed_tools = [s["tool"] for s in res["steps"] if s.get("confidence") == "observed"]
    summary = {
        "arch_mode": res["arch_mode"],
        "app_uri": res["app_uri"],
        "code_pkg": res["code_pkg"],
        "run_id": res["run_id"],
        "parent_run": res["parent_run"],
        "verified": res["verified"],
        "coverage": out["coverage"],
        "escalation_recommended": out["escalation_recommended"],
        "issues": out["issues"],
        "staged_input_count": out["staged_input_count"],
        "paged_plan_path": out["paged_plan_path"],
        "paged_plan_uri": out["paged_plan_uri"],
        "nearby_clinics": [c["name"] for c in out["nearby_clinics"]],
        "clinics_truncated": out["clinics_truncated"],
        "observed_mcp_tools": observed_tools,
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def cmd_compare(tour_dir: Path) -> int:
    """Compare v1 vs v2 recorded inputs, role='paged', observed MCP calls, lineage and reruns."""
    state = _load_state(tour_dir)
    v1_id = state["v1_run_id"]
    v2_id = state["v2_run_id"]
    db = SqliteStore(tour_dir / "evidence.db", create=False)

    v1_inputs = db.inputs(v1_id)
    v2_inputs = db.inputs(v2_id)
    v1_upfront = [i["agent_path"] for i in v1_inputs if i.get("role") != "paged"]
    v2_upfront = [i["agent_path"] for i in v2_inputs if i.get("role") != "paged"]
    v2_paged = [
        {"agent_path": i["agent_path"], "uri": i["uri"], "role": i.get("role")}
        for i in v2_inputs
        if i.get("role") == "paged"
    ]

    bronze_uri = "data://acme/benefits/staging/plans/acme_bronze_hdhp_2026.txt"
    readers = db.runs_reading(bronze_uri)
    rerun_v2 = build_rerun_spec(db, v2_id)

    v2_events = read_events(tour_dir / "runs" / v2_id / "evidence")
    observed_calls = [
        {"tool": e.data.get("tool"), "server": e.data.get("server_name"), "confidence": e.confidence}
        for e in v2_events
        if e.type == "tool_called" and e.confidence == "observed"
    ]

    report = {
        "v1_run_id": v1_id,
        "v1_upfront_input_count": len(v1_upfront),
        "v2_run_id": v2_id,
        "v2_upfront_input_count": len(v2_upfront),
        "v2_paged_inputs": v2_paged,
        "v2_observed_mcp_calls": observed_calls,
        "runs_reading_bronze_includes_v1": v1_id in readers,
        "runs_reading_bronze_includes_v2": v2_id in readers,
        "rerun_v2_inputs": [inp["name"] for inp in rerun_v2["agent"]["inputs"]],
        "rerun_v2_mcp_servers": rerun_v2["agent"].get("mcp_servers", []),
        "rerun_v2_provcat_ro_prefixes": rerun_v2["agent"].get("provcat_ro_prefixes", []),
    }
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


def main(argv: list[str] | None = None) -> int:
    """Parse CLI arguments and dispatch the requested migration tour step."""
    parser = argparse.ArgumentParser(description="Benefits Navigator v1 -> v2 migration tour step runner.")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("ux-v1", "ux-v2"):
        p = sub.add_parser(name)
        p.add_argument("tour_dir", type=Path)
        p.add_argument("--web-url", default="http://127.0.0.1:8010")
    p_cmp = sub.add_parser("compare")
    p_cmp.add_argument("tour_dir", type=Path)

    args = parser.parse_args(argv)
    if args.cmd == "ux-v1":
        return cmd_ux_v1(args.tour_dir, args.web_url)
    if args.cmd == "ux-v2":
        return cmd_ux_v2(args.tour_dir, args.web_url)
    if args.cmd == "compare":
        return cmd_compare(args.tour_dir)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
