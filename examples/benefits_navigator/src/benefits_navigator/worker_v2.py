"""Spec 2 ``provrun-worker-v1`` entrypoint for Benefits Navigator v2.

Runs inside ``bwrap --unshare-net``, ``sandbox-exec``, or Docker
``--network=none`` with zero MahaCata imports and zero third-party packages.

Unlike ``benefits-v1`` (which stages all nine files upfront under ``/input``),
``benefits-v2`` stages only the five CSV tables upfront via ``NodeBlobCache``
copy-on-write and uses ``/tools/bin/mcp-call`` over the host
``BrokerGateway`` Unix socket to:

1. Demand-page ONLY the member's matching plan document from ``provcat-ro``
   into ``/paged/<sha256>`` (recording ``role="paged"`` in ``provevi``).
2. Query the brokered ``provider-lookup`` clinic directory MCP service
   (with host-only bearer token injection, ``max_rows: 2``, and
   ``confidence="observed"`` audit events).
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .workflow import evaluate_benefits

__all__ = ["run_worker_v2"]

_WORKER_SCHEMA = "provrun-worker-v1"
_PLANS_PREFIX = "data://acme/benefits/staging/plans"
_PLAN_FILENAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\.txt\Z")
_PAGED_AGENT_PATH_RE = re.compile(r"^/paged/([A-Za-z0-9][A-Za-z0-9._-]{0,127})\Z")
_REGION_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}\Z")

_OVERRIDE_REVIEW_SCHEMA: dict[str, Any] = {
    "title": "OverrideReviewForm",
    "type": "object",
    "additionalProperties": False,
    "required": ["decision"],
    "properties": {
        "decision": {
            "title": "Decision",
            "type": "string",
            "enum": ["approve_override", "deny_override", "request_docs"],
        },
        "approved_copay_usd": {
            "title": "Approved Copay Usd",
            "anyOf": [
                {"type": "number", "minimum": 0.0, "maximum": 10000.0},
                {"type": "null"},
            ],
            "default": None,
        },
        "reviewer_notes": {
            "title": "Reviewer Notes",
            "type": "string",
            "maxLength": 1000,
            "default": "",
        },
    },
}

_OVERRIDE_REVIEW_UI_DOC = (
    "## High-Value Benefits Override Review\n\n"
    '<Callout kind="warning" title="Manual override required">\n'
    "Estimated out-of-pocket copay exceeds the automated threshold. "
    "Review the member summary below before resuming.\n"
    "</Callout>\n\n"
    '<Table from="context.cost_breakdown" '
    'columns="member_id,plan_id,estimated_copay_usd,threshold_usd,escalation" '
    'caption="Cost breakdown" />\n\n'
    '<Choice name="decision" mode="single" label="Reviewer decision" />\n'
    '<Field name="approved_copay_usd" label="Approved copay override (USD, optional)" />\n'
    '<Field name="reviewer_notes" label="Reviewer notes" multiline="true" />\n'
)


def _load_provrun_tools() -> Any:
    """Import the sandbox-projected pure-stdlib ``provrun_tools`` helper from ``PROVRUN_TOOLS_DIR/py``."""
    tools_py = Path(os.environ.get("PROVRUN_TOOLS_DIR", "/tools")) / "py"
    tools_py_str = str(tools_py)
    if tools_py.is_dir() and tools_py_str not in sys.path:
        sys.path.insert(0, tools_py_str)
    import importlib

    return importlib.import_module("provrun_tools")


def _extract_override_threshold(prompt_text: str) -> float | None:
    """Parse optional ``inputs.override_threshold_usd`` from the JSON request prompt."""
    try:
        parsed = json.loads(prompt_text)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    inputs = parsed.get("inputs")
    if not isinstance(inputs, dict):
        return None
    raw = inputs.get("override_threshold_usd")
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw >= 0:
        return float(raw)
    return None


class _McpCallError(RuntimeError):
    """Non-zero exit from ``/tools/bin/mcp-call``."""


class _McpProtocolError(RuntimeError):
    """Malformed or unsafe response payload from ``/tools/bin/mcp-call``."""


def _utc_now() -> str:
    """Return an ISO-8601 UTC timestamp for NDJSON outbox events."""
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _safe_child(root: Path, rel_name: str) -> Path:
    """Resolve a single-level relative filename strictly inside root without traversal."""
    clean = rel_name.strip()
    if not clean or "/" in clean or "\\" in clean or clean in (".", "..") or "\x00" in clean:
        raise ValueError(f"invalid relative path {rel_name!r}")
    target = (root / clean).resolve()
    if not target.is_relative_to(root.resolve()):
        raise ValueError(f"path {rel_name!r} escapes {root}")
    return target


def _call_mcp(
    mcp_call_bin: str,
    server: str,
    tool: str,
    args: dict[str, str],
) -> dict[str, Any]:
    """Invoke ``/tools/bin/mcp-call`` over the host BrokerGateway socket and parse JSON."""
    cmd = [mcp_call_bin, server, tool]
    for key, val in args.items():
        cmd.extend(["--arg", f"{key}={val}"])
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
        raise _McpCallError(f"mcp-call {server}/{tool} failed: {detail}")
    try:
        parsed = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise _McpProtocolError(f"mcp-call {server}/{tool} returned invalid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise _McpProtocolError(f"mcp-call {server}/{tool} returned non-object JSON")
    return parsed


def _resolve_paged_file(paged_root: Path, agent_path: str) -> Path:
    """Validate a ``/paged/<name>`` path from ``provcat.stage`` and resolve it inside ``paged_root``."""
    match = _PAGED_AGENT_PATH_RE.match(agent_path)
    if match is None or ".." in match.group(1):
        raise _McpProtocolError(f"provcat.stage returned unsafe agent_path {agent_path!r}")
    candidate = paged_root / match.group(1)
    if candidate.is_symlink():
        raise _McpProtocolError(f"provcat.stage returned symlinked agent_path {agent_path!r}")
    return _safe_child(paged_root, match.group(1))


def run_worker_v2(
    *,
    request_path: Path | None = None,  # Optional override for PROVRUN_REQUEST_PATH
    input_dir: Path | None = None,  # Optional override for PROVRUN_INPUT_DIR
    output_dir: Path | None = None,  # Optional override for PROVRUN_OUTPUT_DIR
    paged_dir: Path | None = None,  # Optional override for PROVRUN_PAGED_DIR (/paged in bwrap/Docker)
    events_out: Path | None = None,  # Optional override for PROVRUN_EVENTS_OUT
    mcp_call_bin: str | None = None,  # Optional override for /tools/bin/mcp-call
) -> int:  # Process exit code (0 on success)
    """Execute one Benefits Navigator v2 worker run with provcat-ro paging and brokered MCP."""
    in_root = input_dir or Path(os.environ.get("PROVRUN_INPUT_DIR", "/input"))
    out_root = output_dir or Path(os.environ.get("PROVRUN_OUTPUT_DIR", "/output"))
    paged_root = paged_dir or Path(os.environ.get("PROVRUN_PAGED_DIR", "/paged"))
    req_file = request_path or Path(os.environ.get("PROVRUN_REQUEST_PATH", str(in_root / "_request.json")))
    ev_env = os.environ.get("PROVRUN_EVENTS_OUT", "")
    ev_file = events_out or (Path(ev_env) if ev_env else None)
    mcp_bin = mcp_call_bin or os.environ.get("PROVRUN_MCP_CALL", "/tools/bin/mcp-call")

    req_doc = json.loads(req_file.read_text(encoding="utf-8"))
    prompt_text = str(req_doc.get("prompt") or "")

    seq = 0
    paged_plan_uri: str | None = None
    paged_plan_path: str | None = None

    def _emit_step(tool_name: str, args: dict[str, Any], fn: Any) -> Any:
        """Execute one deterministic step and append its provrun-worker-v1 NDJSON event."""
        nonlocal seq
        result = fn()
        seq += 1
        if ev_file is not None:
            ev_file.parent.mkdir(parents=True, exist_ok=True)
            event_doc = {
                "schema": _WORKER_SCHEMA,
                "seq": seq,
                "ts": _utc_now(),
                "kind": "step_completed",
                "tool": tool_name,
                "args": args,
                "result": result,
            }
            with ev_file.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(event_doc, sort_keys=True, ensure_ascii=False, allow_nan=False) + "\n")
                fh.flush()
        return result

    def _read_input_v2(rel_name: str) -> str:
        """Read CSV tables from /input and demand-page plan .txt files via provcat-ro."""
        nonlocal paged_plan_uri, paged_plan_path
        clean = rel_name.strip()
        if clean.endswith(".txt"):
            if not _PLAN_FILENAME_RE.match(clean) or ".." in clean:
                raise ValueError(f"invalid relative path {rel_name!r}")
            plan_uri = f"{_PLANS_PREFIX}/{clean}"
            try:
                staged = _call_mcp(mcp_bin, "provcat-ro", "provcat.stage", {"uri": plan_uri})
            except _McpCallError as exc:
                raise FileNotFoundError(f"plan document {plan_uri} could not be paged: {exc}") from exc
            agent_path = str(staged.get("agent_path") or "")
            if not agent_path:
                raise FileNotFoundError(f"provcat.stage did not return agent_path for {plan_uri}")
            paged_file = _resolve_paged_file(paged_root, agent_path)
            if not paged_file.is_file():
                raise _McpProtocolError(f"provcat.stage returned missing paged file {agent_path!r} for {plan_uri}")
            paged_plan_uri = str(staged.get("uri") or plan_uri)
            paged_plan_path = agent_path
            return paged_file.read_text(encoding="utf-8")
        return _safe_child(in_root, rel_name).read_text(encoding="utf-8")

    answer_text, output_doc, usage = evaluate_benefits(
        prompt_text,
        read_input_text=_read_input_v2,
        record_step=_emit_step,
    )

    # Enrich with nearby in-network clinics via host-brokered provider-lookup MCP (air-gapped!).
    member_rows = (output_doc.get("source_records_used") or {}).get("members") or []
    region = str(member_rows[0].get("region") or "northeast").strip().lower() if member_rows else "northeast"
    if not _REGION_RE.match(region):
        raise RuntimeError(f"invalid member region {region!r}")
    clinic_resp = _call_mcp(
        mcp_bin,
        "provider-lookup",
        "lookup_clinic",
        {"region": region, "specialty": "Physical Therapy"},
    )
    raw_rows = clinic_resp.get("rows")
    if raw_rows is None:
        nearby_clinics: list[Any] = []
    elif isinstance(raw_rows, list):
        nearby_clinics = list(raw_rows)
    else:
        raise _McpProtocolError("provider-lookup returned non-list rows")
    clinics_truncated = bool(clinic_resp.get("truncated", False))

    staged_csv_count = sum(1 for p in in_root.iterdir() if p.is_file() and p.name.endswith(".csv"))
    output_doc["architecture_mode"] = "v2"
    output_doc["staged_input_count"] = staged_csv_count
    output_doc["paged_plan_uri"] = paged_plan_uri
    output_doc["paged_plan_path"] = paged_plan_path
    output_doc["nearby_clinics"] = nearby_clinics
    output_doc["clinics_truncated"] = clinics_truncated
    output_doc["clinic_mcp_server"] = "provider-lookup"

    # Optional Stage 2 HITL reviewer override when estimated out-of-pocket cost exceeds threshold.
    threshold_usd = _extract_override_threshold(prompt_text)
    estimate_obj = output_doc.get("estimate")
    est_amount: float | None = None
    if isinstance(estimate_obj, dict) and estimate_obj.get("amount") is not None:
        try:
            est_amount = float(estimate_obj["amount"])
        except (TypeError, ValueError):
            est_amount = None
    if threshold_usd is not None and (
        (est_amount is not None and est_amount > threshold_usd) or bool(output_doc.get("escalation_recommended"))
    ):
        member_id = str(member_rows[0].get("member_id") or "") if member_rows else ""
        plan_id = str(member_rows[0].get("plan_id") or "") if member_rows else ""
        tools_mod = _load_provrun_tools()
        override_prompt = (
            f"Estimated copay for member {member_id or 'unknown'} exceeds "
            f"${threshold_usd:.2f}; reviewer override required."
        )
        override_resp = tools_mod.human.ask(
            override_prompt,
            schema=_OVERRIDE_REVIEW_SCHEMA,
            ui_doc=_OVERRIDE_REVIEW_UI_DOC,
            kind="form",
            wait_key="benefits-high-value-override",
            context={
                "cost_breakdown": [
                    {
                        "member_id": member_id,
                        "plan_id": plan_id,
                        "estimated_copay_usd": est_amount if est_amount is not None else "n/a",
                        "threshold_usd": threshold_usd,
                        "escalation": bool(output_doc.get("escalation_recommended")),
                    }
                ]
            },
        )
        if isinstance(override_resp, dict):
            output_doc["override_review"] = dict(override_resp)
            dec = str(override_resp.get("decision") or "")
            approved_amt = override_resp.get("approved_copay_usd")
            notes = str(override_resp.get("reviewer_notes") or "").strip()
            if (
                dec == "approve_override"
                and isinstance(approved_amt, (int, float))
                and not isinstance(approved_amt, bool)
            ):
                output_doc["estimate"] = {
                    "amount": f"{float(approved_amt):.2f}",
                    "currency": "USD",
                    "basis": "reviewer_override",
                }
                output_doc["coverage"] = "conditional"
                output_doc["escalation_recommended"] = False
            suffix = f" Reviewer override decision: {dec}."
            if notes:
                suffix += f" Notes: {notes}"
            answer_text = f"{answer_text}{suffix}"
            output_doc["answer"] = answer_text

    if ev_file is not None:
        seq += 1
        summary_ev = {
            "schema": _WORKER_SCHEMA,
            "seq": seq,
            "ts": _utc_now(),
            "kind": "trace_note",
            "usage": usage,
            "result": {
                "architecture_mode": "v2",
                "coverage": output_doc.get("coverage"),
                "paged_plan_path": paged_plan_path,
                "nearby_clinic_count": len(nearby_clinics),
                "clinics_truncated": clinics_truncated,
            },
        }
        with ev_file.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(summary_ev, sort_keys=True, ensure_ascii=False, allow_nan=False) + "\n")
            fh.flush()

    out_root.mkdir(parents=True, exist_ok=True)
    (out_root / "response.json").write_text(
        json.dumps(output_doc, indent=2, sort_keys=True, ensure_ascii=False, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    (out_root / "response.txt").write_text(answer_text, encoding="utf-8")
    return 0


if __name__ == "__main__":  # pragma: no cover - CLI worker entrypoint
    sys.exit(run_worker_v2())
