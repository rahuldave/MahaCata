"""Standalone pure-stdlib ``provrun-worker-v1`` entrypoint for Benefits Navigator.

Runs inside ``bwrap``, ``sandbox-exec``, or an OCI container with zero imports
of ``provcat``, ``provevi``, ``provrun``, ``provui``, or third-party packages.
Reads ``PROVRUN_REQUEST_PATH`` (``/input/_request.json``), reads staged files
from ``PROVRUN_INPUT_DIR`` (``/input``), appends ``provrun-worker-v1`` NDJSON
step events to ``PROVRUN_EVENTS_OUT``, and writes ``/output/response.json`` and
``/output/response.txt``.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .workflow import evaluate_benefits

__all__ = ["run_worker"]

_WORKER_SCHEMA = "provrun-worker-v1"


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


def run_worker(
    *,
    request_path: Path | None = None,  # Optional override for PROVRUN_REQUEST_PATH
    input_dir: Path | None = None,  # Optional override for PROVRUN_INPUT_DIR
    output_dir: Path | None = None,  # Optional override for PROVRUN_OUTPUT_DIR
    events_out: Path | None = None,  # Optional override for PROVRUN_EVENTS_OUT
) -> int:  # Process exit code (0 on success)
    """Execute one Benefits Navigator ``provrun-worker-v1`` request and persist outputs."""
    in_root = input_dir or Path(os.environ.get("PROVRUN_INPUT_DIR", "/input"))
    out_root = output_dir or Path(os.environ.get("PROVRUN_OUTPUT_DIR", "/output"))
    req_file = request_path or Path(os.environ.get("PROVRUN_REQUEST_PATH", str(in_root / "_request.json")))
    ev_env = os.environ.get("PROVRUN_EVENTS_OUT", "")
    ev_file = events_out or (Path(ev_env) if ev_env else None)

    req_doc = json.loads(req_file.read_text(encoding="utf-8"))
    prompt_text = str(req_doc.get("prompt") or "")

    seq = 0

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

    def _read_input(rel_name: str) -> str:
        """Read one UTF-8 file from the staged /input directory."""
        return _safe_child(in_root, rel_name).read_text(encoding="utf-8")

    answer_text, output_doc, usage = evaluate_benefits(
        prompt_text,
        read_input_text=_read_input,
        record_step=_emit_step,
    )

    if ev_file is not None:
        seq += 1
        summary_ev = {
            "schema": _WORKER_SCHEMA,
            "seq": seq,
            "ts": _utc_now(),
            "kind": "trace_note",
            "usage": usage,
            "result": {"coverage": output_doc.get("coverage")},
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
    sys.exit(run_worker())
