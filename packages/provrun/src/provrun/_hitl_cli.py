"""CLI implementation for ``provr waits``, ``provr steer``, and ``provr attach``.

Supports both local single-machine mode (reading and mutating sibling
``executions.db`` directly through ``SqliteExecutionStore`` and local
orchestrators) and remote ``provui`` HTTP/SSE mode via ``--server`` /
``PROVUI_URL`` and ``--token`` / ``PROVUI_TOKEN``.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import re
import sqlite3
import sys
import time
import uuid
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from provevi.events import sha256_bytes

from .durability_store import PARKED_EXECUTION_STATUSES, TERMINAL_EXECUTION_STATUSES, WaitRecord
from .errors import ExecutionFencedError, ProvrunError, RunSettingError
from .hitl import validate_wait_response, validate_wait_schema
from .orchestrator import _safe_event_log_path
from .ui_doc import MAX_TABLE_ROWS, resolve_table_rows

_MAX_STEER_BODY_BYTES = 16 * 1024
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_VALID_DECISIONS = frozenset({"approved", "rejected", "answered", "cancelled"})
_monotonic = time.monotonic

# Strip OSC, DCS/SOS/PM/APC, CSI (7-bit and 8-bit), 2-byte ESC, C0/C1 control chars, and bidi overrides.
_OSC_RE = re.compile(r"(?:\x1b\]|\x9d)[^\x07\x1b\x9c]*(?:\x07|\x1b\\|\x9c|\Z)")
_ST_SEQ_RE = re.compile(r"(?:\x1b[PX^_]|[\x90\x98\x9e\x9f])[^\x1b\x9c]*(?:\x1b\\|\x9c|\Z)")
_CSI_RE = re.compile(r"(?:\x1b\[|\x9b)[0-?]*[ -/]*[@-~]")
_ESC_OTHER_RE = re.compile(r"\x1b[@-Z\\-_]|\x1b")
_CTRL_BIDI_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f\u202a-\u202e\u2066-\u2069]")


def strip_terminal_escapes(text: str) -> str:
    """Remove ANSI CSI, OSC, DCS/APC, carriage returns, C0/C1 control chars, and bidi overrides before display."""
    cleaned = text.replace("\r\n", "\n")
    cleaned = _OSC_RE.sub("", cleaned)
    cleaned = _ST_SEQ_RE.sub("", cleaned)
    cleaned = _CSI_RE.sub("", cleaned)
    cleaned = _ESC_OTHER_RE.sub("", cleaned)
    return _CTRL_BIDI_RE.sub("", cleaned)


def _safe_str(value: Any) -> str:
    """Convert any scalar value into terminal-safe text with escape sequences stripped."""
    return strip_terminal_escapes(str(value))


def _validate_cli_id(value: str, label: str) -> str:
    """Validate an execution, wait, session, or idempotency identifier from CLI arguments."""
    if not isinstance(value, str) or not _SAFE_ID_RE.fullmatch(value) or ".." in value:
        raise RunSettingError(f"invalid {label}: {value!r}")
    return value


def _has_explicit_local_target(args: Any) -> bool:
    """Return True when the caller explicitly passed --executions-db, --store, or --runs."""
    for attr in ("executions_db", "store"):
        val = getattr(args, attr, None)
        if isinstance(val, str) and val.strip():
            return True
    return bool(getattr(args, "_explicit_runs", False))


def _resolve_server_url(args: Any) -> str | None:
    """Resolve optional remote provui server URL, respecting explicit local flags over PROVUI_URL."""
    explicit_server = getattr(args, "server", None)
    has_explicit_server = isinstance(explicit_server, str) and bool(explicit_server.strip())
    has_local = _has_explicit_local_target(args)
    if has_explicit_server and has_local:
        raise RunSettingError("cannot combine --server with local --executions-db, --store, or --runs")
    if has_explicit_server:
        assert isinstance(explicit_server, str)
        return explicit_server.strip().rstrip("/")
    if has_local:
        return None
    env_url = os.environ.get("PROVUI_URL")
    if isinstance(env_url, str) and env_url.strip():
        return env_url.strip().rstrip("/")
    return None


def _resolve_server_token(args: Any) -> str | None:
    """Resolve optional remote provui bearer token from --token or PROVUI_TOKEN."""
    raw = getattr(args, "token", None) or os.environ.get("PROVUI_TOKEN")
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return None


def _open_remote_client(args: Any) -> Any:
    """Create a synchronous provclient.PlatformClient for --server / PROVUI_URL mode."""
    server_url = _resolve_server_url(args)
    if not server_url:
        return None
    try:
        from provclient import PlatformClient
    except ImportError as exc:  # pragma: no cover - workspace always installs provclient
        raise ProvrunError("remote --server mode requires the provclient package") from exc
    return PlatformClient(server_url, token=_resolve_server_token(args))


def _default_local_identity(args: Any) -> tuple[str, str]:
    """Return (principal_id, actor) for local executions.db CLI actions."""
    default_actor = (os.environ.get("PROVEVI_ACTOR") or os.environ.get("USER") or "cli-user").strip() or "cli-user"
    actor = (getattr(args, "actor", None) or default_actor).strip()
    principal_id = (getattr(args, "principal_id", None) or actor).strip()
    if not actor or not principal_id:
        raise RunSettingError("actor and principal-id must not be empty")
    return principal_id, actor


def _parse_json_maybe(raw: str | None) -> Any:
    """Parse a JSON string from SQLite, returning None when absent or malformed."""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError:  # pragma: no cover - defensive corrupt-row guard
        return None


def _wait_required_roles(wait: WaitRecord) -> list[str]:
    """Parse required_roles_json from a WaitRecord into a clean list of role names."""
    parsed = _parse_json_maybe(wait.required_roles_json)
    if isinstance(parsed, list):
        return [str(r) for r in parsed if isinstance(r, str) and r.strip()]
    return []


def _wait_record_to_dict(wait: WaitRecord) -> dict[str, Any]:
    """Convert a local WaitRecord into a JSON-serializable dictionary matching provui wait summaries."""
    return {
        "wait_id": wait.wait_id,
        "execution_id": wait.execution_id,
        "wait_key": wait.wait_key,
        "kind": wait.kind,
        "status": wait.status,
        "decision": wait.decision,
        "required_roles": _wait_required_roles(wait),
        "forbid_self_approval": wait.forbid_self_approval,
        "quorum_policy": wait.quorum_policy,
        "deadline_at": wait.deadline_at,
        "created_at": wait.created_at,
        "resolved_at": wait.resolved_at,
        "prompt_text": wait.prompt_text,
        "response_schema": _parse_json_maybe(wait.response_schema_json),
        "context": _parse_json_maybe(wait.context_json),
        "ui_doc": wait.ui_doc_text,
        "ui_doc_ast": _parse_json_maybe(wait.ui_doc_ast_json),
        "response": _parse_json_maybe(wait.response_json),
        "requested_by_principal_id": wait.requested_by_principal_id,
        "requested_by_actor": wait.requested_by_actor,
        "resolved_by_principal_id": wait.resolved_by_principal_id,
        "resolved_by_actor": wait.resolved_by_actor,
        "grant_id": wait.grant_id,
    }


def _render_inline_tokens(tokens: Any) -> str:
    """Flatten constrained ui_doc inline AST tokens into terminal-safe plain text."""
    if not isinstance(tokens, list):
        return ""
    parts: list[str] = []
    for tok in tokens:
        if not isinstance(tok, Mapping):
            continue
        ttype = tok.get("type")
        if ttype == "text":
            parts.append(_safe_str(tok.get("text") or ""))
        elif ttype == "code":
            parts.append(f"`{_safe_str(tok.get('code') or '')}`")
        elif ttype == "link":
            label = _safe_str(tok.get("text") or "")
            href = _safe_str(tok.get("href") or "")
            parts.append(f"{label} ({href})" if href else label)
        elif ttype in {"strong", "em"}:
            parts.append(_render_inline_tokens(tok.get("children")))
    return "".join(parts)


def _render_ast_nodes(nodes: list[Any], *, context: Any) -> list[str]:
    """Render ui_doc block AST nodes into terminal-safe plain-text lines."""
    lines: list[str] = []
    for node in nodes:
        if not isinstance(node, Mapping):
            continue
        ntype = node.get("type")
        if ntype == "heading":
            level = node.get("level")
            hashes = "#" * (level if isinstance(level, int) and 1 <= level <= 6 else 1)
            text = _render_inline_tokens(node.get("children")).strip()
            if text:
                lines.append(f"{hashes} {text}")
        elif ntype == "paragraph":
            text = _render_inline_tokens(node.get("children")).strip()
            if text:
                lines.append(text)
        elif ntype == "list":
            items = node.get("items")
            ordered = bool(node.get("ordered", False))
            if isinstance(items, list):
                for idx, item in enumerate(items, 1):
                    text = _render_inline_tokens(item).strip()
                    if text:
                        prefix = f"{idx}." if ordered else "-"
                        lines.append(f"{prefix} {text}")
        elif ntype == "markdown_table":
            raw_headers = node.get("headers")
            raw_rows = node.get("rows")
            if isinstance(raw_headers, list) and raw_headers:
                lines.append(" | ".join(_render_inline_tokens(cell).strip() for cell in raw_headers))
            if isinstance(raw_rows, list):
                for row in raw_rows:
                    if isinstance(row, list):
                        lines.append(" | ".join(_render_inline_tokens(cell).strip() for cell in row))
        elif ntype == "callout":
            kind = _safe_str(node.get("kind") or "info").upper()
            title = _safe_str(node.get("title") or "").strip()
            header = f"[{kind}: {title}]" if title else f"[{kind}]"
            children = node.get("children")
            child_lines = _render_ast_nodes(children, context=context) if isinstance(children, list) else []
            if child_lines:
                lines.append(f"{header} {child_lines[0]}")
                lines.extend(f"  {cl}" for cl in child_lines[1:])
            else:
                lines.append(header)
        elif ntype == "table":
            if not isinstance(context, Mapping):
                continue
            from_val = node.get("from_path") if isinstance(node.get("from_path"), list) else node.get("from")
            if not from_val:
                continue
            cols_raw = node.get("columns")
            cols = [str(c) for c in cols_raw] if isinstance(cols_raw, list) and cols_raw else None
            max_rows_raw = node.get("max_rows", MAX_TABLE_ROWS)
            max_rows = max_rows_raw if isinstance(max_rows_raw, int) else MAX_TABLE_ROWS
            try:
                headers, rows = resolve_table_rows(context, from_val, columns=cols, max_rows=max_rows)
            except RunSettingError:
                continue
            caption = _safe_str(node.get("caption") or "").strip()
            if caption and (headers or rows):
                lines.append(caption)
            if headers:
                lines.append(" | ".join(_safe_str(h) for h in headers))
            for row in rows:
                lines.append(" | ".join(_safe_str(cell) for cell in row))
        elif ntype in {"artifact", "diff"}:
            ref = _safe_str(node.get("ref") or "")
            label = _safe_str(node.get("label") or ntype.title())
            lines.append(f"[{ntype.upper()}] {label}: {ref}")
    return lines


def render_ui_doc_terminal(
    ui_doc_text: str | None,
    *,
    ui_doc_ast: Mapping[str, Any] | None = None,
    context: Any = None,
) -> str:
    """Render a compiled ui_doc AST or raw Markdown text as ANSI/OSC-stripped terminal text."""
    nodes = ui_doc_ast.get("nodes") if isinstance(ui_doc_ast, Mapping) else None
    if isinstance(nodes, list):
        return "\n".join(_render_ast_nodes(nodes, context=context))
    if ui_doc_text:
        return strip_terminal_escapes(ui_doc_text)
    return ""


def _ordered_prompt_fields(
    schema: Mapping[str, Any],
    ui_doc_ast: Mapping[str, Any] | None,
) -> list[tuple[str, Mapping[str, Any], dict[str, Any]]]:
    """Return schema properties ordered by ui_doc control declarations plus remaining properties."""
    props = schema.get("properties")
    if not isinstance(props, Mapping):
        return []
    hints: dict[str, dict[str, Any]] = {}
    ordered_names: list[str] = []
    nodes = ui_doc_ast.get("nodes") if isinstance(ui_doc_ast, Mapping) else None
    if isinstance(nodes, list):
        for node in nodes:
            if not isinstance(node, Mapping):
                continue
            ntype = node.get("type")
            name = node.get("name")
            if ntype in {"field", "choice", "confirm"} and isinstance(name, str) and name in props:
                if name not in hints:
                    ordered_names.append(name)
                    hints[name] = dict(node)
    for name in props:
        if isinstance(name, str) and name not in hints:
            ordered_names.append(name)
            hints[name] = {}
    return [(n, props[n], hints[n]) for n in ordered_names if isinstance(props[n], Mapping)]


def _prompt_single_field(
    name: str,
    prop: Mapping[str, Any],
    hint: Mapping[str, Any],
    *,
    required: bool,
    input_fn: Callable[[str], str],
) -> tuple[bool, Any]:
    """Prompt interactively for one JSON Schema property and return (provided, value)."""
    label = _safe_str(hint.get("label") or prop.get("title") or name)
    help_text = _safe_str(hint.get("help") or prop.get("description") or "").strip()
    if help_text:
        print(f"  {help_text}", file=sys.stderr)
    has_default = "default" in prop
    default_val = prop.get("default")
    ptype = prop.get("type")
    enum_vals = prop.get("enum")
    req_tag = "required" if required else "optional"

    if ptype == "boolean":
        approve_lbl = _safe_str(hint.get("approve_label") or "yes")
        reject_lbl = _safe_str(hint.get("reject_label") or "no")
        suffix = f" [y={approve_lbl} / n={reject_lbl}]"
        while True:
            raw = input_fn(f"{label}{suffix} ({req_tag}): ").strip().lower()
            if not raw:
                if has_default and isinstance(default_val, bool):
                    return True, default_val
                if not required:
                    return False, None
                print("  Please enter y or n.", file=sys.stderr)
                continue
            if raw in {"y", "yes", "true", "1", approve_lbl.lower()}:
                return True, True
            if raw in {"n", "no", "false", "0", reject_lbl.lower()}:
                return True, False
            print("  Please enter y or n.", file=sys.stderr)

    if isinstance(enum_vals, list) and enum_vals:
        for idx, opt in enumerate(enum_vals, 1):
            print(f"  {idx}) {_safe_str(opt)}", file=sys.stderr)
        while True:
            raw = input_fn(f"{label} (number or value, {req_tag}): ").strip()
            if not raw:
                if has_default:
                    return True, default_val
                if not required:
                    return False, None
                print("  Selection is required.", file=sys.stderr)
                continue
            if raw.isascii() and raw.isdigit():
                pos = int(raw)
                if 1 <= pos <= len(enum_vals):
                    return True, enum_vals[pos - 1]
            for opt in enum_vals:
                if str(opt) == raw:
                    return True, opt
            print("  Invalid choice; enter a listed number or exact value.", file=sys.stderr)

    if ptype == "array":
        items_schema = prop.get("items") if isinstance(prop.get("items"), Mapping) else {}
        item_enum = items_schema.get("enum") if isinstance(items_schema, Mapping) else None
        if isinstance(item_enum, list) and item_enum:
            for idx, opt in enumerate(item_enum, 1):
                print(f"  {idx}) {_safe_str(opt)}", file=sys.stderr)
            while True:
                raw = input_fn(f"{label} (comma-separated numbers or values, {req_tag}): ").strip()
                if not raw:
                    if has_default and isinstance(default_val, list):
                        return True, list(default_val)
                    if not required:
                        return False, None
                    print("  At least one selection is required.", file=sys.stderr)
                    continue
                chosen: list[Any] = []
                ok = True
                for part in (p.strip() for p in raw.split(",") if p.strip()):
                    if part.isascii() and part.isdigit() and 1 <= int(part) <= len(item_enum):
                        chosen.append(item_enum[int(part) - 1])
                    else:
                        matched = next((opt for opt in item_enum if str(opt) == part), None)
                        if matched is None:
                            ok = False
                            break
                        chosen.append(matched)
                if ok and (chosen or not required):
                    return True, chosen
                print("  Invalid selection; enter comma-separated numbers or listed values.", file=sys.stderr)
        raw = input_fn(f"{label} (comma-separated items, {req_tag}): ").strip()
        if not raw:
            if has_default and isinstance(default_val, list):
                return True, list(default_val)
            if not required:
                return False, None
            return True, []
        return True, [p.strip() for p in raw.split(",") if p.strip()]

    if ptype in {"integer", "number"}:
        while True:
            raw = input_fn(f"{label} ({ptype}, {req_tag}): ").strip()
            if not raw:
                if has_default:
                    return True, default_val
                if not required:
                    return False, None
                print(f"  A valid {ptype} is required.", file=sys.stderr)
                continue
            try:
                val: Any = int(raw) if ptype == "integer" else float(raw)
            except ValueError:
                print(f"  Please enter a valid {ptype}.", file=sys.stderr)
                continue
            return True, val

    # Default string (or untyped) field.
    while True:
        default_hint = f", default={_safe_str(default_val)!r}" if has_default else ""
        raw = input_fn(f"{label} ({req_tag}{default_hint}): ")
        if raw == "":
            if has_default:
                return True, default_val
            if not required:
                return False, None
            print("  Value is required.", file=sys.stderr)
            continue
        return True, raw


def _collect_interactive_response(
    wait_dict: Mapping[str, Any],
    *,
    input_fn: Callable[[str], str] | None = None,
) -> dict[str, Any]:
    """Render sanitized wait prompt/ui_doc and prompt field by field against response_schema."""
    read_input = input if input_fn is None else input_fn
    prompt_text = wait_dict.get("prompt_text")
    if isinstance(prompt_text, str) and prompt_text.strip():
        print(_safe_str(prompt_text), file=sys.stderr)
    rendered = render_ui_doc_terminal(
        wait_dict.get("ui_doc") if isinstance(wait_dict.get("ui_doc"), str) else None,
        ui_doc_ast=wait_dict.get("ui_doc_ast") if isinstance(wait_dict.get("ui_doc_ast"), Mapping) else None,
        context=wait_dict.get("context"),
    )
    if rendered:
        print(rendered, file=sys.stderr)
    schema = wait_dict.get("response_schema")
    if not isinstance(schema, Mapping):
        raise RunSettingError("wait has no response_schema for interactive prompting; pass --response-json")
    req_raw = schema.get("required")
    required_set = {str(r) for r in req_raw} if isinstance(req_raw, list) else set()
    fields = _ordered_prompt_fields(
        schema, wait_dict.get("ui_doc_ast") if isinstance(wait_dict.get("ui_doc_ast"), Mapping) else None
    )
    if not fields:
        raise RunSettingError("wait response_schema has no object properties; pass --response-json")
    out: dict[str, Any] = {}
    for fname, prop, hint in fields:
        provided, val = _prompt_single_field(
            fname,
            prop,
            hint,
            required=(fname in required_set),
            input_fn=read_input,
        )
        if provided:
            out[fname] = val
    return out


def _print_conflict_receipt(detail: Any, *, as_json: bool) -> None:
    """Print a structured 409 wait-resolution conflict receipt safely to stderr."""
    if as_json:
        print(json.dumps({"resolved": False, "conflict": detail}, indent=2))
        return
    if isinstance(detail, Mapping):
        msg = _safe_str(detail.get("message") or "wait could not be resolved")
        status = _safe_str(detail.get("status") or "unknown")
        decision = detail.get("decision")
        resolver = detail.get("resolved_by_actor")
        extra = [f"status={status}"]
        if isinstance(decision, str) and decision:
            extra.append(f"decision={_safe_str(decision)}")
        if isinstance(resolver, str) and resolver:
            extra.append(f"resolved_by={_safe_str(resolver)}")
        print(f"provr: conflict: {msg} ({', '.join(extra)})", file=sys.stderr)
    else:
        print(f"provr: conflict: {_safe_str(detail)}", file=sys.stderr)


def _load_answer_payload(
    args: Any,
    wait_dict: Mapping[str, Any],
    *,
    input_fn: Callable[[str], str] | None = None,
) -> tuple[str | None, Any]:
    """Resolve (decision, response) from CLI flags or interactive schema prompting."""
    raw_decision: str | None = getattr(args, "decision", None)
    flag_count = sum(bool(getattr(args, f, False)) for f in ("approve", "reject", "cancel"))
    if flag_count > 1:
        raise RunSettingError("choose at most one of --approve, --reject, or --cancel")
    resp_json_raw = getattr(args, "response_json", None)
    resp_file_raw = getattr(args, "response_file", None)
    if resp_json_raw is not None and resp_file_raw is not None:
        raise RunSettingError("pass either --response-json or --response-file, not both")

    if getattr(args, "cancel", False):
        if raw_decision is not None and raw_decision != "cancelled":
            raise RunSettingError(f"--cancel conflicts with --decision {raw_decision!r}")
        raw_decision = "cancelled"
        if resp_json_raw is None and resp_file_raw is None:
            return "cancelled", None

    if getattr(args, "approve", False) or getattr(args, "reject", False):
        if resp_json_raw is not None or resp_file_raw is not None:
            raise RunSettingError("--approve/--reject cannot be combined with --response-json or --response-file")
        approved = bool(getattr(args, "approve", False))
        inferred = "approved" if approved else "rejected"
        if raw_decision is not None and raw_decision != inferred:
            raise RunSettingError(f"--{'approve' if approved else 'reject'} conflicts with --decision {raw_decision!r}")
        resp_obj: dict[str, Any] = {"approved": approved}
        comment = getattr(args, "comment", None)
        if comment is not None:
            resp_obj["comment"] = comment
        return inferred, resp_obj

    if resp_json_raw is not None:
        try:
            parsed = json.loads(resp_json_raw)
        except ValueError as exc:
            raise RunSettingError(f"invalid --response-json: {exc}") from None
        return raw_decision, parsed

    if resp_file_raw is not None:
        p = Path(resp_file_raw).expanduser()
        try:
            parsed = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, ValueError) as exc:
            raise RunSettingError(f"cannot read --response-file {resp_file_raw!r}: {exc}") from None
        return raw_decision, parsed

    if raw_decision == "cancelled":
        return "cancelled", None

    return raw_decision, _collect_interactive_response(wait_dict, input_fn=input_fn)


def cmd_waits(
    args: Any,
    *,
    open_orchestrator: Callable[..., Any],
    resolve_store_uri: Callable[[str | None, str | None], str | None],
    input_fn: Callable[[str], str] | None = None,
) -> int:
    """Handle ``provr waits list|show|answer`` in local SQLite or remote provui mode."""
    client = _open_remote_client(args)
    if client is not None:
        from provclient import ConflictError, ProvclientError

        with client:
            try:
                if args.waits_cmd == "list":
                    waits = client.list_waits(
                        status=args.status,
                        execution_id=args.execution_id,
                        session_id=args.session_id,
                        kind=args.kind,
                        required_role=args.required_role,
                        limit=args.limit,
                    )
                    if args.json:
                        print(json.dumps([w.raw for w in waits], indent=2))
                    else:
                        for w in waits:
                            roles = ",".join(_safe_str(r) for r in w.required_roles) or "-"
                            print(
                                f"{_safe_str(w.wait_id)}\t{_safe_str(w.execution_id)}\t"
                                f"{_safe_str(w.kind)}\t{_safe_str(w.status)}\t{roles}"
                            )
                    return 0

                if args.waits_cmd == "show":
                    detail = client.get_wait(args.wait_id)
                    if args.json:
                        print(json.dumps(detail.raw, indent=2))
                    else:
                        _print_wait_detail(detail.wait.raw)
                    return 0

                detail = client.get_wait(args.wait_id)
                decision, response = _load_answer_payload(args, detail.wait.raw, input_fn=input_fn)
                res = client.resolve_wait(
                    args.wait_id,
                    response,
                    decision=decision,
                    resume=not bool(args.no_resume),
                )
                if args.json:
                    print(json.dumps(res.raw, indent=2))
                else:
                    print(f"{_safe_str(res.wait.wait_id)}: {_safe_str(res.wait.status)} resumed={res.resumed}")
                return 0
            except ConflictError as exc:
                _print_conflict_receipt(exc.detail or str(exc), as_json=bool(args.json))
                return 1
            except (ProvclientError, ValueError) as exc:
                raise ProvrunError(strip_terminal_escapes(str(exc))) from None

    # Local executions.db mode.
    store_uri = resolve_store_uri(getattr(args, "store", None), None)
    readonly = args.waits_cmd in {"list", "show"}
    try:
        return _cmd_waits_local(
            args,
            open_orchestrator=open_orchestrator,
            store_uri=store_uri,
            readonly=readonly,
            input_fn=input_fn,
        )
    except sqlite3.OperationalError as exc:
        raise ProvrunError(f"executions database error: {exc}") from None


def _cmd_waits_local(
    args: Any,
    *,
    open_orchestrator: Callable[..., Any],
    store_uri: str | None,
    readonly: bool,
    input_fn: Callable[[str], str] | None = None,
) -> int:
    """Execute ``provr waits list|show|answer`` against a local SQLite executions.db."""
    orch = open_orchestrator(
        getattr(args, "executions_db", None),
        store_uri,
        getattr(args, "runs", None),
        create=not readonly,
    )
    store = orch.store

    def _expire_overdue_best_effort() -> None:
        """Lazily expire overdue waits, tolerating read-only SQLite files during list/show."""
        if not store.path.is_file():
            return
        try:
            store.expire_overdue_waits()
        except sqlite3.OperationalError:
            pass

    if args.waits_cmd == "list":
        _expire_overdue_best_effort()
        if args.execution_id is not None:
            _validate_cli_id(args.execution_id, "execution_id")
        if args.session_id is not None:
            _validate_cli_id(args.session_id, "session_id")
        rows = store.list_waits(
            status=args.status,
            execution_id=args.execution_id,
            kind=args.kind,
            limit=min(5000, max(int(args.limit) * 5, 500))
            if (args.session_id is not None or args.required_role is not None)
            else int(args.limit),
        )
        if args.required_role is not None:
            want_role = args.required_role.strip()
            rows = [w for w in rows if want_role in _wait_required_roles(w)]
        if args.session_id is not None:
            filtered: list[WaitRecord] = []
            for row in rows:
                h = store.get(row.execution_id)
                if (
                    h is not None
                    and isinstance(h.metadata, Mapping)
                    and h.metadata.get("session_id") == args.session_id
                ):
                    filtered.append(row)
            rows = filtered
        rows = rows[: max(1, int(args.limit))]
        if args.json:
            print(json.dumps([_wait_record_to_dict(w) for w in rows], indent=2))
        else:
            for w in rows:
                roles = ",".join(_safe_str(r) for r in _wait_required_roles(w)) or "-"
                print(
                    f"{_safe_str(w.wait_id)}\t{_safe_str(w.execution_id)}\t"
                    f"{_safe_str(w.kind)}\t{_safe_str(w.status)}\t{roles}"
                )
        return 0

    wid = _validate_cli_id(args.wait_id, "wait_id")
    _expire_overdue_best_effort()
    wait = store.get_wait(wid)
    if wait is None:
        raise ProvrunError(f"no wait {wid}")

    if args.waits_cmd == "show":
        wdict = _wait_record_to_dict(wait)
        if args.json:
            handle = store.get(wait.execution_id)
            print(json.dumps({"wait": wdict, "execution": handle.to_dict() if handle else None}, indent=2))
        else:
            _print_wait_detail(wdict)
        return 0

    # Local `provr waits answer <wait_id>`.
    if wait.status != "active":
        _print_conflict_receipt(
            {
                "wait_id": wait.wait_id,
                "status": wait.status,
                "decision": wait.decision,
                "resolved_at": wait.resolved_at,
                "resolved_by_actor": wait.resolved_by_actor,
                "message": f"wait {wid!r} is not active (status={wait.status!r})",
            },
            as_json=bool(args.json),
        )
        return 1

    principal_id, actor = _default_local_identity(args)
    roles = {r.strip() for r in (getattr(args, "role", None) or ()) if isinstance(r, str) and r.strip()}
    req_roles = _wait_required_roles(wait)
    if req_roles and not roles.intersection(req_roles):
        raise ProvrunError(f"wait {wid!r} requires one of roles {req_roles}; pass --role <role>")

    wdict = _wait_record_to_dict(wait)
    raw_decision, response = _load_answer_payload(args, wdict, input_fn=input_fn)
    if raw_decision is not None and raw_decision not in _VALID_DECISIONS:
        raise RunSettingError(f"decision must be one of {sorted(_VALID_DECISIONS)}, got {raw_decision!r}")

    if wait.forbid_self_approval and raw_decision != "cancelled":
        req_pid = (wait.requested_by_principal_id or "").strip()
        req_actor = (wait.requested_by_actor or "").strip()
        if not req_pid or not req_actor:
            raise ProvrunError(f"wait {wid!r} enforces forbid_self_approval but requester identity is missing")
        if principal_id.casefold() == req_pid.casefold() or actor.casefold() == req_actor.casefold():
            raise ProvrunError(f"self-approval is forbidden on wait {wid!r}")

    if raw_decision == "cancelled":
        target_status = "cancelled"
        target_decision = "cancelled"
        if response is None:
            validated_payload: Any = {"cancelled": True}
        else:
            validated_payload, _ = validate_wait_response({"type": "object"}, response)
    else:
        schema_obj = _parse_json_maybe(wait.response_schema_json)
        if not isinstance(schema_obj, Mapping):
            raise ProvrunError(f"wait {wid!r} has malformed response_schema_json")
        clean_schema, _ = validate_wait_schema(schema_obj)
        validated_payload, _ = validate_wait_response(clean_schema, response)
        if wait.kind == "approval":
            if not isinstance(validated_payload, Mapping) or not isinstance(validated_payload.get("approved"), bool):
                raise RunSettingError("approval wait response must be a JSON object with boolean 'approved'")
            inferred = "approved" if validated_payload["approved"] else "rejected"
            if raw_decision is not None and raw_decision != inferred:
                raise RunSettingError(
                    f"decision {raw_decision!r} contradicts response.approved={validated_payload['approved']!r}"
                )
            target_status = inferred
            target_decision = inferred
        else:
            if raw_decision in {"approved", "rejected"}:
                raise RunSettingError(
                    f"wait {wid!r} has kind {wait.kind!r}; decision must be 'answered' or 'cancelled'"
                )
            target_status = "answered"
            target_decision = raw_decision or "answered"

    resp_json_str = json.dumps(
        validated_payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )
    updated_wait, won, event_seq = store.resolve_wait(
        wid,
        status=target_status,
        decision=target_decision,
        response_json=resp_json_str,
        resolved_by_principal_id=principal_id,
        resolved_by_actor=actor,
    )
    if updated_wait is None:  # pragma: no cover - wait existed immediately above
        raise ProvrunError(f"no wait {wid}")
    if not won:
        store.expire_overdue_waits(execution_id=wait.execution_id)
        refreshed = store.get_wait(wid) or updated_wait
        _print_conflict_receipt(
            {
                "wait_id": refreshed.wait_id,
                "status": refreshed.status,
                "decision": refreshed.decision,
                "resolved_at": refreshed.resolved_at,
                "resolved_by_actor": refreshed.resolved_by_actor,
                "message": f"wait {wid!r} could not be resolved (status={refreshed.status!r})",
            },
            as_json=bool(args.json),
        )
        return 1

    resumed = False
    resume_error: str | None = None
    latest_handle = store.get(wait.execution_id)
    if (
        not bool(args.no_resume)
        and target_status != "cancelled"
        and latest_handle is not None
        and latest_handle.status in PARKED_EXECUTION_STATUSES
    ):
        from .docker_orchestrator import LocalDockerOrchestrator

        target_orch: Any = (
            LocalDockerOrchestrator(orch.store, work_dir=orch.work_dir, journal=orch.journal)
            if latest_handle.orchestrator_name == LocalDockerOrchestrator.name
            else orch
        )
        try:
            latest_handle = asyncio.run(target_orch.resume(wait.execution_id))
            resumed = True
        except (ExecutionFencedError, ProvrunError) as exc:
            resume_error = str(exc)

    out: dict[str, Any] = {
        "resolved": True,
        "wait": _wait_record_to_dict(updated_wait),
        "event_seq": event_seq,
        "resumed": resumed,
        "execution": latest_handle.to_dict() if latest_handle is not None else None,
    }
    if resume_error is not None:
        out["resume_error"] = resume_error
    if args.json:
        print(json.dumps(out, indent=2))
    else:
        print(f"{_safe_str(updated_wait.wait_id)}: {_safe_str(updated_wait.status)} resumed={resumed}")
    return 0


def _print_wait_detail(wdict: Mapping[str, Any]) -> None:
    """Print one wait's metadata, sanitized prompt/ui_doc, and schema to stdout."""
    print(f"wait_id: {_safe_str(wdict.get('wait_id') or '')}")
    print(f"execution_id: {_safe_str(wdict.get('execution_id') or '')}")
    print(f"kind: {_safe_str(wdict.get('kind') or '')}  status: {_safe_str(wdict.get('status') or '')}")
    roles = wdict.get("required_roles") or []
    if roles:
        print(f"required_roles: {', '.join(_safe_str(r) for r in roles)}")
    if wdict.get("deadline_at"):
        print(f"deadline_at: {_safe_str(wdict['deadline_at'])}")
    if wdict.get("decision"):
        print(f"decision: {_safe_str(wdict['decision'])}")
    if wdict.get("resolved_by_actor"):
        print(f"resolved_by: {_safe_str(wdict['resolved_by_actor'])}")
    prompt = wdict.get("prompt_text")
    if isinstance(prompt, str) and prompt.strip():
        print(f"\n{_safe_str(prompt)}")
    rendered = render_ui_doc_terminal(
        wdict.get("ui_doc") if isinstance(wdict.get("ui_doc"), str) else None,
        ui_doc_ast=wdict.get("ui_doc_ast") if isinstance(wdict.get("ui_doc_ast"), Mapping) else None,
        context=wdict.get("context"),
    )
    if rendered:
        print(f"\n{rendered}")


def cmd_steer(
    args: Any,
    *,
    open_orchestrator: Callable[..., Any],
    resolve_store_uri: Callable[[str | None, str | None], str | None],
) -> int:
    """Handle ``provr steer <exec_id> [message]`` in local SQLite or remote provui mode."""
    eid = _validate_cli_id(args.execution_id, "execution_id")
    list_only = bool(getattr(args, "list", False))
    message: str | None = getattr(args, "message", None)
    if not list_only and message is None:
        raise RunSettingError("pass a steering message or --list")

    client = _open_remote_client(args)
    if client is not None:
        from provclient import ConflictError, ProvclientError

        with client:
            try:
                if list_only:
                    msgs = client.list_steer(eid)
                    if args.json:
                        print(json.dumps([m.raw for m in msgs], indent=2))
                    else:
                        for m in msgs:
                            body = "<redacted>" if m.bodies_redacted else _safe_str(m.body_text or "")
                            author = "<redacted>" if m.bodies_redacted else _safe_str(m.author_actor or "-")
                            print(f"#{m.seq}\t{_safe_str(m.steer_id)}\t{author}\t{body}")
                    return 0
                assert message is not None
                rec = client.steer_execution(
                    eid,
                    message,
                    idempotency_key=getattr(args, "idempotency_key", None),
                )
                if args.json:
                    print(json.dumps({"steer": rec.raw, "idempotent_replay": rec.idempotent_replay}, indent=2))
                else:
                    tag = " (replayed)" if rec.idempotent_replay else ""
                    print(f"queued steer #{rec.seq} ({_safe_str(rec.steer_id)}){tag}")
                return 0
            except ConflictError as exc:
                _print_conflict_receipt(exc.detail or str(exc), as_json=bool(args.json))
                return 1
            except (ProvclientError, ValueError) as exc:
                raise ProvrunError(strip_terminal_escapes(str(exc))) from None

    # Local executions.db mode.
    store_uri = resolve_store_uri(getattr(args, "store", None), None)
    try:
        return _cmd_steer_local(
            args,
            eid=eid,
            list_only=list_only,
            message=message,
            open_orchestrator=open_orchestrator,
            store_uri=store_uri,
        )
    except sqlite3.OperationalError as exc:
        raise ProvrunError(f"executions database error: {exc}") from None


def _cmd_steer_local(
    args: Any,
    *,
    eid: str,
    list_only: bool,
    message: str | None,
    open_orchestrator: Callable[..., Any],
    store_uri: str | None,
) -> int:
    """Execute ``provr steer`` against a local SQLite executions.db."""
    orch = open_orchestrator(
        getattr(args, "executions_db", None),
        store_uri,
        getattr(args, "runs", None),
        create=not list_only,
    )
    store = orch.store
    handle = store.get(eid)
    if handle is None:
        raise ProvrunError(f"no execution {eid}")

    if list_only:
        rows = store.list_unconsumed_steer(eid)
        if args.json:
            print(json.dumps([m.to_dict() for m in rows], indent=2))
        else:
            for m in rows:
                print(f"#{m.seq}\t{_safe_str(m.steer_id)}\t{_safe_str(m.author_actor)}\t{_safe_str(m.body_text)}")
        return 0

    assert message is not None
    if "\x00" in message:
        raise RunSettingError("steering message must not contain NUL bytes")
    clean_body = message.strip()
    if not clean_body:
        raise RunSettingError("steering message must not be empty")
    try:
        encoded = clean_body.encode("utf-8")
    except UnicodeEncodeError:
        raise RunSettingError("steering message must be valid UTF-8 without lone surrogates") from None
    if len(encoded) > _MAX_STEER_BODY_BYTES:
        raise RunSettingError(f"steering message exceeds maximum size of {_MAX_STEER_BODY_BYTES} bytes")
    if handle.status in TERMINAL_EXECUTION_STATUSES:
        raise ProvrunError(f"cannot steer terminal execution {eid!r} (status={handle.status!r})")

    principal_id, actor = _default_local_identity(args)
    raw_idem = getattr(args, "idempotency_key", None)
    clean_idem = _validate_cli_id(raw_idem, "idempotency-key") if raw_idem is not None else None
    steer_id = (
        f"idem-{sha256_bytes(f'{eid}\x00{principal_id}\x00{clean_idem}'.encode('utf-8'))[:32]}"
        if clean_idem is not None
        else f"steer-{uuid.uuid4().hex[:16]}"
    )

    def _emit_idem_existing(existing_row: Any) -> int:
        """Return replay (0) when an existing steer row matches, or conflict receipt (1) otherwise."""
        if (
            existing_row.execution_id == eid
            and existing_row.author_principal_id == principal_id
            and existing_row.body_text == clean_body
        ):
            if args.json:
                print(json.dumps({"steer": existing_row.to_dict(), "idempotent_replay": True}, indent=2))
            else:
                print(f"queued steer #{existing_row.seq} ({_safe_str(existing_row.steer_id)}) (replayed)")
            return 0
        _print_conflict_receipt(
            f"idempotency-key {clean_idem!r} was already used with a different steering message",
            as_json=bool(args.json),
        )
        return 1

    if clean_idem is not None:
        existing = store.get_steer_message(steer_id)
        if existing is not None:
            return _emit_idem_existing(existing)

    try:
        msg = store.enqueue_steer(
            eid,
            steer_id=steer_id,
            author_principal_id=principal_id,
            author_actor=actor,
            body_text=clean_body,
        )
    except ExecutionFencedError:
        if clean_idem is not None:
            raced = store.get_steer_message(steer_id)
            if raced is not None:
                return _emit_idem_existing(raced)
        raise
    if args.json:
        print(json.dumps({"steer": msg.to_dict(), "idempotent_replay": False}, indent=2))
    else:
        print(f"queued steer #{msg.seq} ({_safe_str(msg.steer_id)})")
    return 0


def _format_attach_event(ev: Mapping[str, Any], *, as_json: bool) -> str:
    """Format one semantic execution or wait lifecycle event for provr attach output."""
    if as_json:
        return json.dumps(dict(ev), sort_keys=True)
    etype = _safe_str(ev.get("type") or ev.get("event") or "event")
    if etype in {"wait_opened", "wait_resolved", "wait_expired"}:
        wid = _safe_str(ev.get("wait_id") or "")
        kind = _safe_str(ev.get("kind") or "")
        status = _safe_str(ev.get("status") or "")
        dec = ev.get("decision")
        dec_part = f" decision={_safe_str(dec)}" if isinstance(dec, str) and dec else ""
        return f"[{etype}] wait={wid} kind={kind} status={status}{dec_part}"
    if etype == "waiting_human":
        wid = _safe_str(ev.get("wait_id") or "")
        hint = f" (run: provr waits answer {wid})" if wid else ""
        return f"[waiting_human] execution parked on wait {wid}{hint}"
    if etype == "paused":
        return "[paused] execution parked"
    if etype == "done":
        return f"[done] status={_safe_str(ev.get('status') or '')} run_id={_safe_str(ev.get('run_id') or '-')}"
    text = ev.get("text") or ev.get("message")
    if isinstance(text, str) and text.strip():
        return f"[{etype}] {_safe_str(text)}"
    return f"[{etype}] {_safe_str(json.dumps(dict(ev), sort_keys=True))}"


def cmd_attach(
    args: Any,
    *,
    open_orchestrator: Callable[..., Any],
    resolve_store_uri: Callable[[str | None, str | None], str | None],
) -> int:
    """Handle ``provr attach <exec_id>`` for semantic event tailing with live wait notices."""
    eid = _validate_cli_id(args.execution_id, "execution_id")
    after = max(0, int(getattr(args, "after", 0)))
    once = bool(getattr(args, "once", False))
    timeout_s: float | None = getattr(args, "timeout", None)
    if timeout_s is not None:
        if not math.isfinite(float(timeout_s)) or float(timeout_s) < 0:
            raise RunSettingError(f"--timeout must be a finite non-negative number, got {timeout_s!r}")
        timeout_s = float(timeout_s)
    poll_raw = float(getattr(args, "poll_interval", 0.2))
    if not math.isfinite(poll_raw) or poll_raw <= 0:
        raise RunSettingError(f"--poll-interval must be a finite positive number, got {poll_raw!r}")
    as_json = bool(getattr(args, "json", False))

    client = _open_remote_client(args)
    if client is not None:
        from provclient import ProvclientError

        with client:
            remote_deadline = (_monotonic() + timeout_s) if timeout_s is not None else None
            try:
                wait_cursor = 0

                def _remaining_budget() -> float | None:
                    """Return remaining wall-clock seconds before timeout, or None when unbounded."""
                    if remote_deadline is None:
                        return None
                    return remote_deadline - _monotonic()

                def _drain_remote_waits() -> bool:
                    """Drain available wait SSE frames within the remaining timeout budget."""
                    nonlocal wait_cursor
                    rem = _remaining_budget()
                    if rem is not None and rem <= 0:
                        return False
                    for wev in client.stream_waits(after=wait_cursor, execution_id=eid, once=True, timeout_s=rem):
                        if wev.event_id is not None and wev.event_id > wait_cursor:
                            wait_cursor = wev.event_id
                        nested = wev.data.get("payload")
                        payload: dict[str, Any] = {
                            **(nested if isinstance(nested, Mapping) else {}),
                            **wev.data,
                            "type": wev.type,
                        }
                        print(_format_attach_event(payload, as_json=as_json))
                    return True

                if not _drain_remote_waits():
                    return 0
                rem_ev = _remaining_budget()
                if rem_ev is not None and rem_ev <= 0:
                    return 0
                for ev in client.stream_events(
                    eid,
                    level=getattr(args, "level", "bodies"),
                    after=after,
                    once=once,
                    timeout_s=rem_ev,
                ):
                    ev_payload = {**ev.data, "type": ev.type}
                    print(_format_attach_event(ev_payload, as_json=as_json))
                    if not once and not _drain_remote_waits():
                        break
                if once:
                    _drain_remote_waits()
                return 0
            except ProvclientError as exc:
                msg = str(exc)
                cause = exc.__cause__
                is_client_timeout = (
                    exc.status_code is None
                    and remote_deadline is not None
                    and (
                        "exceeded timeout_s=" in msg
                        or (cause is not None and any(cls.__name__ == "ReadTimeout" for cls in type(cause).__mro__))
                    )
                )
                if is_client_timeout:
                    return 0
                raise ProvrunError(strip_terminal_escapes(msg)) from None
            except ValueError as exc:  # pragma: no cover - eager client validation already guarded above
                raise ProvrunError(strip_terminal_escapes(str(exc))) from None

    # Local executions.db semantic event tailing.
    store_uri = resolve_store_uri(getattr(args, "store", None), None)
    try:
        return _cmd_attach_local(
            args,
            eid=eid,
            after=after,
            once=once,
            timeout_s=timeout_s,
            poll_raw=poll_raw,
            as_json=as_json,
            open_orchestrator=open_orchestrator,
            store_uri=store_uri,
        )
    except sqlite3.OperationalError as exc:
        raise ProvrunError(f"executions database error: {exc}") from None


def _cmd_attach_local(
    args: Any,
    *,
    eid: str,
    after: int,
    once: bool,
    timeout_s: float | None,
    poll_raw: float,
    as_json: bool,
    open_orchestrator: Callable[..., Any],
    store_uri: str | None,
) -> int:
    """Tail semantic execution events and wait notices from a local SQLite executions.db."""
    orch = open_orchestrator(
        getattr(args, "executions_db", None),
        store_uri,
        getattr(args, "runs", None),
        create=False,
    )
    store = orch.store
    handle = store.get(eid)
    if handle is None:
        raise ProvrunError(f"no execution {eid}")

    allowed_roots: list[Path] = [orch.work_dir]
    sdir = store.storage_dir()
    if sdir is not None:
        allowed_roots.append(sdir)
        allowed_roots.append(sdir / "executions")

    offset = after
    wait_cursor = 0
    poll_s = max(0.02, poll_raw)
    deadline = (time.monotonic() + timeout_s) if timeout_s is not None else None

    while True:
        cur = store.get(eid) or handle
        if cur.event_log_path:
            safe_log = _safe_event_log_path(cur.event_log_path, allowed_roots=allowed_roots)
            if safe_log is not None and safe_log.is_file():
                events, offset = store.read_events_with_offset(safe_log, offset=offset)
                for ev in events:
                    print(_format_attach_event(ev, as_json=as_json))

        while True:
            batch = store.list_wait_events(after_seq=wait_cursor, limit=200)
            if not batch:
                break
            for wev in batch:
                wait_cursor = wev.seq
                if wev.execution_id != eid:
                    continue
                payload = {"type": wev.event_type, "seq": wev.seq, **wev.payload}
                print(_format_attach_event(payload, as_json=as_json))
            if len(batch) < 200:
                break

        if cur.status in PARKED_EXECUTION_STATUSES:
            active_wait = store.get_active_wait(eid)
            wid = active_wait.wait_id if active_wait is not None else (cur.metadata or {}).get("active_wait_id")
            park_ev: dict[str, Any] = {"type": cur.status, "execution_id": eid, "status": cur.status}
            if isinstance(wid, str) and wid:
                park_ev["wait_id"] = wid
            print(_format_attach_event(park_ev, as_json=as_json))
            return 0

        if cur.status in TERMINAL_EXECUTION_STATUSES:
            done_ev = {
                "type": "done",
                "execution_id": eid,
                "status": cur.status,
                "run_id": cur.run_ids[-1] if cur.run_ids else None,
            }
            print(_format_attach_event(done_ev, as_json=as_json))
            return 0

        if once or (deadline is not None and time.monotonic() >= deadline):
            return 0
        time.sleep(poll_s)
