"""Tests for Stage 2C-2 provr waits, provr steer, and provr attach CLI commands (local and remote modes)."""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from fastapi.testclient import TestClient
from provclient import PlatformClient
from provevi import SqliteStore
from provrun._hitl_cli import (
    _collect_interactive_response,
    _ordered_prompt_fields,
    _render_inline_tokens,
    _resolve_server_url,
    _wait_required_roles,
    cmd_waits,
    render_ui_doc_terminal,
    strip_terminal_escapes,
)
from provrun.cli import main as provr_main
from provrun.docker_orchestrator import LocalDockerOrchestrator
from provrun.durability_store import WaitRecord
from provrun.errors import ExecutionFencedError, RunSettingError
from provrun.orchestrator import ExecutionHandle, LocalProcessOrchestrator, SqliteExecutionStore
from provrun.ui_doc import compile_ui_doc
from provui.app import AppConfig, _build_app_from_config
from provui.auth import hash_password


def _iso_offset(seconds: int) -> str:
    """Return a UTC ISO timestamp offset by seconds from now."""
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _seed_exec(
    store: SqliteExecutionStore,
    exec_id: str,
    *,
    status: str = "running",
    orchestrator_name: str = "local_process",
    session_id: str | None = None,
    event_log_path: str | None = None,
    run_ids: tuple[str, ...] = (),
) -> ExecutionHandle:
    """Seed one ExecutionHandle and active lease in executions.db."""
    meta: dict[str, Any] = {}
    if session_id:
        meta["session_id"] = session_id
    handle = ExecutionHandle(
        execution_id=exec_id,
        kind="single_run",
        orchestrator_name=orchestrator_name,
        topology="subprocess",
        status=status,
        run_ids=run_ids or (f"run-{exec_id}",),
        requested_by="alice@acme.test",
        event_log_path=event_log_path,
        metadata=meta,
        started_at=_iso_offset(-60),
    )
    store.upsert(handle)
    if status == "running":
        store.acquire_lease(exec_id, attempt_id="att-1", worker_node_id="n1")
    return handle


def _seed_wait(
    store: SqliteExecutionStore,
    *,
    wait_id: str,
    exec_id: str,
    kind: str = "approval",
    prompt_text: str = "Approve action?",
    schema: dict[str, Any] | None = None,
    ui_doc: str | None = None,
    context: dict[str, Any] | None = None,
    required_roles: tuple[str, ...] = (),
    forbid_self_approval: bool = False,
    requested_by_principal_id: str | None = "alice",
    requested_by_actor: str | None = "alice@acme.test",
    deadline_at: str | None = None,
) -> WaitRecord:
    """Seed one active WaitRecord and optionally park the owning execution."""
    eff_schema = schema or {
        "type": "object",
        "required": ["approved"],
        "properties": {
            "approved": {"type": "boolean", "title": "Approve?"},
            "comment": {"type": "string", "title": "Comment"},
        },
        "additionalProperties": False,
    }
    ast_json = json.dumps(compile_ui_doc(ui_doc, schema=eff_schema)) if ui_doc is not None else None
    wait = WaitRecord(
        wait_id=wait_id,
        execution_id=exec_id,
        attempt_id="att-1",
        fencing_epoch=1,
        run_id=f"run-{exec_id}",
        step_seq=1,
        wait_key=f"policy:{wait_id}",
        kind=kind,
        status="active",
        prompt_text=prompt_text,
        response_schema_json=json.dumps(eff_schema),
        context_json=json.dumps(context or {}),
        ui_doc_text=ui_doc,
        ui_doc_ast_json=ast_json,
        required_roles_json=json.dumps(list(required_roles)),
        forbid_self_approval=forbid_self_approval,
        requested_by_principal_id=requested_by_principal_id,
        requested_by_actor=requested_by_actor,
        deadline_at=deadline_at,
    )
    opened, _ = store.open_wait(wait)
    store.park_execution(exec_id, target_status="waiting_human", active_wait_id=wait_id, fencing_epoch=1)
    return opened


def test_terminal_escape_stripping_and_ui_doc_rendering() -> None:
    """Verify ANSI CSI, OSC, DCS/APC, C0/C1, and bidi overrides are stripped while ui_doc renders cleanly."""
    dirty = (
        "\x1b[31mRED\x1b[0m \x1b]0;pwned-title\x07 "
        "\x1b]8;;https://evil.test\x1b\\link\x1b]8;;\x1b\\ "
        "\x1bPignored-dcs\x1b\\ \x9b2J \x9d0;osc8\x9c "
        "\x1bXignored\x1b\\ \x1bM \x00\x07\x7f\u202ebidi\tline1\r\nline2\rspoof"
    )
    cleaned = strip_terminal_escapes(dirty)
    assert "\x1b" not in cleaned and "\x07" not in cleaned and "\x9b" not in cleaned and "\u202e" not in cleaned
    assert "\r" not in cleaned
    assert "pwned-title" not in cleaned and "ignored-dcs" not in cleaned
    assert "RED" in cleaned and "link" in cleaned and "bidi\tline1\nline2spoof" in cleaned
    assert strip_terminal_escapes("Delete prod?\rSafe read-only check") == "Delete prod?Safe read-only check"

    # Real compiled ui_doc AST rendering across headings, inline tokens, lists, tables, callouts, and artifacts.
    compiled = compile_ui_doc(
        "# Review **Alert**\n\n"
        "Check `total` *carefully* at [Docs](https://example.test/docs).\n\n"
        "- Item one\n"
        "- Item two\n\n"
        "| Region | Status |\n"
        "| --- | --- |\n"
        "| EMEA | Ready |\n\n"
        '<Callout kind="warning" title="Budget">\n'
        "Line one.\n\n"
        "Line two.\n"
        "</Callout>\n\n"
        '<Table from="context.rows" columns="vendor,amount" caption="Pending Rows" />\n'
        '<Artifact ref="output:summary.csv" label="Summary" />\n'
        '<Diff ref="output:changes.patch" />\n'
    )
    rendered = render_ui_doc_terminal(
        None,
        ui_doc_ast=compiled,
        context={"rows": [{"vendor": "Acme\x1b[32m", "amount": 42}]},
    )
    assert "\x1b" not in rendered
    assert "# Review Alert" in rendered
    assert "Check `total` carefully at Docs (https://example.test/docs)." in rendered
    assert "- Item one" in rendered and "- Item two" in rendered
    assert "Region | Status" in rendered and "EMEA | Ready" in rendered
    assert "[WARNING: Budget] Line one." in rendered and "  Line two." in rendered
    assert "Pending Rows" in rendered and "vendor | amount" in rendered and "Acme | 42" in rendered
    assert "[ARTIFACT] Summary: output:summary.csv" in rendered
    assert "[DIFF] Diff: output:changes.patch" in rendered

    # Direct AST edge cases: malformed/prototype table paths, ordered list, empty callout, non-mapping node/token.
    edge_ast = {
        "version": 1,
        "nodes": [
            "skip-non-mapping",
            {"type": "list", "ordered": True, "items": [[{"type": "text", "text": "First"}, "bad-tok"]]},
            {"type": "callout", "kind": "info", "children": []},
            {"type": "table", "from": "__proto__.bad", "columns": ["x"]},
            {"type": "table", "from": "", "columns": []},
            {"type": "table", "from": "missing.path", "columns": ["x"]},
        ],
    }
    edge_out = render_ui_doc_terminal(None, ui_doc_ast=edge_ast, context={"rows": []})
    assert "1. First" in edge_out and "[INFO]" in edge_out

    # Plain text fallback, empty fallback, non-mapping context, and helper edge guards.
    assert render_ui_doc_terminal("Plain \x1b[31mtext\x1b[0m", ui_doc_ast=None) == "Plain text"
    assert render_ui_doc_terminal(None, ui_doc_ast=None) == ""
    assert render_ui_doc_terminal(None, ui_doc_ast={"nodes": [{"type": "table", "from": "rows"}]}, context="bad") == ""
    assert _render_inline_tokens("not-a-list") == ""
    assert _ordered_prompt_fields({"type": "object"}, None) == []
    assert (
        _ordered_prompt_fields(
            {"type": "object", "properties": {"a": {"type": "string"}}},
            {"nodes": ["bad-node"]},
        )[0][0]
        == "a"
    )
    with pytest.raises(RunSettingError, match="no response_schema"):
        _collect_interactive_response({"prompt_text": "hi"})
    with pytest.raises(RunSettingError, match="no object properties"):
        _collect_interactive_response({"response_schema": {"type": "object"}})


def test_provr_waits_list_show_answer_local_interactive_and_policy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Exercise local provr waits list/show/answer with ANSI stripping, interactive forms, roles, self-approval, CAS."""
    db_path = tmp_path / "executions.db"
    store = SqliteExecutionStore(db_path)

    _seed_exec(store, "exec-a", session_id="sess-A")
    _seed_exec(store, "exec-b", session_id="sess-B")
    _seed_exec(store, "exec-c")
    _seed_exec(store, "exec-form")
    _seed_exec(store, "exec-dock", orchestrator_name=LocalDockerOrchestrator.name)
    _seed_exec(store, "exec-bad-schema")
    _seed_exec(store, "exec-blank-req")
    _seed_exec(store, "exec-exp")

    _seed_wait(
        store,
        wait_id="w-app",
        exec_id="exec-a",
        prompt_text="Approve \x1b[31mexport\x1b[0m \x1b]0;hijack\x07?",
        ui_doc=(
            '<Callout kind="warning">Check totals</Callout>\n'
            '<Confirm name="approved" approve-label="Yes" reject-label="No" />\n'
            '<Field name="comment" label="Note" />'
        ),
        required_roles=("compliance",),
        forbid_self_approval=True,
        deadline_at=_iso_offset(3600),
    )
    _seed_wait(
        store,
        wait_id="w-b",
        exec_id="exec-b",
        kind="clarification",
        schema={"type": "object", "required": ["answer"], "properties": {"answer": {"type": "string"}}},
    )
    _seed_wait(store, wait_id="w-c", exec_id="exec-c")
    _seed_wait(store, wait_id="w-dock", exec_id="exec-dock")
    _seed_wait(store, wait_id="w-blank-req", exec_id="exec-blank-req", forbid_self_approval=True)
    _seed_wait(store, wait_id="w-exp", exec_id="exec-exp", deadline_at=_iso_offset(-5))

    form_schema = {
        "type": "object",
        "required": ["ok", "ok_no", "tier", "tier_exact", "tags", "count", "ratio", "note", "labels", "empty_arr"],
        "properties": {
            "ok": {"type": "boolean", "title": "Confirm?"},
            "ok_no": {"type": "boolean", "title": "Secondary?"},
            "ok_def": {"type": "boolean", "default": True},
            "tier": {"type": "string", "enum": ["gold", "silver"]},
            "tier_exact": {"type": "string", "enum": ["bronze", "platinum"]},
            "tags": {"type": "array", "items": {"type": "string", "enum": ["emea", "apac", "us"]}},
            "count": {"type": "integer"},
            "ratio": {"type": "number"},
            "note": {"type": "string", "description": "Reviewer note"},
            "labels": {"type": "array", "items": {"type": "string"}},
            "empty_arr": {"type": "array", "items": {"type": "string"}},
            "opt_flag": {"type": "boolean"},
            "opt_default": {"type": "string", "default": "std"},
            "opt_num": {"type": "integer", "default": 7},
            "opt_enum": {"type": "string", "enum": ["a", "b"], "default": "a"},
            "opt_arr_enum": {"type": "array", "items": {"type": "string", "enum": ["x", "y"]}, "default": ["x"]},
            "opt_arr": {"type": "array", "items": {"type": "string"}, "default": ["d1"]},
            "opt_skip_enum": {"type": "string", "enum": ["p", "q"]},
            "opt_skip_arr_enum": {"type": "array", "items": {"type": "string", "enum": ["m", "n"]}},
            "opt_skip_arr": {"type": "array", "items": {"type": "string"}},
            "opt_skip_int": {"type": "integer"},
            "opt_skip_str": {"type": "string"},
        },
    }
    _seed_wait(
        store,
        wait_id="w-form",
        exec_id="exec-form",
        kind="form",
        prompt_text="Fill review form",
        schema=form_schema,
        ui_doc=(
            '<Callout kind="info">Fill out carefully</Callout>\n'
            '<Field name="note" label="Note" help="Explain decision" />'
        ),
    )

    # list (text + json + session filter + lazy expiry of w-exp)
    assert provr_main(["waits", "list", "--executions-db", str(db_path), "--status", "active"]) == 0
    out_ls = capsys.readouterr().out
    assert "w-app" in out_ls and "w-exp" not in out_ls
    assert (
        provr_main(
            [
                "waits",
                "list",
                "--executions-db",
                str(db_path),
                "--session-id",
                "sess-A",
                "--execution-id",
                "exec-a",
                "--json",
            ]
        )
        == 0
    )
    listed_a = json.loads(capsys.readouterr().out)
    assert [w["wait_id"] for w in listed_a] == ["w-app"]
    assert (
        provr_main(["waits", "list", "--executions-db", str(db_path), "--required-role", "compliance", "--json"]) == 0
    )
    assert [w["wait_id"] for w in json.loads(capsys.readouterr().out)] == ["w-app"]
    assert provr_main(["waits", "show", "../escape", "--executions-db", str(db_path)]) == 1
    capsys.readouterr()

    # Top-level `provr --store sqlite:///... waits list` must NOT be clobbered to None by subparser defaults!
    ev_store_path = tmp_path / "evidence.db"
    SqliteStore(ev_store_path, create=True)
    assert provr_main(["--store", f"sqlite:///{ev_store_path}", "waits", "list", "--status", "active"]) == 0
    assert "w-app" in capsys.readouterr().out

    # Read-only executions.db (0o444 file in writable dir) supports `waits list` and `waits show`,
    # while mutating commands (`waits answer`, `steer`) and unreadable WAL dirs (`0o555`) fail cleanly with exit 1.
    ro_dir = tmp_path / "ro_store"
    ro_dir.mkdir()
    ro_db = ro_dir / "executions.db"
    ro_store = SqliteExecutionStore(ro_db)
    _seed_exec(ro_store, "exec-ro")
    _seed_wait(ro_store, wait_id="w-ro", exec_id="exec-ro")
    os.chmod(ro_db, 0o444)
    try:
        assert provr_main(["waits", "list", "--executions-db", str(ro_db)]) == 0
        assert "w-ro" in capsys.readouterr().out
        assert provr_main(["waits", "show", "w-ro", "--executions-db", str(ro_db)]) == 0
        assert "wait_id: w-ro" in capsys.readouterr().out
        assert provr_main(["waits", "answer", "w-ro", "--approve", "--executions-db", str(ro_db)]) == 1
        assert "executions database error" in capsys.readouterr().err
        assert provr_main(["steer", "exec-ro", "hi", "--executions-db", str(ro_db)]) == 1
        assert "executions database error" in capsys.readouterr().err

        # Unwritable 0o555 WAL directory with -wal present and no -shm returns clean ProvrunError (exit 1).
        wal_file = ro_dir / "executions.db-wal"
        wal_file.unlink(missing_ok=True)
        wal_file.write_bytes(b"")
        (ro_dir / "executions.db-shm").unlink(missing_ok=True)
        os.chmod(ro_dir, 0o555)
        assert provr_main(["waits", "list", "--executions-db", str(ro_db)]) == 1
        assert "executions database error" in capsys.readouterr().err
        assert provr_main(["attach", "exec-ro", "--once", "--executions-db", str(ro_db)]) == 1
        assert "executions database error" in capsys.readouterr().err
    finally:
        os.chmod(ro_dir, 0o755)
        os.chmod(ro_db, 0o644)
        (ro_dir / "executions.db-wal").unlink(missing_ok=True)

    # Explicit local flags (--executions-db, --store, top-level & subcommand --runs) must NOT be
    # overridden by PROVUI_URL, and MUST error when combined with explicit --server.
    runs_local_dir = tmp_path / "runs_local"
    runs_local_dir.mkdir()
    runs_local_store = SqliteExecutionStore(runs_local_dir / "executions.db")
    _seed_exec(runs_local_store, "exec-runs-local")
    _seed_wait(runs_local_store, wait_id="w-runs-local", exec_id="exec-runs-local")

    monkeypatch.setenv("PROVUI_URL", "http://127.0.0.1:1")
    assert provr_main(["waits", "list", "--executions-db", str(db_path)]) == 0
    assert "w-app" in capsys.readouterr().out
    assert provr_main(["--store", f"sqlite:///{ev_store_path}", "waits", "list"]) == 0
    assert "w-app" in capsys.readouterr().out
    assert provr_main(["waits", "list", "--store", f"sqlite:///{ev_store_path}"]) == 0
    assert "w-app" in capsys.readouterr().out
    assert provr_main(["--runs", str(runs_local_dir), "waits", "list"]) == 0
    assert "w-runs-local" in capsys.readouterr().out
    assert provr_main(["waits", "list", "--runs", str(runs_local_dir)]) == 0
    assert "w-runs-local" in capsys.readouterr().out
    for conflict_argv in (
        ["waits", "list", "--server", "http://127.0.0.1:1", "--executions-db", str(db_path)],
        ["--store", f"sqlite:///{ev_store_path}", "waits", "list", "--server", "http://127.0.0.1:1"],
        ["waits", "list", "--store", f"sqlite:///{ev_store_path}", "--server", "http://127.0.0.1:1"],
        ["--runs", str(runs_local_dir), "waits", "list", "--server", "http://127.0.0.1:1"],
        ["waits", "list", "--runs", str(runs_local_dir), "--server", "http://127.0.0.1:1"],
    ):
        assert provr_main(conflict_argv) == 1
        assert "cannot combine --server" in capsys.readouterr().err
    monkeypatch.delenv("PROVUI_URL", raising=False)
    assert _resolve_server_url(object()) is None

    # Listing against a nonexistent executions.db succeeds with empty output without creating the file.
    missing_db = tmp_path / "does_not_exist.db"
    assert provr_main(["waits", "list", "--executions-db", str(missing_db)]) == 0
    assert capsys.readouterr().out == "" and not missing_db.exists()

    # show (strips ANSI/OSC!) + json + missing wait error
    assert provr_main(["waits", "show", "w-app", "--executions-db", str(db_path)]) == 0
    out_sh = capsys.readouterr().out
    assert "Approve export ?" in out_sh and "\x1b" not in out_sh and "hijack" not in out_sh
    assert provr_main(["waits", "show", "w-app", "--executions-db", str(db_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["wait"]["wait_id"] == "w-app"
    assert provr_main(["waits", "show", "w-missing", "--executions-db", str(db_path)]) == 1
    capsys.readouterr()

    # Role check & self-approval fail-closed (case-insensitive actor + blank requester)
    assert (
        provr_main(
            ["waits", "answer", "w-app", "--executions-db", str(db_path), "--approve", "--actor", "bob@acme.test"]
        )
        == 1
    )
    assert "requires one of roles" in capsys.readouterr().err
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-app",
                "--executions-db",
                str(db_path),
                "--approve",
                "--role",
                "compliance",
                "--principal-id",
                "bob",
                "--actor",
                "ALICE@ACME.TEST",
            ]
        )
        == 1
    )
    assert "self-approval is forbidden" in capsys.readouterr().err
    orig_get_wait = SqliteExecutionStore.get_wait

    def _blank_req_get_wait(self_s: SqliteExecutionStore, wid: str) -> WaitRecord | None:
        w = orig_get_wait(self_s, wid)
        if w is not None and wid == "w-blank-req":
            object.__setattr__(w, "requested_by_principal_id", "")
        return w

    monkeypatch.setattr(SqliteExecutionStore, "get_wait", _blank_req_get_wait)
    try:
        assert (
            provr_main(
                [
                    "waits",
                    "answer",
                    "w-blank-req",
                    "--executions-db",
                    str(db_path),
                    "--approve",
                    "--actor",
                    "bob@acme.test",
                ]
            )
            == 1
        )
        assert "requester identity is missing" in capsys.readouterr().err
    finally:
        monkeypatch.setattr(SqliteExecutionStore, "get_wait", orig_get_wait)

    # Flag validation errors (assert specific stderr messages for every failure)
    for bad_argv, expected_err in (
        (
            [
                "waits",
                "answer",
                "w-app",
                "--executions-db",
                str(db_path),
                "--role",
                "compliance",
                "--approve",
                "--reject",
            ],
            "choose at most one",
        ),
        (
            [
                "waits",
                "answer",
                "w-app",
                "--executions-db",
                str(db_path),
                "--role",
                "compliance",
                "--response-json",
                "{}",
                "--response-file",
                str(tmp_path / "f.json"),
            ],
            "not both",
        ),
        (
            [
                "waits",
                "answer",
                "w-app",
                "--executions-db",
                str(db_path),
                "--role",
                "compliance",
                "--cancel",
                "--decision",
                "approved",
            ],
            "--cancel conflicts",
        ),
        (
            [
                "waits",
                "answer",
                "w-app",
                "--executions-db",
                str(db_path),
                "--role",
                "compliance",
                "--approve",
                "--response-json",
                "{}",
            ],
            "cannot be combined",
        ),
        (
            [
                "waits",
                "answer",
                "w-app",
                "--executions-db",
                str(db_path),
                "--role",
                "compliance",
                "--approve",
                "--decision",
                "rejected",
            ],
            "--approve conflicts",
        ),
        (
            [
                "waits",
                "answer",
                "w-app",
                "--executions-db",
                str(db_path),
                "--role",
                "compliance",
                "--response-json",
                "{bad-json",
            ],
            "invalid --response-json",
        ),
        (
            [
                "waits",
                "answer",
                "w-app",
                "--executions-db",
                str(db_path),
                "--role",
                "compliance",
                "--response-file",
                str(tmp_path / "missing.json"),
            ],
            "cannot read --response-file",
        ),
        (
            [
                "waits",
                "answer",
                "w-app",
                "--executions-db",
                str(db_path),
                "--role",
                "compliance",
                "--actor",
                "bob@acme.test",
                "--response-json",
                '{"approved":true}',
                "--decision",
                "rejected",
            ],
            "contradicts response.approved",
        ),
        (
            [
                "waits",
                "answer",
                "w-b",
                "--executions-db",
                str(db_path),
                "--actor",
                "bob@acme.test",
                "--response-json",
                '{"answer":"hi"}',
                "--decision",
                "approved",
            ],
            "decision must be 'answered' or 'cancelled'",
        ),
    ):
        assert provr_main(bad_argv) == 1
        assert expected_err in capsys.readouterr().err

    # Valid approval via --approve + --comment + auto-resume!
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-app",
                "--executions-db",
                str(db_path),
                "--role",
                "compliance",
                "--actor",
                "bob@acme.test",
                "--principal-id",
                "bob",
                "--approve",
                "--comment",
                "Looks good",
                "--json",
            ]
        )
        == 0
    )
    ans = json.loads(capsys.readouterr().out)
    assert ans["resolved"] is True and ans["resumed"] is True and ans["wait"]["status"] == "approved"
    assert ans["execution"]["status"] == "queued"

    # Show resolved wait displays deadline_at, decision, and resolved_by!
    assert provr_main(["waits", "show", "w-app", "--executions-db", str(db_path)]) == 0
    resolved_sh = capsys.readouterr().out
    assert (
        "deadline_at:" in resolved_sh
        and "decision: approved" in resolved_sh
        and "resolved_by: bob@acme.test" in resolved_sh
    )

    # Second answer on already-resolved wait -> exit 1 with structured conflict receipt (text + json)!
    assert (
        provr_main(["waits", "answer", "w-app", "--executions-db", str(db_path), "--role", "compliance", "--reject"])
        == 1
    )
    err_dup = capsys.readouterr().err
    assert "conflict" in err_dup and "resolved_by=bob@acme.test" in err_dup
    assert (
        provr_main(
            ["waits", "answer", "w-app", "--executions-db", str(db_path), "--role", "compliance", "--reject", "--json"]
        )
        == 1
    )
    assert json.loads(capsys.readouterr().out)["resolved"] is False

    # Answer via --response-file + --no-resume!
    rf_path = tmp_path / "answer.json"
    rf_path.write_text('{"answer": "Done"}', encoding="utf-8")
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-b",
                "--executions-db",
                str(db_path),
                "--actor",
                "bob@acme.test",
                "--response-file",
                str(rf_path),
                "--no-resume",
            ]
        )
        == 0
    )
    assert "answered resumed=False" in capsys.readouterr().out

    # Cancel with default payload & with custom object payload (skips forbid_self_approval!)
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-blank-req",
                "--executions-db",
                str(db_path),
                "--cancel",
                "--actor",
                "alice@acme.test",
            ]
        )
        == 0
    )
    assert "cancelled resumed=False" in capsys.readouterr().out
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-c",
                "--executions-db",
                str(db_path),
                "--decision",
                "cancelled",
                "--response-json",
                '{"reason":"superseded"}',
                "--actor",
                "bob@acme.test",
            ]
        )
        == 0
    )
    assert "cancelled resumed=False" in capsys.readouterr().out

    # Docker fallback auto-resume on local answer!
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-dock",
                "--executions-db",
                str(db_path),
                "--approve",
                "--actor",
                "bob@acme.test",
                "--json",
            ]
        )
        == 0
    )
    dock_out = json.loads(capsys.readouterr().out)
    assert dock_out["resolved"] is True and dock_out["resumed"] is True

    # Interactive field-by-field prompting across ALL schema types (including validation retries & defaults)!
    answers = iter(
        [
            "",  # note (required) -> retry
            "Approved interactively",  # note
            "maybe",  # ok (bool) -> retry
            "",  # ok (required bool) -> retry
            "yes",  # ok -> True
            "no",  # ok_no -> False
            "",  # tier (required enum) -> retry
            "\u00b2",  # non-ASCII superscript digit -> invalid retry (must not crash!)
            "99",  # tier -> invalid retry
            "1",  # tier -> "gold"
            "platinum",  # tier_exact (exact string match)
            "",  # tags (required array enum) -> retry
            "\u00b2",  # non-ASCII superscript digit in multi-enum -> invalid retry
            "bad",  # tags -> invalid retry
            "1,us",  # tags -> ["emea", "us"]
            "",  # count (required int) -> retry
            "abc",  # count -> invalid retry
            "3",  # count -> 3
            "1.5",  # ratio -> 1.5
            "l1, l2",  # labels -> ["l1", "l2"]
            "",  # empty_arr (required array -> [])
            "",  # ok_def (optional bool default -> True)
            "",  # opt_flag (optional bool -> skip)
            "",  # opt_default -> "std"
            "",  # opt_num -> 7
            "",  # opt_enum -> "a"
            "",  # opt_arr_enum -> ["x"]
            "",  # opt_arr -> ["d1"]
            "",  # opt_skip_enum -> skip
            "",  # opt_skip_arr_enum -> skip
            "",  # opt_skip_arr -> skip
            "",  # opt_skip_int -> skip
            "",  # opt_skip_str -> skip
        ]
    )
    monkeypatch.setattr("builtins.input", lambda _prompt="": next(answers))
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-form",
                "--executions-db",
                str(db_path),
                "--actor",
                "bob@acme.test",
                "--json",
            ]
        )
        == 0
    )
    form_out = json.loads(capsys.readouterr().out)
    assert form_out["wait"]["response"] == {
        "note": "Approved interactively",
        "ok": True,
        "ok_no": False,
        "ok_def": True,
        "tier": "gold",
        "tier_exact": "platinum",
        "tags": ["emea", "us"],
        "count": 3,
        "ratio": 1.5,
        "labels": ["l1", "l2"],
        "empty_arr": [],
        "opt_default": "std",
        "opt_num": 7,
        "opt_enum": "a",
        "opt_arr_enum": ["x"],
        "opt_arr": ["d1"],
    }

    # Additional local edge cases: empty actor, --decision cancelled without --cancel, non-list required_roles,
    # malformed response_schema_json, approval missing boolean approved, CAS loss, resume failure, invalid decision.
    _seed_exec(store, "exec-edge1")
    _seed_exec(store, "exec-edge2")
    _seed_exec(store, "exec-edge3")
    _seed_exec(store, "exec-edge4")
    _seed_wait(store, wait_id="w-edge1", exec_id="exec-edge1")
    _seed_wait(store, wait_id="w-edge2", exec_id="exec-edge2", schema={"type": "object"})
    _seed_wait(store, wait_id="w-edge3", exec_id="exec-edge3")
    _seed_wait(store, wait_id="w-edge4", exec_id="exec-edge4")

    # Malformed required_roles_json -> returns []
    bad_roles_wait = store.get_wait("w-edge1")
    assert bad_roles_wait is not None
    object.__setattr__(bad_roles_wait, "required_roles_json", '{"not":"a-list"}')
    assert _wait_required_roles(bad_roles_wait) == []

    # Empty actor fails closed with clear message
    assert (
        provr_main(["waits", "answer", "w-edge1", "--executions-db", str(db_path), "--approve", "--actor", "   "]) == 1
    )
    assert "actor and principal-id must not be empty" in capsys.readouterr().err

    # --decision cancelled without --cancel
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-edge1",
                "--executions-db",
                str(db_path),
                "--decision",
                "cancelled",
                "--actor",
                "bob@acme.test",
            ]
        )
        == 0
    )
    assert "cancelled resumed=False" in capsys.readouterr().out

    # Approval wait whose response lacks boolean 'approved'
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-edge2",
                "--executions-db",
                str(db_path),
                "--response-json",
                '{"note":"missing approved"}',
                "--actor",
                "bob@acme.test",
            ]
        )
        == 1
    )
    assert "boolean 'approved'" in capsys.readouterr().err

    # Malformed response_schema_json on stored wait
    def _bad_schema_get_wait(self_s: SqliteExecutionStore, wid: str) -> WaitRecord | None:
        w = orig_get_wait(self_s, wid)
        if w is not None and wid == "w-edge2":
            object.__setattr__(w, "response_schema_json", "123")
        return w

    monkeypatch.setattr(SqliteExecutionStore, "get_wait", _bad_schema_get_wait)
    try:
        assert (
            provr_main(
                ["waits", "answer", "w-edge2", "--executions-db", str(db_path), "--approve", "--actor", "bob@acme.test"]
            )
            == 1
        )
        assert "malformed response_schema_json" in capsys.readouterr().err
    finally:
        monkeypatch.setattr(SqliteExecutionStore, "get_wait", orig_get_wait)

    # Invalid decision passed directly to cmd_waits
    class _BadArgs:
        waits_cmd = "answer"
        wait_id = "w-edge3"
        executions_db = str(db_path)
        store = None
        runs = None
        server = None
        token = None
        json = False
        decision = "bogus"
        approve = False
        reject = False
        cancel = False
        comment = None
        response_json = "{}"
        response_file = None
        no_resume = True
        actor = "bob@acme.test"
        principal_id = "bob"
        role = None

    with pytest.raises(RunSettingError, match="decision must be one of"):
        cmd_waits(
            _BadArgs(),
            open_orchestrator=lambda db, _s, _r, create=True: LocalProcessOrchestrator(SqliteExecutionStore(Path(db))),
            resolve_store_uri=lambda _s, _r: None,
        )

    # Lost CAS race on store.resolve_wait -> structured conflict receipt and exit 1
    orig_resolve = SqliteExecutionStore.resolve_wait

    def _lose_cas(self_s: SqliteExecutionStore, wid: str, **kwargs: Any) -> tuple[WaitRecord | None, bool, int | None]:
        cur = orig_get_wait(self_s, wid)
        return cur, False, None

    monkeypatch.setattr(SqliteExecutionStore, "resolve_wait", _lose_cas)
    try:
        assert (
            provr_main(
                ["waits", "answer", "w-edge3", "--executions-db", str(db_path), "--approve", "--actor", "bob@acme.test"]
            )
            == 1
        )
        assert "conflict" in capsys.readouterr().err
    finally:
        monkeypatch.setattr(SqliteExecutionStore, "resolve_wait", orig_resolve)

    # Resume error captured in JSON output when orchestrator.resume raises ExecutionFencedError
    async def _fail_resume(self_o: LocalProcessOrchestrator, exec_id: str) -> ExecutionHandle:
        raise ExecutionFencedError(f"fenced {exec_id}")

    monkeypatch.setattr(LocalProcessOrchestrator, "resume", _fail_resume)
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-edge4",
                "--executions-db",
                str(db_path),
                "--approve",
                "--actor",
                "bob@acme.test",
                "--json",
            ]
        )
        == 0
    )
    fenced_out = json.loads(capsys.readouterr().out)
    assert fenced_out["resolved"] is True and fenced_out["resumed"] is False and "fenced" in fenced_out["resume_error"]


def test_provr_steer_and_attach_local_mode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Exercise local provr steer (enqueue, idempotency replay/conflict/race, --list) and provr attach."""
    db_path = tmp_path / "executions.db"
    store = SqliteExecutionStore(db_path)

    ev_log = tmp_path / "exec-live.stream.jsonl"
    ev_log.write_text(
        json.dumps({"type": "text", "text": "Step 1 \x1b[31mred\x1b[0m"})
        + "\n"
        + json.dumps({"type": "custom", "k": 1})
        + "\n",
        encoding="utf-8",
    )
    _seed_exec(store, "exec-live", status="running", event_log_path=str(ev_log))
    _seed_exec(store, "exec-term", status="completed")
    _seed_exec(store, "exec-paused", status="paused")

    # Symlink (out-of-root, in-root, and symlink ancestor dir) & out-of-root event_log_path must ALL be rejected!
    outside_dir = tmp_path.parent / f"outside-{tmp_path.name}"
    outside_dir.mkdir(exist_ok=True)
    secret_log = outside_dir / "secret.jsonl"
    secret_log.write_text(json.dumps({"type": "text", "text": "TOP_SECRET_LEAK"}) + "\n", encoding="utf-8")
    sym_log = tmp_path / "sym.stream.jsonl"
    sym_log.symlink_to(secret_log)
    inroot_target = tmp_path / "inroot_target.jsonl"
    inroot_target.write_text(json.dumps({"type": "text", "text": "INROOT_SYM_LEAK"}) + "\n", encoding="utf-8")
    inroot_sym = tmp_path / "inroot_sym.jsonl"
    inroot_sym.symlink_to(inroot_target)
    real_subdir = tmp_path / "real_sub"
    real_subdir.mkdir()
    sub_target = real_subdir / "ev.jsonl"
    sub_target.write_text(json.dumps({"type": "text", "text": "ANCESTOR_SYM_LEAK"}) + "\n", encoding="utf-8")
    sym_subdir = tmp_path / "sym_sub"
    sym_subdir.symlink_to(real_subdir)
    _seed_exec(store, "exec-sym", status="running", event_log_path=str(sym_log))
    _seed_exec(store, "exec-outside", status="running", event_log_path=str(secret_log))
    _seed_exec(store, "exec-inroot-sym", status="running", event_log_path=str(inroot_sym))
    _seed_exec(store, "exec-ancestor-sym", status="running", event_log_path=str(sym_subdir / "ev.jsonl"))

    # Steer error cases (assert exact error reasons!)
    for bad_steer, expected_msg in (
        (["steer", "exec-live", "--executions-db", str(db_path)], "steering message or --list"),
        (["steer", "exec-missing", "hi", "--executions-db", str(db_path)], "no execution exec-missing"),
        (["steer", "exec-live", "bad\x00msg", "--executions-db", str(db_path)], "NUL bytes"),
        (["steer", "exec-live", "   ", "--executions-db", str(db_path)], "must not be empty"),
        (["steer", "exec-live", "hi\ud800", "--executions-db", str(db_path)], "lone surrogates"),
        (["steer", "exec-live", "x" * (16 * 1024 + 1), "--executions-db", str(db_path)], "exceeds maximum size"),
        (["steer", "exec-term", "hi", "--executions-db", str(db_path)], "cannot steer terminal execution"),
    ):
        assert provr_main(bad_steer) == 1
        assert expected_msg in capsys.readouterr().err

    # Enqueue + idempotent replay + conflict + --list (text & json)
    assert (
        provr_main(
            [
                "steer",
                "exec-live",
                "Focus on EMEA",
                "--idempotency-key",
                "k-1",
                "--actor",
                "bob@acme.test",
                "--executions-db",
                str(db_path),
            ]
        )
        == 0
    )
    assert "queued steer #1" in capsys.readouterr().out

    assert (
        provr_main(
            [
                "steer",
                "exec-live",
                "Focus on EMEA",
                "--idempotency-key",
                "k-1",
                "--actor",
                "bob@acme.test",
                "--executions-db",
                str(db_path),
            ]
        )
        == 0
    )
    assert "(replayed)" in capsys.readouterr().out

    assert (
        provr_main(
            [
                "steer",
                "exec-live",
                "Focus on EMEA",
                "--idempotency-key",
                "k-1",
                "--actor",
                "bob@acme.test",
                "--executions-db",
                str(db_path),
                "--json",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["idempotent_replay"] is True

    assert (
        provr_main(
            [
                "steer",
                "exec-live",
                "Different msg",
                "--idempotency-key",
                "k-1",
                "--actor",
                "bob@acme.test",
                "--executions-db",
                str(db_path),
            ]
        )
        == 1
    )
    assert "conflict" in capsys.readouterr().err

    assert provr_main(["steer", "exec-live", "Second note", "--executions-db", str(db_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["idempotent_replay"] is False

    assert provr_main(["steer", "exec-live", "--list", "--executions-db", str(db_path)]) == 0
    assert "Focus on EMEA" in capsys.readouterr().out
    assert provr_main(["steer", "exec-live", "--list", "--executions-db", str(db_path), "--json"]) == 0
    assert len(json.loads(capsys.readouterr().out)) == 2

    # Concurrent idempotency race on enqueue_steer: loser re-reads and returns replay (0) or conflict (1)!
    orig_get_steer = SqliteExecutionStore.get_steer_message
    orig_enqueue = SqliteExecutionStore.enqueue_steer
    race_calls = {"get": 0}

    def _race_get_steer(self_s: SqliteExecutionStore, sid: str) -> Any:
        race_calls["get"] += 1
        if race_calls["get"] == 1:
            return None
        return orig_get_steer(self_s, sid)

    monkeypatch.setattr(SqliteExecutionStore, "get_steer_message", _race_get_steer)
    assert (
        provr_main(
            [
                "steer",
                "exec-live",
                "Focus on EMEA",
                "--idempotency-key",
                "k-1",
                "--actor",
                "bob@acme.test",
                "--executions-db",
                str(db_path),
            ]
        )
        == 0
    )
    assert "(replayed)" in capsys.readouterr().out
    monkeypatch.setattr(SqliteExecutionStore, "get_steer_message", orig_get_steer)

    # Non-idempotent ExecutionFencedError from enqueue_steer still propagates cleanly as exit 1.
    def _fail_enqueue(*_a: Any, **_kw: Any) -> Any:
        raise ExecutionFencedError("fenced steer")

    monkeypatch.setattr(SqliteExecutionStore, "enqueue_steer", _fail_enqueue)
    assert provr_main(["steer", "exec-live", "Unkeyed", "--executions-db", str(db_path)]) == 1
    assert "fenced steer" in capsys.readouterr().err
    monkeypatch.setattr(SqliteExecutionStore, "enqueue_steer", orig_enqueue)

    # Attach refuses to read out-of-root, in-root symlink, and symlink-ancestor event_log_path!
    assert provr_main(["attach", "exec-sym", "--once", "--executions-db", str(db_path)]) == 0
    assert "TOP_SECRET_LEAK" not in capsys.readouterr().out
    assert provr_main(["attach", "exec-outside", "--once", "--executions-db", str(db_path)]) == 0
    assert "TOP_SECRET_LEAK" not in capsys.readouterr().out
    assert provr_main(["attach", "exec-inroot-sym", "--once", "--executions-db", str(db_path)]) == 0
    assert "INROOT_SYM_LEAK" not in capsys.readouterr().out
    assert provr_main(["attach", "exec-ancestor-sym", "--once", "--executions-db", str(db_path)]) == 0
    assert "ANCESTOR_SYM_LEAK" not in capsys.readouterr().out

    # Non-finite or invalid --timeout and --poll-interval are rejected eagerly!
    for bad_attach, expected_msg in (
        (["attach", "exec-live", "--timeout", "nan", "--executions-db", str(db_path)], "--timeout"),
        (["attach", "exec-live", "--timeout", "inf", "--executions-db", str(db_path)], "--timeout"),
        (["attach", "exec-live", "--timeout", "-1", "--executions-db", str(db_path)], "--timeout"),
        (["attach", "exec-live", "--poll-interval", "nan", "--executions-db", str(db_path)], "--poll-interval"),
        (["attach", "exec-live", "--poll-interval", "inf", "--executions-db", str(db_path)], "--poll-interval"),
        (["attach", "exec-live", "--poll-interval", "0", "--executions-db", str(db_path)], "--poll-interval"),
    ):
        assert provr_main(bad_attach) == 1
        assert expected_msg in capsys.readouterr().err

    # Attach --once on running exec (strips ANSI, shows events), then live poll until waiting_human!
    assert provr_main(["attach", "exec-live", "--once", "--executions-db", str(db_path)]) == 0
    att_once = capsys.readouterr().out
    assert "Step 1 red" in att_once and "\x1b" not in att_once

    def _park_soon() -> None:
        time.sleep(0.06)
        _seed_wait(store, wait_id="w-att", exec_id="exec-live")

    t = threading.Thread(target=_park_soon, daemon=True)
    t.start()
    assert (
        provr_main(
            [
                "attach",
                "exec-live",
                "--poll-interval",
                "0.02",
                "--timeout",
                "2.0",
                "--executions-db",
                str(db_path),
            ]
        )
        == 0
    )
    t.join(timeout=2.0)
    att_park = capsys.readouterr().out
    assert "[wait_opened]" in att_park and "[waiting_human]" in att_park and "provr waits answer w-att" in att_park

    # Attach on paused, completed (text + json), missing
    assert provr_main(["attach", "exec-paused", "--executions-db", str(db_path)]) == 0
    assert "[paused]" in capsys.readouterr().out
    assert provr_main(["attach", "exec-term", "--executions-db", str(db_path)]) == 0
    assert "[done] status=completed" in capsys.readouterr().out
    assert provr_main(["attach", "exec-term", "--executions-db", str(db_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out.strip())["type"] == "done"
    assert provr_main(["attach", "exec-missing", "--executions-db", str(db_path)]) == 1
    capsys.readouterr()


def test_provr_remote_server_mode_waits_steer_and_attach(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Exercise remote --server mode for provr waits, provr steer, and provr attach via PlatformClient."""
    seen_calls: list[tuple[str, str, dict[str, str], str | None]] = []
    client_inits: list[tuple[str, str | None]] = []
    redact_mode = {"on": False}

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_calls.append(
            (
                request.method,
                str(request.url.path) + (f"?{request.url.query.decode()}" if request.url.query else ""),
                dict(request.headers),
                request.content.decode("utf-8", errors="replace") if request.content else None,
            )
        )
        path = request.url.path
        if request.method == "GET" and path == "/api/v1/waits":
            return httpx.Response(
                200,
                json={
                    "waits": [
                        {
                            "wait_id": "w-r1",
                            "execution_id": "exec-r1",
                            "kind": "approval",
                            "status": "active",
                            "required_roles": ["compliance"],
                        }
                    ]
                },
            )
        if request.method == "GET" and path == "/api/v1/waits/w-r1":
            return httpx.Response(
                200,
                json={
                    "wait": {
                        "wait_id": "w-r1",
                        "execution_id": "exec-r1",
                        "kind": "approval",
                        "status": "active",
                        "prompt_text": "Remote \x1b[31mapprove\x1b[0m?",
                        "response_schema": {"type": "object", "properties": {"approved": {"type": "boolean"}}},
                    },
                    "execution": {"execution_id": "exec-r1", "status": "waiting_human"},
                },
            )
        if request.method == "GET" and path == "/api/v1/waits/w-dirty-err":
            return httpx.Response(404, json={"detail": "missing \x1b[31mwait\x1b[0m\rspoof"})
        if request.method == "POST" and path == "/api/v1/waits/w-r1/resolve":
            body = json.loads(request.content.decode("utf-8"))
            if body.get("decision") == "rejected":
                return httpx.Response(
                    409,
                    json={
                        "detail": {
                            "wait_id": "w-r1",
                            "status": "approved",
                            "decision": "approved",
                            "resolved_by_actor": "bob@acme.test",
                            "message": "already approved",
                        }
                    },
                )
            return httpx.Response(
                200,
                json={
                    "resolved": True,
                    "wait": {"wait_id": "w-r1", "execution_id": "exec-r1", "kind": "approval", "status": "approved"},
                    "resumed": bool(body.get("resume", True)),
                    "execution": {"execution_id": "exec-r1", "status": "queued"},
                },
            )
        if request.method == "GET" and path == "/api/v1/executions/exec-r1/steer":
            return httpx.Response(
                200,
                json={
                    "execution_id": "exec-r1",
                    "messages": [
                        {
                            "steer_id": "st-r1",
                            "execution_id": "exec-r1",
                            "seq": 1,
                            "author_actor": None if redact_mode["on"] else "bob@acme.test",
                            "body_text": None if redact_mode["on"] else "Remote steer",
                            "bodies_redacted": redact_mode["on"],
                        }
                    ],
                },
            )
        if request.method == "POST" and path == "/api/v1/executions/exec-r1/steer":
            if request.headers.get("idempotency-key") == "conflict-key":
                return httpx.Response(409, json={"detail": "different steer body"})
            return httpx.Response(
                201,
                json={
                    "steer": {"steer_id": "st-r2", "execution_id": "exec-r1", "seq": 2, "body_text": "Go"},
                    "idempotent_replay": False,
                },
            )
        if request.method == "GET" and path == "/api/v1/waits/events":
            if request.url.params.get("after") == "0":
                return httpx.Response(
                    200,
                    headers={"Content-Type": "text/event-stream"},
                    content=(
                        b"id: 3\nevent: wait_opened\n"
                        b'data: {"seq":3,"event_type":"wait_opened","wait_id":"w-r1","execution_id":"exec-r1",'
                        b'"payload":{"kind":"approval","status":"active","type":"spoofed"}}\n\n'
                        b"id: 4\nevent: wait_resolved\n"
                        b'data: {"seq":4,"event_type":"wait_resolved","wait_id":"w-r1","execution_id":"exec-r1",'
                        b'"payload":{"kind":"approval","status":"approved","decision":"approved"}}\n\n'
                    ),
                )
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=b"")
        if request.method == "GET" and path == "/api/v1/executions/exec-r1/events":
            if request.url.params.get("once") == "true":
                return httpx.Response(
                    200,
                    headers={"Content-Type": "text/event-stream"},
                    content=b'id: 1\ndata: {"type":"text","text":"Snapshot frame","n":1}\n\n',
                )
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                content=(
                    b'id: 1\ndata: {"type":"text","text":"Working...","n":1}\n\n'
                    b'id: 2\ndata: {"type":"waiting_human","wait_id":"w-r1","n":2}\n\n'
                ),
            )
        return httpx.Response(404, json={"detail": "not found"})

    orig_pc = PlatformClient

    def _mock_pc(base_url: str, *, token: str | None = None, **kw: Any) -> PlatformClient:
        client_inits.append((base_url, token))
        return orig_pc(base_url, token=token, transport=httpx.MockTransport(_handler))

    monkeypatch.setattr("provclient.PlatformClient", _mock_pc)

    assert provr_main(["waits", "list", "--server", "http://127.0.0.1:8765", "--token", "tok-1"]) == 0
    assert "w-r1" in capsys.readouterr().out
    assert ("http://127.0.0.1:8765", "tok-1") in client_inits
    assert any(h.get("authorization") == "Bearer tok-1" for _, _, h, _ in seen_calls)
    assert provr_main(["waits", "list", "--server", "http://127.0.0.1:8765", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["wait_id"] == "w-r1"

    assert provr_main(["waits", "show", "w-r1", "--server", "http://127.0.0.1:8765"]) == 0
    out_rsh = capsys.readouterr().out
    assert "Remote approve?" in out_rsh and "\x1b" not in out_rsh
    assert provr_main(["waits", "show", "w-r1", "--server", "http://127.0.0.1:8765", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["wait"]["wait_id"] == "w-r1"

    # Remote error text must strip ANSI and carriage returns!
    assert provr_main(["waits", "show", "w-dirty-err", "--server", "http://127.0.0.1:8765"]) == 1
    dirty_err = capsys.readouterr().err
    assert "\x1b" not in dirty_err and "\r" not in dirty_err and "missing wait" in dirty_err

    # Verify --no-resume, --comment, --cancel, --response-file forwarding in remote mode!
    assert (
        provr_main(
            [
                "waits",
                "answer",
                "w-r1",
                "--approve",
                "--comment",
                "LGTM",
                "--no-resume",
                "--server",
                "http://127.0.0.1:8765",
            ]
        )
        == 0
    )
    assert "approved resumed=False" in capsys.readouterr().out
    assert provr_main(["waits", "answer", "w-r1", "--approve", "--server", "http://127.0.0.1:8765", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["resolved"] is True
    assert provr_main(["waits", "answer", "w-r1", "--cancel", "--server", "http://127.0.0.1:8765"]) == 0
    capsys.readouterr()
    rf = tmp_path / "remote-ans.json"
    rf.write_text('{"approved": true}', encoding="utf-8")
    assert provr_main(["waits", "answer", "w-r1", "--response-file", str(rf), "--server", "http://127.0.0.1:8765"]) == 0
    capsys.readouterr()
    resolve_payloads = [
        json.loads(b)
        for m, u, _, b in seen_calls
        if m == "POST" and u == "/api/v1/waits/w-r1/resolve" and b is not None
    ]
    assert {
        "decision": "approved",
        "response": {"approved": True, "comment": "LGTM"},
        "resume": False,
    } in resolve_payloads
    assert any(p.get("decision") == "cancelled" for p in resolve_payloads)

    assert provr_main(["waits", "answer", "w-r1", "--reject", "--server", "http://127.0.0.1:8765"]) == 1
    assert "already approved" in capsys.readouterr().err
    assert provr_main(["waits", "show", "w-404", "--server", "http://127.0.0.1:8765"]) == 1
    assert "not found" in capsys.readouterr().err

    assert provr_main(["steer", "exec-r1", "--list", "--server", "http://127.0.0.1:8765"]) == 0
    assert "Remote steer" in capsys.readouterr().out
    redact_mode["on"] = True
    assert provr_main(["steer", "exec-r1", "--list", "--server", "http://127.0.0.1:8765"]) == 0
    assert "<redacted>\t<redacted>" in capsys.readouterr().out
    redact_mode["on"] = False
    assert provr_main(["steer", "exec-r1", "--list", "--server", "http://127.0.0.1:8765", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["steer_id"] == "st-r1"
    assert provr_main(["steer", "exec-r1", "Go", "--server", "http://127.0.0.1:8765"]) == 0
    assert "queued steer #2" in capsys.readouterr().out
    assert provr_main(["steer", "exec-r1", "Go", "--server", "http://127.0.0.1:8765", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["steer"]["steer_id"] == "st-r2"
    assert (
        provr_main(["steer", "exec-r1", "Go", "--idempotency-key", "conflict-key", "--server", "http://127.0.0.1:8765"])
        == 1
    )
    assert "conflict" in capsys.readouterr().err
    assert provr_main(["steer", "exec-404", "Go", "--server", "http://127.0.0.1:8765"]) == 1
    assert "not found" in capsys.readouterr().err

    # Remote attach unwraps nested provui wait payload (`kind=approval status=active decision=approved`)!
    assert provr_main(["attach", "exec-r1", "--server", "http://127.0.0.1:8765"]) == 0
    att_r = capsys.readouterr().out
    assert "[wait_opened] wait=w-r1 kind=approval status=active" in att_r
    assert "[wait_resolved] wait=w-r1 kind=approval status=approved decision=approved" in att_r
    assert "[text] Working..." in att_r and "provr waits answer w-r1" in att_r

    # Documented PROVUI_URL and PROVUI_TOKEN env var fallbacks work when no local flags are passed!
    monkeypatch.setenv("PROVUI_URL", "http://env.provui.test:9000/")
    monkeypatch.setenv("PROVUI_TOKEN", "env-tok-99")
    assert provr_main(["waits", "list"]) == 0
    assert "w-r1" in capsys.readouterr().out
    assert ("http://env.provui.test:9000", "env-tok-99") in client_inits
    assert any(h.get("authorization") == "Bearer env-tok-99" for _, _, h, _ in seen_calls)
    monkeypatch.delenv("PROVUI_URL", raising=False)
    assert _resolve_server_url(object()) is None
    monkeypatch.delenv("PROVUI_TOKEN", raising=False)

    # Remote attach --once emits wait notices once each (advancing cursor to after=4) and execution events (--after 2).
    seen_calls.clear()
    assert (
        provr_main(
            ["attach", "exec-r1", "--once", "--level", "usage", "--after", "2", "--server", "http://127.0.0.1:8765"]
        )
        == 0
    )
    att_once = capsys.readouterr().out
    assert att_once.count("[wait_opened] wait=w-r1 kind=approval status=active") == 1
    assert "[text] Snapshot frame" in att_once
    assert any(
        "/api/v1/executions/exec-r1/events" in u and "once=true" in u and "level=usage" in u and "after=2" in u
        for m, u, _, _ in seen_calls
        if m == "GET"
    )
    wait_sse_afters = [u for m, u, _, _ in seen_calls if m == "GET" and u.startswith("/api/v1/waits/events")]
    assert any("after=0" in u for u in wait_sse_afters) and any("after=4" in u for u in wait_sse_afters)

    # Remote attach --timeout uses a shared wall-clock deadline across HTTP calls!
    assert provr_main(["attach", "exec-r1", "--timeout", "0", "--server", "http://127.0.0.1:8765"]) == 0
    assert capsys.readouterr().out == ""

    assert provr_main(["attach", "exec-404", "--server", "http://127.0.0.1:8765"]) == 1
    assert "not found" in capsys.readouterr().err

    # Remote attach timeout expiration after initial wait drain skips stream_events, and mid-loop stops early!
    clock_ticks = iter([10.0, 10.1, 10.6])
    monkeypatch.setattr("provrun._hitl_cli._monotonic", lambda: next(clock_ticks, 99.0))
    assert provr_main(["attach", "exec-r1", "--timeout", "0.5", "--server", "http://127.0.0.1:8765"]) == 0
    out_t1 = capsys.readouterr().out
    assert "[wait_opened]" in out_t1 and "[text] Working..." not in out_t1
    clock_ticks2 = iter([20.0, 20.1, 20.1, 20.6])
    monkeypatch.setattr("provrun._hitl_cli._monotonic", lambda: next(clock_ticks2, 99.0))
    assert provr_main(["attach", "exec-r1", "--timeout", "0.5", "--server", "http://127.0.0.1:8765"]) == 0
    out_t2 = capsys.readouterr().out
    assert "[text] Working..." in out_t2 and "[waiting_human]" not in out_t2

    # Real slow SSE stream hitting timeout mid-stream exits 0 (matching local provr attach --timeout)!
    monkeypatch.setattr("provrun._hitl_cli._monotonic", time.monotonic)

    class _SlowExecStream(httpx.SyncByteStream):
        def __iter__(self):
            yield b'id: 1\ndata: {"type":"text","text":"First frame","n":1}\n\n'
            time.sleep(0.08)
            yield b'id: 2\ndata: {"type":"text","text":"Late frame","n":2}\n\n'

    def _slow_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/waits/events":
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=b"")
        return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, stream=_SlowExecStream())

    monkeypatch.setattr(
        "provclient.PlatformClient",
        lambda base_url, *, token=None, **kw: orig_pc(
            base_url, token=token, transport=httpx.MockTransport(_slow_handler)
        ),
    )
    assert provr_main(["attach", "exec-r1", "--timeout", "0.03", "--server", "http://127.0.0.1:8765"]) == 0
    slow_out = capsys.readouterr().out
    assert "[text] First frame" in slow_out and "Late frame" not in slow_out

    # Client-side httpx.ReadTimeout exits 0 under --timeout, while HTTP 403/404/500 (even slow or mentioning
    # "timed out") MUST NEVER be swallowed as exit 0!
    def _error_or_timeout_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/waits/events":
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=b"")
        if request.url.path == "/api/v1/executions/exec-read-timeout/events":
            raise httpx.ReadTimeout("stream read timed out", request=request)
        if request.url.path == "/api/v1/executions/exec-connect-timeout/events":
            raise httpx.ConnectTimeout("connect timed out", request=request)
        if request.url.path == "/api/v1/executions/exec-slow-404/events":
            time.sleep(0.05)
            return httpx.Response(404, json={"detail": "no execution exec-slow-404"})
        if request.url.path == "/api/v1/executions/exec-500-to/events":
            return httpx.Response(500, json={"detail": "upstream database timed out"})
        if request.url.path == "/api/v1/executions/exec-403-to/events":
            return httpx.Response(403, json={"detail": "session timed out"})
        return httpx.Response(404, json={"detail": "not found"})

    monkeypatch.setattr(
        "provclient.PlatformClient",
        lambda base_url, *, token=None, **kw: orig_pc(
            base_url, token=token, transport=httpx.MockTransport(_error_or_timeout_handler)
        ),
    )
    assert provr_main(["attach", "exec-read-timeout", "--timeout", "0.5", "--server", "http://127.0.0.1:8765"]) == 0
    capsys.readouterr()
    assert provr_main(["attach", "exec-connect-timeout", "--timeout", "0.5", "--server", "http://127.0.0.1:8765"]) == 1
    assert "connect timed out" in capsys.readouterr().err
    assert provr_main(["attach", "exec-slow-404", "--timeout", "0.02", "--server", "http://127.0.0.1:8765"]) == 1
    assert "no execution exec-slow-404" in capsys.readouterr().err
    assert provr_main(["attach", "exec-500-to", "--timeout", "10.0", "--server", "http://127.0.0.1:8765"]) == 1
    assert "upstream database timed out" in capsys.readouterr().err
    assert provr_main(["attach", "exec-403-to", "--timeout", "10.0", "--server", "http://127.0.0.1:8765"]) == 1
    assert "session timed out" in capsys.readouterr().err


def test_provr_remote_cli_end_to_end_against_real_provui_app(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Run real `provr waits|steer|attach --server` commands against a live in-process provui FastAPI app."""
    users_path = tmp_path / "users.yaml"
    users_path.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "bob",
                        "password_hash": hash_password("bob-cli-secret-999"),
                        "actor": "bob@acme.example",
                        "org": "acme",
                        "roles": ["researcher", "systems", "compliance"],
                    }
                ]
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    ev_db = tmp_path / "evidence.db"
    SqliteStore(ev_db, create=True)
    exec_db = tmp_path / "executions.db"
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    exec_logs_dir = tmp_path / "executions"
    exec_logs_dir.mkdir()
    store = SqliteExecutionStore(exec_db)

    ev_log = exec_logs_dir / "exec-cli-e2e.stream.jsonl"
    ev_log.write_text(json.dumps({"n": 1, "type": "text", "text": "CLI live frame"}) + "\n", encoding="utf-8")
    _seed_exec(store, "exec-cli-e2e", status="running", event_log_path=str(ev_log), session_id="sess-cli")
    _seed_wait(
        store,
        wait_id="w-cli-e2e",
        exec_id="exec-cli-e2e",
        prompt_text="Approve via real provui?",
        required_roles=("compliance",),
        forbid_self_approval=True,
    )

    app = _build_app_from_config(
        AppConfig(
            evidence_db=ev_db,
            executions_db=exec_db,
            runs_root=runs_root,
            users_file=users_path,
            session_secret="provr-cli-e2e-secret-0123456789abcdef",
        )
    )
    orig_pc = PlatformClient
    with TestClient(app) as tc:
        login = tc.post("/auth/token", json={"username": "bob", "password": "bob-cli-secret-999"})
        assert login.status_code == 200
        tok = login.json()["access_token"]

        def _bridge_to_tc(request: httpx.Request) -> httpx.Response:
            resp = tc.request(
                request.method,
                str(request.url),
                headers=dict(request.headers),
                content=request.content,
            )
            return httpx.Response(resp.status_code, headers=dict(resp.headers), content=resp.content)

        monkeypatch.setattr(
            "provclient.PlatformClient",
            lambda base_url, *, token=None, **kw: orig_pc(
                base_url, token=token, transport=httpx.MockTransport(_bridge_to_tc)
            ),
        )
        srv = ["--server", "http://testserver", "--token", tok]

        assert provr_main(["waits", "list", *srv, "--required-role", "compliance"]) == 0
        assert "w-cli-e2e" in capsys.readouterr().out

        assert provr_main(["attach", "exec-cli-e2e", "--once", *srv]) == 0
        att_out = capsys.readouterr().out
        assert "[wait_opened] wait=w-cli-e2e kind=approval status=active" in att_out
        assert "[text] CLI live frame" in att_out
        assert "[waiting_human] execution parked on wait w-cli-e2e" in att_out

        assert provr_main(["steer", "exec-cli-e2e", "Prioritize EMEA", "--idempotency-key", "k-cli-1", *srv]) == 0
        assert "queued steer #1" in capsys.readouterr().out
        assert provr_main(["steer", "exec-cli-e2e", "--list", *srv]) == 0
        assert "Prioritize EMEA" in capsys.readouterr().out

        assert provr_main(["waits", "answer", "w-cli-e2e", "--approve", "--no-resume", *srv]) == 0
        assert "w-cli-e2e: approved resumed=False" in capsys.readouterr().out
        assert provr_main(["waits", "answer", "w-cli-e2e", "--reject", *srv]) == 1
        assert "conflict" in capsys.readouterr().err
