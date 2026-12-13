"""Tests for Phase 2D: built-in read-only provcat-ro WebMCP, /paged staging, and lineage/rerun isolation."""

from __future__ import annotations

import asyncio
import json
import shutil
import stat
import subprocess
import tempfile
import threading
from pathlib import Path
from typing import Any

import pytest

from provcat import (
    Catalog,
    Entry,
    NodeBlobCache,
    NotFound,
    ProvcatError,
    Snapshot,
    assert_distinct_inodes,
    parse,
)
from provcat.cache import tree_digest
from provevi import FileStore, ProfilePolicy, SqliteStore, read_events
from provrun import (
    PROVCAT_RO_BUILTIN_NAME,
    PROVCAT_RO_TOOLS,
    BrokerGateway,
    BrokerGatewayServer,
    LocalBindStager,
    McpGatewayError,
    ProvcatReadOnlyMcp,
    ProvcatResolver,
    ProvenanceContext,
    ResourceBroker,
    RunContext,
    build_rerun_spec,
    default_provcat_ro_manifest,
    probe_bwrap,
    run_sandboxed_worker,
)
from provrun.provcat_mcp import (
    _check_bool_arg,
    _check_int_arg,
    _child_uri_for_entry,
    _cleanup_readonly_path,
    _clip_utf8_to_bytes,
    _normalize_uri_arg,
    _path_total_bytes,
    _prefix_matches,
)
from provrun.sweep import _find_existing_cell_run
from provrun.worker_protocol import WorkerRequest


def _make_catalog(tmp_path: Path) -> tuple[Catalog, Path]:
    """Create a Catalog backed by a rooted file store mounted at data://org/domain/env/<path>."""
    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root)}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
                "pass_selector": True,
            }
        },
    }
    cache = NodeBlobCache(tmp_path / "cache")
    return Catalog(cfg, cache=cache), store_root


def _open_ctx(
    tmp_path: Path,
    cat: Catalog,
    *,
    allow: list[str] | None = None,
    profile: ProfilePolicy | None = None,
    evidence_store: SqliteStore | FileStore | None = None,
    physical_schemes: set[str] | None = None,
    data: dict[str, Any] | None = None,
):
    """Open a RunContext and ResourceBroker for provcat-ro tests."""
    resolver = ProvcatResolver(cat)
    broker = ResourceBroker(
        allow=allow if allow is not None else ["data://acme/finance/dev/", "file://", "mcp://acme/finance/dev/"],
        physical_schemes=physical_schemes if physical_schemes is not None else {"file", "local"},
        profile=profile,
    )
    ctx = RunContext.open(
        runs_root=tmp_path / "runs",
        org="acme",
        domain="finance",
        env="dev",
        actor="tester",
        broker=broker,
        resolver=resolver,
        store=evidence_store,
        data=data,
    )
    return broker, resolver, ctx


def _seed_corpus(store_root: Path, cat: Catalog) -> dict[str, str]:
    """Populate a logical data:// corpus with text, nested folder, secret, and binary files."""
    base = store_root / "data" / "acme" / "finance" / "dev" / "corpus"
    (base / "sub").mkdir(parents=True)
    (base / "secret").mkdir(parents=True)

    (base / "report.txt").write_text(
        "Line 1: Revenue Q1 100M\nLine 2: Revenue Q2 120M\nLine 3: Operating Expense 40M\nLine 4: Net Income 80M\n",
        encoding="utf-8",
    )
    (base / "sub" / "notes.md").write_text(
        "Executive summary\nRevenue guidance raised for Q3\nFootnotes\n",
        encoding="utf-8",
    )
    (base / "sub" / "binary.bin").write_bytes(b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDRRevenue")
    (base / "sub" / "huge.txt").write_text("Revenue " * 500, encoding="utf-8")
    (base / "secret" / "salaries.txt").write_text("CEO Revenue bonus 999M\n", encoding="utf-8")

    # Commit the corpus folder so provcat pins logical URIs cleanly
    cat.commit("data://acme/finance/dev/corpus", "seed corpus")
    return {
        "corpus": "data://acme/finance/dev/corpus",
        "report": "data://acme/finance/dev/corpus/report.txt",
        "notes": "data://acme/finance/dev/corpus/sub/notes.md",
        "huge": "data://acme/finance/dev/corpus/sub/huge.txt",
        "sub": "data://acme/finance/dev/corpus/sub",
        "secret": "data://acme/finance/dev/corpus/secret",
        "salaries": "data://acme/finance/dev/corpus/secret/salaries.txt",
    }


def test_manifest_and_provcat_ro_tools_list_stat_read_range_grep_stage(tmp_path: Path) -> None:
    """Exercise all five provcat-ro tools through BrokerGateway, verifying lineage and read-only staging."""
    cat, store_root = _make_catalog(tmp_path)
    uris = _seed_corpus(store_root, cat)
    db_store = SqliteStore(tmp_path / "evidence.db")
    broker, _, ctx = _open_ctx(
        tmp_path,
        cat,
        allow=[
            uris["corpus"],
            uris["report"],
            uris["sub"],
            uris["sub"] + "/",
            "mcp://acme/finance/dev/",
        ],
        evidence_store=db_store,
    )

    manifest = default_provcat_ro_manifest(allowed_callers=("project://acme/*",))
    assert manifest.kind == "builtin_mcp"
    assert manifest.builtin == PROVCAT_RO_BUILTIN_NAME
    assert manifest.policy.read_only is True
    assert manifest.policy.allowed_tools == PROVCAT_RO_TOOLS

    paged_dir = tmp_path / "paged"
    handler = ProvcatReadOnlyMcp(
        cat,
        paged_dirs={"exec-2d": paged_dir},
        max_grep_file_bytes=1024,  # skips huge.txt (4000 bytes)
    )
    gw = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: handler})
    session = gw.register_session(
        "exec-2d",
        ctx,
        broker,
        {"mcp://acme/finance/dev/provcat-ro": manifest},
        provenance=ProvenanceContext(parent_run=ctx.run_id, project_uri="project://acme/finance/dev/demo"),
    )

    # 1. Tool discovery returns all 5 provcat-ro descriptors
    listed_tools = gw.list_tools(session)
    assert [t["name"] for t in listed_tools] == list(PROVCAT_RO_TOOLS)

    # 2. provcat.list hides unauthorized children (secret/)
    list_res = gw.call_tool(
        session, server="provcat-ro", tool_name="provcat.list", arguments={"uri_prefix": uris["corpus"]}
    )
    names = sorted(e["name"] for e in list_res["entries"])
    assert "report.txt" in names
    assert "sub" in names
    assert "secret" not in names
    assert list_res["count"] == len(list_res["entries"])
    assert all(e["uri"].startswith("data://acme/finance/dev/corpus/") for e in list_res["entries"])

    # 3. provcat.stat returns kind, size, version, and commit pin without fetching bytes
    stat_res = gw.call_tool(session, server="provcat-ro", tool_name="provcat.stat", arguments={"uri": uris["report"]})
    assert stat_res["kind"] == "file"
    assert stat_res["size"] > 0
    assert stat_res["pinned"] is not None
    assert "?at=" in stat_res["pinned"]

    # 4. provcat.read_range returns bounded line slice + pagination offset
    page1 = gw.call_tool(
        session,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": uris["report"], "offset_line": 1, "limit_lines": 2},
    )
    assert page1["lines_returned"] == 2
    assert page1["truncated"] is True
    assert page1["next_offset_line"] == 3
    assert "Revenue Q1" in page1["text"] and "Revenue Q2" in page1["text"]
    assert "Operating Expense" not in page1["text"]

    page2 = gw.call_tool(
        session,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": uris["report"], "offset_line": 3, "limit_lines": 10},
    )
    assert page2["lines_returned"] == 2
    assert page2["truncated"] is False
    assert page2["next_offset_line"] is None
    assert "Net Income" in page2["text"]

    # Single-line max_bytes clipping
    clipped = gw.call_tool(
        session,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": uris["report"], "offset_line": 1, "limit_lines": 5, "max_bytes": 10},
    )
    assert clipped["lines_returned"] == 1
    assert clipped["truncated"] is True
    assert clipped["bytes_returned"] <= 10
    assert clipped["next_offset_line"] == 2

    # Multi-line byte cap stops cleanly before exceeding max_bytes
    byte_capped = gw.call_tool(
        session,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": uris["report"], "offset_line": 1, "limit_lines": 5, "max_bytes": 30},
    )
    assert byte_capped["lines_returned"] == 1
    assert byte_capped["truncated"] is True
    assert byte_capped["next_offset_line"] == 2

    # 5. provcat.grep scans nested folder, skips binary/huge/denied files, supports case-insensitive & fixed_string
    grep_res = gw.call_tool(
        session,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["corpus"], "pattern": "revenue", "case_sensitive": False},
    )
    matched_uris = {m["uri"] for m in grep_res["matches"]}
    assert uris["report"] in matched_uris
    assert uris["notes"] in matched_uris
    assert uris["salaries"] not in matched_uris
    assert all("binary.bin" not in m["uri"] and "huge.txt" not in m["uri"] for m in grep_res["matches"])
    assert grep_res["files_scanned"] == 2
    assert grep_res["match_count"] == 3

    # Grep on single file with fixed_string and max_matches cap
    grep_single = gw.call_tool(
        session,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["report"], "pattern": "Revenue Q", "fixed_string": True, "max_matches": 1},
    )
    assert grep_single["match_count"] == 1
    assert grep_single["truncated"] is True

    # Grep directly on an oversized single file skips it cleanly
    grep_huge = gw.call_tool(
        session,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["huge"], "pattern": "Revenue"},
    )
    assert grep_huge["files_scanned"] == 0
    assert grep_huge["match_count"] == 0

    # 6. provcat.stage materializes a file and a folder read-only without hardlinks into /paged/<digest>
    stage_file = gw.call_tool(
        session, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]}
    )
    assert stage_file["cached"] is False
    assert stage_file["kind"] == "file"
    assert stage_file["agent_path"] == f"/paged/{stage_file['sha256']}"
    staged_file_host = paged_dir / stage_file["sha256"]
    assert staged_file_host.is_file()
    assert tree_digest(staged_file_host) == stage_file["sha256"]
    assert (staged_file_host.stat().st_mode & 0o222) == 0
    snap_report = cat.snapshot(uris["report"])
    assert_distinct_inodes(snap_report.path, staged_file_host)

    # Second call hits cached=True idempotently
    stage_file_again = gw.call_tool(
        session, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]}
    )
    assert stage_file_again["cached"] is True
    assert stage_file_again["agent_path"] == stage_file["agent_path"]

    # Stage a folder too
    stage_folder = gw.call_tool(session, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["sub"]})
    assert stage_folder["kind"] == "folder"
    assert stage_folder["cached"] is False
    staged_folder_host = paged_dir / stage_folder["sha256"]
    assert staged_folder_host.is_dir()
    assert tree_digest(staged_folder_host) == stage_folder["sha256"]
    snap_sub = cat.snapshot(uris["sub"])
    assert_distinct_inodes(snap_sub.path, staged_folder_host)
    assert (
        gw.call_tool(session, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["sub"]})["cached"]
        is True
    )

    # Verify concurrent staging of the same digest does not race
    errors: list[Exception] = []

    def _stage_worker() -> None:
        try:
            res = gw.call_tool(
                session, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["notes"]}
            )
            assert res["agent_path"] == f"/paged/{res['sha256']}"
        except Exception as exc:  # pragma: no cover - assertion checks empty
            errors.append(exc)

    threads = [threading.Thread(target=_stage_worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors

    # Seal run and verify reverse lineage in SqliteStore.runs_reading() and SqliteStore.inputs()
    ctx.finish()
    assert ctx.run_id in db_store.runs_reading(uris["report"])
    assert ctx.run_id in db_store.runs_reading(stage_file["pinned"])
    assert ctx.run_id in db_store.runs_reading(uris["notes"])
    assert ctx.run_id in db_store.runs_reading(uris["sub"])
    assert ctx.run_id not in db_store.runs_reading(uris["salaries"])

    inputs = db_store.inputs(ctx.run_id)
    assert inputs
    assert all(inp["role"] == "paged" for inp in inputs)
    assert any(inp["agent_path"] == "paged:read_range" for inp in inputs)
    assert any(inp["agent_path"] == "paged:grep" for inp in inputs)
    assert any(inp["agent_path"] == stage_file["agent_path"] for inp in inputs)

    events = read_events(ctx.folder / "evidence")
    paged_events = [e for e in events if e.type == "input_staged" and e.data.get("role") == "paged"]
    assert paged_events and all(e.confidence == "observed" for e in paged_events)


def test_rerun_spec_and_sweep_gap_fill_ignore_paged_inputs(tmp_path: Path) -> None:
    """Verify build_rerun_spec (SqliteStore & FileStore) and _find_existing_cell_run skip role='paged' inputs."""
    cat, store_root = _make_catalog(tmp_path)
    uris = _seed_corpus(store_root, cat)
    db_store = SqliteStore(tmp_path / "evidence.db")
    broker, resolver, ctx = _open_ctx(
        tmp_path,
        cat,
        evidence_store=db_store,
        data={
            "agent": "analyst",
            "backend": "litellm",
            "spec": {
                "name": "analyst",
                "backend": "litellm",
                "model": "gpt-4o-mini",
                "prompt": "summarize",
                "inputs": [{"uri": uris["report"], "name": "report.txt"}],
            },
        },
    )

    # Stage one upfront /input artifact
    snap_upfront = resolver.snapshot(ctx, broker.request(ctx, uris["report"], "mounted_snapshot"))
    stager = LocalBindStager()
    stager.stage(ctx, [("report.txt", snap_upfront)])

    # Now perform demand-paged reads via provcat-ro (including a custom-path paged event to prove role='paged' check)
    paged_dir = tmp_path / "paged"
    handler = ProvcatReadOnlyMcp(cat, paged_dirs={"exec-rerun": paged_dir})
    gw = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: handler})
    session = gw.register_session(
        "exec-rerun",
        ctx,
        broker,
        {"mcp://acme/finance/dev/provcat-ro": default_provcat_ro_manifest()},
    )
    gw.call_tool(session, server="provcat-ro", tool_name="provcat.read_range", arguments={"uri": uris["notes"]})
    gw.call_tool(session, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["notes"]})
    # Also emit a paged input whose agent_path does NOT start with /paged/ or paged: to verify role-based filtering
    ctx.recorder.emit(
        "input_staged",
        "ProvcatReadOnlyMcp",
        refs=[uris["notes"], str(cat.pin(uris["notes"]))],
        data={"name": "custom", "sha256": "0" * 64, "role": "paged", "agent_path": "/custom/lazy"},
        confidence="observed",
    )
    ctx.finish()

    # 1. SqliteStore.inputs exposes role on every row
    rows = db_store.inputs(ctx.run_id)
    assert len(rows) == 4
    assert [r["role"] for r in rows].count("paged") == 3
    assert rows[0]["agent_path"] == "/input/report.txt"

    # 2. build_rerun_spec via SqliteStore keeps ONLY the upfront /input/report.txt
    rerun_sql = build_rerun_spec(db_store, ctx.run_id)
    assert len(rerun_sql["agent"]["inputs"]) == 1
    assert rerun_sql["agent"]["inputs"][0]["name"] == "report.txt"

    # 3. build_rerun_spec via FileStore also keeps ONLY the upfront /input/report.txt
    file_store = FileStore(tmp_path / "runs")
    rerun_file = build_rerun_spec(file_store, ctx.run_id, runs_dir=tmp_path / "runs")
    assert len(rerun_file["agent"]["inputs"]) == 1
    assert rerun_file["agent"]["inputs"][0]["name"] == "report.txt"

    # 4. _find_existing_cell_run ignores all role='paged' inputs when matching upfront inputs
    row = db_store.run(ctx.run_id)
    matched = _find_existing_cell_run(
        db_store,
        agent_id=row["agent_id"],
        spec_hash=row["spec_sha256"],
        experiment=None,
        app=None,
        mode="lenient",
        bundle_scheme=None,
        parent_run=None,
        prompt="summarize",
        expected_inputs=((uris["report"], "/input/report.txt"),),
        catalog=cat,
    )
    assert matched is not None and matched["run_id"] == ctx.run_id


def test_provcat_ro_security_policy_errors_and_edge_cases(tmp_path: Path) -> None:
    """Cover scope policy enforcement, argument validation, tamper detection, caps, and error handling."""
    cat, store_root = _make_catalog(tmp_path)
    uris = _seed_corpus(store_root, cat)
    profile = ProfilePolicy(allowed_schemes=("data", "mcp"))
    broker, _, ctx = _open_ctx(
        tmp_path,
        cat,
        allow=[
            uris["corpus"],
            uris["report"],
            uris["sub"],
            uris["sub"] + "/",
            "data://acme/finance/dev/corpus/does-not-exist.txt",
            "data://acme/finance/dev/other/",
            "file://",
            "mcp://acme/finance/dev/",
        ],
        profile=profile,
    )

    # Constructor validation rejects non-positive / boolean caps
    with pytest.raises(ValueError, match="positive integer"):
        ProvcatReadOnlyMcp(cat, max_lines=0)
    with pytest.raises(ValueError, match="positive integer"):
        ProvcatReadOnlyMcp(cat, max_stage_bytes=True)  # type: ignore[arg-type]

    # bind_paged_dir rejects symlink
    sym_paged = tmp_path / "sym_paged"
    sym_paged.symlink_to(tmp_path)
    handler = ProvcatReadOnlyMcp(
        cat,
        allowed_uri_prefixes=("data://acme/finance/dev/corpus",),
        max_lines=2,
        max_read_bytes=128,
        max_grep_matches=2,
        max_grep_files=1,
        max_stage_bytes=32,
    )
    with pytest.raises(McpGatewayError, match="must not be a symlink"):
        handler.bind_paged_dir("exec-sym", sym_paged)

    gw = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: handler})
    manifest = default_provcat_ro_manifest()
    session = gw.register_session("exec-sec", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})

    # ProfilePolicy blocks file:// scheme even if broker allowed file://
    with pytest.raises(McpGatewayError) as exc_scheme:
        gw.call_tool(session, server="provcat-ro", tool_name="provcat.stat", arguments={"uri": f"file://{tmp_path}"})
    assert exc_scheme.value.status_code == 403

    # allowed_uri_prefixes blocks sibling data:// path
    with pytest.raises(McpGatewayError) as exc_prefix:
        gw.call_tool(
            session,
            server="provcat-ro",
            tool_name="provcat.stat",
            arguments={"uri": "data://acme/finance/dev/other/file.txt"},
        )
    assert exc_prefix.value.status_code == 403

    # Broker deny blocks secret path
    with pytest.raises(McpGatewayError) as exc_deny:
        gw.call_tool(session, server="provcat-ro", tool_name="provcat.read_range", arguments={"uri": uris["salaries"]})
    assert exc_deny.value.status_code == 403

    # Unbound paged_dir rejects provcat.stage with 400
    with pytest.raises(McpGatewayError, match="/paged mount") as exc_unbound:
        gw.call_tool(session, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]})
    assert exc_unbound.value.status_code == 400

    # Bind then unbind works; symlink swapped after bind rejected with 500
    paged_dir = tmp_path / "paged_sec"
    paged_dir.mkdir()
    handler.bind_paged_dir("exec-sec", paged_dir)
    # max_stage_bytes=32 rejects report.txt (98 bytes) with 413
    with pytest.raises(McpGatewayError, match="exceeds provcat.stage limit") as exc_big:
        gw.call_tool(session, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]})
    assert exc_big.value.status_code == 413

    # Default limit_lines respects handler.max_lines=2
    default_capped = gw.call_tool(
        session, server="provcat-ro", tool_name="provcat.read_range", arguments={"uri": uris["report"]}
    )
    assert default_capped["lines_returned"] == 2
    assert default_capped["truncated"] is True

    # max_grep_files=1 truncates folder grep
    grep_file_cap = gw.call_tool(
        session,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["corpus"], "pattern": "Revenue"},
    )
    assert grep_file_cap["truncated"] is True
    assert grep_file_cap["files_scanned"] <= 1

    # Argument validation errors (400)
    with pytest.raises(McpGatewayError, match="non-empty URI"):
        _normalize_uri_arg({}, "uri")
    with pytest.raises(McpGatewayError, match="control characters"):
        _normalize_uri_arg({"uri": "data://acme/a\nb"}, "uri")
    with pytest.raises(McpGatewayError, match="invalid catalog URI"):
        _normalize_uri_arg({"uri": "not a valid uri"}, "uri")
    with pytest.raises(McpGatewayError, match="integer"):
        _check_int_arg({"n": True}, "n", default=1, minimum=1, maximum=10)
    with pytest.raises(McpGatewayError, match="between"):
        _check_int_arg({"n": 99}, "n", default=1, minimum=1, maximum=10)
    with pytest.raises(McpGatewayError, match="boolean"):
        _check_bool_arg({"b": "yes"}, "b", default=False)
    assert _prefix_matches("data://acme/x", "") is False
    assert _prefix_matches("data://acme/x", "data://") is True
    assert _prefix_matches("data://acme/x", "data://acme") is True
    assert _prefix_matches("data://acme2/x", "data://acme") is False

    # Unknown tool directly on handler -> 400
    with pytest.raises(McpGatewayError, match="unknown provcat-ro tool"):
        handler.call_tool(session, manifest, "provcat.delete", {})

    # Invalid grep patterns
    with pytest.raises(McpGatewayError, match="non-empty string"):
        gw.call_tool(
            session,
            server="provcat-ro",
            tool_name="provcat.grep",
            arguments={"uri_prefix": uris["report"], "pattern": ""},
        )
    with pytest.raises(McpGatewayError, match="exceeds maximum"):
        gw.call_tool(
            session,
            server="provcat-ro",
            tool_name="provcat.grep",
            arguments={"uri_prefix": uris["report"], "pattern": "a" * 513},
        )
    with pytest.raises(McpGatewayError, match="invalid grep pattern"):
        gw.call_tool(
            session,
            server="provcat-ro",
            tool_name="provcat.grep",
            arguments={"uri_prefix": uris["report"], "pattern": "[unclosed"},
        )

    # read_range on folder -> 400; NotFound -> 404 across tools
    with pytest.raises(McpGatewayError, match="requires a file URI"):
        gw.call_tool(session, server="provcat-ro", tool_name="provcat.read_range", arguments={"uri": uris["corpus"]})
    missing = "data://acme/finance/dev/corpus/does-not-exist.txt"
    for tool_name, args in [
        ("provcat.list", {"uri_prefix": missing}),
        ("provcat.stat", {"uri": missing}),
        ("provcat.read_range", {"uri": missing}),
        ("provcat.grep", {"uri_prefix": missing, "pattern": "x"}),
        ("provcat.stage", {"uri": missing}),
    ]:
        with pytest.raises(McpGatewayError) as exc_nf:
            gw.call_tool(session, server="provcat-ro", tool_name=tool_name, arguments=args)
        assert exc_nf.value.status_code == 404

    # Tampered existing file, symlink target, kind mismatch in /paged/<digest>
    handler_big = ProvcatReadOnlyMcp(cat, paged_dirs={"exec-sec": paged_dir})
    snap_rep = cat.snapshot(uris["report"])
    bad_dest = paged_dir / snap_rep.digest
    # 1) symlink target
    bad_dest.symlink_to(tmp_path)
    with pytest.raises(McpGatewayError, match="must not be a symlink"):
        handler_big.call_tool(session, manifest, "provcat.stage", {"uri": uris["report"]})
    bad_dest.unlink()
    # 2) kind mismatch (dir where file expected)
    bad_dest.mkdir()
    with pytest.raises(McpGatewayError, match="kind mismatch"):
        handler_big.call_tool(session, manifest, "provcat.stage", {"uri": uris["report"]})
    bad_dest.rmdir()
    # 3) tampered bytes
    bad_dest.write_text("tampered!", encoding="utf-8")
    with pytest.raises(McpGatewayError, match="digest mismatch"):
        handler_big.call_tool(session, manifest, "provcat.stage", {"uri": uris["report"]})
    bad_dest.unlink()

    # Symlink paged_dir swapped after bind
    paged_dir.rmdir()
    paged_dir.symlink_to(tmp_path)
    with pytest.raises(McpGatewayError, match="must not be a symlink"):
        handler_big.call_tool(session, manifest, "provcat.stage", {"uri": uris["report"]})
    handler_big.unbind_paged_dir("exec-sec")
    with pytest.raises(McpGatewayError, match="/paged mount"):
        handler_big.call_tool(session, manifest, "provcat.stage", {"uri": uris["report"]})

    # Symlink detection in _path_total_bytes
    sym_file = tmp_path / "sym_file"
    sym_file.symlink_to(tmp_path)
    with pytest.raises(McpGatewayError, match="must not be a symlink"):
        _path_total_bytes(sym_file)
    dir_with_sym_dir = tmp_path / "dir_sym_d"
    dir_with_sym_dir.mkdir()
    (dir_with_sym_dir / "sub").symlink_to(tmp_path)
    with pytest.raises(McpGatewayError, match="contains a symlink"):
        _path_total_bytes(dir_with_sym_dir)
    dir_with_sym_file = tmp_path / "dir_sym_f"
    dir_with_sym_file.mkdir()
    plain_f = tmp_path / "plain.txt"
    plain_f.write_text("ok", encoding="utf-8")
    (dir_with_sym_file / "f").symlink_to(plain_f)
    with pytest.raises(McpGatewayError, match="contains a symlink"):
        _path_total_bytes(dir_with_sym_file)

    # _child_uri_for_entry edge cases: empty segments, selector preservation, UriError fallback
    p_sel = parse("data://acme/dir?at=commit:abc")
    assert _child_uri_for_entry(p_sel, parse("local:///dir/leaf.txt")) == "data://acme/dir/leaf.txt?at=commit:abc"
    assert _child_uri_for_entry(p_sel, parse("local://")) == "local://"
    assert _child_uri_for_entry(p_sel, Entry(uri=parse("local:///dir/a"), kind="file", size=1, version=None).uri)
    # Invalid child segment falls back to str(entry_uri)
    bad_parent = parse("data://acme")

    class _FakeUri:
        segments = ("bad/seg",)

        def __str__(self) -> str:
            return "local:///bad"

    assert _child_uri_for_entry(bad_parent, _FakeUri()) == "local:///bad"  # type: ignore[arg-type]

    # Closed recorder raises 401 on authorize / record_paged_input / record_context_event
    ctx.finish()
    with pytest.raises(McpGatewayError) as exc_closed:
        handler._authorize_uri(session, uris["report"], parse(uris["report"]), tool_name="provcat.stat")
    assert exc_closed.value.status_code == 401
    with pytest.raises(McpGatewayError) as exc_closed2:
        handler._record_paged_input(session, snap_rep, agent_path="paged:read_range", name="report.txt")
    assert exc_closed2.value.status_code == 401
    with pytest.raises(McpGatewayError) as exc_closed3:
        handler._record_context_event(session, refs=[uris["report"]], data={"operation": "provcat.stat"})
    assert exc_closed3.value.status_code == 401


def test_provcat_ro_stub_catalog_error_and_depth_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover ProvcatError 502 paths, unpinnable stat, invalid digest, symlink snap, grep depth/error skips."""
    cat, store_root = _make_catalog(tmp_path)
    uris = _seed_corpus(store_root, cat)
    broker, _, ctx = _open_ctx(tmp_path, cat)
    paged_dir = tmp_path / "paged_stub"
    paged_dir.mkdir()
    manifest = default_provcat_ro_manifest()

    class _ErrorCatalog:
        def __init__(self, mode: str) -> None:
            self.mode = mode

        def list(self, uri: str) -> list[Entry]:
            if self.mode == "list_err":
                raise ProvcatError("store list boom")
            if self.mode == "depth":
                # Return a child folder at each depth plus an unreachable folder to test depth cap & list skip
                return [
                    Entry(uri=parse(f"{uri}/d"), kind="folder", size=None, version=None),
                    Entry(uri=parse(f"{uri}/bad_child"), kind="folder", size=None, version=None),
                ]
            if self.mode == "grep_snap_err":
                return [
                    Entry(uri=parse(f"{uri}/a.txt"), kind="file", size=10, version="v1"),
                    Entry(uri=parse(f"{uri}/b.txt"), kind="file", size=10, version="v1"),
                ]
            return []

        def stat(self, uri: str) -> Entry:
            if self.mode == "stat_err":
                raise ProvcatError("store stat boom")
            if self.mode == "depth" or self.mode == "grep_snap_err":
                return Entry(uri=parse(uri), kind="folder", size=None, version=None)
            return Entry(uri=parse(uri), kind="file", size=12, version="v1")

        def pin(self, uri: str) -> Any:
            raise ProvcatError("not pinnable")

        def snapshot(self, uri: str) -> Snapshot:
            if self.mode == "snap_err":
                raise ProvcatError("store snap boom")
            if self.mode == "grep_snap_err":
                if uri.endswith("a.txt"):
                    raise ProvcatError("transient fetch err")
                f = tmp_path / "g.txt"
                f.write_text("hit\n", encoding="utf-8")
                return Snapshot(parse(uri), parse(uri), f, tree_digest(f), "file")
            if self.mode == "sym_snap":
                sym = tmp_path / "sym_snap_file"
                if not sym.is_symlink():
                    sym.symlink_to(tmp_path)
                return Snapshot(parse(uri), parse(uri), sym, "a" * 64, "file")
            if self.mode == "bad_digest":
                f = tmp_path / "bd.txt"
                f.write_text("hi", encoding="utf-8")
                return Snapshot(parse(uri), parse(uri), f, "../escape", "file")
            if self.mode == "wrong_digest":
                f = tmp_path / "wd.txt"
                f.write_text("hi", encoding="utf-8")
                return Snapshot(parse(uri), parse(uri), f, "0" * 64, "file")
            raise NotFound("missing")

    # 1. ProvcatError -> 502 on list, stat, read_range, grep, stage
    for mode, tool_name, args in [
        ("list_err", "provcat.list", {"uri_prefix": uris["corpus"]}),
        ("stat_err", "provcat.stat", {"uri": uris["report"]}),
        ("stat_err", "provcat.grep", {"uri_prefix": uris["corpus"], "pattern": "x"}),
        ("snap_err", "provcat.read_range", {"uri": uris["report"]}),
        ("snap_err", "provcat.stage", {"uri": uris["report"]}),
    ]:
        h = ProvcatReadOnlyMcp(_ErrorCatalog(mode), paged_dirs={"e1": paged_dir})  # type: ignore[arg-type]
        gw = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h})
        sess = gw.register_session("e1", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})
        with pytest.raises(McpGatewayError) as exc:
            gw.call_tool(sess, server="provcat-ro", tool_name=tool_name, arguments=args)
        assert exc.value.status_code == 502

    # 2. Unpinnable stat returns pinned=None
    h_unpin = ProvcatReadOnlyMcp(_ErrorCatalog("unpin"))  # type: ignore[arg-type]
    gw_unpin = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_unpin})
    s_unpin = gw_unpin.register_session("e2", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})
    st = gw_unpin.call_tool(s_unpin, server="provcat-ro", tool_name="provcat.stat", arguments={"uri": uris["report"]})
    assert st["pinned"] is None

    # 3. Grep depth cap & transient list/snapshot errors skipped cleanly
    class _DepthCat(_ErrorCatalog):
        def list(self, uri: str) -> list[Entry]:
            if uri.endswith("/bad_child"):
                raise ProvcatError("cant list")
            return [
                Entry(uri=parse(f"{uri}/d"), kind="folder", size=None, version=None),
                Entry(uri=parse(f"{uri}/bad_child"), kind="folder", size=None, version=None),
            ]

    monkeypatch.setattr("provrun.provcat_mcp._MAX_GREP_DEPTH", 2)
    h_depth = ProvcatReadOnlyMcp(_DepthCat("depth"))  # type: ignore[arg-type]
    gw_depth = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_depth})
    s_depth = gw_depth.register_session("e3", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})
    g_depth = gw_depth.call_tool(
        s_depth, server="provcat-ro", tool_name="provcat.grep", arguments={"uri_prefix": uris["corpus"], "pattern": "x"}
    )
    assert g_depth["truncated"] is True

    h_gerr = ProvcatReadOnlyMcp(_ErrorCatalog("grep_snap_err"))  # type: ignore[arg-type]
    gw_gerr = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_gerr})
    s_gerr = gw_gerr.register_session("e4", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})
    g_err = gw_gerr.call_tool(
        s_gerr,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["corpus"], "pattern": "hit"},
    )
    assert g_err["match_count"] == 1

    # Grep breaks cleanly if max_matches already reached before next file
    h_gm = ProvcatReadOnlyMcp(_ErrorCatalog("grep_snap_err"))  # type: ignore[arg-type]
    gw_gm = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_gm})
    s_gm = gw_gm.register_session("e4b", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})
    # Patch _collect_grep_files to return two good files and cap max_matches=1
    monkeypatch.setattr(h_gm, "_collect_grep_files", lambda s, u, p: ([uris["report"], uris["notes"]], False))
    g_break = gw_gm.call_tool(
        s_gm,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["corpus"], "pattern": "hit", "max_matches": 1},
    )
    assert g_break["match_count"] == 1 and g_break["truncated"] is True

    # 4. Symlink snapshot in read_range, invalid digest and mismatched digest in stage -> 500
    for mode, tool_name, expected in [
        ("sym_snap", "provcat.read_range", "must not be a symlink"),
        ("bad_digest", "provcat.stage", "invalid snapshot digest"),
        ("wrong_digest", "provcat.stage", "staged paged artifact digest"),
    ]:
        h_bad = ProvcatReadOnlyMcp(_ErrorCatalog(mode), paged_dirs={"e5": paged_dir})  # type: ignore[arg-type]
        gw_bad = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_bad})
        s_bad = gw_bad.register_session("e5", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})
        with pytest.raises(McpGatewayError, match=expected) as exc_b:
            gw_bad.call_tool(s_bad, server="provcat-ro", tool_name=tool_name, arguments={"uri": uris["report"]})
        assert exc_b.value.status_code == 500

    # _child_allowed returns False on invalid URI string
    assert h_unpin._child_allowed(s_unpin, "not a uri") is False


def test_provcat_ro_round1_must_fix_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Round 1 MUST-FIX regressions: folder auth, ReDoS timeout, bounded streaming, pre-stat, atomic stage."""
    cat, store_root = _make_catalog(tmp_path)
    uris = _seed_corpus(store_root, cat)
    manifest = default_provcat_ro_manifest()

    # Constructor rejects invalid grep_timeout_seconds
    with pytest.raises(ValueError, match="finite positive number"):
        ProvcatReadOnlyMcp(cat, grep_timeout_seconds=0)
    with pytest.raises(ValueError, match="finite positive number"):
        ProvcatReadOnlyMcp(cat, grep_timeout_seconds=float("nan"))
    with pytest.raises(ValueError, match="finite positive number"):
        ProvcatReadOnlyMcp(cat, grep_timeout_seconds=True)  # type: ignore[arg-type]

    # MUST-FIX #1: Folder staging MUST deny corpus/ when child secret/ is unauthorized (never snapshot or project)
    broker_partial, _, ctx = _open_ctx(
        tmp_path,
        cat,
        allow=[
            uris["corpus"],
            uris["report"],
            uris["sub"],
            uris["sub"] + "/",
            "mcp://acme/finance/dev/",
        ],
    )
    paged_dir = tmp_path / "paged_r1"
    snap_calls: list[str] = []
    real_snapshot = cat.snapshot

    def _tracking_snapshot(uri: str, *a: Any, **kw: Any) -> Snapshot:
        snap_calls.append(str(uri))
        return real_snapshot(uri, *a, **kw)

    monkeypatch.setattr(cat, "snapshot", _tracking_snapshot)

    h1 = ProvcatReadOnlyMcp(cat, paged_dirs={"exec-r1": paged_dir}, max_grep_file_bytes=1024, max_stage_bytes=1024)
    gw1 = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h1})
    s1 = gw1.register_session("exec-r1", ctx, broker_partial, {"mcp://acme/finance/dev/provcat-ro": manifest})

    with pytest.raises(McpGatewayError, match="folder descendant") as exc_folder_deny:
        gw1.call_tool(s1, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["corpus"]})
    assert exc_folder_deny.value.status_code == 403
    assert snap_calls == []
    assert not paged_dir.exists() or list(paged_dir.iterdir()) == []

    # MUST-FIX #4: Pre-snapshot stat() blocks snapshotting folders in read_range and oversized grep/stage
    with pytest.raises(McpGatewayError, match="requires a file URI") as exc_rr_dir:
        gw1.call_tool(s1, server="provcat-ro", tool_name="provcat.read_range", arguments={"uri": uris["corpus"]})
    assert exc_rr_dir.value.status_code == 400
    assert snap_calls == []

    huge_grep = gw1.call_tool(
        s1,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["huge"], "pattern": "Revenue"},
    )
    assert huge_grep["files_scanned"] == 0 and huge_grep["match_count"] == 0
    assert snap_calls == []

    # Oversized single file stage rejected with 413 BEFORE snapshotting
    with pytest.raises(McpGatewayError, match="exceeds provcat.stage limit") as exc_st_big:
        gw1.call_tool(s1, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["huge"]})
    assert exc_st_big.value.status_code == 413
    assert snap_calls == []

    # Oversized folder stage (sub/ has huge.txt 4000 bytes > max_stage_bytes=1024) rejected BEFORE snapshotting
    with pytest.raises(McpGatewayError, match="folder size exceeds provcat.stage limit") as exc_st_fbig:
        gw1.call_tool(s1, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["sub"]})
    assert exc_st_fbig.value.status_code == 413
    assert snap_calls == []

    # Folder depth limit in _verify_folder_stage_allowed
    monkeypatch.setattr("provrun.provcat_mcp._MAX_STAGE_DEPTH", -1)
    with pytest.raises(McpGatewayError, match="folder depth exceeds") as exc_sdepth:
        gw1.call_tool(s1, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["sub"]})
    assert exc_sdepth.value.status_code == 413
    monkeypatch.setattr("provrun.provcat_mcp._MAX_STAGE_DEPTH", 32)

    # MUST-FIX #2: ReDoS pattern times out cleanly (408) in isolated subprocess without hanging host gateway
    base = store_root / "data" / "acme" / "finance" / "dev" / "corpus" / "sub"
    (base / "redos.txt").write_text("a" * 32 + "!\n", encoding="utf-8")
    (base / "longline.txt").write_text("X" * 70_000 + "\nneedle_after_long_line\n", encoding="utf-8")
    (base / "badutf8.txt").write_bytes(b"\xff" * 10 + b"\n" + "é".encode() * 10 + b"\n" + b"ascii_tail\n")
    (base / "nonl.txt").write_text("no_trailing_newline", encoding="utf-8")
    cat.commit("data://acme/finance/dev/corpus/sub", "add edge files")

    redos_uri = "data://acme/finance/dev/corpus/sub/redos.txt"
    long_uri = "data://acme/finance/dev/corpus/sub/longline.txt"
    badutf_uri = "data://acme/finance/dev/corpus/sub/badutf8.txt"
    nonl_uri = "data://acme/finance/dev/corpus/sub/nonl.txt"

    h_redos = ProvcatReadOnlyMcp(cat, paged_dirs={"exec-redos": paged_dir}, grep_timeout_seconds=0.15)
    gw_redos = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_redos})
    s_redos = gw_redos.register_session(
        "exec-redos", ctx, broker_partial, {"mcp://acme/finance/dev/provcat-ro": manifest}
    )
    with pytest.raises(McpGatewayError, match="timed out") as exc_redos:
        gw_redos.call_tool(
            s_redos,
            server="provcat-ro",
            tool_name="provcat.grep",
            arguments={"uri_prefix": redos_uri, "pattern": r"^(a+)+$"},
        )
    assert exc_redos.value.status_code == 408

    # Grep handles overlong line (>64 KiB) cleanly in both fixed_string and regex modes
    g_long_fixed = gw_redos.call_tool(
        s_redos,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": long_uri, "pattern": "needle_after_long_line", "fixed_string": True},
    )
    assert g_long_fixed["match_count"] == 1 and g_long_fixed["matches"][0]["line"] == 2
    g_long_regex = gw_redos.call_tool(
        s_redos,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": long_uri, "pattern": r"needle_after_\w+"},
    )
    assert g_long_regex["match_count"] == 1 and g_long_regex["matches"][0]["line"] == 2

    # MUST-FIX #3: Bounded streaming read_range never exceeds max_bytes even with invalid/multibyte UTF-8
    rr_bad = gw_redos.call_tool(
        s_redos,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": badutf_uri, "offset_line": 1, "limit_lines": 5, "max_bytes": 10},
    )
    assert rr_bad["bytes_returned"] <= 10
    assert len(rr_bad["text"].encode("utf-8")) <= 10
    assert rr_bad["truncated"] is True and rr_bad["next_offset_line"] == 2

    rr_mb = gw_redos.call_tool(
        s_redos,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": badutf_uri, "offset_line": 2, "limit_lines": 5, "max_bytes": 5},
    )
    assert rr_mb["bytes_returned"] <= 5
    assert len(rr_mb["text"].encode("utf-8")) <= 5
    assert rr_mb["text"] == "éé"
    assert rr_mb["next_offset_line"] == 3

    # Also test UTF-8 expansion causing second line to exceed remaining max_bytes (12 bytes > 11 remaining)
    rr_two = gw_redos.call_tool(
        s_redos,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": badutf_uri, "offset_line": 1, "limit_lines": 5, "max_bytes": 32},
    )
    assert rr_two["bytes_returned"] <= 32
    assert len(rr_two["text"].encode("utf-8")) <= 32
    assert rr_two["truncated"] is True

    # Chunk-skipping an overlong line before offset_line=2 + reading past EOF + file without trailing newline
    rr_skip = gw_redos.call_tool(
        s_redos,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": long_uri, "offset_line": 2, "limit_lines": 5, "max_bytes": 1024},
    )
    assert rr_skip["text"].strip() == "needle_after_long_line"
    assert rr_skip["truncated"] is False and rr_skip["next_offset_line"] is None

    rr_eof = gw_redos.call_tool(
        s_redos,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": long_uri, "offset_line": 99, "limit_lines": 5},
    )
    assert rr_eof["lines_returned"] == 0 and rr_eof["next_offset_line"] is None and rr_eof["truncated"] is False

    rr_nonl = gw_redos.call_tool(
        s_redos,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": nonl_uri, "offset_line": 1, "limit_lines": 5},
    )
    assert rr_nonl["text"] == "no_trailing_newline" and rr_nonl["truncated"] is False
    assert _clip_utf8_to_bytes("abc", 10) == "abc"

    # MUST-FIX #5: Atomic staging leaves ZERO partial/wrong-digest artifacts in paged_dir and logs tool_called(ok=False)
    def _boom_project(src: Path, dst: Path) -> str:
        dst.write_text("partial", encoding="utf-8")
        raise OSError("disk full")

    monkeypatch.setattr("provrun.provcat_mcp.project_readonly", _boom_project)
    with pytest.raises(McpGatewayError, match="projection failed") as exc_proj:
        gw_redos.call_tool(s_redos, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]})
    assert exc_proj.value.status_code == 500
    assert not paged_dir.exists() or list(paged_dir.iterdir()) == []
    staging_root = paged_dir.parent / f".{paged_dir.name}.staging"
    assert not staging_root.exists() or list(staging_root.iterdir()) == []

    # Verify BrokerGateway recorded tool_called(ok=False) for the caught OSError
    evts = read_events(ctx.folder / "evidence")
    assert any(e.type == "tool_called" and e.data.get("ok") is False for e in evts)

    # Cover cleanup helper on read-only directory tree, symlink staging root, and subprocess error branches
    ro_tree = tmp_path / "ro_cleanup"
    (ro_tree / "sub").mkdir(parents=True)
    ro_f = ro_tree / "sub" / "f.txt"
    ro_f.write_text("x", encoding="utf-8")
    ro_f.chmod(0o444)
    (ro_tree / "sub").chmod(0o555)
    ro_tree.chmod(0o555)
    _cleanup_readonly_path(ro_tree)
    assert not ro_tree.exists()
    _cleanup_readonly_path(tmp_path / "does_not_exist_cleanup")

    if staging_root.exists():
        staging_root.rmdir()
    staging_root.symlink_to(tmp_path)
    with pytest.raises(McpGatewayError, match="staging root must not be a symlink"):
        gw_redos.call_tool(s_redos, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]})
    staging_root.unlink()

    # Subprocess grep worker failure branches (OSError, non-zero exit, bad JSON)
    snap_ok = real_snapshot(uris["report"])
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: (_ for _ in ()).throw(OSError("no exec")))
    with pytest.raises(McpGatewayError, match="worker launch failed"):
        h_redos._grep_regex_isolated([snap_ok], pattern="x", case_sensitive=True, max_matches=5)
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **kw: subprocess.CompletedProcess([], returncode=1, stdout="", stderr="err")
    )
    with pytest.raises(McpGatewayError, match="worker failed"):
        h_redos._grep_regex_isolated([snap_ok], pattern="x", case_sensitive=True, max_matches=5)
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **kw: subprocess.CompletedProcess([], returncode=0, stdout="not-json", stderr="")
    )
    with pytest.raises(McpGatewayError, match="invalid output"):
        h_redos._grep_regex_isolated([snap_ok], pattern="x", case_sensitive=True, max_matches=5)

    # _path_total_bytes OSError branch
    with pytest.raises(McpGatewayError, match="failed to inspect snapshot bytes"):
        _path_total_bytes(tmp_path / "no-such-file")


def test_provcat_ro_edge_error_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover remaining streaming chunk, nested folder staging, and host I/O error branches."""
    cat, store_root = _make_catalog(tmp_path)
    uris = _seed_corpus(store_root, cat)
    # Add nested folder inside sub/ + multi-chunk line (>16 KiB)
    nested = store_root / "data" / "acme" / "finance" / "dev" / "corpus" / "sub" / "nested"
    nested.mkdir()
    (nested / "leaf.txt").write_text("nested leaf\n", encoding="utf-8")
    (store_root / "data" / "acme" / "finance" / "dev" / "corpus" / "sub" / "multichunk.txt").write_text(
        "A" * 20_000 + "\n" + "B" * 20_000, encoding="utf-8"
    )
    cat.commit("data://acme/finance/dev/corpus", "add nested and multichunk")

    broker, _, ctx = _open_ctx(tmp_path, cat)
    manifest = default_provcat_ro_manifest()
    paged_dir = tmp_path / "paged_edge"
    paged_dir.mkdir()
    h = ProvcatReadOnlyMcp(cat, paged_dirs={"e-cov": paged_dir}, max_read_bytes=65_536)
    gw = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h})
    sess = gw.register_session("e-cov", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})

    mc_uri = "data://acme/finance/dev/corpus/sub/multichunk.txt"
    # Single-chunk line without newline exceeding max_bytes, multi-chunk mid-chunk, and full >16 KiB line
    r0 = gw.call_tool(
        sess,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": mc_uri, "offset_line": 1, "limit_lines": 5, "max_bytes": 10_000},
    )
    assert r0["truncated"] is True and r0["bytes_returned"] == 10_000
    r1 = gw.call_tool(
        sess,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": mc_uri, "offset_line": 1, "limit_lines": 5, "max_bytes": 18_000},
    )
    assert r1["truncated"] is True and r1["bytes_returned"] == 18_000
    r2 = gw.call_tool(
        sess,
        server="provcat-ro",
        tool_name="provcat.read_range",
        arguments={"uri": mc_uri, "offset_line": 1, "limit_lines": 5, "max_bytes": 50_000},
    )
    assert r2["lines_returned"] == 2 and r2["truncated"] is False

    # Nested folder staging succeeds when all descendants are allowed
    st_nested = gw.call_tool(sess, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["sub"]})
    assert st_nested["kind"] == "folder" and st_nested["cached"] is False

    # fixed_string grep stopping before next file when max_matches already reached
    f1 = tmp_path / "f1.txt"
    f1.write_text("hit\n", encoding="utf-8")
    f2 = tmp_path / "f2.txt"
    f2.write_text("hit\n", encoding="utf-8")
    s1_snap = Snapshot(parse(uris["report"]), parse(uris["report"]), f1, tree_digest(f1), "file")
    s2_snap = Snapshot(parse(uris["notes"]), parse(uris["notes"]), f2, tree_digest(f2), "file")
    s_big = Snapshot(parse(uris["huge"]), parse(uris["huge"]), tmp_path / "missing_snap.txt", "a" * 64, "file")
    s_dir = Snapshot(parse(uris["sub"]), parse(uris["sub"]), tmp_path, "b" * 64, "folder")

    class _StubCat:
        def __init__(self) -> None:
            self.mode = "ok"

        def stat(self, uri: str) -> Entry:
            if self.mode == "stage_nosize":
                return Entry(uri=parse(uri), kind="file", size=None, version="v1")
            if self.mode == "stage_list_err":
                return Entry(uri=parse(uri), kind="folder", size=None, version="v1")
            return Entry(uri=parse(uri), kind="file", size=4, version="v1")

        def pin(self, uri: str) -> Any:
            raise ProvcatError("unpinnable")

        def list(self, uri: str) -> list[Entry]:
            raise ProvcatError("list fail")

        def snapshot(self, uri: str) -> Snapshot:
            if self.mode == "snap_nf":
                raise NotFound("gone")
            if self.mode == "snap_dir":
                return s_dir
            if self.mode == "snap_missing_file":
                return s_big
            if self.mode == "grep_mix":
                if uri == uris["sub"]:
                    return s_dir
                if uri == uris["huge"]:
                    return s_big
                if uri == uris["report"]:
                    return s1_snap
                return s2_snap
            if self.mode == "stage_nosize":
                return s1_snap
            if self.mode == "stage_swap_sym":
                paged_swap.rmdir()
                paged_swap.symlink_to(tmp_path)
                return s1_snap
            return s1_snap

    stub = _StubCat()
    paged_swap = tmp_path / "paged_swap"
    paged_swap.mkdir()
    h_stub = ProvcatReadOnlyMcp(stub, paged_dirs={"es": paged_swap}, max_stage_bytes=2)  # type: ignore[arg-type]
    gw_stub = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_stub})
    ss = gw_stub.register_session("es", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})

    # _snapshot_or_raise NotFound -> 404
    stub.mode = "snap_nf"
    with pytest.raises(McpGatewayError) as exc_nf:
        gw_stub.call_tool(ss, server="provcat-ro", tool_name="provcat.read_range", arguments={"uri": uris["report"]})
    assert exc_nf.value.status_code == 404

    # _do_read_range snap.kind != "file" -> 400
    stub.mode = "snap_dir"
    with pytest.raises(McpGatewayError, match="requires a file URI"):
        gw_stub.call_tool(ss, server="provcat-ro", tool_name="provcat.read_range", arguments={"uri": uris["report"]})

    # _do_read_range OSError from missing snapshot file -> 500
    stub.mode = "snap_missing_file"
    with pytest.raises(McpGatewayError, match="failed to read snapshot file"):
        gw_stub.call_tool(ss, server="provcat-ro", tool_name="provcat.read_range", arguments={"uri": uris["report"]})

    # _do_grep skipping non-file, stat OSError, fixed_string max_matches break, and read OSError
    stub.mode = "grep_mix"
    monkeypatch.setattr(
        h_stub,
        "_collect_grep_files",
        lambda s, u, p: ([uris["sub"], uris["huge"], uris["report"], uris["notes"]], False),
    )
    g_mix = gw_stub.call_tool(
        ss,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["corpus"], "pattern": "hit", "fixed_string": True, "max_matches": 1},
    )
    assert g_mix["match_count"] == 1 and g_mix["truncated"] is True

    monkeypatch.setattr("provrun.provcat_mcp._iter_bounded_grep_lines", lambda p: (_ for _ in ()).throw(OSError("io")))
    g_io = gw_stub.call_tool(
        ss,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["corpus"], "pattern": "hit", "fixed_string": True},
    )
    assert g_io["match_count"] == 0

    # _verify_folder_stage_allowed list ProvcatError -> 502
    stub.mode = "stage_list_err"
    with pytest.raises(McpGatewayError, match="catalog list error during stage check"):
        gw_stub.call_tool(ss, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["sub"]})

    # Post-snapshot max_stage_bytes rejection when stat returned size=None
    stub.mode = "stage_nosize"
    with pytest.raises(McpGatewayError, match="exceeds provcat.stage limit") as exc_post:
        gw_stub.call_tool(ss, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]})
    assert exc_post.value.status_code == 413

    # paged_dir swapped to symlink between _get_paged_dir and _stage_lock -> 500
    h_stub.max_stage_bytes = 1024
    stub.mode = "stage_swap_sym"
    with pytest.raises(McpGatewayError, match="must not be a symlink"):
        gw_stub.call_tool(ss, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]})

    # paged_dir.mkdir OSError (parent is a regular file) -> 500
    blocker = tmp_path / "not_a_dir"
    blocker.write_text("file", encoding="utf-8")
    h_stub.bind_paged_dir("es", blocker / "child")
    stub.mode = "ok"
    with pytest.raises(McpGatewayError, match="failed to prepare paged directory"):
        gw_stub.call_tool(ss, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]})

    # staging_root.mkdir OSError (staging root exists as a file) -> 500
    p_bad_st = tmp_path / "p_bad_st"
    p_bad_st.mkdir()
    (tmp_path / ".p_bad_st.staging").write_text("blocker", encoding="utf-8")
    h_stub.bind_paged_dir("es", p_bad_st)
    with pytest.raises(McpGatewayError, match="failed to prepare paged staging root"):
        gw_stub.call_tool(ss, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]})

    # tree_digest OSError on existing paged artifact -> 500
    existing = p_bad_st / s1_snap.digest
    existing.write_text("hi", encoding="utf-8")
    monkeypatch.setattr("provrun.provcat_mcp.tree_digest", lambda p: (_ for _ in ()).throw(OSError("hash fail")))
    with pytest.raises(McpGatewayError, match="failed to verify existing paged artifact"):
        gw_stub.call_tool(ss, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]})


def test_provcat_ro_round2_stage_skew_and_snapshot_tree_guard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Round 2 MUST-FIX #1: pinned pre-check + post-snapshot tree verification block all folder bypasses."""
    cat, store_root = _make_catalog(tmp_path)
    uris = _seed_corpus(store_root, cat)
    manifest = default_provcat_ro_manifest()

    # Allow corpus/ + report.txt + sub/, deny secret/
    broker, _, ctx = _open_ctx(
        tmp_path,
        cat,
        allow=[
            uris["corpus"],
            uris["report"],
            uris["sub"],
            uris["sub"] + "/",
            "mcp://acme/finance/dev/",
        ],
    )
    paged_dir = tmp_path / "paged_r2"
    h = ProvcatReadOnlyMcp(cat, paged_dirs={"e-r2": paged_dir})
    gw = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h})
    sess = gw.register_session("e-r2", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})

    # 1. Real LocalStore: delete secret/ in working tree AFTER commit so unpinned list omits it,
    #    while the committed snapshot still holds secret/salaries.txt -> must still deny 403!
    secret_dir = store_root / "data" / "acme" / "finance" / "dev" / "corpus" / "secret"
    shutil.rmtree(secret_dir)
    with pytest.raises(McpGatewayError, match="folder descendant") as exc_del:
        gw.call_tool(sess, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["corpus"]})
    assert exc_del.value.status_code == 403
    assert not paged_dir.exists() or list(paged_dir.iterdir()) == []

    # 2. Real LocalStore: replace working-tree folder with a regular file AFTER committing it as a folder
    #    with secret/salaries.txt -> stat("file") vs snapshot("folder") skew must still deny 403!
    corpus_dir = store_root / "data" / "acme" / "finance" / "dev" / "corpus"
    shutil.rmtree(corpus_dir)
    corpus_dir.write_text("decoy file", encoding="utf-8")
    with pytest.raises(McpGatewayError, match="folder descendant") as exc_skew:
        gw.call_tool(sess, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["corpus"]})
    assert exc_skew.value.status_code == 403
    assert not paged_dir.exists() or list(paged_dir.iterdir()) == []

    # 3. Direct post-snapshot guard tests: stat("file") -> snapshot("folder") with unauthorized child,
    #    .provcat metadata dir, excessive depth, and invalid Uri segment
    unauth_tree = tmp_path / "snap_unauth"
    (unauth_tree / "secret").mkdir(parents=True)
    (unauth_tree / "secret" / "salaries.txt").write_text("top secret", encoding="utf-8")
    provcat_tree = tmp_path / "snap_provcat"
    (provcat_tree / ".provcat").mkdir(parents=True)
    (provcat_tree / ".provcat" / "meta.json").write_text("{}", encoding="utf-8")
    deep_tree = tmp_path / "snap_deep"
    (deep_tree / "a" / "b").mkdir(parents=True)
    (deep_tree / "a" / "b" / "leaf.txt").write_text("ok", encoding="utf-8")

    class _SkewCat:
        def __init__(self, tree_path: Path) -> None:
            self.tree_path = tree_path

        def pin(self, uri: str) -> Any:
            raise ProvcatError("unpinnable")

        def stat(self, uri: str) -> Entry:
            return Entry(uri=parse(uri), kind="file", size=10, version="v1")

        def snapshot(self, uri: str) -> Snapshot:
            return Snapshot(parse(uri), parse(uri), self.tree_path, tree_digest(self.tree_path), "folder")

    for tree_path, expected_msg, expected_code in [
        (unauth_tree, "folder descendant", 403),
        (provcat_tree, r"\.provcat", 403),
    ]:
        h_sk = ProvcatReadOnlyMcp(_SkewCat(tree_path), paged_dirs={"e-sk": paged_dir})  # type: ignore[arg-type]
        gw_sk = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_sk})
        s_sk = gw_sk.register_session("e-sk", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})
        with pytest.raises(McpGatewayError, match=expected_msg) as exc_s:
            gw_sk.call_tool(s_sk, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["corpus"]})
        assert exc_s.value.status_code == expected_code
        assert not paged_dir.exists() or list(paged_dir.iterdir()) == []

    # Depth exceeded in _verify_snapshot_tree_allowed -> 413
    broker_all, _, ctx_all = _open_ctx(tmp_path, cat)
    h_dp = ProvcatReadOnlyMcp(_SkewCat(deep_tree), paged_dirs={"e-dp": paged_dir})  # type: ignore[arg-type]
    gw_dp = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_dp})
    s_dp = gw_dp.register_session("e-dp", ctx_all, broker_all, {"mcp://acme/finance/dev/provcat-ro": manifest})
    monkeypatch.setattr("provrun.provcat_mcp._MAX_STAGE_DEPTH", 1)
    with pytest.raises(McpGatewayError, match="folder depth exceeds") as exc_dp:
        gw_dp.call_tool(s_dp, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["corpus"]})
    assert exc_dp.value.status_code == 413
    monkeypatch.setattr("provrun.provcat_mcp._MAX_STAGE_DEPTH", 32)

    # Invalid child URI segment inside snapshot -> 403
    from provcat import Uri, UriError

    def _boom_child(self: Uri, seg: str) -> Uri:
        raise UriError("bad segment")

    monkeypatch.setattr(Uri, "child", _boom_child)
    with pytest.raises(McpGatewayError, match="invalid folder descendant") as exc_inv:
        gw_dp.call_tool(s_dp, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["corpus"]})
    assert exc_inv.value.status_code == 403


def test_provcat_ro_round3_pin_resolver_and_symlink_traversal_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify Round 3 MUST-FIX #1 (resolver-checked stage pinning) and #2 (intermediate local symlink rejection)."""
    # --- MUST-FIX #1: pass_selector=False and fixed-selector entries must stage cleanly ---
    store_root = tmp_path / "r3_store"
    (store_root / "data" / "acme" / "finance" / "dev" / "pub").mkdir(parents=True)
    (store_root / "data" / "acme" / "finance" / "dev" / "pub" / "ok.txt").write_text("public ok\n", encoding="utf-8")
    (store_root / "data" / "acme" / "finance" / "dev" / "secret" / "nested_dir").mkdir(parents=True)
    (store_root / "data" / "acme" / "finance" / "dev" / "secret" / "salaries.txt").write_text(
        "secret salary 999\n", encoding="utf-8"
    )
    (store_root / "data" / "acme" / "finance" / "dev" / "secret" / "nested_dir" / "deep.txt").write_text(
        "deep secret\n", encoding="utf-8"
    )

    # First commit pub/ using a standard pass_selector=True catalog to get a real commit ID
    base_cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root)}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
                "pass_selector": True,
            }
        },
    }
    base_cat = Catalog(base_cfg, cache=NodeBlobCache(tmp_path / "r3_cache_base"))
    pub_commit = base_cat.commit("data://acme/finance/dev/pub", "commit pub")
    assert pub_commit.selector is not None
    cid = pub_commit.selector.value

    # Catalog with pass_selector=False scheme AND a fixed-selector entry override
    cfg_r3 = {
        "stores": {"local": {"driver": "file", "root": str(store_root)}},
        "schemes": {
            "nopass": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
                "pass_selector": False,
            },
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
                "pass_selector": True,
            },
        },
        "entries": {
            "data://acme/finance/dev/fixed": {
                "target": f"local:///data/acme/finance/dev/pub/ok.txt?at=commit:{cid}",
            }
        },
    }
    cat_r3 = Catalog(cfg_r3, cache=NodeBlobCache(tmp_path / "r3_cache"))
    broker_r3, _, ctx_r3 = _open_ctx(
        tmp_path,
        cat_r3,
        allow=[
            "nopass://acme/finance/dev/",
            "data://acme/finance/dev/fixed",
            "data://acme/finance/dev/pub",
            "data://acme/finance/dev/pub/",
            "local:///data/acme/finance/dev/pub/",
            "mcp://acme/finance/dev/",
        ],
    )
    paged_r3 = tmp_path / "paged_r3"
    h_r3 = ProvcatReadOnlyMcp(cat_r3, paged_dirs={"e-r3": paged_r3})
    gw_r3 = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_r3})
    manifest = default_provcat_ro_manifest()
    s_r3 = gw_r3.register_session("e-r3", ctx_r3, broker_r3, {"mcp://acme/finance/dev/provcat-ro": manifest})

    # 1a. pass_selector=False scheme stages cleanly (falls back from candidate when resolve fails/differs)
    st_nopass = gw_r3.call_tool(
        s_r3, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": "nopass://acme/finance/dev/pub/ok.txt"}
    )
    assert st_nopass["agent_path"].startswith("/paged/")
    assert st_nopass["uri"] == "nopass://acme/finance/dev/pub/ok.txt"

    # 1b. Fixed-selector entry stages cleanly without ResolveError
    st_fixed = gw_r3.call_tool(
        s_r3, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": "data://acme/finance/dev/fixed"}
    )
    assert st_fixed["agent_path"].startswith("/paged/")

    # 1c. Physical store URI (local:///) and already-pinned logical URI both stage cleanly
    st_phys = gw_r3.call_tool(
        s_r3,
        server="provcat-ro",
        tool_name="provcat.stage",
        arguments={"uri": "local:///data/acme/finance/dev/pub/ok.txt"},
    )
    assert st_phys["agent_path"] == st_nopass["agent_path"]
    st_already = gw_r3.call_tool(
        s_r3,
        server="provcat-ro",
        tool_name="provcat.stage",
        arguments={"uri": f"data://acme/finance/dev/pub/ok.txt?at=commit:{cid}"},
    )
    assert st_already["agent_path"] == st_nopass["agent_path"]

    # 1d. Resolver returning ResolveError or mismatched physical falls back cleanly in _resolve_stage_pin
    from provcat import ResolveError

    class _FakeRes:
        def __init__(self, mode: str) -> None:
            self.mode = mode

        def resolve(self, u: Any) -> Any:
            if self.mode == "err":
                raise ResolveError("no selector")
            return type("R", (), {"physical": parse("local:///different")})()

    class _FakeCat:
        stores: dict[str, Any] = {"s3": object()}

        def __init__(self, mode: str) -> None:
            self.resolver = _FakeRes(mode)

        def pin(self, u: str) -> Any:
            return parse("s3://bucket/key?at=version:v1")

    h_err = ProvcatReadOnlyMcp(_FakeCat("err"))  # type: ignore[arg-type]
    assert h_err._resolve_stage_pin("data://a/b", parse("data://a/b"))[0] == "data://a/b"
    h_mis = ProvcatReadOnlyMcp(_FakeCat("mis"))  # type: ignore[arg-type]
    assert h_mis._resolve_stage_pin("data://a/b", parse("data://a/b"))[0] == "data://a/b"
    # Non-LocalStore and missing resolver / ResolveError in _check_no_local_symlinks are clean no-ops
    h_err._check_no_local_symlinks(parse("data://a/b"))
    h_mis._check_no_local_symlinks(parse("s3://bucket/key"))
    h_nores = ProvcatReadOnlyMcp(type("C", (), {"stores": {"local": object()}})())  # type: ignore[arg-type]
    h_nores._check_no_local_symlinks(parse("data://a/b"))

    # --- MUST-FIX #2: Symlinked intermediate directories in LocalStore (local:// and file://) ---
    pub_dir = store_root / "data" / "acme" / "finance" / "dev" / "pub"
    (pub_dir / "sub_link").symlink_to(store_root / "data" / "acme" / "finance" / "dev" / "secret")
    uncommitted_pub = store_root / "data" / "acme" / "finance" / "dev" / "uncommitted_pub"
    uncommitted_pub.mkdir()
    (uncommitted_pub / "ok.txt").write_text("hi\n", encoding="utf-8")
    (uncommitted_pub / "sub_link").symlink_to(store_root / "data" / "acme" / "finance" / "dev" / "secret")

    outside_secret = tmp_path / "outside_secret"
    (outside_secret / "nested_dir").mkdir(parents=True)
    (outside_secret / "nested_dir" / "leak.txt").write_text("outside leak\n", encoding="utf-8")
    file_pub = tmp_path / "file_pub"
    file_pub.mkdir()
    (file_pub / "ok.txt").write_text("plain local file\n", encoding="utf-8")
    (file_pub / "escape_link").symlink_to(outside_secret)

    # Fresh catalog with uncommitted working tree containing symlinks
    cat_sym = Catalog(
        {
            "stores": {"local": {"driver": "file", "root": str(store_root)}},
            "schemes": {
                "data": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///data/{org}/{domain}/{env}/{path}",
                }
            },
        },
        cache=NodeBlobCache(tmp_path / "r3_sym_cache"),
    )
    broker_sym, _, ctx_sym = _open_ctx(
        tmp_path,
        cat_sym,
        allow=[
            "data://acme/finance/dev/pub",
            "data://acme/finance/dev/pub/",
            "data://acme/finance/dev/uncommitted_pub",
            "data://acme/finance/dev/uncommitted_pub/",
            f"file://{file_pub}",
            f"file://{file_pub}/",
            "mcp://acme/finance/dev/",
        ],
    )
    paged_sym = tmp_path / "paged_sym"
    h_sym = ProvcatReadOnlyMcp(cat_sym, paged_dirs={"e-sym": paged_sym})
    gw_sym = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_sym})
    s_sym = gw_sym.register_session("e-sym", ctx_sym, broker_sym, {"mcp://acme/finance/dev/provcat-ro": manifest})

    # Plain non-symlink file:// URI (pinned.selector is None) still stages cleanly
    st_plain_file = gw_sym.call_tool(
        s_sym, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": f"file://{file_pub}/ok.txt"}
    )
    assert st_plain_file["agent_path"].startswith("/paged/")

    # list hides sub_link; direct list/stat/read_range/stage on symlinks or uncommitted folder with symlink -> 403
    listed = gw_sym.call_tool(
        s_sym, server="provcat-ro", tool_name="provcat.list", arguments={"uri_prefix": "data://acme/finance/dev/pub"}
    )
    assert all(e["name"] != "sub_link" for e in listed["entries"])

    for tool_name, args in [
        ("provcat.list", {"uri_prefix": "data://acme/finance/dev/pub/sub_link"}),
        ("provcat.stat", {"uri": "data://acme/finance/dev/pub/sub_link/salaries.txt"}),
        ("provcat.read_range", {"uri": "data://acme/finance/dev/pub/sub_link/salaries.txt"}),
        ("provcat.stage", {"uri": "data://acme/finance/dev/pub/sub_link/nested_dir"}),
        ("provcat.stage", {"uri": f"file://{file_pub}/escape_link/nested_dir"}),
        ("provcat.stage", {"uri": "data://acme/finance/dev/uncommitted_pub"}),
        ("provcat.stage", {"uri": f"file://{file_pub}"}),
    ]:
        with pytest.raises(McpGatewayError) as exc_sym:
            gw_sym.call_tool(s_sym, server="provcat-ro", tool_name=tool_name, arguments=args)
        assert exc_sym.value.status_code == 403

    # grep on pub must NOT read secret/salaries.txt through sub_link
    grep_pub = gw_sym.call_tool(
        s_sym,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": "data://acme/finance/dev/pub", "pattern": "salary"},
    )
    assert grep_pub["match_count"] == 0


def test_provcat_ro_minor_hardening_followups(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify all Phase 2D minor hardening follow-ups (caps, grants, EOF, O_NOFOLLOW, CLI filter, refs_in_path)."""
    cat, store_root = _make_catalog(tmp_path)
    uris = _seed_corpus(store_root, cat)
    db_store = SqliteStore(tmp_path / "mh_evidence.db")
    broker, resolver, ctx = _open_ctx(tmp_path, cat, evidence_store=db_store)
    paged_dir = tmp_path / "paged_mh"
    paged_dir.mkdir()
    manifest = default_provcat_ro_manifest()

    # wryonqlp: default max_read_bytes (196_608) stays safely below manifest max_response_bytes (262_144)
    h_def = ProvcatReadOnlyMcp(cat, paged_dirs={"e-mh": paged_dir})
    assert h_def.max_read_bytes == 196_608 < manifest.policy.max_response_bytes

    # skvvprut: max_list_entries and max_grep_folders truncate cleanly
    h_cap = ProvcatReadOnlyMcp(cat, paged_dirs={"e-cap": paged_dir}, max_list_entries=1, max_grep_folders=1)
    gw_cap = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_cap})
    s_cap = gw_cap.register_session("e-cap", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})
    lst = gw_cap.call_tool(
        s_cap, server="provcat-ro", tool_name="provcat.list", arguments={"uri_prefix": uris["corpus"]}
    )
    assert lst["count"] == 1 and lst["truncated"] is True
    grp_fcap = gw_cap.call_tool(
        s_cap,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["corpus"], "pattern": "Revenue"},
    )
    assert grp_fcap["truncated"] is True

    # lypppoww: provcat.grep emits authoritative access_granted for matched child URIs
    gw = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_def})
    sess = gw.register_session("e-mh", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})
    grp = gw.call_tool(
        sess,
        server="provcat-ro",
        tool_name="provcat.grep",
        arguments={"uri_prefix": uris["corpus"], "pattern": "guidance"},
    )
    assert grp["match_count"] == 1
    evts_after_grep = read_events(ctx.folder / "evidence")
    assert any(e.type == "access_granted" and uris["notes"] in (e.refs or []) for e in evts_after_grep)

    # qqxrvwtl + xysqsmum: empty read_range past EOF & max_bytes < 3 on multibyte skip input_staged
    mb_path = store_root / "data" / "acme" / "finance" / "dev" / "corpus" / "mb_only.txt"
    mb_path.write_bytes(b"\xff\xff\n")
    cat.commit("data://acme/finance/dev/corpus", "add mb_only")
    mb_uri = "data://acme/finance/dev/corpus/mb_only.txt"
    before_staged = len([e for e in read_events(ctx.folder / "evidence") if e.type == "input_staged"])
    rr_eof = gw.call_tool(
        sess, server="provcat-ro", tool_name="provcat.read_range", arguments={"uri": mb_uri, "offset_line": 50}
    )
    assert rr_eof["lines_returned"] == 0 and rr_eof["text"] == ""
    rr_tiny = gw.call_tool(
        sess, server="provcat-ro", tool_name="provcat.read_range", arguments={"uri": mb_uri, "max_bytes": 2}
    )
    assert rr_tiny["lines_returned"] == 0 and rr_tiny["bytes_returned"] == 0 and rr_tiny["next_offset_line"] == 2
    after_staged = len([e for e in read_events(ctx.folder / "evidence") if e.type == "input_staged"])
    assert after_staged == before_staged

    # mvtvzmsu: _normalize_uri_arg returns canonical URI and _prefix_matches strips ?at=... from prefix
    assert _prefix_matches("data://acme/a/b?at=commit:123", "data://acme/a?at=commit:999") is True

    # wnwputls: _open_regular_readonly rejects non-regular file (directory) and symlink
    from provrun.provcat_mcp import _open_regular_readonly

    with pytest.raises(OSError, match="not a regular file"):
        _open_regular_readonly(tmp_path)

    # uvvnqkxv: _REGEX_GREP_WORKER skips OSError files and runs with minimal env={}
    snap_missing = Snapshot(
        parse(uris["report"]), parse(uris["report"]), tmp_path / "vanished_worker.txt", "a" * 64, "file"
    )
    snap_ok = cat.snapshot(uris["report"])
    hits, scanned, trunc = h_def._grep_regex_isolated(
        [snap_missing, snap_ok], pattern="Revenue Q1", case_sensitive=True, max_matches=5
    )
    assert len(hits) == 1 and scanned == 1 and trunc is False

    # nkvzxtyt: .provcat segment blocked in _check_scope_policy; os.walk onerror fails closed; kind/path mismatch -> 500
    with pytest.raises(McpGatewayError, match=r"\.provcat") as exc_pc:
        gw.call_tool(
            sess,
            server="provcat-ro",
            tool_name="provcat.stat",
            arguments={"uri": "data://acme/finance/dev/.provcat/commits/abc.json"},
        )
    assert exc_pc.value.status_code == 403

    unreadable = tmp_path / "unreadable_dir"
    unreadable.mkdir()
    unreadable.chmod(0o000)
    try:
        with pytest.raises(McpGatewayError, match="failed to inspect snapshot bytes"):
            _path_total_bytes(unreadable)
        with pytest.raises(McpGatewayError, match="failed to inspect snapshot folder"):
            h_def._verify_snapshot_tree_allowed(sess, unreadable, parse(uris["corpus"]))
    finally:
        unreadable.chmod(0o755)

    # snap.kind mismatch with snap.path.is_dir() -> 500
    class _MismatchCat:
        def pin(self, u: str) -> Any:
            raise ProvcatError("no")

        def stat(self, u: str) -> Entry:
            return Entry(uri=parse(u), kind="file", size=10, version="v1")

        def snapshot(self, u: str) -> Snapshot:
            return Snapshot(parse(u), parse(u), tmp_path, "a" * 64, "file")

    h_mm = ProvcatReadOnlyMcp(_MismatchCat(), paged_dirs={"e-mm": paged_dir})  # type: ignore[arg-type]
    gw_mm = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: h_mm})
    s_mm = gw_mm.register_session("e-mm", ctx, broker, {"mcp://acme/finance/dev/provcat-ro": manifest})
    with pytest.raises(McpGatewayError, match="does not match path type"):
        gw_mm.call_tool(s_mm, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["report"]})

    # ttlnkrvy: post-os.replace os.chmod(dest, 0o555) OSError cleans up dest so no writable dir leaks
    import os as _os

    real_chmod = _os.chmod

    def _fail_post_replace_chmod(p: Any, mode: int, **kw: Any) -> None:
        if mode == 0o555 and Path(p).parent == paged_dir:
            raise OSError("chmod refused")
        real_chmod(p, mode, **kw)

    monkeypatch.setattr("provrun.provcat_mcp.os.chmod", _fail_post_replace_chmod)
    with pytest.raises(McpGatewayError, match="projection failed"):
        gw.call_tool(sess, server="provcat-ro", tool_name="provcat.stage", arguments={"uri": uris["sub"]})
    monkeypatch.setattr("provrun.provcat_mcp.os.chmod", real_chmod)
    assert list(paged_dir.iterdir()) == []

    # vpvszyyq: _resolve_stage_pin handles refs_in_path=True stores (e.g. lakefs://repo/<commit>/...)
    commit_id = "b" * 64
    pinned_phys = parse(f"lakefs://repo/{commit_id}/data/doc.txt")

    class _FakeLakeStore:
        refs_in_path = True

        def commit(self, *a: Any, **kw: Any) -> Any:
            return None

    class _FakeLakeRes:
        def resolve(self, u: Any) -> Any:
            return type("R", (), {"physical": pinned_phys})()

    class _FakeLakeCat:
        stores: dict[str, Any] = {"lakefs": _FakeLakeStore()}
        resolver = _FakeLakeRes()

        def pin(self, u: str) -> Any:
            return pinned_phys

    h_lake = ProvcatReadOnlyMcp(_FakeLakeCat())  # type: ignore[arg-type]
    pin_u, _ = h_lake._resolve_stage_pin("data://acme/doc.txt", parse("data://acme/doc.txt"))
    assert pin_u == f"data://acme/doc.txt?at=commit:{commit_id}"

    # mrnywqzr: provr judge _extract_run_question_and_inputs skips role='paged' even with custom agent_path
    from provrun.cli import _extract_run_question_and_inputs

    snap_up = resolver.snapshot(ctx, broker.request(ctx, uris["report"], "mounted_snapshot"))
    LocalBindStager().stage(ctx, [("report.txt", snap_up)])
    ctx.recorder.emit(
        "input_staged",
        "ProvcatReadOnlyMcp",
        refs=[uris["notes"], str(cat.pin(uris["notes"]))],
        data={"name": "custom_lazy", "sha256": "0" * 64, "role": "paged", "agent_path": "/custom/lazy.md"},
        confidence="observed",
    )
    ctx.finish()
    _, inp_names, _, _ = _extract_run_question_and_inputs(db_store, ctx.run_id)
    assert inp_names == ["report.txt"]


def test_live_bwrap_demand_pages_and_reads_from_paged_mount(tmp_path: Path) -> None:
    """Prove a --unshare-net bwrap worker calls provcat-ro over UDS, stages into /paged/<digest>, and reads it."""
    if not probe_bwrap().ok:
        pytest.skip("bwrap not available on this host")

    cat, store_root = _make_catalog(tmp_path)
    uris = _seed_corpus(store_root, cat)
    db_store = SqliteStore(tmp_path / "evidence.db")
    broker, resolver, ctx = _open_ctx(tmp_path, cat, evidence_store=db_store)

    # Upfront input is just a small manifest/placeholder; corpus stays outside /input
    seed_file = tmp_path / "prompt_seed.txt"
    seed_file.write_text("seed", encoding="utf-8")
    snap_seed = resolver.snapshot(ctx, broker.request(ctx, f"file://{seed_file}", "mounted_snapshot"))
    stager = LocalBindStager()
    run = stager.stage(ctx, [("prompt_seed.txt", snap_seed)], paged=True)
    stager.stage_tools_bin(ctx, run)
    assert run.paged_dir is not None

    handler = ProvcatReadOnlyMcp(cat, paged_dirs={"exec-bwrap-2d": run.paged_dir})
    gw = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: handler})
    session = gw.register_session(
        "exec-bwrap-2d",
        ctx,
        broker,
        {"mcp://acme/finance/dev/provcat-ro": default_provcat_ro_manifest()},
    )
    short_sock_dir = Path(tempfile.mkdtemp(prefix="mc2d-", dir="/tmp"))
    sock_path = short_sock_dir / "b.sock"
    run.broker_socket_path = sock_path
    run.broker_token = session.bearer_token
    run.execution_id = "exec-bwrap-2d"

    code_dir = tmp_path / "worker"
    code_dir.mkdir()
    (code_dir / "worker.py").write_text(
        "import json, subprocess\n"
        "from pathlib import Path\n"
        f"uri = {uris['report']!r}\n"
        "proc = subprocess.run(\n"
        "    ['/tools/bin/mcp-call', 'provcat-ro', 'provcat.stage', '--arg', f'uri={uri}'],\n"
        "    capture_output=True, text=True, check=True,\n"
        ")\n"
        "staged = json.loads(proc.stdout)\n"
        "content = Path(staged['agent_path']).read_text(encoding='utf-8')\n"
        "writable = True\n"
        "try:\n"
        "    Path(staged['agent_path']).write_text('mutate', encoding='utf-8')\n"
        "except OSError:\n"
        "    writable = False\n"
        "payload = {'agent_path': staged['agent_path'], 'writable': writable, 'first_line': content.splitlines()[0]}\n"
        "Path('/output/response.json').write_text(json.dumps(payload), encoding='utf-8')\n"
        "Path('/output/response.txt').write_text('ok', encoding='utf-8')\n",
        encoding="utf-8",
    )

    req = WorkerRequest(run_id=ctx.run_id, execution_id="exec-bwrap-2d", prompt="page report")
    try:
        with BrokerGatewayServer(gw, unix_socket=sock_path):
            res = asyncio.run(
                run_sandboxed_worker(
                    ctx=ctx,
                    run=run,
                    code_dir=code_dir,
                    entrypoint=("python", "/code/worker.py"),
                    request=req,
                    sandbox="bwrap",
                )
            )
    finally:
        shutil.rmtree(short_sock_dir, ignore_errors=True)
    assert res.exit_code == 0, res.stderr
    out = json.loads((run.output_dir / "response.json").read_text(encoding="utf-8"))
    assert out["agent_path"].startswith("/paged/")
    assert out["writable"] is False
    assert out["first_line"] == "Line 1: Revenue Q1 100M"

    # Confirm the staged file is read-only and recorded in reverse lineage
    staged_host = run.paged_dir / Path(out["agent_path"]).name
    assert (staged_host.stat().st_mode & stat.S_IWUSR) == 0
    ctx.finish()
    assert ctx.run_id in db_store.runs_reading(uris["report"])
