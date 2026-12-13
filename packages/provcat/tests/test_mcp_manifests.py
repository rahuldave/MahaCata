"""Tests for unified mcp.yaml manifest validation, CRUD, and discovery in provcat."""

from __future__ import annotations

from pathlib import Path

import pytest

from provcat import (
    MCP_API_VERSION,
    AgentMcpBoundContext,
    AgentMcpHosting,
    AgentMcpSignature,
    AgentMcpTarget,
    Catalog,
    ConfigError,
    McpAuthConfig,
    McpManifest,
    McpPolicyConfig,
    NodeBlobCache,
    list_mcps,
    parse_mcp_manifest,
    read_mcp,
    validate_mcp_uri,
    write_mcp,
)


def _external_yaml() -> str:
    return """
api_version: provcat.mcp/v1
kind: external_mcp
name: github-readonly
description: Read-only GitHub metadata MCP
transport: streamable_http
url: https://mcp-internal.acme.example/github/mcp
auth:
  credential_ref: local-vault:github_ro_token
  header: Authorization
  prefix: "Bearer "
policy:
  read_only: true
  allowed_tools:
    - list_repos
    - list_commits
  allowed_callers:
    - "project://acme/*"
  max_rows: 100
  max_response_bytes: 262144
  rate_limit_rpm: 120
  timeout_seconds: 30
propagate_provenance: false
"""


def _agent_mcp_yaml() -> str:
    return """
api_version: provcat.mcp/v1
kind: agent_mcp
name: fraud-detection
description: Score transactions against pinned fraud policies
transport: streamable_http
hosting:
  mode: broker_gateway
  url: null
target:
  agent: agent://acme/risk/prod/fraud-detector?at=commit:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
  code: null
  profile: profile://acme/risk/prod/fraud-agent?at=commit:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
  experiment: experiment://acme/risk/prod/fraud-service/online
bound_context:
  inputs:
    - data://acme/risk/prod/policies/fraud_rules.md?at=commit:cccccccccccccccccccccccccccccccccccccccc
  skills:
    - skill://acme/risk/prod/fraud-service/anomaly-checks?at=commit:dddddddddddddddddddddddddddddddddddddddd
  mcps:
    - mcp://acme/risk/prod/ledger-readonly
signature:
  tool_name: assess_fraud_risk
  input_schema: data://acme/risk/prod/schemas/fraud_input.json
  output_schema: data://acme/risk/prod/schemas/fraud_output.json
policy:
  read_only: true
  allowed_tools:
    - assess_fraud_risk
  allowed_callers:
    - "app://acme/risk/prod/*"
  max_rows: null
  max_response_bytes: 262144
  rate_limit_rpm: 60
  timeout_seconds: 60
propagate_provenance: true
"""


def test_parse_all_three_mcp_kinds_and_roundtrip() -> None:
    ext = parse_mcp_manifest(_external_yaml())
    assert ext.api_version == MCP_API_VERSION
    assert ext.kind == "external_mcp"
    assert ext.name == "github-readonly"
    assert ext.effective_url == "https://mcp-internal.acme.example/github/mcp"
    assert ext.auth is not None and ext.auth.credential_ref == "local-vault:github_ro_token"
    assert ext.policy.max_rows == 100
    assert parse_mcp_manifest(ext.to_dict()) == ext

    ag = parse_mcp_manifest(_agent_mcp_yaml().encode("utf-8"))
    assert ag.kind == "agent_mcp"
    assert ag.effective_url is None
    assert ag.propagate_provenance is True
    assert ag.signature is not None and ag.signature.tool_name == "assess_fraud_risk"
    assert ag.bound_context is not None and ag.bound_context.mcps == ("mcp://acme/risk/prod/ledger-readonly",)
    assert parse_mcp_manifest(ag.to_dict()) == ag

    ag_internal = McpManifest(
        name="risk-svc",
        kind="agent_mcp",
        hosting=AgentMcpHosting(mode="internal_service", url="https://risk.internal/mcp"),
        target=AgentMcpTarget(code="code+pkg://acme/risk/prod/scorer"),
        bound_context=AgentMcpBoundContext(),
        signature=AgentMcpSignature(tool_name="score"),
    )
    assert ag_internal.effective_url == "https://risk.internal/mcp"

    builtin = parse_mcp_manifest(
        {
            "kind": "builtin_mcp",
            "name": "provcat-ro",
            "builtin": "provcat-ro",
            "description": "Built-in read-only catalog MCP",
        }
    )
    assert builtin.kind == "builtin_mcp"
    assert builtin.builtin == "provcat-ro"
    assert builtin.effective_url is None
    assert parse_mcp_manifest(builtin.to_dict()) == builtin


def test_mcp_manifest_validation_rejects_bad_inputs() -> None:
    # Bad input types & YAML errors
    with pytest.raises(ConfigError, match="YAML"):
        parse_mcp_manifest(":::bad: [yaml")
    with pytest.raises(ConfigError, match="YAML"):
        parse_mcp_manifest(b"\xff\xfe")
    with pytest.raises(ConfigError, match="YAML text, bytes, or a mapping"):
        parse_mcp_manifest(123)  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="mapping"):
        parse_mcp_manifest("- list_not_map")
    with pytest.raises(ConfigError, match="unknown top-level keys"):
        parse_mcp_manifest({"kind": "builtin_mcp", "name": "x", "builtin": "x", "extra_bad": 1})

    # Raw secret keys forbidden in auth
    with pytest.raises(ConfigError, match="forbids raw secret key"):
        parse_mcp_manifest(
            {
                "kind": "external_mcp",
                "name": "gh",
                "url": "https://mcp.example/gh",
                "auth": {"credential_ref": "env:TOK", "token": "ghp_leaked"},
            }
        )
    with pytest.raises(ConfigError, match="auth must be a mapping"):
        parse_mcp_manifest({"kind": "external_mcp", "name": "gh", "url": "https://x/y", "auth": "bad"})
    with pytest.raises(ConfigError, match="credential_ref"):
        McpAuthConfig(credential_ref="bad ref")
    with pytest.raises(ConfigError, match="header"):
        McpAuthConfig(credential_ref="env:X", header="Bad Header:")
    with pytest.raises(ConfigError, match="prefix"):
        McpAuthConfig(credential_ref="env:X", prefix="Bearer \r\n")

    # URL validation
    for bad_url in (
        "",
        "https://host/bad path",
        "https://host:badport/mcp",
        "ftp://host/mcp",
        "https://user:pass@host/mcp",
    ):
        with pytest.raises(ConfigError):
            McpManifest(name="x", kind="external_mcp", url=bad_url)

    # Policy validation
    with pytest.raises(ConfigError, match="policy must be a mapping"):
        parse_mcp_manifest({"kind": "builtin_mcp", "name": "x", "builtin": "x", "policy": "bad"})
    with pytest.raises(ConfigError, match="read_only"):
        McpPolicyConfig(read_only="yes")  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="list of strings"):
        McpPolicyConfig(allowed_tools="not-a-list")  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="printable strings"):
        McpPolicyConfig(allowed_tools=("",))
    with pytest.raises(ConfigError, match="max_rows"):
        McpPolicyConfig(max_rows=0)
    with pytest.raises(ConfigError, match="max_response_bytes"):
        McpPolicyConfig(max_response_bytes=False)  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="rate_limit_rpm"):
        McpPolicyConfig(rate_limit_rpm=0)
    with pytest.raises(ConfigError, match="timeout_seconds"):
        McpPolicyConfig(timeout_seconds=-1)
    with pytest.raises(ConfigError, match="finite number"):
        McpPolicyConfig(timeout_seconds=float("nan"))
    with pytest.raises(ConfigError, match="finite number"):
        McpPolicyConfig(timeout_seconds=float("inf"))
    with pytest.raises(ConfigError, match="3600"):
        McpPolicyConfig(timeout_seconds=1e12)

    # Explicit api_version: null rejected; cross-kind fields and nested URI syntax validated
    with pytest.raises(ConfigError, match="api_version"):
        parse_mcp_manifest({"api_version": None, "kind": "builtin_mcp", "name": "x", "builtin": "x"})
    with pytest.raises(ConfigError, match="external_mcp forbids"):
        McpManifest(name="x", kind="external_mcp", url="https://example.com/mcp", builtin="nope")
    with pytest.raises(ConfigError, match="builtin_mcp forbids"):
        McpManifest(
            name="x",
            kind="builtin_mcp",
            builtin="x",
            auth=McpAuthConfig(credential_ref="env:TOK"),
        )
    with pytest.raises(ConfigError, match="agent_mcp forbids builtin"):
        McpManifest(
            name="x",
            kind="agent_mcp",
            builtin="nope",
            hosting=AgentMcpHosting(),
            target=AgentMcpTarget(agent="agent://acme/risk/prod/a"),
            signature=AgentMcpSignature(tool_name="run"),
        )
    with pytest.raises(ConfigError, match="bound_context.inputs has invalid URI"):
        AgentMcpBoundContext(inputs=("not a uri",))
    with pytest.raises(ConfigError, match="4 segments"):
        AgentMcpBoundContext(mcps=("mcp://acme/too-short",))
    with pytest.raises(ConfigError, match="signature.input_schema has invalid URI"):
        AgentMcpSignature(tool_name="ok", input_schema="not a uri")
    with pytest.raises(ConfigError, match="signature.output_schema has invalid URI"):
        AgentMcpSignature(tool_name="ok", output_schema="not a uri")

    # Nested section typo rejection (fail closed) and raw-secret / header hardening
    with pytest.raises(ConfigError, match="unknown keys"):
        parse_mcp_manifest({"kind": "builtin_mcp", "name": "x", "builtin": "x", "policy": {"allow_tools": ["a"]}})
    with pytest.raises(ConfigError, match="unknown keys"):
        parse_mcp_manifest(
            {
                "kind": "external_mcp",
                "name": "x",
                "url": "https://example.com/mcp",
                "auth": {"credential_ref": "env:TOK", "extra_field": "nope"},
            }
        )
    for bad_secret_key in ("access_token", "client_secret", "db_password", "session_cookie"):
        with pytest.raises(ConfigError, match="forbids raw secret key"):
            parse_mcp_manifest(
                {
                    "kind": "external_mcp",
                    "name": "x",
                    "url": "https://example.com/mcp",
                    "auth": {"credential_ref": "env:TOK", bad_secret_key: "ghp_123"},
                }
            )
    for bad_ref in ("bearer:ghp_123", "raw:sk-123", "unknown-scheme:val"):
        with pytest.raises(ConfigError, match="known secret scheme"):
            McpAuthConfig(credential_ref=bad_ref)
    for bad_hdr in ("Host", "Content-Length", "Transfer-Encoding", "X-Mahacata-Provenance-Sig", "x-mahacata-grant-id"):
        with pytest.raises(ConfigError, match="forbids reserved or provenance header"):
            McpAuthConfig(credential_ref="env:TOK", header=bad_hdr)
    with pytest.raises(ConfigError, match="unknown keys"):
        parse_mcp_manifest(
            {
                "kind": "agent_mcp",
                "name": "x",
                "hosting": {"mode": "broker_gateway", "extra": 1},
                "target": {"agent": "agent://acme/risk/prod/a"},
                "signature": {"tool_name": "run"},
            }
        )
    with pytest.raises(ConfigError, match="unknown keys"):
        parse_mcp_manifest(
            {
                "kind": "agent_mcp",
                "name": "x",
                "hosting": {"mode": "broker_gateway"},
                "target": {"agent": "agent://acme/risk/prod/a", "typo": 1},
                "signature": {"tool_name": "run"},
            }
        )
    with pytest.raises(ConfigError, match="unknown keys"):
        parse_mcp_manifest(
            {
                "kind": "agent_mcp",
                "name": "x",
                "hosting": {"mode": "broker_gateway"},
                "target": {"agent": "agent://acme/risk/prod/a"},
                "bound_context": {"unknown_ctx": []},
                "signature": {"tool_name": "run"},
            }
        )
    with pytest.raises(ConfigError, match="unknown keys"):
        parse_mcp_manifest(
            {
                "kind": "agent_mcp",
                "name": "x",
                "hosting": {"mode": "broker_gateway"},
                "target": {"agent": "agent://acme/risk/prod/a"},
                "signature": {"tool_name": "run", "bad_key": 1},
            }
        )

    # Kind-specific validation
    with pytest.raises(ConfigError, match="api_version"):
        McpManifest(name="x", kind="builtin_mcp", builtin="x", api_version="wrong/v0")
    with pytest.raises(ConfigError, match="kind must be"):
        McpManifest(name="x", kind="unknown")
    with pytest.raises(ConfigError, match="name must match"):
        McpManifest(name="BAD NAME!", kind="builtin_mcp", builtin="x")
    with pytest.raises(ConfigError, match="description"):
        McpManifest(name="x", kind="builtin_mcp", builtin="x", description=123)  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="transport"):
        McpManifest(name="x", kind="builtin_mcp", builtin="x", transport="stdio")
    with pytest.raises(ConfigError, match="propagate_provenance"):
        McpManifest(name="x", kind="builtin_mcp", builtin="x", propagate_provenance="yes")  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="url is required"):
        McpManifest(name="x", kind="external_mcp")
    with pytest.raises(ConfigError, match="builtin handler name is required"):
        McpManifest(name="x", kind="builtin_mcp")
    with pytest.raises(ConfigError, match="url must be null"):
        McpManifest(name="x", kind="builtin_mcp", builtin="x", url="https://x/y")

    # agent_mcp fields
    with pytest.raises(ConfigError, match="hosting is required"):
        McpManifest(name="x", kind="agent_mcp")
    with pytest.raises(ConfigError, match="target is required"):
        McpManifest(name="x", kind="agent_mcp", hosting=AgentMcpHosting())
    with pytest.raises(ConfigError, match="signature is required"):
        McpManifest(
            name="x",
            kind="agent_mcp",
            hosting=AgentMcpHosting(),
            target=AgentMcpTarget(agent="agent://acme/risk/prod/a"),
        )
    with pytest.raises(ConfigError, match="hosting.url, not top-level"):
        McpManifest(
            name="x",
            kind="agent_mcp",
            url="https://x/y",
            hosting=AgentMcpHosting(),
            target=AgentMcpTarget(agent="agent://acme/risk/prod/a"),
            signature=AgentMcpSignature(tool_name="run"),
        )
    with pytest.raises(ConfigError, match="hosting.mode"):
        AgentMcpHosting(mode="bad")
    with pytest.raises(ConfigError, match="hosting.url is required"):
        AgentMcpHosting(mode="internal_service")
    with pytest.raises(ConfigError, match="hosting.url must be null"):
        AgentMcpHosting(mode="broker_gateway", url="https://x/y")
    with pytest.raises(ConfigError, match="at least one of"):
        AgentMcpTarget()
    with pytest.raises(ConfigError, match="invalid URI"):
        AgentMcpTarget(agent="not a uri")
    with pytest.raises(ConfigError, match="non-empty URI"):
        AgentMcpTarget(agent="   ")
    with pytest.raises(ConfigError, match="scheme must be"):
        AgentMcpTarget(agent="data://acme/a/b")
    with pytest.raises(ConfigError, match="tool_name"):
        AgentMcpSignature(tool_name="BAD TOOL")
    with pytest.raises(ConfigError, match="input_schema"):
        AgentMcpSignature(tool_name="ok", input_schema="  ")
    with pytest.raises(ConfigError, match="output_schema"):
        AgentMcpSignature(tool_name="ok", output_schema="  ")
    for field_name in ("hosting", "target", "bound_context", "signature"):
        with pytest.raises(ConfigError, match=f"{field_name} must be a mapping"):
            parse_mcp_manifest({"kind": "builtin_mcp", "name": "x", "builtin": "x", field_name: "bad"})


def test_validate_mcp_uri_and_catalog_crud_and_discovery(tmp_path: Path) -> None:
    folder, file_uri = validate_mcp_uri("mcp://acme/platform/dev/github-readonly")
    assert folder == "mcp://acme/platform/dev/github-readonly"
    assert file_uri == "mcp://acme/platform/dev/github-readonly/mcp.yaml"
    assert validate_mcp_uri("mcp://acme/platform/dev/github-readonly/mcp.yaml?at=commit:abc") == (
        "mcp://acme/platform/dev/github-readonly",
        "mcp://acme/platform/dev/github-readonly/mcp.yaml?at=commit:abc",
    )
    for bad in ("not-a-uri", "data://acme/a/b/c", "mcp://acme/too/short"):
        with pytest.raises(ConfigError):
            validate_mcp_uri(bad)

    # Rooted versioned local store supporting commit + discovery
    store_root = tmp_path / "catalog-root"
    store_root.mkdir()
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root)}},
        "schemes": {
            "mcp": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///mcps/{org}/{domain}/{env}/{name}/{path}",
                "pass_selector": True,
            }
        },
    }
    cat = Catalog(cfg, cache=NodeBlobCache(tmp_path / "node-cache"))
    manifest = parse_mcp_manifest(_external_yaml())

    pinned, sha = write_mcp(cat, "mcp://acme/platform/dev/github-readonly", manifest, message="add github mcp")
    assert pinned.startswith("mcp://acme/platform/dev/github-readonly?at=commit:")
    assert len(sha) == 64

    # Idempotent rewrite with no changes still returns pinned URI
    pinned_again, sha_again = write_mcp(cat, "mcp://acme/platform/dev/github-readonly", manifest.to_dict())
    assert pinned_again == pinned
    assert sha_again == sha

    # Reject selector on write_mcp
    with pytest.raises(ConfigError, match="selectorless"):
        write_mcp(cat, pinned, manifest)

    # Read back with strict=True
    loaded = read_mcp(cat, pinned, strict=True)
    assert loaded.name == "github-readonly"
    assert loaded.uri == "mcp://acme/platform/dev/github-readonly"
    assert loaded.pinned_uri == pinned
    assert loaded.sha256 == sha

    # Missing manifest raises ConfigError
    with pytest.raises(ConfigError, match="cannot read mcp manifest"):
        read_mcp(cat, "mcp://acme/platform/dev/does-not-exist")

    # Add a second builtin manifest and discover both with list_mcps
    write_mcp(
        cat,
        "mcp://acme/platform/dev/provcat-ro",
        {"kind": "builtin_mcp", "name": "provcat-ro", "builtin": "provcat-ro"},
    )
    assert list_mcps(cat) == [
        "mcp://acme/platform/dev/github-readonly",
        "mcp://acme/platform/dev/provcat-ro",
    ]
    assert list_mcps(cat, prefix="mcp://acme/platform/dev/provcat-ro") == ["mcp://acme/platform/dev/provcat-ro"]

    # Unversioned store fallback + strict rejection
    unver_root = tmp_path / "unversioned"
    unver_root.mkdir()
    unver_cat = Catalog(
        {
            "stores": {"local": {"driver": "file", "root": str(unver_root), "versioned": False}},
            "schemes": {
                "mcp": {
                    "parts": ["org", "domain", "env", "name"],
                    "rest": "path",
                    "target": "local:///mcps/{org}/{domain}/{env}/{name}/{path}",
                }
            },
        },
        cache=NodeBlobCache(tmp_path / "node-cache-2"),
    )
    unver_pin, _ = write_mcp(unver_cat, "mcp://acme/platform/dev/github-readonly", manifest)
    assert unver_pin == "mcp://acme/platform/dev/github-readonly/mcp.yaml"
    with pytest.raises(ConfigError, match="strict mode requires a pinned"):
        read_mcp(unver_cat, "mcp://acme/platform/dev/github-readonly", strict=True)

    # _preserve_pin_selector also handles refs_in_path commit SHA (e.g. lakeFS)
    from provcat.mcp import _preserve_pin_selector
    from provcat.uri import parse

    commit_sha = "a" * 64
    assert (
        _preserve_pin_selector("mcp://acme/p/dev/x", parse(f"lakefs://repo/{commit_sha}/mcps/x/mcp.yaml"))
        == f"mcp://acme/p/dev/x?at=commit:{commit_sha}"
    )
    # None allowed_tools normalizes to empty tuple; unexpected StoreError on commit propagates
    assert McpPolicyConfig(allowed_tools=None).allowed_tools == ()  # type: ignore[arg-type]
    from provcat import StoreError

    orig_commit = cat.commit
    cat.commit = lambda *_a, **_kw: (_ for _ in ()).throw(StoreError("unexpected backend outage"))  # type: ignore[method-assign]
    try:
        with pytest.raises(StoreError, match="unexpected backend outage"):
            write_mcp(cat, "mcp://acme/platform/dev/github-readonly", manifest)
    finally:
        cat.commit = orig_commit  # type: ignore[method-assign]

    # write_mcp enforces manifest.name == URI leaf segment
    with pytest.raises(ConfigError, match="must match URI leaf segment"):
        write_mcp(cat, "mcp://acme/platform/dev/different-name", manifest)

    # list_mcps filters out non-4-segment folders containing mcp.yaml
    nested_dir = store_root / "mcps" / "acme" / "platform" / "dev" / "github-readonly" / "extra"
    nested_dir.mkdir(parents=True, exist_ok=True)
    (nested_dir / "mcp.yaml").write_text("kind: builtin_mcp\nname: extra\nbuiltin: extra\n", encoding="utf-8")
    assert all(len(parse(u).segments) == 3 for u in list_mcps(cat))

    # read_mcp rejects a directory named mcp.yaml with ConfigError instead of IsADirectoryError
    dir_as_file = store_root / "mcps" / "acme" / "platform" / "dev" / "dir-bad" / "mcp.yaml"
    dir_as_file.mkdir(parents=True, exist_ok=True)
    (dir_as_file / "inner.txt").write_text("hi", encoding="utf-8")
    with pytest.raises(ConfigError, match="not a regular file"):
        read_mcp(cat, "mcp://acme/platform/dev/dir-bad")

    # list_mcps excludes folders whose mcp.yaml is a directory or cannot be stat'd
    import provcat.mcp as mcp_mod
    from provcat import Snapshot

    assert "mcp://acme/platform/dev/dir-bad" not in list_mcps(cat)
    orig_disc = mcp_mod.discover_manifest_folders
    mcp_mod.discover_manifest_folders = lambda *a, **kw: [
        "mcp://acme/platform/dev/dir-bad",
        "mcp://acme/platform/dev/vanished",
        "mcp://acme/platform/dev/github-readonly",
    ]
    try:
        assert list_mcps(cat) == ["mcp://acme/platform/dev/github-readonly"]
    finally:
        mcp_mod.discover_manifest_folders = orig_disc

    # read_mcp rejects symlink mcp.yaml even when custom catalog.snapshot returns a symlink
    sym_target = tmp_path / "sym_mcp.yaml"
    sym_target.write_text("kind: builtin_mcp\nname: sym\nbuiltin: sym\n", encoding="utf-8")
    sym_link = tmp_path / "mcp_link.yaml"
    sym_link.symlink_to(sym_target)

    orig_snap = cat.snapshot
    cat.snapshot = lambda u: Snapshot(parse(u), parse(u), sym_link, "a" * 64, "file")  # type: ignore[method-assign]
    try:
        with pytest.raises(ConfigError, match="not a regular file"):
            read_mcp(cat, "mcp://acme/platform/dev/sym")
    finally:
        cat.snapshot = orig_snap  # type: ignore[method-assign]
