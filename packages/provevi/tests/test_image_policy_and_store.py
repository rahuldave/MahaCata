"""Unit tests for ProfilePolicy container image rules and SqliteStore.runs_of_image()."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from provcat import Catalog
from provevi import (
    EvidenceEvent,
    ProveviError,
    QueryableEvidenceStore,
    SqliteStore,
    compile_profile_policy,
    read_profile_chain,
    resolve_profile,
    sha256_bytes,
    write_profile,
)


def _make_catalog(tmp_path: Path) -> Catalog:
    root = tmp_path / "cat"
    root.mkdir(parents=True, exist_ok=True)
    cfg = tmp_path / "provcat.yaml"
    cfg.write_text(
        "stores:\n"
        "  local:\n"
        "    driver: file\n"
        f"    root: {root}\n"
        "schemes:\n"
        "  profile:\n"
        "    parts: [org, domain, env]\n"
        "    rest: path\n"
        "    pass_selector: true\n"
        "    target: local:///profiles/{org}/{domain}/{env}/{path}\n",
        encoding="utf-8",
    )
    return Catalog.open(str(cfg))


def test_profile_policy_image_defaults_and_checks() -> None:
    """Omitted image fields keep fail-closed strict defaults and lenient dev defaults."""
    pol = compile_profile_policy({"execution": {}})
    assert pol.allowed_images == ()
    assert pol.allow_external_images is None
    assert pol.allowed_image_sources is None
    assert pol.require_cataloged_images is False
    assert pol.image_auto_register is None
    d = pol.as_dict()
    assert "allowed_images" in d
    assert "image_auto_register" in d

    # Lenient defaults allow external images, local_daemon, raw refs, and auto_register.
    pol.check_image(
        "image://acme/fin/dev/ext/docker.io/library/python/3.13-slim",
        origin="ext",
        source_kind="registry",
        resolved_ref="docker.io/library/python@sha256:" + "a" * 64,
        mode="lenient",
        auto_register=True,
    )
    pol.check_image(
        "image://acme/fin/dev/worker",
        origin="own",
        source_kind="local_daemon",
        resolved_ref="local/worker:dev",
        mode="lenient",
    )
    pol.check_image(None, raw_ref="python:3.13-slim", resolved_ref="python:3.13-slim", mode="lenient")

    # Strict defaults forbid external images, local_daemon, and auto_register.
    with pytest.raises(ProveviError, match="external"):
        pol.check_image(
            "image://acme/fin/prod/ext/docker.io/library/python/3.13-slim",
            origin="ext",
            source_kind="registry",
            resolved_ref="docker.io/library/python@sha256:" + "a" * 64,
            mode="strict",
        )
    with pytest.raises(ProveviError, match="source kind"):
        pol.check_image(
            "image://acme/fin/prod/worker",
            origin="own",
            source_kind="local_daemon",
            mode="strict",
        )
    with pytest.raises(ProveviError, match="auto-registration"):
        pol.check_image(
            "image://acme/fin/prod/worker",
            origin="own",
            source_kind="registry",
            mode="strict",
            auto_register=True,
        )


def test_profile_policy_allowed_images_own_disjoint_from_ext_and_selectors() -> None:
    """Own wildcard patterns never match ext/ URIs; explicit selectors and require_cataloged_images work."""
    pol = compile_profile_policy(
        {
            "execution": {
                "allowed_images": [
                    "image://acme/fin/prod/*",
                    "image://acme/fin/prod/pinned?at=commit:abc1234",
                ],
                "allow_external_images": True,
                "require_cataloged_images": True,
                "allowed_image_registries": ["ghcr.io/acme", "mirror.gcr.io/library"],
            }
        }
    )

    # Own image matches own wildcard and registry boundary.
    pol.check_image(
        "image://acme/fin/prod/worker",
        origin="own",
        source_kind="registry",
        resolved_ref="ghcr.io/acme/worker@sha256:" + "b" * 64,
        mirrors=("mirror.gcr.io/library/worker@sha256:" + "b" * 64,),
        mode="strict",
    )

    # Own wildcard does NOT match ext/ even when allow_external_images is True.
    with pytest.raises(ProveviError, match="allowed images"):
        pol.check_image(
            "image://acme/fin/prod/ext/ghcr.io/acme/worker/v1",
            origin="ext",
            source_kind="registry",
            resolved_ref="ghcr.io/acme/worker@sha256:" + "b" * 64,
            mode="strict",
        )

    # Raw OCI string rejected when require_cataloged_images is True.
    with pytest.raises(ProveviError, match="cataloged"):
        pol.check_image(
            None,
            raw_ref="ghcr.io/acme/worker@sha256:" + "b" * 64,
            resolved_ref="ghcr.io/acme/worker@sha256:" + "b" * 64,
            mode="strict",
        )

    # Prefix boundary check refuses ghcr.io/acme-evil (missing /, :, or @ boundary).
    with pytest.raises(ProveviError, match="allowed registries"):
        pol.check_image(
            "image://acme/fin/prod/worker",
            origin="own",
            source_kind="registry",
            resolved_ref="ghcr.io/acme-evil/worker@sha256:" + "b" * 64,
            mode="strict",
        )
    with pytest.raises(ProveviError, match="allowed registries"):
        pol.check_code_pkg(runtime="single_container", image="ghcr.io/acme-evil/worker@sha256:" + "b" * 64)

    # Mirror outside allowed_image_registries is rejected.
    with pytest.raises(ProveviError, match="mirror"):
        pol.check_image(
            "image://acme/fin/prod/worker",
            origin="own",
            source_kind="registry",
            resolved_ref="ghcr.io/acme/worker@sha256:" + "b" * 64,
            mirrors=("evil.example.com/library/worker@sha256:" + "b" * 64,),
            mode="strict",
        )

    # Selector-qualified pattern checks selector match.
    pol_sel = compile_profile_policy(
        {"execution": {"allowed_images": ["image://acme/fin/prod/pinned?at=commit:abc1234"]}}
    )
    pol_sel.check_image("image://acme/fin/prod/pinned?at=commit:abc1234", origin="own", mode="strict")
    with pytest.raises(ProveviError, match="allowed images"):
        pol_sel.check_image("image://acme/fin/prod/pinned?at=commit:deadbeef", origin="own", mode="strict")
    with pytest.raises(ProveviError, match="allowed images"):
        pol_sel.check_image("image://acme/fin/prod/pinned", origin="own", mode="strict")

    # Explicit ext/ pattern with ** matches nested external repos.
    pol_ext = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "allowed_images": ["image://acme/fin/prod/ext/docker.io/**"],
            }
        }
    )
    pol_ext.check_image(
        "image://acme/fin/prod/ext/docker.io/library/python/3.13-slim",
        origin="ext",
        mode="strict",
    )


def test_profile_policy_invalid_execution_image_fields() -> None:
    """Validation rejects non-bool, non-list, empty, or unknown image_sources values."""
    with pytest.raises(ProveviError, match="allow_external_images"):
        compile_profile_policy({"execution": {"allow_external_images": "yes"}})
    with pytest.raises(ProveviError, match="require_cataloged_images"):
        compile_profile_policy({"execution": {"require_cataloged_images": 1}})
    with pytest.raises(ProveviError, match="image_auto_register"):
        compile_profile_policy({"execution": {"image_auto_register": "no"}})
    with pytest.raises(ProveviError, match="allowed_images"):
        compile_profile_policy({"execution": {"allowed_images": "image://acme/fin/dev/*"}})
    with pytest.raises(ProveviError, match="allowed_image_sources"):
        compile_profile_policy({"execution": {"allowed_image_sources": "registry"}})
    with pytest.raises(ProveviError, match="allowed_image_sources"):
        compile_profile_policy({"execution": {"allowed_image_sources": ["oci_layout"]}})


def test_profile_inheritance_and_strict_loosening_guards(tmp_path: Path) -> None:
    """Strict child profiles cannot loosen omitted or explicit parent image controls."""
    cat = _make_catalog(tmp_path)
    parent = {
        "inheritance": {"override_policy": "strict"},
        # Deliberately omit execution: section to exercise sec not in merged guard.
        "sandbox": {"network_mode": "none"},
    }
    parent_pin, _ = write_profile(cat, "profile://acme/fin/prod/base-strict", parent)

    # Child trying to enable allow_external_images when parent omitted execution: must fail.
    bad_ext = {
        "inheritance": {"parent": parent_pin},
        "execution": {"allow_external_images": True},
    }
    bad_ext_pin, _ = write_profile(cat, "profile://acme/fin/prod/bad-ext", bad_ext)
    with pytest.raises(ProveviError, match="allow_external_images"):
        read_profile_chain(cat, bad_ext_pin)

    # Child trying to enable image_auto_register when parent omitted execution: must fail.
    bad_auto = {
        "inheritance": {"parent": parent_pin},
        "execution": {"image_auto_register": True},
    }
    bad_auto_pin, _ = write_profile(cat, "profile://acme/fin/prod/bad-auto", bad_auto)
    with pytest.raises(ProveviError, match="image_auto_register"):
        read_profile_chain(cat, bad_auto_pin)

    # Child trying to enable local_daemon when parent omitted execution: must fail.
    bad_src = {
        "inheritance": {"parent": parent_pin},
        "execution": {"allowed_image_sources": ["registry", "local_daemon"]},
    }
    bad_src_pin, _ = write_profile(cat, "profile://acme/fin/prod/bad-src", bad_src)
    with pytest.raises(ProveviError, match="allowed_image_sources"):
        read_profile_chain(cat, bad_src_pin)

    # Child tightening controls succeeds under strict override_policy.
    tight = {
        "inheritance": {"parent": parent_pin},
        "execution": {
            "allowed_images": ["image://acme/fin/prod/worker"],
            "require_cataloged_images": True,
            "allowed_image_sources": ["registry"],
        },
    }
    tight_pin, _ = write_profile(cat, "profile://acme/fin/prod/tight", tight)
    resolved = read_profile_chain(cat, tight_pin)
    pol = compile_profile_policy(resolved, profile_pin=tight_pin)
    assert pol.require_cataloged_images is True
    assert pol.allowed_images == ("image://acme/fin/prod/worker",)

    # Direct resolve_profile checks on explicit strict parent values.
    parent_strict_exec = {
        "inheritance": {"override_policy": "strict"},
        "execution": {
            "require_cataloged_images": True,
            "allowed_images": ["image://acme/fin/prod/worker"],
        },
    }
    with pytest.raises(ProveviError, match="require_cataloged_images"):
        resolve_profile({"execution": {"require_cataloged_images": False}}, parent_strict_exec)
    with pytest.raises(ProveviError, match="allowed_images"):
        resolve_profile({"execution": {"allowed_images": ["image://acme/fin/prod/other"]}}, parent_strict_exec)
    with pytest.raises(ProveviError, match="allowed_images"):
        resolve_profile({"execution": {"allowed_images": []}}, parent_strict_exec)


def _record_run(
    store: SqliteStore,
    folder: Path,
    run_id: str,
    org: str,
    domain: str,
    env: str,
    actor: str,
    created_data: dict[str, Any],
    sandbox_data: dict[str, Any] | None = None,
) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    writer = store.open_run(run_id, folder)
    ev1 = EvidenceEvent(
        run_id=run_id,
        seq=0,
        time="2026-01-01T00:00:01.000000Z",
        type="run_created",
        component="RunContext",
        actor=actor,
        refs=(f"run://{org}/{domain}/{env}/{run_id}",),
        data={"org": org, "domain": domain, "env": env, **created_data},
        prev=None,
    )
    line1 = ev1.line()
    writer.append(line1)
    prev_hash = sha256_bytes(line1.encode("utf-8"))
    seq = 1
    if sandbox_data is not None:
        ev2 = EvidenceEvent(
            run_id=run_id,
            seq=seq,
            time="2026-01-01T00:00:02.000000Z",
            type="sandbox_started",
            component="WorkflowBackend",
            actor=actor,
            refs=(f"run://{org}/{domain}/{env}/{run_id}",),
            data=sandbox_data,
            prev=prev_hash,
        )
        line2 = ev2.line()
        writer.append(line2)
        prev_hash = sha256_bytes(line2.encode("utf-8"))
        seq += 1
    ev_end = EvidenceEvent(
        run_id=run_id,
        seq=seq,
        time="2026-01-01T00:00:03.000000Z",
        type="run_completed",
        component="RunContext",
        actor=actor,
        refs=(f"run://{org}/{domain}/{env}/{run_id}",),
        data={"status": "completed"},
        prev=prev_hash,
    )
    line_end = ev_end.line()
    writer.append(line_end)
    writer.seal({"run_id": run_id, "status": "completed", "complete": True})


def test_sqlite_store_runs_of_image_and_tenant_scoping(tmp_path: Path) -> None:
    """SqliteStore.runs_of_image queries run_created and sandbox_started with org/env digest isolation."""
    db_path = tmp_path / "evidence.db"
    store = SqliteStore(db_path)
    shared_digest = "sha256:" + "c" * 64

    # Run 1: acme/fin/dev with cataloged image:// + sandbox_started digest
    _record_run(
        store,
        tmp_path / "r1",
        "run-20260101T000001Z-00000001",
        "acme",
        "fin",
        "dev",
        "alice@acme",
        {
            "agent": "worker",
            "backend": "workflow",
            "spec": {"name": "worker"},
            "image_uri": "image://acme/fin/dev/worker?at=commit:1111111",
            "image_digest": shared_digest,
        },
        {"image_digest": shared_digest, "image_id": "sha256:" + "1" * 64},
    )

    # Run 2: otherorg/fin/dev sharing the exact same base digest (for example python:3.13-slim)
    _record_run(
        store,
        tmp_path / "r2",
        "run-20260101T000002Z-00000002",
        "otherorg",
        "fin",
        "dev",
        "bob@otherorg",
        {
            "agent": "worker",
            "backend": "workflow",
            "spec": {"name": "worker"},
            "image_uri": "image://otherorg/fin/dev/ext/docker.io/library/python/3.13-slim?at=commit:2222222",
            "image_digest": shared_digest,
        },
    )

    # Run 3: acme/fin/prod sharing the same digest in a different env, recorded only on sandbox_started
    _record_run(
        store,
        tmp_path / "r3",
        "run-20260101T000003Z-00000003",
        "acme",
        "fin",
        "prod",
        "alice@acme",
        {"agent": "worker", "backend": "workflow", "spec": {"name": "worker"}},
        {"image_digest": shared_digest},
    )

    # Match by selectorless logical image_uri
    res_uri = store.runs_of_image("image://acme/fin/dev/worker")
    assert res_uri == {"exact_uri": ["run-20260101T000001Z-00000001"], "image_digest": []}

    # Match by exact pinned image_uri
    res_pin = store.runs_of_image("image://acme/fin/dev/worker?at=commit:1111111")
    assert res_pin == {"exact_uri": ["run-20260101T000001Z-00000001"], "image_digest": []}

    # Digest fallback WITHOUT org/env must NOT leak otherorg or prod runs!
    res_no_scope = store.runs_of_image("image://acme/fin/dev/unmatched", image_digest=shared_digest)
    assert res_no_scope == {"exact_uri": [], "image_digest": []}

    # Digest fallback WITH org + env returns only matching tenant + env
    res_dev = store.runs_of_image("image://acme/fin/dev/unmatched", image_digest=shared_digest, org="acme", env="dev")
    assert res_dev == {"exact_uri": [], "image_digest": ["run-20260101T000001Z-00000001"]}

    res_prod = store.runs_of_image(
        "image://acme/fin/prod/unmatched", image_digest=shared_digest, org="acme", env="prod"
    )
    assert res_prod == {"exact_uri": [], "image_digest": ["run-20260101T000003Z-00000003"]}

    # QueryableEvidenceStore concrete default returns empty dict without requiring override
    assert QueryableEvidenceStore.runs_of_image(object(), "image://acme/fin/dev/worker") == {
        "exact_uri": [],
        "image_digest": [],
    }


def test_profile_policy_r1_security_regressions() -> None:
    """Regressions for R1 findings #1, #2, #3, #11: raw bypass, %65xt bypass, port-suffix, Docker Hub short ref."""
    # #1: allowed_images rejects raw OCI refs even when require_cataloged_images is False
    pol_allow = compile_profile_policy({"execution": {"allowed_images": ["image://acme/fin/prod/worker"]}})
    with pytest.raises(ProveviError, match="allowed_images"):
        pol_allow.check_image(None, raw_ref="evil.example.com/backdoor@sha256:" + "a" * 64, mode="strict")
    with pytest.raises(ProveviError, match="expected an image:// URI"):
        pol_allow.check_image("docker://not-image", mode="strict")

    # #2: percent-encoded %65xt is classified as external and rejected by allow_external_images=false and own *
    pol_own = compile_profile_policy(
        {"execution": {"allowed_images": ["image://acme/fin/prod/*"], "allow_external_images": False}}
    )
    with pytest.raises(ProveviError, match="external"):
        pol_own.check_image("image://acme/fin/prod/%65xt/docker.io/library/python/3.13-slim", mode="strict")
    pol_own_ext_ok = compile_profile_policy(
        {"execution": {"allowed_images": ["image://acme/fin/prod/*"], "allow_external_images": True}}
    )
    with pytest.raises(ProveviError, match="allowed images"):
        pol_own_ext_ok.check_image("image://acme/fin/prod/%65xt/docker.io/library/python/3.13-slim", mode="strict")

    # #3: port-suffix bypass (ghcr.io:8080/evil/img must NOT match allowed_image_registries=['ghcr.io'])
    pol_reg = compile_profile_policy({"execution": {"allowed_image_registries": ["ghcr.io", "docker.io/library"]}})
    with pytest.raises(ProveviError, match="allowed registries"):
        pol_reg.check_image(None, raw_ref="ghcr.io:8080/evil/img@sha256:" + "a" * 64, mode="lenient")
    with pytest.raises(ProveviError, match="allowed registries"):
        pol_reg.check_code_pkg(runtime="single_container", image="ghcr.io:8080/evil/img@sha256:" + "a" * 64)

    # Tag boundary still matches when there is no '/' after ':'
    pol_exact = compile_profile_policy({"execution": {"allowed_image_registries": ["ghcr.io/acme/worker"]}})
    pol_exact.check_image(None, raw_ref="ghcr.io/acme/worker:v1", resolved_ref="ghcr.io/acme/worker:v1", mode="lenient")

    # #11: real Docker Engine stripped Hub RepoDigest (python@sha256:...) matches docker.io/library
    pol_reg.check_image(
        None,
        raw_ref="python@sha256:" + "a" * 64,
        resolved_ref="python@sha256:" + "a" * 64,
        mode="lenient",
    )
    # Also test user-namespaced Hub ref and index.docker.io alias
    pol_hub_user = compile_profile_policy({"execution": {"allowed_image_registries": ["docker.io/myorg"]}})
    pol_hub_user.check_image(
        None,
        raw_ref="myorg/app@sha256:" + "a" * 64,
        resolved_ref="myorg/app@sha256:" + "a" * 64,
        mode="lenient",
    )
    pol_reg.check_image(
        None,
        raw_ref="index.docker.io/python@sha256:" + "a" * 64,
        resolved_ref="index.docker.io/python@sha256:" + "a" * 64,
        mode="lenient",
    )

    # R2 #4: require_cataloged_images blocks raw_ref even when image_uri is also supplied (auto_register),
    # and allowed_image_registries fails closed when source_kind='registry' has empty resolved_ref & raw_ref.
    pol_cat_only = compile_profile_policy(
        {"execution": {"require_cataloged_images": True, "allowed_image_registries": ["ghcr.io/acme"]}}
    )
    with pytest.raises(ProveviError, match="cataloged"):
        pol_cat_only.check_image(
            "image://acme/fin/dev/ext/docker.io/library/python/3.13-slim",
            raw_ref="python:3.13-slim",
            origin="ext",
            source_kind="registry",
            resolved_ref="ghcr.io/acme/python:3.13",
            mode="lenient",
            auto_register=True,
        )
    with pytest.raises(ProveviError, match="requires a resolved registry image reference"):
        pol_cat_only.check_image(
            "image://acme/fin/prod/worker",
            origin="own",
            source_kind="registry",
            resolved_ref=None,
            mode="strict",
        )


def test_profile_and_sqlite_edge_coverage(tmp_path: Path) -> None:
    """Cover remaining inheritance loosening, URI normalization, and sqlite digest fallback branches."""
    import sqlite3

    from provevi.profiles import (
        _image_uri_matches_pattern,
        _registry_prefix_matches,
        _split_image_uri_and_selector,
    )

    # 1. profiles.py lines 225, 228, 327, 442-447: strict parent omitting image opt-ins vs child enabling/widening
    strict_parent_omitted = {
        "inheritance": {"override_policy": "strict"},
        "execution": {"allowed_runtimes": ["single_container"]},
    }
    with pytest.raises(ProveviError, match="forbids enabling execution.allow_external_images"):
        resolve_profile({"execution": {"allow_external_images": True}}, parent_doc=strict_parent_omitted)
    with pytest.raises(ProveviError, match="forbids enabling execution.image_auto_register"):
        resolve_profile({"execution": {"image_auto_register": True}}, parent_doc=strict_parent_omitted)
    with pytest.raises(ProveviError, match="forbids widening execution.allowed_image_sources"):
        resolve_profile(
            {"execution": {"allowed_image_sources": ["registry", "local_daemon"]}},
            parent_doc=strict_parent_omitted,
        )

    # Non-strict parent (replace_allowed) emits loosening warnings on omitted opt-in bools & allowed_image_sources
    advisory_parent_omitted = {
        "inheritance": {"override_policy": "replace_allowed"},
        "execution": {"allowed_runtimes": ["single_container"]},
    }
    res_warn = resolve_profile(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": True,
                "allowed_image_sources": ["registry", "local_daemon"],
            }
        },
        parent_doc=advisory_parent_omitted,
    )
    assert any("allow_external_images" in w for w in res_warn.warnings)
    assert any("allowed_image_sources" in w for w in res_warn.warnings)

    # Non-strict parent with explicit allow_external_images: False hits line 225 (continue; handled by bool_rules)
    advisory_parent_explicit = {
        "inheritance": {"override_policy": "replace_allowed"},
        "execution": {"allow_external_images": False, "image_auto_register": False},
    }
    res_exp = resolve_profile(
        {"execution": {"allow_external_images": True}},
        parent_doc=advisory_parent_explicit,
    )
    assert any("allow_external_images" in w for w in res_exp.warnings)

    # 2. profiles.py lines 600, 603, 624, 626-627, 644, 650, 863, 873, 924
    assert not _registry_prefix_matches("", "ghcr.io")
    assert not _registry_prefix_matches("ghcr.io/a/b", "")
    assert _registry_prefix_matches("ghcr.io/a/b", "ghcr.io/a/b")
    assert _split_image_uri_and_selector("image://acme/fin/prod/worker/image.yaml?at=commit:1") == (
        "image://acme/fin/prod/worker",
        "commit:1",
    )
    assert _split_image_uri_and_selector("acme/fin/prod/worker/image.yaml") == ("acme/fin/prod/worker", None)
    assert not _image_uri_matches_pattern("docker://acme/fin/prod/w", "image://acme/fin/prod/w")
    assert not _image_uri_matches_pattern("image://acme/fin/prod/other", "image://acme/fin/prod/worker")

    pol_explicit = compile_profile_policy(
        {
            "execution": {
                "allowed_image_sources": ["registry", "local_daemon"],
                "image_auto_register": True,
                "allow_external_images": False,
            }
        }
    )
    assert pol_explicit.effective_allowed_image_sources(mode="lenient") == ("registry", "local_daemon")
    assert pol_explicit.effective_image_auto_register(mode="lenient") is True
    with pytest.raises(ProveviError, match="external image"):
        pol_explicit.check_image(
            None,
            raw_ref="docker.io/library/python:3.13",
            origin="ext",
            source_kind="registry",
            resolved_ref="docker.io/library/python:3.13",
            mode="lenient",
        )

    # 3. sqlite.py lines 975, 988-989, 991, 1008
    db_path = tmp_path / "edge_ev.db"
    store = SqliteStore(db_path)
    dig = "sha256:" + "e" * 64
    _record_run(
        store,
        tmp_path / "r_res",
        "run-20260101T000010Z-00000010",
        "acme",
        "fin",
        "prod",
        "alice@acme",
        {
            "agent": "w",
            "backend": "workflow",
            "spec": {"name": "w"},
            "image_uri": "image://acme/fin/prod/worker",
        },
        {"image_resolved_ref": f"ghcr.io/acme/worker@{dig}"},
    )
    # Match with /image.yaml suffix stripped (line 975)
    assert store.runs_of_image("image://acme/fin/prod/worker/image.yaml") == {
        "exact_uri": ["run-20260101T000010Z-00000010"],
        "image_digest": [],
    }
    # Match via image_resolved_ref @digest fallback (line 1008)
    assert store.runs_of_image("image://acme/fin/prod/other", image_digest=dig, org="acme", env="prod") == {
        "exact_uri": [],
        "image_digest": ["run-20260101T000010Z-00000010"],
    }
    # Corrupted/non-dict JSON data in provevi_events is skipped safely (lines 988-989, 991)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO provevi_events (run_id, seq, time, type, component, actor, confidence, data, line) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "run-20260101T000010Z-00000010",
                98,
                "2026-01-01T00:00:04Z",
                "sandbox_started",
                "T",
                "a",
                "observed",
                "not-json",
                "{}",
            ),
        )
        conn.execute(
            "INSERT INTO provevi_events (run_id, seq, time, type, component, actor, confidence, data, line) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "run-20260101T000010Z-00000010",
                99,
                "2026-01-01T00:00:05Z",
                "sandbox_started",
                "T",
                "a",
                "observed",
                "[]",
                "{}",
            ),
        )
        conn.commit()
    finally:
        conn.close()
    assert store.runs_of_image("image://acme/fin/prod/worker") == {
        "exact_uri": ["run-20260101T000010Z-00000010"],
        "image_digest": [],
    }


def test_pr2_minor_followups_provevi_profiles_and_runs_of_image(tmp_path: Path) -> None:
    """Verify Hub prefix canonicalization, segment-aware globbing, origin conflict, and runs_of_image org/env."""
    from provevi.profiles import _canonical_registry_prefix, _image_uri_matches_pattern, _registry_prefix_matches

    # 1. Hub alias canonicalization on prefix
    assert _canonical_registry_prefix("") == ""
    assert _canonical_registry_prefix("index.docker.io") == "docker.io"
    assert _canonical_registry_prefix("registry-1.docker.io/library") == "docker.io/library"
    assert _canonical_registry_prefix("ghcr.io/acme") == "ghcr.io/acme"
    assert _registry_prefix_matches("docker.io/library/python:3.13", "index.docker.io")
    assert _registry_prefix_matches("python:3.13", "registry-1.docker.io/library")

    # 2. Segment-aware * vs ** globbing on image:// allowlists
    assert _image_uri_matches_pattern("image://acme/fin/prod/worker", "image://acme/fin/prod/*")
    assert not _image_uri_matches_pattern("image://acme/fin/prod/sub/worker", "image://acme/fin/prod/*")
    assert _image_uri_matches_pattern(
        "image://acme/fin/prod/ext/docker.io/library/python/3.13",
        "image://acme/fin/prod/ext/docker.io/**",
    )
    assert not _image_uri_matches_pattern(
        "image://acme/fin/prod/ext/ghcr.io/a/b/v1",
        "image://acme/fin/prod/ext/docker.io/**",
    )
    assert not _image_uri_matches_pattern(
        "image://acme/fin/prod/ext/docker.io/a/b",
        "image://acme/fin/prod/ext/docker.io/**/v1",
    )

    # 3. Contradictory explicit origin='own' on ext/ URI rejected
    pol = compile_profile_policy({"execution": {"allow_external_images": True}})
    with pytest.raises(ProveviError, match="conflicts with URI origin"):
        pol.check_image(
            "image://acme/fin/dev/ext/docker.io/library/python/3.13",
            origin="own",
            mode="lenient",
        )

    # 4. SqliteStore.runs_of_image applies org/env filters to exact_uri matches
    from provevi import EvidenceEvent, sha256_bytes

    store = SqliteStore(tmp_path / "ev.db")
    rdir = tmp_path / "r20"
    rdir.mkdir()
    rid = "run-20260101T000020Z-00000020"
    rw = store.open_run(rid, rdir)
    l0 = EvidenceEvent(
        run_id=rid,
        seq=0,
        time="2026-01-01T00:00:00Z",
        type="run_created",
        component="RunContext",
        actor="alice",
        data={
            "org": "acme",
            "domain": "fin",
            "env": "prod",
            "mode": "strict",
            "agent": "w",
            "agent_spec": {"name": "w", "backend": "workflow", "model": "m", "prompt": "p"},
            "image_uri": "image://acme/fin/prod/worker",
        },
    ).line()
    rw.append(l0)
    rw.append(
        EvidenceEvent(
            run_id=rid,
            seq=1,
            time="2026-01-01T00:00:01Z",
            type="run_completed",
            component="RunContext",
            actor="alice",
            data={"status": "completed"},
            prev=sha256_bytes(l0.encode()),
        ).line()
    )
    rw.seal({"run_id": rid, "status": "completed", "complete": True})
    assert store.runs_of_image("image://acme/fin/prod/worker", org="acme", env="prod")["exact_uri"] == [rid]
    assert store.runs_of_image("image://acme/fin/prod/worker", org="globex", env="prod")["exact_uri"] == []
    assert store.runs_of_image("image://acme/fin/prod/worker", org="acme", env="dev")["exact_uri"] == []
