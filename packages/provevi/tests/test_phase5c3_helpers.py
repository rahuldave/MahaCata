"""Phase 5C-3 unit tests for provevi.profiles chain resolution and provevi.sqlite registry queries."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import (
    APP_STATUSES,
    EvidenceEvent,
    ProfileChainNode,
    ProfileChainResult,
    ProveviError,
    SqliteStore,
    now,
    read_profile,
    read_profile_chain,
    sha256_bytes,
)


def _local_profile_catalog(tmp_path: Path) -> Catalog:
    """Create a rooted local-store catalog for profile:// chain tests."""
    prof_root = tmp_path / "profiles"
    prof_root.mkdir()
    cfg = tmp_path / "provcat.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {"local-prof": {"driver": "file", "root": str(prof_root)}},
                "schemes": {
                    "profile": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local-prof:///{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    return Catalog.open(YamlConfig(cfg), cache_root=tmp_path / "cache")


def test_read_profile_chain_three_hops_warnings_and_hardening(tmp_path: Path) -> None:
    """Verify 3-hop warning accumulation, uppercase YAML rejection, folder-normalized cycles and parent checks."""
    cat = _local_profile_catalog(tmp_path)
    gp = "profile://acme/platform/dev/grandparent"
    parent = "profile://acme/risk/dev/parent"
    child = "profile://acme/risk/dev/child"

    def _put_prof(uri: str, doc: dict) -> None:
        cat.put(f"{uri}/profile.yaml", yaml.safe_dump(doc, sort_keys=False).encode("utf-8"))

    _put_prof(
        gp,
        {
            "metadata": {"name": "grandparent", "lifecycle_status": "base_profile"},
            "inheritance": {"parent": None, "override_policy": "additive"},
            "authority": {"default_level": "L0_RETRIEVE"},
            "sandbox": {"required_by_default": True},
            "evidence": {"bundle_required": True},
        },
    )
    # Hop 1 loosens sandbox.required_by_default
    _put_prof(
        parent,
        {
            "metadata": {"name": "parent", "lifecycle_status": "approved"},
            "inheritance": {"parent": gp, "override_policy": "additive"},
            "sandbox": {"required_by_default": False},
        },
    )
    # Hop 2 loosens authority.default_level
    _put_prof(
        child,
        {
            "metadata": {"name": "child", "lifecycle_status": "draft"},
            "inheritance": {"parent": parent},
            "authority": {"default_level": "L2_RECOMMEND"},
        },
    )

    visited: list[str] = []
    res = read_profile_chain(cat, child, on_visit=visited.append)
    assert isinstance(res, ProfileChainResult)
    assert [n.uri for n in res.chain] == [gp, parent, child]
    assert all(isinstance(n, ProfileChainNode) for n in res.chain)
    as_dict = res.as_dict()
    assert len(as_dict["chain"]) == 3
    assert "raw_yaml" in as_dict
    # Warnings from BOTH hops must be accumulated!
    assert any("sandbox.required_by_default" in w for w in res.resolution.warnings)
    assert any("authority.default_level" in w for w in res.resolution.warnings)
    assert len(visited) == 3

    # read_profile(resolve_parent=False) returns leaf only without parent merge
    leaf_only = read_profile(cat, child, resolve_parent=False)
    assert leaf_only.parent_uri == parent
    assert leaf_only.warnings == ()

    # Uppercase .YAML / .YML rejection
    with pytest.raises(ProveviError, match="must name the profile folder or profile.yaml"):
        read_profile(cat, "profile://acme/risk/dev/child/OTHER.YAML")
    with pytest.raises(ProveviError, match="must name the profile folder or profile.yaml"):
        read_profile(cat, "profile://acme/risk/dev/child/PROFILE.YML")

    # Alternating folder vs profile.yaml cycle fails on the first cycle hop
    cyc_a = "profile://acme/risk/dev/cyc-a"
    cyc_b = "profile://acme/risk/dev/cyc-b"
    _put_prof(cyc_a, {"metadata": {"name": "a"}, "inheritance": {"parent": f"{cyc_b}/profile.yaml"}})
    _put_prof(cyc_b, {"metadata": {"name": "b"}, "inheritance": {"parent": cyc_a}})
    with pytest.raises(ProveviError, match="cycle detected"):
        read_profile_chain(cat, cyc_a)

    # Non-string, non-null inheritance.parent is rejected
    bad_parent_dir = tmp_path / "profiles" / "acme" / "risk" / "dev" / "bad-parent"
    bad_parent_dir.mkdir(parents=True)
    (bad_parent_dir / "profile.yaml").write_text("inheritance:\n  parent: 123\n", encoding="utf-8")
    with pytest.raises(ProveviError, match="inheritance.parent must be null or a profile:// URI string"):
        read_profile(cat, "profile://acme/risk/dev/bad-parent")

    # Cycle check in read_profile(resolve_parent=False) with pre-populated _seen
    with pytest.raises(ProveviError, match="cycle detected"):
        read_profile(cat, child, resolve_parent=False, _seen={child})

    # R2-MF-3: Invalid inheritance.parent filename or missing org/name rejected during validation
    for bad_p in ("profile://acme/risk/dev/base/other.yaml", "profile://acme/profile.yaml"):
        bad_dir = tmp_path / "profiles" / "acme" / "risk" / "dev" / f"bad-{abs(hash(bad_p))}"
        bad_dir.mkdir(parents=True, exist_ok=True)
        (bad_dir / "profile.yaml").write_text(f"inheritance:\n  parent: {bad_p}\n", encoding="utf-8")
        with pytest.raises(ProveviError):
            read_profile(cat, f"profile://acme/risk/dev/{bad_dir.name}")

    # Pin failure fallback keeps file_uri cleanly
    orig_fs = cat.fs

    def _fs_broken_pin(*args, **kwargs):
        fs = orig_fs(*args, **kwargs)
        fs.pin = lambda _u: (_ for _ in ()).throw(RuntimeError("pin unsupported"))  # type: ignore[method-assign]
        return fs

    cat.fs = _fs_broken_pin  # type: ignore[method-assign]
    fallback_chain = read_profile_chain(cat, gp)
    assert fallback_chain.chain[0].pinned_uri.endswith("/profile.yaml")


def test_sqlite_apps_validation_and_registry_queries(tmp_path: Path) -> None:
    """Verify app_uri validation, profile_uri filter, runs_of_profile, runs_of_model and model_usage."""
    db_path = tmp_path / "evidence.db"
    store = SqliteStore(db_path, create=True)
    assert APP_STATUSES == ("draft", "active", "paused", "retired")

    # Reject non-5-segment app_uri, reserved tab name, and invalid status
    with pytest.raises(ProveviError, match="5 segments"):
        store.upsert_app("app://acme/risk/dev/onlyfour", "project://acme/risk/dev/p", name="Bad")
    with pytest.raises(ProveviError, match="reserved tab name"):
        store.upsert_app("app://acme/risk/dev/credit/runs", "project://acme/risk/dev/credit", name="Bad")
    with pytest.raises(ProveviError, match="status must be one of"):
        store.upsert_app(
            "app://acme/risk/dev/credit/portal", "project://acme/risk/dev/credit", name="Bad", status="live"
        )
    with pytest.raises(ProveviError, match="does not match owning project_uri"):
        store.upsert_app(
            "app://acme/risk/dev/other/portal", "project://acme/risk/dev/credit", name="Bad", status="draft"
        )
    # R2-MF-4: Short (2-seg / 3-seg) or 5-seg mismatched project_uri MUST also be rejected
    with pytest.raises(ProveviError, match="does not match owning project_uri"):
        store.upsert_app(
            "app://acme/risk/dev/credit/portal", "project://other-org/unrelated", name="Bad", status="draft"
        )
    with pytest.raises(ProveviError, match="does not match owning project_uri"):
        store.upsert_app(
            "app://acme/risk/dev/credit/portal", "project://acme/risk/dev/credit/extra", name="Bad", status="draft"
        )

    # Valid app with profile_uri filter
    store.upsert_app(
        "app://acme/risk/dev/credit/portal",
        "project://acme/risk/dev/credit",
        name="Portal",
        profile_uri="profile://acme/risk/dev/rev-portal",
        profile_pin="profile://acme/risk/dev/rev-portal?at=commit:c1",
        status="draft",
    )
    assert len(store.apps(profile_uri="profile://acme/risk/dev/rev-portal")) == 1
    assert store.apps(profile_uri="profile://acme/risk/dev/other") == []

    # Seed 3 runs: exact model:// (acme/dev), bare pinned_model_id (acme/dev), and different tenant (beta/prod).
    def _record_run(
        run_id: str,
        org: str,
        env: str,
        model: str,
        *,
        model_uri: str | None = None,
        profile_pin: str | None = None,
        cost: float = 0.01,
    ) -> None:
        folder = tmp_path / "runs" / run_id / "evidence"
        folder.mkdir(parents=True)
        w = store.open_run(run_id, folder)
        data = {
            "org": org,
            "domain": "eval",
            "env": env,
            "mode": "lenient",
            "agent": "a",
            "backend": "litellm",
            "spec": {"name": "a", "backend": "litellm", "model": model, "prompt": "hi"},
        }
        if model_uri:
            data["model_uri"] = model_uri
            data["model_pinned"] = f"{model_uri}?at=commit:m1"
        if profile_pin:
            data["profile_pin"] = profile_pin
        e0 = EvidenceEvent(run_id=run_id, seq=0, time=now(), type="run_created", component="t", actor="u", data=data)
        l0 = e0.line()
        w.append(l0)
        e1 = EvidenceEvent(
            run_id=run_id,
            seq=1,
            time=now(),
            type="model_called",
            component="t",
            actor="u",
            data={"model": model, "cost_usd": cost, "input_tokens": 100, "output_tokens": 50, "cached_tokens": 20},
            prev=sha256_bytes(l0.encode("utf-8")),
        )
        l1 = e1.line()
        w.append(l1)
        e2 = EvidenceEvent(
            run_id=run_id,
            seq=2,
            time=now(),
            type="run_completed",
            component="t",
            actor="u",
            data={},
            prev=sha256_bytes(l1.encode("utf-8")),
        )
        w.append(e2.line())
        w.seal({"complete": True})
        w.close()

    m_uri = "model://acme/eval/dev/openai/gpt-4o-mini"
    _record_run(
        "run-20261201T000001Z-aaaaaaaa",
        "acme",
        "dev",
        "openai/gpt-4o-mini-2024-07-18",
        model_uri=m_uri,
        profile_pin="profile://acme/risk/dev/rev-portal?at=commit:c1",
        cost=0.02,
    )
    _record_run("run-20261201T000002Z-bbbbbbbb", "acme", "dev", "openai/gpt-4o-mini-2024-07-18", cost=0.03)
    _record_run("run-20261201T000003Z-cccccccc", "beta", "prod", "openai/gpt-4o-mini-2024-07-18", cost=0.50)

    assert store.runs_of_profile("profile://acme/risk/dev/rev-portal") == ["run-20261201T000001Z-aaaaaaaa"]
    res = store.runs_of_model(m_uri, pinned_model_id="gpt-4o-mini-2024-07-18", org="acme", env="dev")
    assert res["exact_uri"] == ["run-20261201T000001Z-aaaaaaaa"]
    # Strictly tenant/env scoped: includes bbbbbbbb (acme/dev) and NEVER cccccccc (beta/prod)!
    assert res["pinned_model_id"] == ["run-20261201T000002Z-bbbbbbbb"]

    empty_usage = store.model_usage([])
    assert empty_usage["run_count"] == 0 and empty_usage["cost_usd"] == 0.0
    usage = store.model_usage([*res["exact_uri"], *res["pinned_model_id"]])
    assert usage["run_count"] == 2
    assert usage["call_count"] == 2
    assert usage["cost_usd"] == pytest.approx(0.05)
    assert usage["input_tokens"] == 200
    assert usage["output_tokens"] == 100
    assert usage["cached_tokens"] == 40

    # Defensive handling of malformed JSON / non-dict event rows and non-string model param values
    import sqlite3

    with sqlite3.connect(db_path) as conn:
        for seq_no, ev_type, ev_data in (
            (90, "run_created", "{bad-json"),
            (91, "run_created", "[]"),
            (92, "model_called", "{bad-json"),
            (93, "model_called", "[]"),
        ):
            conn.execute(
                "INSERT INTO provevi_events (run_id, seq, line, time, type, component, actor, data, confidence, prev) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ("run-20261201T000001Z-aaaaaaaa", seq_no, "{}", now(), ev_type, "t", "u", ev_data, "observed", None),
            )
        conn.execute(
            "INSERT OR REPLACE INTO provevi_run_params (run_id, key, value) VALUES (?, ?, ?)",
            ("run-20261201T000003Z-cccccccc", "model", "12345"),
        )
    res_corrupt = store.runs_of_model(m_uri, pinned_model_id="gpt-4o-mini-2024-07-18", org="beta", env="prod")
    assert res_corrupt["pinned_model_id"] == []
    usage_corrupt = store.model_usage(["run-20261201T000001Z-aaaaaaaa"])
    assert usage_corrupt["call_count"] == 3 and usage_corrupt["cost_usd"] == pytest.approx(0.02)
