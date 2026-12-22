"""Focused regression tests for PR 3: image catalog, policy, and resolver hardening."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from provcat import (
    Catalog,
    ConfigError,
    Hooks,
    ImageNotFoundError,
    read_image,
    write_image,
)
from provcat.images import ImageAdmission, ImageAttestation, ImageManifest, ImageSource
from provevi import SqliteStore
from provevi.profiles import ProfilePolicy, _image_uri_matches_pattern, _segment_glob_matches
from provrun.access import Broker, Grant, ResourceBroker, _preflight_auto_register, _ProfileBoundBroker
from provrun.errors import ProvrunError, RunSettingError
from provrun.evidence import EvidenceRecorder
from provrun.image_resolver import (
    ImageResolver,
    ResolvedImageContext,
    _check_raw_oci_http_policy,
    _check_registry_and_mirrors_http_policy,
    _verify_resolved_image_matches_runtime,
    image_registry_gate,
)
from provrun.models import ModelResolver
from provrun.secrets import LocalEnvSecretsManager, SecretLease
from provrun.spec import AgentSpec
from provrun.sweep import _find_existing_cell_run

DIG_A = "sha256:" + "a" * 64
DIG_B = "sha256:" + "b" * 64
DIG_C = "sha256:" + "c" * 64


def _make_image_catalog(
    tmp_path: Path, *, hooks: Hooks | None = None, extra_cfg: dict[str, Any] | None = None
) -> Catalog:
    """Build a versioned local Catalog with image:// and model:// schemes."""
    store_root = tmp_path / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cfg: dict[str, Any] = {
        "stores": {"ver": {"driver": "file", "root": str(store_root)}},
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "pass_selector": True,
                "target": "ver:///images/{org}/{domain}/{env}/{path}",
            },
            "model": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "pass_selector": True,
                "target": "ver:///models/{org}/{domain}/{env}/{path}",
            },
        },
    }
    if extra_cfg:
        cfg.update(extra_cfg)
    return Catalog(cfg, cache_root=tmp_path / "cache", hooks=hooks)


def test_provcat_images_clears_stale_admission_in_admit_hook_and_guards_truncated_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """write_image strips stale admission before admit hooks; truncated deleted history raises ConfigError."""
    seen_manifests: list[dict[str, Any]] = []

    def _capture_admit(ctx: Any, req: Any, next_fn: Any) -> Any:
        if req.spot == "admit" and req.args.get("kind") == "image":
            seen_manifests.append(dict(req.args.get("manifest") or {}))
        return next_fn(req)

    hooks = Hooks({"admit": [_capture_admit]})
    cat = _make_image_catalog(tmp_path, hooks=hooks)
    uri = "image://acme/fin/dev/worker"
    manifest = ImageManifest(
        uri=uri,
        name="worker",
        kind="worker",
        origin="own",
        source=ImageSource(kind="registry", ref=f"ghcr.io/acme/worker@{DIG_A}"),
        digest=DIG_A,
        image_id=DIG_B,
        user="1000:1000",
        attestation=ImageAttestation(kind="mounted_source"),
        admission=ImageAdmission(admitted_at="2020-01-01T00:00:00Z", checks=()),
    )
    write_image(cat, uri, manifest, message="seed with stale admission")
    assert len(seen_manifests) == 1
    assert "admission" not in seen_manifests[0]

    # Truncated history with no existing manifest (len(commits) == _SHA256_LOG_SCAN_LIMIT) raises ConfigError
    from provcat import images as img_mod

    monkeypatch.setattr(img_mod, "_SHA256_LOG_SCAN_LIMIT", 1)
    monkeypatch.setattr(cat, "log", lambda _u, limit=64: [SimpleNamespace(id="deadbeef" * 8)])
    monkeypatch.setattr(
        img_mod,
        "_snapshot_and_parse_image",
        lambda *_a, **_kw: (_ for _ in ()).throw(ImageNotFoundError("deleted")),
    )
    with pytest.raises(ConfigError, match="no committed image.yaml"):
        read_image(cat, f"{uri}?at={DIG_C}", mode="lenient")

    # Non-truncated empty log still raises ImageNotFoundError
    monkeypatch.setattr(img_mod, "_SHA256_LOG_SCAN_LIMIT", 64)
    with pytest.raises(ImageNotFoundError):
        read_image(cat, f"{uri}?at={DIG_C}", mode="lenient")


def test_profiles_ext_wildcard_origin_and_memoized_segment_glob() -> None:
    """image://acme/**/ext/** matches ext images while image://acme/** stays disjoint; repeated ** runs fast."""
    ext_uri = "image://acme/platform/prod/ext/docker.io/library/python/3.13"
    own_uri = "image://acme/platform/prod/my-worker"
    assert _image_uri_matches_pattern(ext_uri, "image://acme/**/ext/**") is True
    assert _image_uri_matches_pattern(own_uri, "image://acme/**/ext/**") is False
    assert _image_uri_matches_pattern(ext_uri, "image://acme/**") is False
    assert _image_uri_matches_pattern(own_uri, "image://acme/**") is True

    # Memoization avoids exponential blowup on repeated ** segments
    hard_cand = "/".join(["a"] * 25 + ["z"])
    hard_pat = "/".join(["**"] * 12 + ["b"])
    assert _segment_glob_matches(hard_cand, hard_pat) is False


def test_secrets_lease_state_order_and_models_workflow_only_code_pkg(tmp_path: Path) -> None:
    """SecretsManager initializes maps before lock; ModelResolver restricts code+pkg:// pass-through to workflow."""
    sm = LocalEnvSecretsManager()
    lock, revoked, temp_paths = sm._lease_state()
    assert lock is sm._revocation_lock
    assert revoked == set() and temp_paths == {}

    cat = _make_image_catalog(tmp_path)
    mres = ModelResolver()
    # Workflow backend (or omitted backend) allows code+pkg:// pass-through in strict mode
    assert (
        mres.resolve_model(cat, "code+pkg://acme/fin/prod/app", env="prod", mode="strict", backend="workflow") is None
    )
    assert mres.resolve_model(cat, "code+pkg://acme/fin/prod/app", env="prod", mode="strict") is None
    # Non-workflow backend rejects code+pkg:// in strict mode when model scheme exists
    with pytest.raises(RunSettingError, match="strict mode requires a registered pinned model://"):
        mres.resolve_model(cat, "code+pkg://acme/fin/prod/app", env="prod", mode="strict", backend="litellm")


def test_image_resolver_mode_validation_oci_ref_check_unpinned_id_and_sequence_policies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Validate mode strings, raw OCI ref on image_manifest=None, unpinned image_id match, and Sequence policies."""
    cat = _make_image_catalog(tmp_path)
    with pytest.raises(RunSettingError, match="invalid evidence mode"):
        _check_registry_and_mirrors_http_policy(cat, "ghcr.io", (), mode="strcit")
    with pytest.raises(RunSettingError, match="invalid evidence mode"):
        _check_raw_oci_http_policy(cat, "ghcr.io/acme/w:v1", mode="typo")

    # _verify_resolved_image_matches_runtime validates image_resolved_ref when image_manifest is None
    bad_ctx = ResolvedImageContext(
        image_resolved_ref="ghcr.io/acme/bad ref with spaces",
        image_id=DIG_B,
        image_uri="image://acme/fin/dev/worker",
        image_pinned_uri="image://acme/fin/dev/worker?at=commit:1",
        image_source_kind="registry",
        image_digest=None,
        user="1000:1000",
        attestation_kind="mounted_source",
    )
    with pytest.raises(RunSettingError):
        _verify_resolved_image_matches_runtime(
            bad_ctx,
            None,
            image_ref_or_uri="image://acme/fin/dev/worker",
            catalog=None,
            mode="lenient",
        )

    # Unpinned local cache inspect branch ignores mismatched image_id and falls back to pull
    im = ImageManifest(
        uri="image://acme/fin/dev/worker",
        name="worker",
        kind="worker",
        origin="own",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/worker:latest"),
        digest=None,
        image_id=DIG_B,
        user="1000:1000",
        attestation=ImageAttestation(kind="mounted_source"),
    )
    grant = Grant("g1", im.uri, "pinned_read", "grant", "ok", None, "test")
    monkeypatch.setattr("provrun.image_resolver.shutil.which", lambda _n: "/usr/bin/docker")
    monkeypatch.setattr(
        "provrun.image_resolver._docker_inspect_json",
        lambda *_a, **_kw: {"Id": DIG_C},
    )
    pull_seen: list[list[str]] = []

    def _fake_pull(argv: list[str], **_kw: Any) -> Any:
        pull_seen.append(list(argv))
        return SimpleNamespace(returncode=1, stdout="", stderr="pull-attempted")

    monkeypatch.setattr("provrun.image_resolver.subprocess.run", _fake_pull)
    with pytest.raises(ProvrunError, match="pull-attempted|failed to pull"):
        ImageResolver(docker_bin="/usr/bin/docker").ensure_image(
            grant, im, None, catalog=cat, env="dev", mode="lenient"
        )
    assert any("pull" in cmd for cmd in pull_seen)

    # Even when unpinned docker pull succeeds, a mismatched pulled image_id is rejected
    monkeypatch.setattr(
        "provrun.image_resolver.subprocess.run",
        lambda *_a, **_kw: SimpleNamespace(returncode=0, stdout="", stderr=""),
    )
    with pytest.raises(ProvrunError, match="image_id mismatch"):
        ImageResolver(docker_bin="/usr/bin/docker").ensure_image(
            grant, im, None, catalog=cat, env="dev", mode="lenient"
        )

    # image_registry_gate accepts custom Sequence for req.args["policies"]
    class _PolicySeq(Sequence):
        def __init__(self, items: list[ProfilePolicy]) -> None:
            self._items = items

        def __getitem__(self, idx: Any) -> Any:
            return self._items[idx]

        def __len__(self) -> int:
            return len(self._items)

    deny_pol = ProfilePolicy(allowed_image_registries=("docker.io",))
    req = SimpleNamespace(
        spot="admit",
        logical="image://acme/fin/dev/worker",
        args={
            "kind": "image",
            "mode": "lenient",
            "policies": _PolicySeq([deny_pol]),
            "manifest": im.to_dict(),
        },
    )
    from provcat import AccessDenied as ProvcatAccessDenied

    with pytest.raises(ProvcatAccessDenied):
        image_registry_gate(None, req, lambda _r: "ok")


def test_access_mode_validation_domain_guard_and_profile_bound_broker_ordering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Enforce mode validation, ctx.domain guard, check_image before read_image, and catalog=None preflight."""
    cat = _make_image_catalog(tmp_path)
    ctx_ok = SimpleNamespace(run_id="r1", org="acme", domain="fin", env="dev", actor="tester")
    ctx_nodom = SimpleNamespace(run_id="r1", org="acme", domain="", env="dev", actor="tester")
    ctx_noorg = SimpleNamespace(run_id="r1", org="", domain="fin", env="dev", actor="tester")

    with pytest.raises(ProvrunError, match="invalid evidence mode"):
        _preflight_auto_register(
            cat,
            "docker.io/library/python:3.13",
            canon_uri=None,
            reg_host="docker.io",
            tenant_org="acme",
            env="dev",
            mode="bad",
            profiles=(),
        )

    ext_uri = "image://acme/fin/dev/ext/docker.io/library/python/3.13"
    rb = ResourceBroker(
        profile=ProfilePolicy(allow_external_images=True, image_auto_register=True),
        allow=[ext_uri],
    )
    g_bad, _, _ = rb.authorize_container_image(ctx_ok, "docker.io/library/python:3.13", catalog=cat, mode="strcit")
    assert not g_bad.granted and "invalid evidence mode" in g_bad.reason

    # Missing ctx.domain denied on image://.../ext/... auto_register=True
    g_dom, _, _ = rb.authorize_container_image(ctx_nodom, ext_uri, catalog=cat, mode="lenient", auto_register=True)
    assert not g_dom.granted and "domain" in g_dom.reason

    # Custom inner broker wrapped by _ProfileBoundBroker
    class _CustomInner(Broker):
        def decide(self, ctx: Any, uri: str, mode: str, kind: str = "") -> Grant:
            return Grant("g", uri, mode, "grant", "ok", None, "custom")

        def authorize_container_image(
            self, ctx: Any, image_ref: str, **kw: Any
        ) -> tuple[Grant, Any, SecretLease | None]:
            return Grant("g", image_ref, "pinned_read", "grant", "inner-ok", None, "custom"), None, None

    # 1. check_image runs BEFORE read_image (no snapshot oracle when profile denies image)
    read_called = False

    def _boom_read(*_a: Any, **_kw: Any) -> Any:
        nonlocal read_called
        read_called = True
        raise AssertionError("read_image must not run before profile.check_image")

    with monkeypatch.context() as mp:
        mp.setattr("provcat.read_image", _boom_read)
        pb_deny = _ProfileBoundBroker(_CustomInner(), ProfilePolicy(allow_external_images=False))
        g_pre, _, _ = pb_deny.authorize_container_image(
            ctx_ok, ext_uri, catalog=cat, mode="lenient", auto_register=True
        )
        assert not g_pre.granted
        assert read_called is False

    # 2. Invalid mode rejected by _ProfileBoundBroker
    pb_allow = _ProfileBoundBroker(_CustomInner(), ProfilePolicy(allow_external_images=True, image_auto_register=True))
    g_m, _, _ = pb_allow.authorize_container_image(ctx_ok, ext_uri, catalog=cat, mode="bogus")
    assert not g_m.granted and "invalid evidence mode" in g_m.reason

    # 3. catalog=None + auto_register=True on ext/ still runs preflight (blocks strict & missing domain)
    g_strict_nocat, _, _ = pb_allow.authorize_container_image(
        ctx_ok, ext_uri, catalog=None, mode="strict", auto_register=True
    )
    assert not g_strict_nocat.granted
    g_nodom_nocat, _, _ = pb_allow.authorize_container_image(
        ctx_nodom, ext_uri, catalog=None, mode="lenient", auto_register=True
    )
    assert not g_nodom_nocat.granted and "domain" in g_nodom_nocat.reason
    g_nodom_cat, _, _ = pb_allow.authorize_container_image(
        ctx_nodom, ext_uri, catalog=cat, mode="lenient", auto_register=True
    )
    assert not g_nodom_cat.granted and "domain" in g_nodom_cat.reason

    # 4. Raw OCI auto_register=True with empty ctx.org or ctx.domain denied pre-inner
    g_raw_noorg, _, _ = pb_allow.authorize_container_image(
        ctx_noorg, "docker.io/library/python:3.13", catalog=cat, mode="lenient", auto_register=True
    )
    assert not g_raw_noorg.granted and "org" in g_raw_noorg.reason
    g_raw_nodom, _, _ = pb_allow.authorize_container_image(
        ctx_nodom, "docker.io/library/python:3.13", catalog=cat, mode="lenient", auto_register=True
    )
    assert not g_raw_nodom.granted and "domain" in g_raw_nodom.reason


def test_runner_ensure_image_toctou_drift_check_and_sweep_image_id_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Runner rejects TOCTOU drift between preflight image_manifest and ensure_image(); sweep prefers image_id."""
    # 1. Sweep _find_existing_cell_run does NOT match container_image when explicit image_id disagrees
    store = SqliteStore(tmp_path / "ev.db")
    ev_dir = tmp_path / "runs" / "r_sw1" / "evidence"
    ev_dir.mkdir(parents=True)
    rec = EvidenceRecorder("r_sw1", "alice", ev_dir, store=store)
    spec = AgentSpec(name="a1", backend="mock", model="mock", prompt="hi")
    rec.emit(
        "run_created",
        "runner",
        data={
            "org": "acme",
            "domain": "fin",
            "env": "dev",
            "agent": "a1",
            "mode": "lenient",
            "spec": spec.to_dict(),
            "image_id": DIG_A,
            "container_image": DIG_B,
        },
    )
    rec.emit("run_completed", "runner", data={"status": "completed"})
    rec.close()
    # Second run without image_id exercises legacy container_image fallback
    ev_dir2 = tmp_path / "runs" / "r_sw2" / "evidence"
    ev_dir2.mkdir(parents=True)
    rec2 = EvidenceRecorder("r_sw2", "alice", ev_dir2, store=store)
    rec2.emit(
        "run_created",
        "runner",
        data={
            "org": "acme",
            "domain": "fin",
            "env": "dev",
            "agent": "a2",
            "mode": "lenient",
            "spec": spec.to_dict(),
            "container_image": DIG_B,
        },
    )
    rec2.emit("run_completed", "runner", data={"status": "completed"})
    rec2.close()
    row_sw1 = store.run("r_sw1")
    assert row_sw1 is not None
    spec_h = str(row_sw1["spec_sha256"])
    # Explicitly recorded image_id=DIG_A must NOT falsely match expected_image_id=DIG_B via container_image
    assert (
        _find_existing_cell_run(
            store,
            agent_id="acme/fin/dev/a1",
            spec_hash=spec_h,
            prompt="hi",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            expected_inputs=(),
            expected_image_id=DIG_B,
        )
        is None
    )
    assert (
        _find_existing_cell_run(
            store,
            agent_id="acme/fin/dev/a1",
            spec_hash=spec_h,
            prompt="hi",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            expected_inputs=(),
            expected_image_id=DIG_A,
        )
        is not None
    )
    # Legacy run without image_id falls back to container_image (mismatch -> None, match -> row)
    assert (
        _find_existing_cell_run(
            store,
            agent_id="acme/fin/dev/a2",
            spec_hash=spec_h,
            prompt="hi",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            expected_inputs=(),
            expected_image_id=DIG_A,
        )
        is None
    )
    assert (
        _find_existing_cell_run(
            store,
            agent_id="acme/fin/dev/a2",
            spec_hash=spec_h,
            prompt="hi",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            expected_inputs=(),
            expected_image_id=DIG_B,
        )
        is not None
    )

    # 2. Runner TOCTOU drift check after ensure_image()
    from provrun.runner import run_agent

    cat = _make_image_catalog(tmp_path / "cat_r")
    img_uri = "image://acme/fin/dev/worker"
    pinned_img, img_sha = write_image(
        cat,
        img_uri,
        ImageManifest(
            uri=img_uri,
            name="worker",
            kind="worker",
            origin="own",
            source=ImageSource(kind="registry", ref=f"ghcr.io/acme/worker@{DIG_A}"),
            digest=DIG_A,
            image_id=DIG_B,
            user="1000:1000",
            attestation=ImageAttestation(kind="mounted_source"),
        ),
        message="seed worker image",
    )
    code_dir = tmp_path / "code_pkg"
    code_dir.mkdir()
    (code_dir / "code.yaml").write_text(
        "api_version: provrun.code/v1\n"
        "name: demo\n"
        "kind: workflow\n"
        "source:\n"
        "  repo: github://acme/demo\n"
        f"  commit: {'a' * 40}\n"
        "runtime:\n"
        "  container:\n"
        f"    image: {img_uri}\n"
        "    entrypoint: ['python', 'main.py']\n",
        encoding="utf-8",
    )

    class _MockWfBackend:
        supports_code_pkg = True

        async def run(self, *_a: Any, **_kw: Any) -> Any:  # pragma: no cover
            raise AssertionError("must fail on TOCTOU drift before backend.run")

    # 2a. Pre-record / pre-ensure_image drift when authorize_container_image returns a mutated manifest
    pol = ProfilePolicy(allow_dirty_code=True)
    ensure_called = False

    def _boom_ensure(*_a: Any, **_kw: Any) -> Any:
        nonlocal ensure_called
        ensure_called = True
        raise AssertionError("ensure_image must not run when authorized manifest drifted")

    drifted_manifest = ImageManifest(
        uri=img_uri,
        pinned_uri=f"{img_uri}?at=commit:drifted",
        sha256="1" * 64,
        name="worker",
        kind="worker",
        origin="own",
        source=ImageSource(kind="registry", ref=f"ghcr.io/acme/worker@{DIG_A}"),
        digest=DIG_A,
        image_id=DIG_B,
        user="1000:1000",
        attestation=ImageAttestation(kind="mounted_source"),
    )

    class _DriftingBroker(ResourceBroker):
        def authorize_container_image(self, ctx: Any, image_ref: str, **kw: Any) -> tuple[Grant, Any, Any]:
            g, _m, lease = super().authorize_container_image(ctx, image_ref, **kw)
            return g, drifted_manifest, lease

    with monkeypatch.context() as mp:
        mp.setattr("provrun.image_resolver.ImageResolver.ensure_image", _boom_ensure)
        db = _DriftingBroker(profile=pol)
        db.allow_uris([img_uri, pinned_img])
        res_pre = asyncio.run(
            run_agent(
                AgentSpec(name="demo_pre_drift", backend="workflow", model="demo", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="tester",
                broker=db,
                backend=_MockWfBackend(),
                runs_root=tmp_path / "runs_r_pre_drift",
                profile=pol,
                code_dir=code_dir,
            )
        )
        assert res_pre.status == "failed"
        assert "authorized image manifest" in str(res_pre.error) and "drifted from preflight manifest" in str(
            res_pre.error
        )
        assert ensure_called is False

    # 2b. Simulate ensure_image returning drifted pinned_uri, sha256, and digest
    for field_name, overrides in [
        ("pinned_uri", {"image_pinned_uri": f"{img_uri}?at=commit:drifted"}),
        ("yaml_sha256", {"image_yaml_sha256": "0" * 64}),
        ("digest", {"image_digest": DIG_C}),
    ]:
        base_ctx = {
            "image_resolved_ref": f"ghcr.io/acme/worker@{DIG_A}",
            "image_id": DIG_B,
            "image_uri": img_uri,
            "image_pinned_uri": pinned_img,
            "image_yaml_sha256": img_sha,
            "image_source_kind": "registry",
            "image_digest": DIG_A,
            "user": "1000:1000",
            "attestation_kind": "mounted_source",
        }
        base_ctx.update(overrides)
        monkeypatch.setattr(
            "provrun.image_resolver.ImageResolver.ensure_image",
            lambda self, *a, _ctx=dict(base_ctx), **kw: ResolvedImageContext(**_ctx),
        )
        b = ResourceBroker(profile=pol)
        b.allow_uris([img_uri, pinned_img])
        res = asyncio.run(
            run_agent(
                AgentSpec(name=f"demo_{field_name}", backend="workflow", model="demo", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="tester",
                broker=b,
                backend=_MockWfBackend(),
                runs_root=tmp_path / f"runs_r_{field_name}",
                profile=pol,
                code_dir=code_dir,
            )
        )
        assert res.status == "failed", f"expected failed run for {field_name}, got {res}"
        err_msg = str(res.error)
        assert "resolved image" in err_msg and "drifted from preflight manifest" in err_msg, f"got {res.error!r}"
