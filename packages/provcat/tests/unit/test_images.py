"""Unit tests for provcat.images, ?at=sha256:, tenant registries:, and admit hooks."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from provcat import (
    AccessDenied,
    AdmissionCheck,
    Catalog,
    ConfigError,
    Hooks,
    ImageAdmission,
    ImageAttestation,
    ImageLineage,
    ImageManifest,
    ImageSource,
    ResolveError,
    UriError,
    YamlConfig,
    canonicalize_external_image_uri,
    image_basic_gate,
    list_images,
    parse,
    parse_image_manifest,
    read_image,
    validate_image_uri,
    write_image,
)
from provcat.config import validate_config, view
from provcat.resolver import TemplateResolver
from provcat.uri import parse_selector

DIGEST_A = "a" * 64
DIGEST_B = "b" * 64
DIGEST_C = "c" * 64


def _local_catalog(tmp_path: Path, *, hooks: Hooks | None = None, extra_cfg: dict[str, Any] | None = None) -> Catalog:
    """Create a rooted versioned local catalog configured with the image:// scheme."""
    root = tmp_path / "store"
    root.mkdir(parents=True, exist_ok=True)
    cfg: dict[str, Any] = {
        "stores": {"local": {"driver": "file", "root": str(root)}},
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "pass_selector": True,
                "target": "local:///images/{org}/{domain}/{env}/{path}",
            },
        },
    }
    if extra_cfg:
        cfg.update(extra_cfg)
    return Catalog(cfg, cache_root=tmp_path / "cache", hooks=hooks)


def _registry_manifest(
    name: str = "benefits-worker", digest: str | None = f"sha256:{DIGEST_A}", **kw: Any
) -> dict[str, Any]:
    """Build a valid registry-backed image.yaml mapping."""
    doc: dict[str, Any] = {
        "api_version": "provcat.image/v1",
        "kind": "worker",
        "name": name,
        "description": "Hardened worker image",
        "digest": digest,
        "platforms": ["linux/amd64"],
        "user": "1000:1000",
        "wire_protocol": "provrun-worker-v1",
        "source": {
            "kind": "registry",
            "ref": f"docker.io/acme/{name}:1.0.0",
            "registry": "docker.io",
            "mirrors": [f"mirror.gcr.io/acme/{name}:1.0.0"],
        },
        "attestation": {"kind": "mounted_source"},
    }
    doc.update(kw)
    return doc


# ---------------------------------------------------------------------------
# 1. uri.py ?at=sha256: selector and TemplateResolver rejection
# ---------------------------------------------------------------------------


def test_sha256_selector_parse_and_resolver_rejection() -> None:
    """?at=sha256:<64 lowercase hex> parses cleanly, rejects invalid values, and is refused by TemplateResolver."""
    u = parse(f"image://acme/finance/prod/benefits-worker?at=sha256:{DIGEST_A}")
    assert u.selector is not None
    assert u.selector.kind == "sha256"
    assert u.selector.value == DIGEST_A
    assert str(u) == f"image://acme/finance/prod/benefits-worker?at=sha256:{DIGEST_A}"

    with pytest.raises(UriError, match="64 lowercase hex"):
        parse_selector("sha256:short")
    with pytest.raises(UriError, match="64 lowercase hex"):
        parse_selector("sha256:" + "A" * 64)
    with pytest.raises(UriError, match="64 lowercase hex"):
        parse_selector("sha256:" + "z" * 64)

    resolver = TemplateResolver(
        {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "ref": "{env}",
                "target": "lakefs://repo/{ref}/images/{path}",
            }
        }
    )
    with pytest.raises(ResolveError):
        resolver.resolve(u)


# ---------------------------------------------------------------------------
# 2. validate_image_uri & canonicalize_external_image_uri
# ---------------------------------------------------------------------------


def test_validate_image_uri_own_and_ext() -> None:
    """Own URIs require exactly 4 parts (name != 'ext'); ext URIs require >= 7 parts."""
    own = validate_image_uri("image://acme/finance/prod/benefits-worker")
    assert own.origin == "own"
    assert own.org == "acme"
    assert own.domain == "finance"
    assert own.env == "prod"
    assert own.name == "benefits-worker"
    assert own.folder_uri == "image://acme/finance/prod/benefits-worker"
    assert own.file_uri == "image://acme/finance/prod/benefits-worker/image.yaml"

    own_file = validate_image_uri(f"image://acme/finance/prod/benefits-worker/image.yaml?at=sha256:{DIGEST_A}")
    assert own_file.folder_uri == "image://acme/finance/prod/benefits-worker"
    assert own_file.selector is not None and own_file.selector.kind == "sha256"

    ext = validate_image_uri("image://acme/platform/prod/ext/docker.io/library/python/3.13-slim")
    assert ext.origin == "ext"
    assert ext.registry == "docker.io"
    assert ext.repo == ("library", "python")
    assert ext.name == "3.13-slim"

    ext_port = validate_image_uri("image://acme/platform/dev/ext/localhost:5000/org/sub/worker/V1..2")
    assert ext_port.origin == "ext"
    assert ext_port.registry == "localhost:5000"
    assert ext_port.repo == ("org", "sub", "worker")
    assert ext_port.name == "V1..2"

    for bad in (
        "mcp://acme/finance/prod/foo",
        "image://acme/finance/prod",
        "image://acme/finance/prod/ext",
        "image://acme/finance/prod/foo/bar",
        "image://acme/finance/prod/Bad_Name",
        "image://acme/finance/prod/foo/other.yaml",
        "image://acme/platform/prod/ext/ghcr.io",
        "image://acme/platform/prod/ext/ghcr.io/latest",
        "image://acme/platform/prod/ext/BAD_HOST/org/app/v1",
        "image://acme/platform/prod/ext/ghcr.io/BadRepo/v1",
        "image://acme/platform/prod/ext/ghcr.io/repo/-badtag",
    ):
        with pytest.raises(ConfigError):
            validate_image_uri(bad)


def test_canonicalize_external_image_uri_rules() -> None:
    """Deterministic OCI normalization handles official, legacy Hub, port, digest, and strict/lenient modes."""
    assert (
        canonicalize_external_image_uri("python:3.13-slim", org="acme", domain="platform", env="prod")
        == "image://acme/platform/prod/ext/docker.io/library/python/3.13-slim"
    )
    assert (
        canonicalize_external_image_uri("INDEX.DOCKER.IO/python:3.13-slim", org="acme", domain="platform", env="prod")
        == "image://acme/platform/prod/ext/docker.io/library/python/3.13-slim"
    )
    assert (
        canonicalize_external_image_uri(
            "registry-1.docker.io/fsouza/fake-gcs-server:1.52.2", org="acme", domain="platform", env="prod"
        )
        == "image://acme/platform/prod/ext/docker.io/fsouza/fake-gcs-server/1.52.2"
    )
    assert (
        canonicalize_external_image_uri(
            "mcr.microsoft.com/azure-storage/azurite:3.35.0", org="acme", domain="platform", env="prod"
        )
        == "image://acme/platform/prod/ext/mcr.microsoft.com/azure-storage/azurite/3.35.0"
    )
    assert (
        canonicalize_external_image_uri(
            f"localhost:5000/worker@sha256:{DIGEST_A}", org="acme", domain="platform", env="dev"
        )
        == f"image://acme/platform/dev/ext/localhost:5000/worker/_digest?at=sha256:{DIGEST_A}"
    )
    assert (
        canonicalize_external_image_uri(
            "LOCALHOST:5000/worker", org="acme", domain="platform", env="dev", mode="lenient"
        )
        == "image://acme/platform/dev/ext/localhost:5000/worker/latest"
    )
    assert (
        canonicalize_external_image_uri("ghcr.io/acme/tool:v1..2", org="acme", domain="platform", env="prod")
        == "image://acme/platform/prod/ext/ghcr.io/acme/tool/v1..2"
    )
    assert (
        canonicalize_external_image_uri(
            f"myorg.azurecr.io/finance/worker:1.4.0@sha256:{DIGEST_B}", org="acme", domain="platform", env="prod"
        )
        == f"image://acme/platform/prod/ext/myorg.azurecr.io/finance/worker/1.4.0?at=sha256:{DIGEST_B}"
    )

    with pytest.raises(ConfigError, match="strict mode forbids"):
        canonicalize_external_image_uri("python", org="acme", domain="platform", env="prod", mode="strict")
    with pytest.raises(ConfigError, match="mode must be"):
        canonicalize_external_image_uri("python:3.13-slim", org="acme", domain="platform", env="prod", mode="other")
    for bad_ref in (
        "-evil:latest",
        "python:3.13 slim",
        "ghcr.io/acme/../etc/passwd:v1",
        "ghcr.io/AcmeUpper/tool:v1",
        "python@sha256:bad",
        "docker.io/library/python:",
        "@sha256:" + DIGEST_A,
    ):
        with pytest.raises(ConfigError):
            canonicalize_external_image_uri(bad_ref, org="acme", domain="platform", env="dev")


# ---------------------------------------------------------------------------
# 3. parse_image_manifest validation & serialization
# ---------------------------------------------------------------------------


def test_parse_image_manifest_roundtrip_and_validations() -> None:
    """Manifest parsing round-trips registry and local_daemon specs and rejects unknown or raw-secret keys."""
    reg_doc = _registry_manifest(
        lineage={
            "source_code": "code+pkg://acme/finance/prod/benefits-v1?at=commit:" + DIGEST_A,
            "dockerfile": "examples/benefits_navigator/Dockerfile",
            "lockfile_sha256": DIGEST_B,
            "base_image": "image://acme/platform/prod/ext/docker.io/library/python/3.13-slim",
        },
        attestation={
            "kind": "cosign",
            "issuer": "https://token.actions.githubusercontent.com",
            "subject": "^https://github.com/acme/.*",
            "sbom_uri": "data://acme/finance/prod/sboms/worker.spdx.json",
        },
        admission={
            "admitted_at": "2026-12-17T00:00:00Z",
            "checks": [{"hook": "provcat.image_basic_gate", "status": "passed", "details": "ok"}],
        },
    )
    parsed = parse_image_manifest(
        yaml.safe_dump(reg_doc).encode("utf-8"), uri="image://acme/finance/prod/benefits-worker"
    )
    assert parsed.origin == "own"
    assert parsed.source.registry == "docker.io"
    assert parsed.lineage.base_image == "image://acme/platform/prod/ext/docker.io/library/python/3.13-slim"
    assert parsed.attestation.kind == "cosign"
    assert len(parsed.admission.checks) == 1
    reparsed = parse_image_manifest(parsed.to_dict(), uri="image://acme/finance/prod/benefits-worker")
    assert reparsed.to_dict() == parsed.to_dict()

    local_doc = {
        "api_version": "provcat.image/v1",
        "kind": "worker",
        "name": "benefits-worker",
        "image_id": f"sha256:{DIGEST_C}",
        "user": "1000:1000",
        "source": {"kind": "local_daemon", "ref": "benefits-worker:dev", "transport": "local_only"},
    }
    local_m = parse_image_manifest(local_doc, uri="image://acme/finance/dev/benefits-worker")
    assert local_m.source.transport == "local_only"
    assert local_m.to_dict()["source"] == {
        "kind": "local_daemon",
        "ref": "benefits-worker:dev",
        "transport": "local_only",
    }

    # Reject unknown keys & raw secret keys
    with pytest.raises(ConfigError, match="unknown top-level keys"):
        parse_image_manifest({**_registry_manifest(), "extra": 1})
    with pytest.raises(ConfigError, match="forbids raw secret key"):
        parse_image_manifest(
            {**_registry_manifest(), "source": {"kind": "registry", "ref": "python:3.13", "password": "x"}}
        )
    with pytest.raises(ConfigError, match="forbids raw secret key"):
        parse_image_manifest({**_registry_manifest(), "attestation": {"kind": "cosign", "api_token": "x"}})
    with pytest.raises(ConfigError, match="image_id is required"):
        parse_image_manifest({"kind": "worker", "name": "w", "source": {"kind": "local_daemon", "ref": "w:dev"}})
    with pytest.raises(ConfigError, match="cannot reference itself"):
        parse_image_manifest(
            _registry_manifest(lineage={"base_image": "image://acme/finance/prod/benefits-worker"}),
            uri="image://acme/finance/prod/benefits-worker",
        )
    with pytest.raises(ConfigError, match="numeric uid:gid"):
        parse_image_manifest(_registry_manifest(user="root"))
    with pytest.raises(ConfigError, match="credential_ref"):
        parse_image_manifest(
            {
                **_registry_manifest(),
                "source": {"kind": "registry", "ref": "python:3.13", "credential_ref": "raw-secret"},
            }
        )
    with pytest.raises(ConfigError, match="must be a safe relative path"):
        parse_image_manifest(_registry_manifest(lineage={"dockerfile": "../Dockerfile"}))


# ---------------------------------------------------------------------------
# 4. write_image, read_image (?at=sha256: log lookup), strict mode, list_images
# ---------------------------------------------------------------------------


def test_write_read_sha256_pin_and_list_images(tmp_path: Path) -> None:
    """write_image commits manifests, read_image resolves ?at=sha256: in log, and list_images finds deep ext."""
    cat = _local_catalog(tmp_path)
    own_uri = "image://acme/finance/prod/benefits-worker"
    ext_uri = "image://acme/platform/prod/ext/docker.io/library/python/3.13-slim"

    pin1, sha1 = write_image(cat, own_uri, _registry_manifest(digest=f"sha256:{DIGEST_A}"), message="v1")
    assert "?at=commit:" in pin1
    assert len(sha1) == 64

    # Update to DIGEST_B -> creates a second commit
    pin2, _ = write_image(cat, own_uri, _registry_manifest(digest=f"sha256:{DIGEST_B}"), message="v2")
    assert pin2 != pin1

    # Latest matches DIGEST_B, ?at=sha256:<DIGEST_A> recovers earlier commit from log
    m_latest = read_image(cat, own_uri, mode="lenient")
    assert m_latest.digest == f"sha256:{DIGEST_B}"
    m_old = read_image(cat, f"{own_uri}?at=sha256:{DIGEST_A}", mode="strict")
    assert m_old.digest == f"sha256:{DIGEST_A}"
    assert m_old.pinned_uri == pin1

    with pytest.raises(ConfigError, match="matches digest"):
        read_image(cat, f"{own_uri}?at=sha256:{DIGEST_C}", mode="strict")

    # Write deep 7-part ext image and verify list_images discovers it beyond default depth 8
    ext_doc = _registry_manifest(name="3.13-slim", kind="base", digest=f"sha256:{DIGEST_C}")
    ext_doc["source"] = {"kind": "registry", "ref": "docker.io/library/python:3.13-slim", "registry": "docker.io"}
    write_image(cat, ext_uri, ext_doc, message="import python 3.13-slim")

    assert list_images(cat) == sorted([own_uri, ext_uri])
    assert list_images(cat, origin="own") == [own_uri]
    assert list_images(cat, origin="ext") == [ext_uri]
    assert list_images(cat, kind="base") == [ext_uri]
    assert list_images(cat, tenant="acme", env="prod") == sorted([own_uri, ext_uri])
    assert list_images(cat, tenant="globex") == []

    # Strict mode rejects local_daemon, missing digest, and root user
    local_uri = "image://acme/finance/dev/local-worker"
    write_image(
        cat,
        local_uri,
        {
            "kind": "worker",
            "name": "local-worker",
            "image_id": f"sha256:{DIGEST_A}",
            "user": "1000:1000",
            "source": {"kind": "local_daemon", "ref": "local-worker:dev"},
        },
    )
    with pytest.raises(ConfigError, match="forbids local_daemon"):
        read_image(cat, local_uri, mode="strict")

    root_uri = "image://acme/finance/dev/root-worker"
    write_image(cat, root_uri, _registry_manifest(name="root-worker", user="0:1000", digest=f"sha256:{DIGEST_A}"))
    with pytest.raises(ConfigError, match="forbids root container user"):
        read_image(cat, root_uri, mode="strict")


# ---------------------------------------------------------------------------
# 5. admit middleware spot and provcat.image_basic_gate
# ---------------------------------------------------------------------------


def test_admit_hooks_middleware_and_image_basic_gate(tmp_path: Path) -> None:
    """admit hooks run in middleware order, stamp verdicts onto image.yaml, and block disallowed writes."""
    seen: list[str] = []

    def custom_gate(ctx, req, nxt):
        seen.append(f"before:{req.args['kind']}:{req.args['origin']}:{req.args['auto_registered']}")
        req.args["checks"].append({"hook": "custom.gate", "status": "passed", "details": "checked"})
        out = nxt(req)
        seen.append("after")
        return out

    hooks = Hooks({"admit": [image_basic_gate, custom_gate]})
    cat = _local_catalog(tmp_path, hooks=hooks)
    uri = "image://acme/finance/prod/benefits-worker"
    pin, _ = write_image(cat, uri, _registry_manifest(), mode="strict", auto_registered=True)
    assert seen == ["before:image:own:True", "after"]

    loaded = read_image(cat, pin, mode="strict")
    assert loaded.admission.admitted_at is not None
    assert [c.hook for c in loaded.admission.checks] == ["provcat.image_basic_gate", "custom.gate"]

    # image_basic_gate blocks root user, missing digest in prod, and :latest in prod BEFORE writing
    with pytest.raises(AccessDenied, match="non-root"):
        write_image(cat, "image://acme/finance/dev/bad-root", _registry_manifest(name="bad-root", user="1000:0"))
    assert list_images(cat, prefix="image://acme/finance/dev/bad-root") == []

    with pytest.raises(AccessDenied, match="pinned sha256 digest"):
        write_image(cat, "image://acme/finance/prod/no-dig", _registry_manifest(name="no-dig", digest=None))

    latest_doc = _registry_manifest(name="latest-img")
    latest_doc["source"] = {"kind": "registry", "ref": "docker.io/acme/latest-img:latest", "registry": "docker.io"}
    with pytest.raises(AccessDenied, match="floating tag 'latest'"):
        write_image(cat, "image://acme/finance/prod/latest-img", latest_doc)


# ---------------------------------------------------------------------------
# 6. Multi-tenant registries: config, Catalog.registry_config, image:// stages, example yaml
# ---------------------------------------------------------------------------


def test_multitenant_registries_and_image_stage_validation(tmp_path: Path) -> None:
    """Multiple tenants (including a tenant named 'admin') can configure docker.io without colliding."""
    cfg = {
        "registries": {
            "docker.io": {"mirrors": ["mirror.gcr.io"]},
        },
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "pass_selector": True,
                "tenant": "org",
                "match": {"org": "[a-z0-9]{1,20}"},
                "target": "local-{org}:///images/{org}/{domain}/{env}/{path}",
            },
        },
        "admin": {
            "registries": {
                "ghcr.io": {"credential_ref": "env:ADMIN_GHCR", "username": "x-access-token"},
            },
        },
        "tenants": {
            "acme": {
                "stores": {"local-acme": {"driver": "file", "root": str(tmp_path / "acme")}},
                "registries": {
                    "docker.io": {
                        "credential_ref": "local-vault:acme_dh",
                        "username": "acme-bot",
                        "mirrors": ["mirror.gcr.io", "public.ecr.aws/docker"],
                    },
                    "localhost:5000": {"insecure_http": True},
                },
                "stages": {
                    "image://acme/finance/prod/benefits-worker": {"active": f"commit:{DIGEST_A}"},
                },
            },
            "globex": {
                "stores": {"local-globex": {"driver": "file", "root": str(tmp_path / "globex")}},
                "registries": {
                    "docker.io": {"credential_ref": "env:GLOBEX_DH", "username": "globex-bot"},
                },
            },
            "admin": {
                "stores": {"local-admin": {"driver": "file", "root": str(tmp_path / "t_admin")}},
                "registries": {
                    "ghcr.io": {"credential_ref": "env:TENANT_ADMIN_GHCR", "username": "tenant-admin"},
                },
            },
        },
    }

    validate_config(cfg)
    yaml_path = tmp_path / "provcat.yaml"
    src = YamlConfig(yaml_path, writable=True)
    src.save(cfg)

    admin_cat = Catalog.open(src, cache_root=tmp_path / "cache-admin")
    assert admin_cat.registry_config("index.docker.io", tenant="acme")["username"] == "acme-bot"
    assert admin_cat.registry_config("docker.io", tenant="globex")["username"] == "globex-bot"
    assert admin_cat.registry_config("ghcr.io", tenant="admin")["username"] == "tenant-admin"
    assert admin_cat.registry_config("ghcr.io")["username"] == "x-access-token"
    assert admin_cat.registry_config("docker.io")["mirrors"] == ["mirror.gcr.io"]

    acme_cat = Catalog.open(src, tenant="acme", cache_root=tmp_path / "cache-acme")
    assert acme_cat.registry_config("docker.io")["username"] == "acme-bot"
    assert acme_cat.registry_config("ghcr.io") is None
    with pytest.raises(ResolveError, match="cannot read registry config"):
        acme_cat.registry_config("docker.io", tenant="globex")

    # Non-commit stage on image:// is rejected
    bad_stage_cfg = {
        **cfg,
        "tenants": {
            **cfg["tenants"],
            "acme": {
                **cfg["tenants"]["acme"],
                "stages": {"image://acme/finance/prod/benefits-worker": {"active": "branch:main"}},
            },
        },
    }
    with pytest.raises(ConfigError, match="image:// stage targets must use commit:"):
        validate_config(bad_stage_cfg)

    # Raw secret key or bad mirror or bad insecure_http in registries: is rejected
    with pytest.raises(ConfigError, match="forbids raw secret key"):
        validate_config({"registries": {"docker.io": {"password": "secret"}}})
    with pytest.raises(ConfigError, match="credential_ref"):
        validate_config({"registries": {"docker.io": {"credential_ref": "plaintext"}}})
    with pytest.raises(ConfigError, match="mirrors"):
        validate_config({"registries": {"docker.io": {"mirrors": ["https://mirror.gcr.io"]}}})
    with pytest.raises(ConfigError, match="insecure_http must be a boolean"):
        validate_config({"registries": {"localhost:5000": {"insecure_http": "yes"}}})


def test_example_yaml_resolves_image_scheme() -> None:
    """packages/provcat/config/provcat.example.yaml validates and resolves own and ext image:// URIs."""
    example_path = Path(__file__).resolve().parents[2] / "config" / "provcat.example.yaml"
    raw = YamlConfig(example_path).raw()
    validate_config(raw)
    acme_view = view(raw, "acme")
    resolver = TemplateResolver(acme_view["schemes"], acme_view.get("stages"), "acme", acme_view.get("entries"))

    own_res = resolver.resolve(parse("image://acme/finance/prod/benefits-worker"))
    assert str(own_res.physical) == "lakefs-acme://acme-ml-finance/prod/images/benefits-worker"

    ext_res = resolver.resolve(parse("image://acme/platform/prod/ext/docker.io/library/python/3.13-slim"))
    assert str(ext_res.physical) == "lakefs-acme://acme-ml-platform/prod/images/ext/docker.io/library/python/3.13-slim"


def test_images_extra_edge_branches_and_dynamic_roots(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover extra validation, interpolation, dynamic root discovery, and hook passthrough branches."""
    # Non-admit / non-image hook passthrough
    cat_hooks = _local_catalog(tmp_path, hooks=Hooks({"*": [image_basic_gate]}))
    assert cat_hooks.resolve("image://acme/finance/dev/demo").logical is not None

    # Direct Catalog(raw_cfg) with tenants + registries interpolation
    monkeypatch.setenv("TEST_DH_USER", "ci-user")
    raw_cfg = {
        "registries": {"docker.io": {"username": "${oc.env:TEST_DH_USER}", "username_ref": "env:TEST_DH_USER"}},
        "tenants": {
            "acme": {
                "stores": {"local-acme": {"driver": "file", "root": str(tmp_path / "dyn-acme")}},
                "registries": {"ghcr.io": {"credential_ref": "env:TEST_DH_USER"}},
            },
        },
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "pass_selector": True,
                "tenant": "org",
                "match": {"org": "[a-z0-9]{1,20}"},
                "target": "local-{org}:///images/{org}/{domain}/{env}/{path}",
            },
        },
    }
    yp = tmp_path / "interp.yaml"
    YamlConfig(yp, writable=True).save(raw_cfg)
    loaded_cat = Catalog.open(YamlConfig(yp), cache_root=tmp_path / "dyn-cache")
    assert loaded_cat.registry_config("docker.io")["username"] == "ci-user"
    assert loaded_cat.registry_config("ghcr.io", tenant="acme")["credential_ref"] == "env:TEST_DH_USER"

    # Dynamic root discovery for local-{org}
    (tmp_path / "dyn-acme").mkdir(parents=True, exist_ok=True)
    uri = "image://acme/finance/dev/dyn-worker"
    write_image(loaded_cat, uri, _registry_manifest(name="dyn-worker"))
    assert list_images(loaded_cat) == [uri]
    assert list_images(loaded_cat, tenant="acme") == [uri]

    # Additional manifest validation branches
    assert (
        ImageManifest(
            kind="tool",
            name="my-tool",
            source=ImageSource(kind="registry", ref="python:3.13-slim"),
            lineage=ImageLineage(),
            attestation=ImageAttestation(),
            admission=ImageAdmission(checks=(AdmissionCheck(hook="h", status="passed", details="ok"),)),
        ).source.registry
        == "docker.io"
    )
    assert ImageSource(kind="registry", ref="myorg/tool:1.0").registry == "docker.io"
    assert ImageSource(kind="registry", ref="index.docker.io/library/python:3.13").registry == "docker.io"

    with pytest.raises(ConfigError, match="non-empty commit message"):
        write_image(loaded_cat, uri, _registry_manifest(name="dyn-worker"), message="   ")
    with pytest.raises(ConfigError, match="selectorless"):
        write_image(loaded_cat, f"{uri}?at=sha256:{DIGEST_A}", _registry_manifest(name="dyn-worker"))
    with pytest.raises(ConfigError, match="origin filter"):
        list_images(loaded_cat, origin="bad")
    with pytest.raises(ConfigError, match="kind filter"):
        list_images(loaded_cat, kind="bad")
    with pytest.raises(ConfigError, match="mode must be"):
        read_image(loaded_cat, uri, mode="bad")
    with pytest.raises(ConfigError, match="unknown keys"):
        validate_config({"registries": {"docker.io": {"bogus": 1}}})
    with pytest.raises(ConfigError, match="invalid registry host"):
        validate_config({"registries": {"https://docker.io": {}}})
    with pytest.raises(ConfigError, match="must be a mapping"):
        validate_config({"registries": {"docker.io": "bad"}})
    with pytest.raises(ConfigError, match="must be a list"):
        validate_config({"registries": {"docker.io": {"mirrors": "mirror.gcr.io"}}})
    with pytest.raises(ConfigError, match="username must be"):
        validate_config({"registries": {"docker.io": {"username": ""}}})
    with pytest.raises(ConfigError, match="source.transport is only valid"):
        ImageSource(kind="registry", ref="python:3.13", transport="local_only")
    with pytest.raises(ConfigError, match="source.registry is only valid"):
        ImageSource(kind="local_daemon", ref="local:dev", registry="docker.io")
    with pytest.raises(ConfigError, match="source.mirrors is only valid"):
        ImageSource(kind="local_daemon", ref="local:dev", mirrors=("mirror.gcr.io/a:1",))
    with pytest.raises(ConfigError, match="source.credential_ref is only valid"):
        ImageSource(kind="local_daemon", ref="local:dev", credential_ref="env:TOK")
    with pytest.raises(ConfigError, match="source.transport must be one of"):
        ImageSource(kind="local_daemon", ref="local:dev", transport="ssh")
    with pytest.raises(ConfigError, match="api_version"):
        parse_image_manifest({**_registry_manifest(), "api_version": "bad/v0"})
    with pytest.raises(ConfigError, match="platforms"):
        parse_image_manifest(_registry_manifest(platforms=["linux"]))
    with pytest.raises(ConfigError, match="sbom_uri"):
        ImageAttestation(sbom_uri="https://example.com/sbom.json")
    with pytest.raises(ConfigError, match="source_code"):
        ImageLineage(source_code="data://acme/f/dev/x")
    with pytest.raises(ConfigError, match="lockfile_sha256"):
        ImageLineage(lockfile_sha256="short")


def test_r1_must_fix_regressions(tmp_path: Path) -> None:
    """Verify all PR A R1 adversarial fixes: stage resolution, sha256 pin safety, Uri safety, write_image, bounds."""
    from provcat.images import _dynamic_image_roots
    from provcat.uri import Uri

    # 1. read_image with ?at=stage:<name> resolves folder-keyed stage -> commit:
    root = tmp_path / "stage_store"
    root.mkdir()
    base_cfg: dict[str, Any] = {
        "stores": {"local": {"driver": "file", "root": str(root)}},
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "pass_selector": True,
                "target": "local:///images/{org}/{domain}/{env}/{path}",
            },
        },
    }
    cat0 = Catalog(base_cfg, cache_root=tmp_path / "stage_cache")
    uri = "image://acme/finance/prod/benefits-worker"
    pin1, _ = write_image(cat0, uri, _registry_manifest(digest=f"sha256:{DIGEST_A}"), message="v1")
    write_image(cat0, uri, _registry_manifest(digest=f"sha256:{DIGEST_B}"), message="v2")
    commit1 = pin1.split("?at=", 1)[1]

    staged_cfg = {**base_cfg, "stages": {uri: {"active": commit1, "bad": "branch:main"}}}
    cat_staged = Catalog(staged_cfg, cache_root=tmp_path / "stage_cache2")
    m_active = read_image(cat_staged, f"{uri}?at=stage:active", mode="strict")
    assert m_active.digest == f"sha256:{DIGEST_A}"
    assert m_active.pinned_uri == pin1
    with pytest.raises(ConfigError, match="must resolve to a commit: selector"):
        read_image(cat_staged, f"{uri}?at=stage:bad", mode="lenient")

    # 2. ?at=sha256: fails closed on unversioned store and dirty uncommitted local working-tree edit
    unv_root = tmp_path / "unv_store"
    unv_root.mkdir()
    cat_unv = Catalog(
        {
            "stores": {"local": {"driver": "file", "root": str(unv_root), "versioned": False}},
            "schemes": base_cfg["schemes"],
        },
        cache_root=tmp_path / "unv_cache",
    )
    write_image(cat_unv, uri, _registry_manifest(digest=f"sha256:{DIGEST_A}"))
    with pytest.raises(ConfigError, match="no commit matching"):
        read_image(cat_unv, f"{uri}?at=sha256:{DIGEST_A}", mode="lenient")

    # Put uncommitted digest C on top of committed DIGEST_B -> ?at=sha256:DIGEST_C must fail closed
    dirty_bytes = yaml.safe_dump(_registry_manifest(digest=f"sha256:{DIGEST_C}"), sort_keys=False).encode("utf-8")
    cat0.put(f"{uri}/image.yaml", dirty_bytes)
    with pytest.raises(ConfigError, match="matches digest"):
        read_image(cat0, f"{uri}?at=sha256:{DIGEST_C}", mode="lenient")

    # 3. validate_image_uri(Uri(...)) and canonicalize_external_image_uri reject traversal/empty org/domain/env
    with pytest.raises(ConfigError):
        validate_image_uri(Uri("image", "acme", ("..", "prod", "worker")))
    with pytest.raises(ConfigError):
        validate_image_uri(Uri("image", "acme/evil", ("finance", "prod", "worker")))
    with pytest.raises(ConfigError):
        canonicalize_external_image_uri("python:3.13-slim", org="acme/evil", domain="platform", env="prod")
    with pytest.raises(ConfigError):
        canonicalize_external_image_uri("python:3.13-slim", org="acme", domain="..", env="prod")
    with pytest.raises(ConfigError):
        canonicalize_external_image_uri("python:3.13-slim", org="acme", domain="", env="prod")

    # 4. write_image validates mode, enforces self-ref on ImageManifest, does not duplicate checks on refresh
    cat_gated = _local_catalog(tmp_path / "gated", hooks=Hooks({"admit": [image_basic_gate]}))
    with pytest.raises(ConfigError, match="mode must be"):
        write_image(cat_gated, uri, _registry_manifest(), mode="strcit")

    self_ref = ImageManifest(
        kind="worker",
        name="benefits-worker",
        digest=f"sha256:{DIGEST_A}",
        source=ImageSource(kind="registry", ref="docker.io/acme/benefits-worker:1.0"),
        lineage=ImageLineage(base_image=uri),
    )
    with pytest.raises(ConfigError, match="cannot reference itself"):
        write_image(cat_gated, uri, self_ref)

    p1, _ = write_image(cat_gated, uri, _registry_manifest(digest=f"sha256:{DIGEST_A}"), mode="strict")
    loaded1 = read_image(cat_gated, p1, mode="strict")
    assert len(loaded1.admission.checks) == 1
    p2, _ = write_image(cat_gated, uri, loaded1, message="refresh", mode="strict")
    loaded2 = read_image(cat_gated, p2, mode="strict")
    assert len(loaded2.admission.checks) == 1

    # image_basic_gate directly rejects manifest.name != leaf
    with pytest.raises(AccessDenied, match="does not match URI leaf"):
        cat_gated._run(
            "admit",
            parse(uri),
            cat_gated.resolve(uri).physical,
            lambda r: None,
            kind="image",
            manifest=_registry_manifest(name="wrong-name"),
            origin="own",
            mode="lenient",
            auto_registered=False,
            checks=[],
        )

    # 5. _dynamic_image_roots enforces max_visits and max_items bounds
    dyn_roots = _dynamic_image_roots(cat0, max_visits=0, max_items=0)
    assert dyn_roots == []


def test_images_complete_branch_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover every remaining validation, error, hook, and discovery branch for 100% diff coverage."""
    from types import SimpleNamespace

    from provcat.errors import StoreError
    from provcat.images import _dynamic_image_roots, _preserve_pin_selector
    from provcat.uri import Uri

    # config.py lines 207, 224
    with pytest.raises(ConfigError, match="must be null or a non-empty string"):
        validate_config({"registries": {"docker.io": {"credential_ref": ""}}})
    with pytest.raises(ConfigError, match="must be a non-empty string"):
        validate_config({"registries": {"docker.io": {"mirrors": ["   "]}}})

    # hooks.py lines 468, 471-472, 476, 479-480, 499-501
    cat = _local_catalog(tmp_path / "hcat", hooks=Hooks({"admit": [image_basic_gate]}))
    uri = "image://acme/finance/dev/local-ok"
    local_doc = {
        "kind": "worker",
        "name": "local-ok",
        "image_id": f"sha256:{DIGEST_A}",
        "user": "1000:1000",
        "source": {"kind": "local_daemon", "ref": "local-ok:dev"},
    }
    write_image(cat, uri, local_doc)

    with pytest.raises(AccessDenied, match="requires a logical image:// URI"):
        cat._run("admit", None, parse("local:///x"), lambda r: None, kind="image", manifest=local_doc)
    with pytest.raises(AccessDenied, match="invalid image URI"):
        cat._run(
            "admit", parse("image://acme/bad"), parse("local:///x"), lambda r: None, kind="image", manifest=local_doc
        )
    with pytest.raises(AccessDenied, match="manifest mapping"):
        cat._run("admit", parse(uri), parse("local:///x"), lambda r: None, kind="image", manifest="not-a-dict")
    with pytest.raises(AccessDenied, match="invalid image manifest"):
        cat._run("admit", parse(uri), parse("local:///x"), lambda r: None, kind="image", manifest={"bad": 1})

    fake_local = SimpleNamespace(
        name="local-ok",
        user="1000:1000",
        digest=None,
        image_id=None,
        source=SimpleNamespace(kind="local_daemon", ref="local-ok:dev"),
    )
    import provcat.images as images_mod

    with monkeypatch.context() as mp:
        mp.setattr(images_mod, "parse_image_manifest", lambda *a, **kw: fake_local)
        with pytest.raises(AccessDenied, match="requires an image_id"):
            cat._run("admit", parse(uri), parse("local:///x"), lambda r: None, kind="image", manifest=local_doc)

    # images.py validation & parsing branches
    with pytest.raises(ConfigError, match="unknown keys"):
        parse_image_manifest({**_registry_manifest(), "attestation": {"kind": "none", "bogus": 1}})
    with pytest.raises(ConfigError, match="null or a string"):
        parse_image_manifest(_registry_manifest(wire_protocol=123))
    with pytest.raises(ConfigError, match="sha256:<64 lowercase hex>"):
        parse_image_manifest(_registry_manifest(digest="sha256:bad"))
    with pytest.raises(ConfigError, match="non-empty OCI image reference"):
        canonicalize_external_image_uri("", org="acme", domain="platform", env="dev")
    with pytest.raises(ConfigError, match="invalid slash structure"):
        canonicalize_external_image_uri("docker.io//python:3.13", org="acme", domain="platform", env="dev")
    with pytest.raises(ConfigError, match="empty authority"):
        validate_image_uri(Uri("image", "", ("finance", "prod", "w")))
    with pytest.raises(ConfigError, match="invalid path segment"):
        canonicalize_external_image_uri(f"docker.io/@sha256:{DIGEST_A}", org="acme", domain="platform", env="dev")
    assert (
        canonicalize_external_image_uri("fsouza/fake-gcs-server:1.52.2", org="acme", domain="platform", env="prod")
        == "image://acme/platform/prod/ext/docker.io/fsouza/fake-gcs-server/1.52.2"
    )
    with pytest.raises(ConfigError, match="invalid slash structure"):
        canonicalize_external_image_uri("ghcr.io/", org="acme", domain="platform", env="dev")
    with pytest.raises(ConfigError, match="invalid slash structure"):
        canonicalize_external_image_uri("localhost:5000/", org="acme", domain="platform", env="dev")
    with pytest.raises(ConfigError, match="invalid registry host"):
        canonicalize_external_image_uri("bad..host/repo:v1", org="acme", domain="platform", env="dev")
    with pytest.raises(ConfigError, match="invalid tag"):
        canonicalize_external_image_uri("ghcr.io/org/repo:-bad", org="acme", domain="platform", env="dev")
    with monkeypatch.context() as mp:
        mp.setattr(images_mod, "Uri", lambda *a, **kw: (_ for _ in ()).throw(UriError("forced")))
        with pytest.raises(ConfigError, match="cannot build canonical image URI"):
            canonicalize_external_image_uri("python:3.13-slim", org="acme", domain="platform", env="dev")

    with pytest.raises(ConfigError, match="source.kind"):
        ImageSource(kind="bogus", ref="python:3.13")
    assert ImageSource(kind="registry", ref="python:3.13", registry="index.docker.io").registry == "docker.io"
    with pytest.raises(ConfigError, match="not a valid registry hostname"):
        ImageSource(kind="registry", ref="python:3.13", registry="bad..host")
    with pytest.raises(ConfigError, match="sequence of mirror"):
        ImageSource(kind="registry", ref="python:3.13", mirrors="mirror.gcr.io/a:1")  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="not a valid mirror OCI reference"):
        ImageSource(kind="registry", ref="python:3.13", mirrors=("BAD_HOST/a:1",))
    src_with_cred = ImageSource(kind="registry", ref="ghcr.io/acme/w:1", credential_ref="env:GHCR_TOK")
    assert src_with_cred.to_dict()["credential_ref"] == "env:GHCR_TOK"

    with pytest.raises(ConfigError, match="lineage.source_code is invalid"):
        ImageLineage(source_code="not-a-uri")
    with pytest.raises(ConfigError, match="attestation.kind"):
        ImageAttestation(kind="bogus")
    with pytest.raises(ConfigError, match="attestation.sbom_uri is invalid"):
        ImageAttestation(sbom_uri="not-a-uri")
    with pytest.raises(ConfigError, match="checks\\[\\]\\.hook"):
        AdmissionCheck(hook="", status="passed")
    with pytest.raises(ConfigError, match="checks\\[\\]\\.status"):
        AdmissionCheck(hook="h", status="")
    with pytest.raises(ConfigError, match="checks\\[\\]\\.details"):
        AdmissionCheck(hook="h", status="passed", details=123)  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="admission.checks must be a sequence"):
        ImageAdmission(checks="bad")  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="must be a mapping"):
        ImageAdmission(checks=["bad"])  # type: ignore[list-item]

    with pytest.raises(ConfigError, match="image.yaml kind"):
        ImageManifest(kind="bogus", name="w", source=ImageSource(kind="registry", ref="python:3.13"))
    with pytest.raises(ConfigError, match="image.yaml name"):
        ImageManifest(kind="worker", name="", source=ImageSource(kind="registry", ref="python:3.13"))
    with pytest.raises(ConfigError, match="does not match URI origin"):
        ImageManifest(
            kind="worker",
            name="w",
            uri="image://acme/f/dev/w",
            origin="ext",
            source=ImageSource(kind="registry", ref="python:3.13"),
        )
    with pytest.raises(ConfigError, match="own image.yaml name"):
        ImageManifest(
            kind="worker", name="Bad_Own", origin="own", source=ImageSource(kind="registry", ref="python:3.13")
        )
    with pytest.raises(ConfigError, match="ext image.yaml name"):
        ImageManifest(kind="worker", name="-bad", origin="ext", source=ImageSource(kind="registry", ref="python:3.13"))
    with pytest.raises(ConfigError, match="name '-bad' is invalid"):
        ImageManifest(kind="worker", name="-bad", source=ImageSource(kind="registry", ref="python:3.13"))
    with pytest.raises(ConfigError, match="description must be a string"):
        ImageManifest(kind="worker", name="w", description=123, source=ImageSource(kind="registry", ref="python:3.13"))  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="platforms must be a sequence"):
        ImageManifest(
            kind="worker", name="w", platforms="linux/amd64", source=ImageSource(kind="registry", ref="python:3.13")
        )  # type: ignore[arg-type]

    # parse_image_manifest input error branches
    with pytest.raises(ConfigError, match="invalid image.yaml"):
        parse_image_manifest(b"\xff\xfe")
    with pytest.raises(ConfigError, match="invalid image.yaml"):
        parse_image_manifest(":\n  - [")
    with pytest.raises(ConfigError, match="must be YAML text"):
        parse_image_manifest(12345)  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="YAML mapping"):
        parse_image_manifest("- just\n- a\n- list\n")
    with pytest.raises(ConfigError, match="source must be a mapping"):
        parse_image_manifest({"kind": "worker", "name": "w", "source": "bad"})
    with pytest.raises(ConfigError, match="lineage must be a mapping"):
        parse_image_manifest({**_registry_manifest(), "lineage": "bad"})
    with pytest.raises(ConfigError, match="attestation must be a mapping"):
        parse_image_manifest({**_registry_manifest(), "attestation": "bad"})
    with pytest.raises(ConfigError, match="admission must be a mapping"):
        parse_image_manifest({**_registry_manifest(), "admission": "bad"})
    assert parse_image_manifest(yaml.safe_dump(_registry_manifest())).name == "benefits-worker"

    # _preserve_pin_selector lakefs-style commit segment branch
    assert (
        _preserve_pin_selector(
            "image://acme/f/prod/w",
            Uri("lakefs-acme", "acme-ml-f", (DIGEST_A, "images", "w")),
        )
        == f"image://acme/f/prod/w?at=commit:{DIGEST_A}"
    )

    # _snapshot_and_parse_image error branches (missing, symlink, leaf name mismatch)
    cat2 = _local_catalog(tmp_path / "snapcat")
    with pytest.raises(ConfigError, match="cannot read image manifest"):
        read_image(cat2, "image://acme/finance/prod/missing")
    sym_target = tmp_path / "sym_target.yaml"
    sym_target.write_text("kind: worker\n")
    sym_path = tmp_path / "sym_link.yaml"
    sym_path.symlink_to(sym_target)
    with monkeypatch.context() as mp:
        mp.setattr(
            cat2, "snapshot", lambda u: SimpleNamespace(pinned=parse(f"local:///x?at=commit:{DIGEST_A}"), path=sym_path)
        )
        with pytest.raises(ConfigError, match="not a regular file"):
            read_image(cat2, "image://acme/finance/prod/benefits-worker")

    bad_name_uri = "image://acme/finance/dev/mismatch-leaf"
    cat2.put(f"{bad_name_uri}/image.yaml", yaml.safe_dump(_registry_manifest(name="other-name")).encode("utf-8"))
    cat2.commit(bad_name_uri, "bad name")
    with pytest.raises(ConfigError, match="does not match URI leaf"):
        read_image(cat2, bad_name_uri)
    # _read_image_by_sha256: latest fails parse -> falls through log, skips bad commit, raises
    with pytest.raises(ConfigError, match="matches digest"):
        read_image(cat2, f"{bad_name_uri}?at=sha256:{DIGEST_A}")

    # _read_image_by_sha256 short-circuit when latest IS committed with matching digest
    ok_uri = "image://acme/finance/prod/ok-worker"
    write_image(cat2, ok_uri, _registry_manifest(name="ok-worker", digest=f"sha256:{DIGEST_A}"))
    assert read_image(cat2, f"{ok_uri}?at=sha256:{DIGEST_A}", mode="strict").digest == f"sha256:{DIGEST_A}"

    # _read_image_by_stage resolve error
    with pytest.raises(ConfigError, match="cannot resolve image stage"):
        read_image(cat2, f"{ok_uri}?at=stage:nonexistent")

    # read_image strict unpinned / missing digest
    unv_root = tmp_path / "unv2"
    unv_root.mkdir()
    cat_unv = Catalog(
        {
            "stores": {"local": {"driver": "file", "root": str(unv_root), "versioned": False}},
            "schemes": cat2.config["schemes"],
        },
        cache_root=tmp_path / "unv2_cache",
    )
    write_image(cat_unv, ok_uri, _registry_manifest(name="ok-worker"))
    with pytest.raises(ConfigError, match="strict mode requires a pinned commit"):
        read_image(cat_unv, ok_uri, mode="strict")

    nodig_uri = "image://acme/finance/dev/no-digest"
    pin_nd, _ = write_image(cat2, nodig_uri, _registry_manifest(name="no-digest", digest=None))
    with pytest.raises(ConfigError, match="strict mode requires a sha256 digest"):
        read_image(cat2, pin_nd, mode="strict")

    # write_image leaf mismatch and unexpected StoreError propagation
    with pytest.raises(ConfigError, match="must match URI leaf"):
        write_image(cat2, ok_uri, _registry_manifest(name="different-name"))
    with monkeypatch.context() as mp:
        mp.setattr(cat2, "commit", lambda *a, **kw: (_ for _ in ()).throw(StoreError("disk full")))
        with pytest.raises(StoreError, match="disk full"):
            write_image(cat2, ok_uri, _registry_manifest(name="ok-worker", digest=f"sha256:{DIGEST_B}"))

    # _dynamic_image_roots extra branches: missing scheme, catalog.tenant, missing store, non-static root, errors
    empty_cat = Catalog({}, cache_root=tmp_path / "empty_c")
    assert _dynamic_image_roots(empty_cat) == []

    t_root = tmp_path / "t_store"
    t_root.mkdir()
    t_cfg = {
        "tenants": {"acme": {"stores": {"local-acme": {"driver": "file", "root": str(t_root)}}}},
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "pass_selector": True,
                "tenant": "org",
                "match": {"org": "[a-z0-9]{1,20}"},
                "target": "local-{org}:///images/{org}/{domain}/{env}/{path}",
            },
        },
    }
    t_cat = Catalog(t_cfg, tenant="acme", cache_root=tmp_path / "t_cache")
    (t_root / "images" / "acme" / "finance" / "dev").mkdir(parents=True)
    (t_root / "images" / "acme" / ".hidden").mkdir(parents=True)
    (t_root / "images" / "acme" / "plain_file.txt").write_text("hi")
    assert _dynamic_image_roots(t_cat) == [("image://acme/finance/dev", "scheme")]
    assert _dynamic_image_roots(t_cat, tenant="other") == []
    assert _dynamic_image_roots(t_cat, max_visits=0) == []
    assert _dynamic_image_roots(t_cat, max_visits=1) == []

    # non-static root (e.g. authority placeholder) and list exception
    dyn_auth_cat = Catalog(
        {
            "tenants": {"acme": {"stores": {"local-acme": {"driver": "file", "root": str(t_root)}}}},
            "schemes": {
                "image": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "pass_selector": True,
                    "tenant": "org",
                    "match": {"org": "[a-z0-9]{1,20}"},
                    "target": "local-{org}://{domain}/{env}/{path}",
                },
            },
        },
        tenant="acme",
        cache_root=tmp_path / "t_cache2",
    )
    assert _dynamic_image_roots(dyn_auth_cat) == []
    with monkeypatch.context() as mp:
        mp.setattr(t_cat, "list", lambda *a, **kw: (_ for _ in ()).throw(OSError("boom")))
        assert _dynamic_image_roots(t_cat) == []

    # list_images filtering skip branches (invalid folder, env mismatch, stat error, non-file, bad manifest)
    with monkeypatch.context() as mp:
        mp.setattr(
            images_mod,
            "discover_manifest_folders_detailed",
            lambda *a, **kw: SimpleNamespace(
                folders=(
                    "image://acme/bad",
                    "image://acme/finance/staging/w1",
                    "image://acme/finance/prod/missing-stat",
                    "image://acme/finance/prod/dir-stat",
                    bad_name_uri,
                )
            ),
        )
        orig_stat = cat2.stat

        def _fake_stat(u: str):
            if "missing-stat" in u:
                raise StoreError("gone")
            if "dir-stat" in u:
                return SimpleNamespace(kind="folder")
            return orig_stat(u)

        mp.setattr(cat2, "stat", _fake_stat)
        assert list_images(cat2, env="dev", kind="worker") == []
        assert list_images(cat2, env="prod") == []


def test_pr2_minor_followups_provcat_images_and_registries(tmp_path: Path) -> None:
    """Verify PR 2 provcat minors: Hub alias rejection, deepcopy, ASCII user, whitespace, origin, admit forwarding."""
    from provcat.uri import Selector, Uri

    def _mk_cat(sub: str, extra: dict | None = None, hooks: dict | None = None) -> Catalog:
        sroot = tmp_path / sub / "store"
        sroot.mkdir(parents=True, exist_ok=True)
        cfg = {
            "stores": {"local": {"driver": "file", "root": str(sroot), "versioned": True}},
            "schemes": {
                "image": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///images/{org}/{domain}/{env}/{path}",
                    "pass_selector": True,
                }
            },
            "cache": {"root": str(tmp_path / sub / "cache")},
            **(extra or {}),
        }
        return Catalog(cfg, hooks=hooks)

    # 1. Legacy Docker Hub alias keys rejected in registries: config validation
    with pytest.raises(ConfigError, match="canonical 'docker.io'"):
        _mk_cat("hub_alias", extra={"registries": {"index.docker.io": {"username": "u"}}})

    # 2. Catalog.registry_config returns a deep copy and handles in-memory legacy alias keys
    cat = _mk_cat(
        "deep",
        extra={"registries": {"docker.io": {"username": "u", "mirrors": ["mirror.gcr.io"]}}},
    )
    cfg_copy = cat.registry_config("docker.io")
    assert cfg_copy is not None
    cfg_copy["mirrors"].append("mutated.example")
    assert cat.registry_config("docker.io")["mirrors"] == ["mirror.gcr.io"]

    # 3. _USER_RE ASCII digits, _check_oci_ref_string whitespace, pre-built Uri.selector, unknown origin, falsy fields
    with pytest.raises(ConfigError, match="numeric uid:gid"):
        ImageManifest(
            kind="worker",
            name="u",
            user="\u0661\u0660:\u0661\u0660",
            source=ImageSource(kind="registry", ref="python:3.13"),
        )
    with pytest.raises(ConfigError, match="leading or trailing whitespace"):
        ImageSource(kind="registry", ref=" python:3.13 ")
    bad_uri = Uri(
        scheme="image",
        authority="acme",
        segments=("fin", "dev", "w"),
        selector=Selector(kind="commit", value=""),
    )
    with pytest.raises(ConfigError, match="invalid image URI"):
        validate_image_uri(bad_uri)
    with pytest.raises(ConfigError, match="origin must be"):
        ImageManifest(
            kind="worker",
            name="w",
            origin="bogus",
            source=ImageSource(kind="registry", ref="python:3.13"),
        )
    with pytest.raises(ConfigError, match="mirrors must be a sequence"):
        parse_image_manifest(
            {"kind": "worker", "name": "w", "source": {"kind": "registry", "ref": "python:3.13", "mirrors": ""}}
        )
    with pytest.raises(ConfigError, match="checks must be a sequence"):
        parse_image_manifest(
            {
                "kind": "worker",
                "name": "w",
                "source": {"kind": "registry", "ref": "python:3.13"},
                "admission": {"checks": ""},
            }
        )
    with pytest.raises(ConfigError, match="platforms must be a sequence"):
        parse_image_manifest(
            {"kind": "worker", "name": "w", "platforms": "", "source": {"kind": "registry", "ref": "python:3.13"}}
        )

    # 4. write_image resets stale admission when hooks emit no checks, and forwards policy & registry_credentials
    seen_args: dict[str, object] = {}

    def _capture_hook(ctx, req, nxt):
        seen_args["policy"] = req.args.get("policy")
        seen_args["registry_credentials"] = req.args.get("registry_credentials")
        return nxt(req)

    cat_h = _mk_cat("admit_fwd", hooks={"admit": [_capture_hook]})
    stale_m = ImageManifest(
        kind="worker",
        name="stale",
        digest=f"sha256:{DIGEST_A}",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/stale:v1"),
        admission=ImageAdmission(
            admitted_at="2026-01-01T00:00:00Z",
            checks=(AdmissionCheck(hook="old", status="passed"),),
        ),
    )
    pin, _ = write_image(
        cat_h,
        "image://acme/finance/dev/stale",
        stale_m,
        policy={"dummy": True},
        registry_credentials=("u", "p"),
    )
    assert seen_args == {"policy": {"dummy": True}, "registry_credentials": ("u", "p")}
    reloaded = read_image(cat_h, pin)
    assert reloaded.admission.admitted_at is None and reloaded.admission.checks == ()


def test_pr3_read_image_error_taxonomy_and_strict_write_guard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ImageNotFoundError vs AccessDenied vs ConfigError in read_image and strict write_image."""
    from provcat import AccessDenied, Hooks, ImageNotFoundError, NotFound

    cat = _local_catalog(tmp_path / "cat")

    # 1. Genuine miss raises ImageNotFoundError (subclass of both NotFound and ConfigError)
    with pytest.raises(ImageNotFoundError) as ei_miss:
        read_image(cat, "image://acme/finance/dev/never-existed")
    assert isinstance(ei_miss.value, NotFound) and isinstance(ei_miss.value, ConfigError)

    # 2. Missing folder on ?at=sha256: raises ImageNotFoundError
    with pytest.raises(ImageNotFoundError):
        read_image(cat, f"image://acme/finance/dev/never-existed?at=sha256:{DIGEST_A}")

    # 3. Read-hook AccessDenied propagates directly (direct read, ?at=sha256: latest/log/commit, and ?at=stage:)
    ok_uri = "image://acme/finance/dev/ok-img"
    write_image(cat, ok_uri, _registry_manifest(name="ok-img", digest=f"sha256:{DIGEST_A}"))

    def _deny_snap(ctx, req, nxt):
        raise AccessDenied("blocked snapshot")

    cat_deny_snap = Catalog(cat.config, hooks=Hooks({"snapshot": [_deny_snap]}), cache_root=tmp_path / "c1")
    with pytest.raises(AccessDenied, match="blocked snapshot"):
        read_image(cat_deny_snap, ok_uri)
    with pytest.raises(AccessDenied, match="blocked snapshot"):
        read_image(cat_deny_snap, f"{ok_uri}?at=sha256:{DIGEST_A}")

    def _deny_log(ctx, req, nxt):
        raise AccessDenied("blocked log")

    cat_deny_log = Catalog(cat.config, hooks=Hooks({"log": [_deny_log]}), cache_root=tmp_path / "c2")
    with pytest.raises(AccessDenied, match="blocked log"):
        read_image(cat_deny_log, f"{ok_uri}?at=sha256:{DIGEST_B}")

    # Commit-loop AccessDenied propagation in _read_image_by_sha256
    snap_calls = [0]

    def _deny_second_snap(ctx, req, nxt):
        snap_calls[0] += 1
        if snap_calls[0] >= 2:
            raise AccessDenied("blocked commit snap")
        return nxt(req)

    cat_deny_c = Catalog(cat.config, hooks=Hooks({"snapshot": [_deny_second_snap]}), cache_root=tmp_path / "c3")
    with pytest.raises(AccessDenied, match="blocked commit snap"):
        read_image(cat_deny_c, f"{ok_uri}?at=sha256:{DIGEST_B}")

    # Stage resolve AccessDenied propagation in _read_image_by_stage
    def _deny_resolve(ctx, req, nxt):
        raise AccessDenied("blocked stage resolve")

    cat_deny_st = Catalog(cat.config, hooks=Hooks({"resolve": [_deny_resolve]}), cache_root=tmp_path / "c4")
    with pytest.raises(AccessDenied, match="blocked stage resolve"):
        read_image(cat_deny_st, f"{ok_uri}?at=stage:active")

    # 4. Strict violation (root user / local_daemon) raises plain ConfigError, NOT ImageNotFoundError
    root_uri = "image://acme/finance/dev/root-img"
    write_image(cat, root_uri, _registry_manifest(name="root-img", digest=f"sha256:{DIGEST_A}", user="0:0"))
    with pytest.raises(ConfigError) as ei_strict:
        read_image(cat, root_uri, mode="strict")
    assert not isinstance(ei_strict.value, ImageNotFoundError)

    # 5. ?at=sha256: mismatch on named tag raises ConfigError (protects HEAD); on _digest raises ImageNotFoundError
    with pytest.raises(ConfigError) as ei_tag_mm:
        read_image(cat, f"{ok_uri}?at=sha256:{DIGEST_B}")
    assert not isinstance(ei_tag_mm.value, ImageNotFoundError)

    dig_uri = "image://acme/finance/dev/ext/docker.io/library/python/_digest"
    write_image(
        cat,
        dig_uri,
        _registry_manifest(
            name="_digest",
            digest=f"sha256:{DIGEST_A}",
            source={"kind": "registry", "ref": "docker.io/library/python"},
        ),
    )
    with pytest.raises(ImageNotFoundError):
        read_image(cat, f"{dig_uri}?at=sha256:{DIGEST_B}")

    # Commit-loop missing file (ImageNotFoundError) and catalog.log NotFound with existing manifest -> ConfigError
    with monkeypatch.context() as mp:
        mp.setattr(cat, "log", lambda *a, **kw: (_ for _ in ()).throw(NotFound("no log")))
        with pytest.raises(ConfigError) as ei_log_ex:
            read_image(cat, f"{ok_uri}?at=sha256:{DIGEST_B}")
        assert not isinstance(ei_log_ex.value, ImageNotFoundError)
        with pytest.raises(ImageNotFoundError):
            read_image(cat, f"image://acme/finance/dev/empty-log?at=sha256:{DIGEST_B}")

    # Commit-loop skipping an earlier commit where image.yaml did not exist yet
    other_uri = "image://acme/finance/dev/has-gap"
    cat.put(f"{other_uri}/README.txt", b"first commit without image.yaml\n")
    cat.commit(other_uri, "no image.yaml yet")
    write_image(cat, other_uri, _registry_manifest(name="has-gap", digest=f"sha256:{DIGEST_A}"))
    with pytest.raises(ConfigError) as ei_gap:
        read_image(cat, f"{other_uri}?at=sha256:{DIGEST_B}")
    assert not isinstance(ei_gap.value, ImageNotFoundError)

    # 6. write_image(mode="strict") refuses unversioned file store BEFORE writing bytes + forwards policies
    unv_root = tmp_path / "unv_strict"
    unv_root.mkdir()
    cat_unv = Catalog(
        {
            "stores": {"local": {"driver": "file", "root": str(unv_root), "versioned": False}},
            "schemes": cat.config["schemes"],
        },
        cache_root=tmp_path / "unv_cache",
    )
    with pytest.raises(ConfigError, match="requires a versioned store"):
        write_image(cat_unv, ok_uri, _registry_manifest(name="ok-img", digest=f"sha256:{DIGEST_A}"), mode="strict")
    assert not list(unv_root.rglob("image.yaml"))

    seen_policies: list[Any] = []

    def _capture_policies(ctx, req, nxt):
        seen_policies.append(req.args.get("policies"))
        return nxt(req)

    cat_pol = Catalog(cat.config, hooks=Hooks({"admit": [_capture_policies]}), cache_root=tmp_path / "c5")
    write_image(
        cat_pol,
        "image://acme/finance/dev/pol-img",
        _registry_manifest(name="pol-img", digest=f"sha256:{DIGEST_A}"),
        policies=("p1", "p2"),
    )
    assert seen_policies == [("p1", "p2")]

    # R1 MUST-FIX #1: implicit file store (no driver key) & DEFAULT_STORES["file"] blocked in strict mode
    unv_nodrv = tmp_path / "unv_nodrv"
    unv_nodrv.mkdir()
    cat_nodrv = Catalog(
        {
            "stores": {"file": {"root": str(unv_nodrv), "versioned": False}},
            "schemes": {
                "image": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "file:///i/{org}/{domain}/{env}/{path}",
                    "pass_selector": True,
                }
            },
        },
        cache_root=tmp_path / "c_nodrv",
    )
    with pytest.raises(ConfigError, match="requires a versioned store"):
        write_image(cat_nodrv, ok_uri, _registry_manifest(name="ok-img", digest=f"sha256:{DIGEST_A}"), mode="strict")
    assert not list(unv_nodrv.rglob("image.yaml"))

    unv_default = tmp_path / "unv_default"
    unv_default.mkdir()
    cat_def = Catalog(
        {
            "schemes": {
                "image": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": f"file://{unv_default}/i/{{org}}/{{domain}}/{{env}}/{{path}}",
                    "pass_selector": True,
                }
            }
        },
        cache_root=tmp_path / "c_def",
    )
    with pytest.raises(ConfigError, match="requires a versioned store"):
        write_image(cat_def, ok_uri, _registry_manifest(name="ok-img", digest=f"sha256:{DIGEST_A}"), mode="strict")
    assert not list(unv_default.rglob("image.yaml"))

    # R1 MUST-FIX #2: _digest raises plain ConfigError on malformed HEAD, uncommitted HEAD, or truncated (>64) log
    dig_bad = "image://acme/finance/dev/ext/docker.io/library/bad/_digest"
    cat.put(f"{dig_bad}/image.yaml", b"api_version: bad\n")
    cat.commit(dig_bad, "corrupt _digest")
    with pytest.raises(ConfigError) as ei_dig_bad:
        read_image(cat, f"{dig_bad}?at=sha256:{DIGEST_B}")
    assert not isinstance(ei_dig_bad.value, ImageNotFoundError)

    dig_uncomm = "image://acme/finance/dev/ext/docker.io/library/uncomm/_digest"
    cat.put(
        f"{dig_uncomm}/image.yaml",
        yaml.safe_dump(
            _registry_manifest(
                name="_digest",
                digest=f"sha256:{DIGEST_A}",
                user="0:0",
                source={"kind": "registry", "ref": "docker.io/library/uncomm"},
            )
        ).encode("utf-8"),
    )
    with pytest.raises(ConfigError) as ei_dig_uncomm:
        read_image(cat, f"{dig_uncomm}?at=sha256:{DIGEST_B}")
    assert not isinstance(ei_dig_uncomm.value, ImageNotFoundError)

    from types import SimpleNamespace

    fake_64 = [SimpleNamespace(id=f"{i:064x}") for i in range(64)]
    with monkeypatch.context() as mp:
        mp.setattr(cat, "log", lambda *a, **kw: fake_64)
        with pytest.raises(ConfigError) as ei_trunc:
            read_image(cat, f"{dig_uri}?at=sha256:{DIGEST_B}")
        assert not isinstance(ei_trunc.value, ImageNotFoundError)

    # R2 MUST-FIX #3: ObjectStore-style ?at=version: pin matching commits[0] sha256 -> ImageNotFoundError on miss
    orig_snap = cat.snapshot

    def _version_pinned_snap(u: Any):
        s = orig_snap(u)
        if "?at=commit:" not in str(u):
            return SimpleNamespace(
                pinned=parse(
                    "local:///images/acme/finance/dev/ext/docker.io/library/python/_digest/image.yaml?at=version:etag1"
                ),
                path=s.path,
            )
        return s

    with monkeypatch.context() as mp:
        mp.setattr(cat, "snapshot", _version_pinned_snap)
        with pytest.raises(ImageNotFoundError):
            read_image(cat, f"{dig_uri}?at=sha256:{DIGEST_B}")
        assert read_image(cat, f"{dig_uri}?at=sha256:{DIGEST_A}").digest == f"sha256:{DIGEST_A}"

    # Non-NotFound, non-AccessDenied ProvcatError from snapshot() wraps as plain ConfigError
    from provcat import StoreError

    with monkeypatch.context() as mp:
        mp.setattr(cat, "snapshot", lambda _u: (_ for _ in ()).throw(StoreError("transient io")))
        with pytest.raises(ConfigError, match="transient io") as ei_io:
            read_image(cat, ok_uri)
        assert not isinstance(ei_io.value, ImageNotFoundError)
