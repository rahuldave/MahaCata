"""Unit tests for provcat.discover shared bounded manifest-folder discovery."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import yaml

from provcat import (
    Catalog,
    ManifestDiscovery,
    YamlConfig,
    discover_manifest_folders,
    discover_manifest_folders_detailed,
)
from provcat.discover import _encode_logical_uri, _matches_prefix, _scheme_static_root


def _make_catalog(tmp_path: Path) -> Catalog:
    root = tmp_path / "store"
    root.mkdir(parents=True, exist_ok=True)
    cfg = tmp_path / "provcat.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(root)}},
                "schemes": {
                    "model": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///models/{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    },
                    "experiment": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///experiments/{env}/{org}/{domain}/{path}",
                        "tenant": "org",
                    },
                },
                "entries": {
                    "model://acme/fin/dev/explicit/model.yaml": {
                        "target": "local:///explicit/model.yaml",
                    },
                    "model://acme/fin/dev/folder-entry/": {
                        "target": "local:///folder-entry/",
                    },
                    "experiment://acme/fin/dev/other": {
                        "target": "local:///other/x",
                    },
                },
                "tenants": {"acme": {}, "beta": {}},
                "cache": {"root": str(tmp_path / "cache")},
            }
        ),
        encoding="utf-8",
    )
    return Catalog.open(YamlConfig(cfg, writable=True))


def test_discover_helpers_and_scheme_static_root() -> None:
    """Cover prefix matching, URI encoding and _scheme_static_root edge cases."""
    assert _matches_prefix("model://acme/a/b", None) is True
    assert _matches_prefix("model://acme/a/b", "model://acme/a") is True
    assert _matches_prefix("model://acme/ab", "model://acme/a") is False
    assert _encode_logical_uri("model", ()) == "model://"
    assert _encode_logical_uri("model", ("acme",)) == "model://acme"
    assert _encode_logical_uri("model", ("acme", "fin")) == "model://acme/fin"

    assert _scheme_static_root("not-a-uri") == (None, [])
    assert _scheme_static_root("local:///plain/root") == ("local:///plain/root", [])
    assert _scheme_static_root("{s}://host/{org}/{path}") == (None, [])
    assert _scheme_static_root("s3://{b}/{org}/{path}") == (None, [])
    assert _scheme_static_root("s3://bucket/bad-{org}/{path}") == (None, [])
    assert _scheme_static_root("s3://bucket/{org}/models/{name}/{path}") == (None, [])
    assert _scheme_static_root("s3://bucket/{org}/bad-{name}/{path}") == (None, [])
    assert _scheme_static_root("123://bucket/{org}/{path}") == (None, [])
    assert _scheme_static_root("s3://bucket/{ref}/m/{org}/{path}", default_ref="main", rest_name="path") == (
        "s3://bucket/main/m",
        ["org"],
    )
    assert _scheme_static_root("local:///m//{org}/{domain}/{path}", rest_name="path") == (
        "local:///m",
        ["org", "domain"],
    )
    assert _scheme_static_root("local:///{org}/{path}", rest_name="path") == ("local://", ["org"])


def test_discover_manifest_folders_entries_schemes_caps_and_guards(tmp_path: Path) -> None:
    """discover_manifest_folders handles entries, reordered scheme placeholders, tenant filter, caps and guards."""
    cat = _make_catalog(tmp_path)
    cat.put("model://acme/fin/dev/explicit/model.yaml", b"provider: openai\n")
    (tmp_path / "store" / "folder-entry").mkdir(parents=True, exist_ok=True)
    (tmp_path / "store" / "folder-entry" / "model.yaml").write_text("provider: openai\n", encoding="utf-8")
    cat.put("model://acme/fin/dev/m1/model.yaml", b"provider: openai\n")
    cat.put("model://beta/fin/dev/m2/model.yaml", b"provider: openai\n")
    cat.put("experiment://acme/fin/dev/e1/experiment.yaml", b"kind: agent-eval\n")

    # Add stray file and .provcat directory under store root to verify filtering.
    store_root = tmp_path / "store"
    (store_root / "models" / "stray.txt").write_text("x", encoding="utf-8")
    (store_root / "models" / ".provcat").mkdir(parents=True, exist_ok=True)
    (store_root / "models" / "acme" / "fin" / "dev" / ".provcat").mkdir(parents=True, exist_ok=True)
    (store_root / "models" / "acme" / "fin" / "dev" / ".provcat" / "model.yaml").write_text("ignored", encoding="utf-8")

    # Full discovery across entries + scheme roots
    all_models = discover_manifest_folders(cat, "model", "model.yaml")
    assert all_models == [
        "model://acme/fin/dev/explicit",
        "model://acme/fin/dev/folder-entry",
        "model://acme/fin/dev/m1",
        "model://beta/fin/dev/m2",
    ]

    # Prefix filtering (including invalid prefix ignored gracefully)
    acme_models = discover_manifest_folders(cat, "model", "model.yaml", prefix="model://acme/fin/dev/m1")
    assert acme_models == ["model://acme/fin/dev/m1"]
    assert discover_manifest_folders(cat, "model", "model.yaml", prefix="not-a-uri://bad?x") == []

    # Reordered placeholders ({env}/{org}/{domain}) map back to parts order
    exps = discover_manifest_folders(cat, "experiment", "experiment.yaml")
    assert exps == ["experiment://acme/fin/dev/e1"]

    # Tenant-scoped catalog filters entries, prefix, extra_roots and scheme roots to matching tenant
    tenant_cat = Catalog.open(YamlConfig(tmp_path / "provcat.yaml", writable=False), tenant="acme")
    tenant_models = discover_manifest_folders_detailed(
        tenant_cat,
        "model",
        "model.yaml",
        extra_roots=[
            ("model://acme/fin/dev", "scheme"),
            ("model://beta/fin/dev", "scheme"),
            (":::bad-extra", "scheme"),
        ],
    )
    assert "model://beta/fin/dev/m2" not in tenant_models.folders
    assert "model://acme/fin/dev/m1" in tenant_models.folders
    assert all("beta" not in r for r, _ in tenant_models.roots)

    # Tenant filter also enforced on explicit entries from config_view and resolver fallback
    beta_entry_view = {
        "entries": {
            "model://beta/fin/dev/secret/model.yaml": {},
            "model://acme/fin/dev/explicit/model.yaml": {},
        },
        "schemes": cat.config["schemes"],
    }
    assert discover_manifest_folders(tenant_cat, "model", "model.yaml", config_view=beta_entry_view) == [
        "model://acme/fin/dev/explicit",
        "model://acme/fin/dev/m1",
    ]
    cat.tenant = "acme"
    try:
        assert "model://beta/fin/dev/m2" not in discover_manifest_folders(cat, "model", "model.yaml")
    finally:
        cat.tenant = None

    # Detailed discovery with extra_roots, safe_check refusal, and max_items truncation
    def _block_beta(uri: str) -> None:
        if "beta" in uri:
            raise PermissionError("blocked")

    det = discover_manifest_folders_detailed(
        cat,
        "model",
        "model.yaml",
        extra_roots=[("model://acme/fin/dev", "scheme"), ("model://beta/fin/dev", "scheme")],
        safe_check=_block_beta,
    )
    assert isinstance(det, ManifestDiscovery)
    assert "model://beta/fin/dev/m2" not in det.folders
    assert "model://acme/fin/dev/m1" in det.folders

    capped = discover_manifest_folders_detailed(cat, "model", "model.yaml", max_items=1, max_visits=1)
    assert capped.truncated is True
    assert len(capped.folders) <= 1

    # Resolver fallback when config_view is empty, plus bad entry key in config_view
    resolver_only = discover_manifest_folders_detailed(cat, "model", "model.yaml", config_view={})
    assert "model://acme/fin/dev/explicit" in resolver_only.folders
    bad_entry_res = discover_manifest_folders(
        cat, "model", "model.yaml", config_view={"entries": {"bad-entry-uri": {}}}
    )
    assert bad_entry_res == ["model://acme/fin/dev/m1", "model://beta/fin/dev/m2"]

    # Non-mapping spec object with invalid target returns cleanly
    bad_cat = SimpleNamespace(
        fs=lambda register=False: SimpleNamespace(find=lambda *_a, **_k: []),
        config={},
        resolver=SimpleNamespace(
            entries={("other", "a"): None, ("model", "acme", "bad", "model.yaml"): None},
            specs={"model": SimpleNamespace(parts=("org",), target="not-a-uri", tenant=None, rest=None, ref=None)},
        ),
        tenant=None,
        list=lambda _u: (_ for _ in ()).throw(OSError("boom")),
    )
    assert discover_manifest_folders(bad_cat, "model", "model.yaml") == ["model://acme/bad"]


def test_discover_edge_cases_and_truncation(tmp_path: Path) -> None:
    """Cover scheme error paths, invalid find entries, safe_check on files, and all cap branches."""
    cat = _make_catalog(tmp_path)
    cat.put("model://acme/fin/dev/m1/model.yaml", b"provider: openai\n")
    cat.put("model://acme/fin/dev/m2/model.yaml", b"provider: openai\n")

    # safe_check allows root but blocks a specific manifest file inside _record
    det_file_block = discover_manifest_folders_detailed(
        cat,
        "model",
        "model.yaml",
        extra_roots=[("model://acme/fin/dev", "scheme"), ("model://acme/fin/dev", "scheme")],
        safe_check=lambda u: (_ for _ in ()).throw(PermissionError("no m2")) if "m2/model.yaml" in u else None,
    )
    assert det_file_block.folders == ("model://acme/fin/dev/explicit", "model://acme/fin/dev/m1")

    # Truncation in extra_roots and in fs.find loop (2 models under 1 root with max_items=1)
    det_extra_cap = discover_manifest_folders_detailed(
        cat,
        "model",
        "model.yaml",
        config_view={"entries": {"other://x/y": {}}},
        extra_roots=[("model://acme/fin/dev", "scheme"), ("model://beta/fin/dev", "scheme")],
        max_items=1,
    )
    assert det_extra_cap.truncated is True
    assert det_extra_cap.folders == ("model://acme/fin/dev/m1",)

    # Truncation inside _record from explicit manifest entries + seen_roots cap from multiple folder entries
    det_entry_cap = discover_manifest_folders_detailed(
        cat,
        "model",
        "model.yaml",
        config_view={
            "entries": {
                "model://acme/fin/dev/a/model.yaml": {},
                "model://acme/fin/dev/b/model.yaml": {},
            }
        },
        max_items=1,
    )
    assert det_entry_cap.truncated is True
    assert det_entry_cap.folders == ("model://acme/fin/dev/a",)

    det_roots_cap = discover_manifest_folders_detailed(
        cat,
        "model",
        "model.yaml",
        config_view={
            "entries": {
                "model://acme/fin/dev/root1": {},
                "model://acme/fin/dev/root2": {},
            }
        },
        max_items=1,
    )
    assert det_roots_cap.truncated is True

    # Scheme roots pushing candidate_roots past max_items
    det_scheme_cap = discover_manifest_folders_detailed(
        cat,
        "model",
        "model.yaml",
        config_view={
            "entries": {"model://acme/fin/dev/root1": {}},
            "schemes": cat.config["schemes"],
        },
        max_items=1,
    )
    assert det_scheme_cap.truncated is True

    # Synthetic catalog covering missing parts, bad URIs in find, and exact-fit max_items
    empty_parts_cat = SimpleNamespace(
        fs=lambda register=False: SimpleNamespace(
            find=lambda *_a, **_k: [
                "model://acme/fin/dev/.provcat/model.yaml",
                ":::invalid/model.yaml",
                "model://onlyauth/model.yaml",
                "model://acme/fin/dev/ok/model.yaml",
                "model://acme/fin/dev/ok/model.yaml",
            ]
        ),
        config={
            "schemes": {
                "model": {"parts": ["org", "env"], "target": "local:///x/{org}/{path}", "rest": "path"},
            }
        },
        resolver=SimpleNamespace(entries={}, specs={}),
        tenant=None,
        list=lambda _u: [],
    )
    res = discover_manifest_folders_detailed(
        empty_parts_cat,
        "model",
        "model.yaml",
        extra_roots=[("model://acme/fin/dev", "scheme")],
        max_items=1,
    )
    assert res.folders == ("model://acme/fin/dev/ok",)
    assert res.truncated is False

    # Scheme whose target omits one OR all of its declared parts returns [] cleanly without corrupting URIs
    assert discover_manifest_folders(empty_parts_cat, "model", "model.yaml") == []

    omits_all_root = tmp_path / "omits_all_store"
    (omits_all_root / "acme" / "sub").mkdir(parents=True)
    (omits_all_root / "acme" / "sub" / "model.yaml").write_text("provider: openai\n", encoding="utf-8")
    (omits_all_root / "beta" / "secret").mkdir(parents=True)
    (omits_all_root / "beta" / "secret" / "model.yaml").write_text("provider: openai\n", encoding="utf-8")
    omits_all_cfg = tmp_path / "omits_all.yaml"
    omits_all_cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(omits_all_root)}},
                "schemes": {
                    "model": {
                        "parts": ["org"],
                        "rest": "path",
                        "target": "local:///{path}",
                        "tenant": "org",
                    }
                },
                "tenants": {"acme": {}, "beta": {}},
                "cache": {"root": str(tmp_path / "omits_all_cache")},
            }
        ),
        encoding="utf-8",
    )
    omits_all_cat = Catalog.open(YamlConfig(omits_all_cfg, writable=False), tenant="acme")
    assert discover_manifest_folders(omits_all_cat, "model", "model.yaml") == []

    # Empty parts returns [] directly via scheme path
    no_parts_cat = SimpleNamespace(
        fs=lambda register=False: SimpleNamespace(find=lambda *_a, **_k: []),
        config={"schemes": {"model": {"parts": [], "target": "local:///x"}}},
        resolver=SimpleNamespace(entries={}, specs={}),
        tenant=None,
        list=lambda _u: [],
    )
    assert discover_manifest_folders(no_parts_cat, "model", "model.yaml") == []

    # 1-part logical scheme discovers model://acme cleanly and enforces tenant filtering
    one_part_cat = SimpleNamespace(
        fs=lambda register=False: SimpleNamespace(
            find=lambda *_a, **_k: ["model://acme/model.yaml", "model://beta/model.yaml"]
        ),
        config={
            "schemes": {
                "model": {
                    "parts": ["org"],
                    "rest": "path",
                    "target": "local:///m/{org}/{path}",
                    "tenant": "org",
                }
            }
        },
        resolver=SimpleNamespace(
            entries={
                ("model", "acme", "model.yaml"): None,
                ("model", "beta", "model.yaml"): None,
                ("model", ".."): None,
            },
            specs={},
        ),
        tenant="acme",
        list=lambda _u: [],
    )
    one_res = discover_manifest_folders_detailed(
        one_part_cat,
        "model",
        "model.yaml",
        extra_roots=[("model://acme", "scheme")],
    )
    assert one_res.folders == ("model://acme",)
    assert one_res.truncated is False

    # List raising OSError and child with empty segments in _enumerate_scheme_roots
    err_cat = SimpleNamespace(
        fs=lambda register=False: SimpleNamespace(find=lambda *_a, **_k: []),
        config={
            "schemes": {
                "model": {
                    "parts": ["org", "env"],
                    "rest": "path",
                    "target": "local:///m/{org}/{env}/{path}",
                }
            }
        },
        resolver=SimpleNamespace(entries={}, specs={}),
        tenant=None,
        list=lambda u: (
            [
                SimpleNamespace(uri=SimpleNamespace(segments=()), kind="folder"),
                SimpleNamespace(uri=SimpleNamespace(segments=("acme",)), kind="folder"),
            ]
            if u == "local:///m"
            else (_ for _ in ()).throw(OSError("transient"))
        ),
    )
    assert discover_manifest_folders(err_cat, "model", "model.yaml") == []
