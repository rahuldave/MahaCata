"""Unit tests for provc CLI parity commands: config set/delete, log, find, rm --dry-run."""

from __future__ import annotations

import base64
import fcntl
import io
import json
import os
import stat
import sys
from pathlib import Path

import boto3
import pytest
import yaml
from moto import mock_aws

from provcat import Catalog, EtcdConfig, YamlConfig
from provcat.cli import main
from provcat.config import config_delete_impact, validate_config
from provcat.errors import ConfigError
from provcat.uri import parse


def _run_json(capsys: pytest.CaptureFixture[str], argv: list[str]) -> tuple[int, object, str]:
    """Invoke provc main(argv) and parse stdout as JSON when exit code is 0."""
    code = main(argv)
    out = capsys.readouterr()
    parsed = json.loads(out.out) if code == 0 and out.out.strip() else None
    return code, parsed, out.err


def _base_config(root: Path) -> dict:
    """Return a valid baseline provcat configuration rooted at root."""
    return {
        "stores": {
            "local-data": {"driver": "file", "root": str(root)},
            "lakefs-acme": {"driver": "file", "root": str(root)},
        },
        "schemes": {
            "data": {
                "parts": ["org", "name"],
                "rest": "path",
                "target": "local-data:///{org}/{name}/{path}",
                "tenant": "org",
                "match": {"org": "[a-z0-9]+"},
            },
            "experiment": {
                "parts": ["org", "name"],
                "rest": "path",
                "target": "lakefs-{org}:///{org}/experiments/{name}/{path}",
                "tenant": "org",
                "match": {"org": "[a-z0-9]+"},
            },
        },
        "entries": {
            "data://acme/special": {"target": "lakefs-acme:///acme/special/{path}"},
        },
        "stages": {
            "data://acme/special/report": {"prod": "branch:main", "dev": "branch:dev"},
        },
        "projects": {
            "project://acme/finance/dev/q1": {
                "kind": "eval",
                "description": "Quarterly report eval",
                "default_experiment": "experiment://acme/q1",
                "experiments": ["experiment://acme/q1", "data://acme/special/report"],
            }
        },
    }


def test_config_set_store_scheme_entry_stage_and_input_forms(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """config set supports inline JSON/YAML, @file and '-' stdin across all 4 kinds."""
    data_root = tmp_path / "data"
    data_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text("stores: {}\n", encoding="utf-8")

    # 1. Store via inline JSON
    code, out, err = _run_json(
        capsys,
        [
            "--config",
            str(cfg_path),
            "config",
            "set",
            "store",
            "local-fs",
            json.dumps({"driver": "file", "root": str(data_root)}),
        ],
    )
    assert code == 0, err
    assert out == {
        "ok": True,
        "action": "set",
        "kind": "store",
        "section": "stores",
        "key": "local-fs",
        "scope": "shared",
        "source": str(cfg_path),
    }
    assert cfg_path.with_name("provcat.yaml.bak").is_file()

    # 2. Scheme via @file.yaml
    scheme_spec = tmp_path / "scheme.yaml"
    scheme_spec.write_text(
        "parts: [org, name]\nrest: path\ntarget: local-fs:///{org}/{name}/{path}\n",
        encoding="utf-8",
    )
    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "set", "scheme", "data", f"@{scheme_spec}"],
    )
    assert code == 0, err
    assert out["section"] == "schemes"

    # 3. Entry via stdin '-'
    monkeypatch.setattr(sys, "stdin", io.StringIO("target: local-fs:///override/{path}\n"))
    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "set", "entry", "data://acme/special", "-"],
    )
    assert code == 0, err
    assert out["section"] == "entries"

    # 4. Stage via inline YAML
    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "set", "stage", "data://acme/ds", "prod: branch:main"],
    )
    assert code == 0, err
    assert out["section"] == "stages"

    # Verify catalog resolves using the newly written config
    code, resolved, err = _run_json(capsys, ["--config", str(cfg_path), "resolve", "data://acme/special/file.txt"])
    assert code == 0, err
    assert resolved["physical"] == "local-fs:///override/file.txt"


def test_config_set_and_delete_tenant_and_admin_scopes(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """config set/delete writes under tenants.<name> and admin, and refuses --tenant/--admin on schemes."""
    data_root = tmp_path / "data"
    data_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "schemes": {
                    "data": {
                        "parts": ["org", "name"],
                        "rest": "path",
                        "target": "file:///{org}/{name}/{path}",
                        "tenant": "org",
                        "match": {"org": "[a-z0-9]+"},
                    }
                }
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    # Tenant store (subcommand --tenant)
    code, out, err = _run_json(
        capsys,
        [
            "--config",
            str(cfg_path),
            "config",
            "set",
            "store",
            "local-acme",
            json.dumps({"driver": "file", "root": str(data_root)}),
            "--tenant",
            "acme",
        ],
    )
    assert code == 0, err
    assert out["scope"] == "tenant:acme"

    # Tenant entry (top-level --tenant before config)
    code, out, err = _run_json(
        capsys,
        [
            "--config",
            str(cfg_path),
            "--tenant",
            "acme",
            "config",
            "set",
            "entry",
            "data://acme/private",
            json.dumps({"target": "local-acme://acme/private/{path}"}),
        ],
    )
    assert code == 0, err
    assert out["scope"] == "tenant:acme"

    # Admin store
    code, out, err = _run_json(
        capsys,
        [
            "--config",
            str(cfg_path),
            "config",
            "set",
            "store",
            "audit-store",
            json.dumps({"driver": "file", "root": str(data_root)}),
            "--admin",
        ],
    )
    assert code == 0, err
    assert out["scope"] == "admin"

    raw = YamlConfig(cfg_path).raw()
    assert "local-acme" in raw["tenants"]["acme"]["stores"]
    assert "data://acme/private" in raw["tenants"]["acme"]["entries"]
    assert "audit-store" in raw["admin"]["stores"]

    # Refuse --tenant and --admin for scheme
    for flag in (["--tenant", "acme"], ["--admin"]):
        code, _, err = _run_json(
            capsys,
            [
                "--config",
                str(cfg_path),
                "config",
                "set",
                "scheme",
                "extra",
                json.dumps({"parts": ["org"], "target": "file:///{org}"}),
                *flag,
            ],
        )
        assert code == 1
        assert "shared" in err

    # Refuse combining --tenant and --admin, and conflicting --tenant flags
    code, _, err = _run_json(
        capsys,
        [
            "--config",
            str(cfg_path),
            "config",
            "set",
            "store",
            "x-acme",
            json.dumps({"driver": "file"}),
            "--tenant",
            "acme",
            "--admin",
        ],
    )
    assert code == 1
    assert "cannot combine" in err

    code, _, err = _run_json(
        capsys,
        [
            "--config",
            str(cfg_path),
            "--tenant",
            "acme",
            "config",
            "set",
            "store",
            "x-globex",
            json.dumps({"driver": "file"}),
            "--tenant",
            "globex",
        ],
    )
    assert code == 1
    assert "conflicting --tenant" in err

    # Delete admin store cleanly
    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "store", "audit-store", "--admin"],
    )
    assert code == 0, err
    assert out["scope"] == "admin"
    assert "admin" not in YamlConfig(cfg_path).raw()

    # Delete tenant entry then tenant store
    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "entry", "data://acme/private", "--tenant", "acme"],
    )
    assert code == 0, err
    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "store", "local-acme", "--tenant", "acme"],
    )
    assert code == 0, err
    assert "stores" not in YamlConfig(cfg_path).raw()["tenants"]["acme"]


def test_config_set_validation_errors_leave_file_untouched(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invalid specs or config violations fail before saving and do not modify disk."""
    cfg_path = tmp_path / "provcat.yaml"
    original = yaml.safe_dump(_base_config(tmp_path), sort_keys=False)
    cfg_path.write_text(original, encoding="utf-8")

    bad_cases = [
        (["config", "set", "store", "bad", "{invalid: [yaml"], "invalid YAML/JSON"),
        (["config", "set", "store", "bad", "[1, 2, 3]"], "must be a YAML/JSON mapping"),
        (["config", "set", "store", "bad", "@"], "missing file path"),
        (["config", "set", "store", "bad", f"@{tmp_path / 'missing.yaml'}"], "spec file not found"),
        (["config", "set", "store", "bad", '{"driver": "unknown_driver"}'], "unknown driver"),
        (["config", "set", "store", "bad", '{"driver": "file", "bogus": 1}'], "unknown options"),
        (["config", "set", "scheme", "local-data", '{"parts": ["a"], "target": "file:///{a}"}'], "both stores"),
        (["config", "set", "entry", "data://acme/x", '{"target": "ghost://bucket/{path}"}'], "no store named"),
        (["config", "set", "stage", "data://acme/x", '{"prod": "stage:other"}'], "points at another stage"),
        (["config", "set", "stage", "data://acme/x", '{"prod": "badselector"}'], "kind:value"),
        (["config", "set", "store", "wrongname", '{"driver": "file"}', "--tenant", "acme"], "must end with -acme"),
        (["config", "set", "store", "ok", '{"driver": "file"}', "--tenant", ""], "must not be empty"),
    ]
    for cmd, expected_err in bad_cases:
        code, _, err = _run_json(capsys, ["--config", str(cfg_path), *cmd])
        assert code == 1, f"expected failure for {cmd}"
        assert expected_err in err, f"expected {expected_err!r} in {err!r}"
        assert cfg_path.read_text(encoding="utf-8") == original

    # Atomic save failure cleans up temp file and preserves original file
    def _boom(_src, _dst):
        raise OSError("disk full")

    monkeypatch.setattr(os, "replace", _boom)
    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "set", "store", "extra-store", '{"driver": "file"}'],
    )
    assert code == 1
    assert "disk full" in err
    assert list(cfg_path.parent.glob(".provcat-*.tmp")) == []
    assert cfg_path.read_text(encoding="utf-8") == original


def test_config_delete_dry_run_impact_and_safe_removal(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """config delete --dry-run reports impact without touching disk; live delete validates after removal."""
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(_base_config(tmp_path), sort_keys=False), encoding="utf-8")
    before = cfg_path.read_text(encoding="utf-8")

    # 1. Dry-run deleting store lakefs-acme shows dynamic scheme, entry, stages, and project impact
    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "store", "lakefs-acme", "--dry-run"],
    )
    assert code == 0, err
    assert out["dry_run"] is True
    assert out["kind"] == "store"
    assert out["key"] == "lakefs-acme"
    assert out["would_delete"] is True
    assert out["impact"]["schemes"] == ["experiment"]
    assert out["impact"]["entries"] == ["data://acme/special"]
    assert out["impact"]["stages"] == [
        "data://acme/special/report?at=stage:dev",
        "data://acme/special/report?at=stage:prod",
    ]
    assert out["impact"]["projects"] == ["project://acme/finance/dev/q1"]
    assert cfg_path.read_text(encoding="utf-8") == before
    assert not cfg_path.with_name("provcat.yaml.bak").exists()

    # 2. Dry-run deleting scheme 'experiment' shows impacted project
    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "scheme", "experiment", "--dry-run"],
    )
    assert code == 0, err
    assert out["impact"]["projects"] == ["project://acme/finance/dev/q1"]

    # 3. Dry-run deleting entry shows impacted stages and project
    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "entry", "data://acme/special", "--dry-run"],
    )
    assert code == 0, err
    assert out["impact"]["stages"] == [
        "data://acme/special/report?at=stage:dev",
        "data://acme/special/report?at=stage:prod",
    ]
    assert out["impact"]["projects"] == ["project://acme/finance/dev/q1"]

    # 4. Dry-run deleting single stage pointer
    code, out, err = _run_json(
        capsys,
        [
            "--config",
            str(cfg_path),
            "config",
            "delete",
            "stage",
            "data://acme/special/report",
            "--stage",
            "dev",
            "--dry-run",
        ],
    )
    assert code == 0, err
    assert out["stage"] == "dev"
    assert out["impact"]["stages"] == ["data://acme/special/report?at=stage:dev"]

    # 5. Live delete of store still referenced by entry fails validation and leaves file unchanged
    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "store", "lakefs-acme"],
    )
    assert code == 1
    assert "no store named 'lakefs-acme'" in err
    assert cfg_path.read_text(encoding="utf-8") == before

    # 6. Live delete of scheme still referenced by entry fails validation and leaves file unchanged
    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "scheme", "data"],
    )
    assert code == 1
    assert "not a URI of a logical scheme" in err
    assert cfg_path.read_text(encoding="utf-8") == before

    # 7. Delete single stage pointer, then whole stage, then entry, then store cleanly
    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "stage", "data://acme/special/report", "--stage", "dev"],
    )
    assert code == 0, err
    assert list(YamlConfig(cfg_path).raw()["stages"]["data://acme/special/report"]) == ["prod"]

    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "stage", "data://acme/special/report"],
    )
    assert code == 0, err
    assert "stages" not in YamlConfig(cfg_path).raw()

    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "entry", "data://acme/special"],
    )
    assert code == 0, err
    assert "entries" not in YamlConfig(cfg_path).raw()

    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "store", "lakefs-acme"],
    )
    assert code == 0, err
    assert "lakefs-acme" not in YamlConfig(cfg_path).raw()["stores"]

    # 8. Error paths: missing key, --stage on non-stage, scope hint
    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "store", "nonexistent"],
    )
    assert code == 1
    assert "not found" in err

    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "store", "local-data", "--stage", "prod"],
    )
    assert code == 1
    assert "--stage is only valid" in err

    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "store", "local-data", "--admin"],
    )
    assert code == 1
    assert "shared top-level config" in err


def test_config_set_and_delete_over_etcd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """config push, set and delete work atomically against EtcdConfig."""
    kv: dict[str, str] = {}

    def _fake_call(self: EtcdConfig, op: str, body: dict) -> dict:
        if op == "range":
            key = base64.b64decode(body["key"]).decode()
            if key not in kv:
                return {}
            return {
                "kvs": [
                    {
                        "key": body["key"],
                        "value": base64.b64encode(kv[key].encode()).decode(),
                    }
                ]
            }
        if op == "txn":
            for req in body.get("success", []):
                if "request_put" in req:
                    k = base64.b64decode(req["request_put"]["key"]).decode()
                    v = base64.b64decode(req["request_put"]["value"]).decode()
                    kv[k] = v
                elif "request_delete_range" in req:
                    k = base64.b64decode(req["request_delete_range"]["key"]).decode()
                    kv.pop(k, None)
            return {"succeeded": True}
        raise AssertionError(f"unexpected etcd op {op}")

    monkeypatch.setattr(EtcdConfig, "_call", _fake_call)

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text("stores:\n  local-a:\n    driver: file\n", encoding="utf-8")
    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "push", "--to", "etcd://127.0.0.1:2379/test"],
    )
    assert code == 0, err
    assert out["ok"] is True
    assert json.loads(kv["/test/stores"]) == {"local-a": {"driver": "file"}}
    kv.clear()

    code, out, err = _run_json(
        capsys,
        ["--config", "etcd://127.0.0.1:2379/test", "config", "set", "store", "s3-prod", '{"driver": "s3"}'],
    )
    assert code == 0, err
    assert out["ok"] is True
    assert json.loads(kv["/test/stores"]) == {"s3-prod": {"driver": "s3"}}

    code, out, err = _run_json(
        capsys,
        ["--config", "etcd://127.0.0.1:2379/test", "config", "delete", "store", "s3-prod"],
    )
    assert code == 0, err
    assert "/test/stores" not in kv


def test_provc_log_commits_and_limit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """provc log prints newest-first commit dicts, enforces --limit, and rejects unsupported stores."""
    for key, val in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(key, val)

    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="demo")
        s3.put_bucket_versioning(Bucket="demo", VersioningConfiguration={"Status": "Enabled"})

        cfg_path = tmp_path / "provcat.yaml"
        cfg_path.write_text(
            yaml.safe_dump(
                {
                    "schemes": {
                        "app": {
                            "parts": ["org", "name"],
                            "rest": "path",
                            "target": "s3://demo/{ref}/{org}/{name}/{path}",
                            "ref": "main",
                        }
                    }
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        cache_dir = tmp_path / "cache"
        cat = Catalog.open(str(cfg_path), cache_root=cache_dir)
        cat.put("app://acme/bot/a.txt", b"v1")
        c1 = cat.commit("app://acme/bot", "first commit", {"author": "alice"})
        cat.put("app://acme/bot/a.txt", b"v2")
        c2 = cat.commit("app://acme/bot", "second commit", {"author": "bob"})
        cat.put("app://acme/bot/a.txt", b"v3")
        c3 = cat.commit("app://acme/bot", "third commit", {"author": "carol"})

        code, commits, err = _run_json(
            capsys,
            ["--config", str(cfg_path), "--cache", str(cache_dir), "log", "app://acme/bot"],
        )
        assert code == 0, err
        assert [c["id"] for c in commits] == [
            c3.selector.value,  # type: ignore[union-attr]
            c2.selector.value,  # type: ignore[union-attr]
            c1.selector.value,  # type: ignore[union-attr]
        ]
        assert commits[0]["message"] == "third commit"
        assert commits[0]["metadata"]["author"] == "carol"

        code, limited, err = _run_json(
            capsys,
            ["--config", str(cfg_path), "--cache", str(cache_dir), "log", "app://acme/bot", "--limit", "2"],
        )
        assert code == 0, err
        assert len(limited) == 2
        assert [c["id"] for c in limited] == [
            c3.selector.value,  # type: ignore[union-attr]
            c2.selector.value,  # type: ignore[union-attr]
        ]

        code, _, err = _run_json(
            capsys,
            ["--config", str(cfg_path), "--cache", str(cache_dir), "log", "app://acme/bot", "--limit", "0"],
        )
        assert code == 1
        assert "--limit must be at least 1" in err

    plain = tmp_path / "plain.txt"
    plain.write_text("hi", encoding="utf-8")
    code, _, err = _run_json(capsys, ["log", f"file://{plain}"])
    assert code == 1
    assert "has no commit logs" in err


def test_provc_find_logical_physical_file_empty_missing_and_fallback(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """provc find recursively lists sorted file URIs and handles single files, empty dirs, errors and no-fsspec."""
    root = tmp_path / "root"
    (root / "acme" / "ds" / "sub").mkdir(parents=True)
    (root / "acme" / "ds" / "b.txt").write_text("b", encoding="utf-8")
    (root / "acme" / "ds" / "a.txt").write_text("a", encoding="utf-8")
    (root / "acme" / "ds" / "sub" / "c.txt").write_text("c", encoding="utf-8")
    (root / "acme" / "empty").mkdir(parents=True)

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(root)}},
                "schemes": {
                    "data": {
                        "parts": ["org", "name"],
                        "rest": "path",
                        "target": "local:///{org}/{name}/{path}",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    # Logical folder
    code, found, err = _run_json(capsys, ["--config", str(cfg_path), "find", "data://acme/ds"])
    assert code == 0, err
    assert found == [
        "data://acme/ds/a.txt",
        "data://acme/ds/b.txt",
        "data://acme/ds/sub/c.txt",
    ]

    # Single file
    code, found, err = _run_json(capsys, ["--config", str(cfg_path), "find", "data://acme/ds/a.txt"])
    assert code == 0, err
    assert found == ["data://acme/ds/a.txt"]

    # Empty folder
    code, found, err = _run_json(capsys, ["--config", str(cfg_path), "find", "data://acme/empty"])
    assert code == 0, err
    assert found == []

    # Physical file:// folder
    code, found, err = _run_json(capsys, ["find", f"file://{root}/acme/ds"])
    assert code == 0, err
    assert found == [
        f"file://{root}/acme/ds/a.txt",
        f"file://{root}/acme/ds/b.txt",
        f"file://{root}/acme/ds/sub/c.txt",
    ]

    # Missing URI
    code, _, err = _run_json(capsys, ["--config", str(cfg_path), "find", "data://acme/missing"])
    assert code == 1
    assert "provc:" in err

    # Fallback when fsspec is unavailable
    def _no_fs(self, **_kw):
        raise ImportError("no fsspec")

    monkeypatch.setattr(Catalog, "fs", _no_fs)
    code, found, err = _run_json(capsys, ["--config", str(cfg_path), "find", "data://acme/ds"])
    assert code == 0, err
    assert found == [
        "data://acme/ds/a.txt",
        "data://acme/ds/b.txt",
        "data://acme/ds/sub/c.txt",
    ]


def test_provc_rm_dry_run_file_folder_and_errors(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """provc rm --dry-run previews file/folder deletion without modifying anything and refuses invalid targets."""
    folder = tmp_path / "box"
    folder.mkdir()
    target_file = folder / "item.txt"
    target_file.write_text("hello", encoding="utf-8")

    # Dry-run on file leaves file untouched
    code, out, err = _run_json(capsys, ["rm", f"file://{target_file}", "--dry-run"])
    assert code == 0, err
    assert out["dry_run"] is True
    assert out["would_delete"] == f"file://{target_file}"
    assert out["kind"] == "file"
    assert out["size"] == 5
    assert target_file.is_file()

    # Dry-run on folder lists children and leaves folder untouched
    code, out, err = _run_json(capsys, ["rm", f"file://{folder}", "--dry-run"])
    assert code == 0, err
    assert out["dry_run"] is True
    assert out["would_delete"] == f"file://{folder}"
    assert out["kind"] == "folder"
    assert out["count"] == 1
    assert out["entries"][0]["uri"] == f"file://{target_file}"
    assert target_file.is_file()

    # Dry-run on nonexistent URI fails
    code, _, err = _run_json(capsys, ["rm", f"file://{folder}/missing.txt", "--dry-run"])
    assert code == 1
    assert "provc:" in err

    # Dry-run on pinned version fails
    code, _, err = _run_json(capsys, ["rm", f"file://{target_file}?at=commit:abc123", "--dry-run"])
    assert code == 1
    assert "fixed version" in err

    # Dry-run on read-only store fails
    code, _, err = _run_json(capsys, ["rm", "github://org/repo/README.md", "--dry-run"])
    assert code == 1
    assert "cannot be written" in err

    # Actual rm without --dry-run deletes the file
    code, out, err = _run_json(capsys, ["rm", f"file://{target_file}"])
    assert code == 0, err
    assert out == {"deleted": f"file://{target_file}"}
    assert not target_file.exists()


def test_provc_rm_dry_run_logical_uri(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """provc rm --dry-run resolves logical URIs and leaves the underlying file untouched."""
    root = tmp_path / "root"
    target = root / "acme" / "ds" / "keep.txt"
    target.parent.mkdir(parents=True)
    target.write_text("precious", encoding="utf-8")
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(root)}},
                "schemes": {
                    "data": {
                        "parts": ["org", "name"],
                        "rest": "path",
                        "target": "local:///{org}/{name}/{path}",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    code, out, err = _run_json(capsys, ["--config", str(cfg_path), "rm", "data://acme/ds/keep.txt", "--dry-run"])
    assert code == 0, err
    assert out["dry_run"] is True
    assert out["would_delete"] == "data://acme/ds/keep.txt"
    assert out["physical"] == "local:///acme/ds/keep.txt"
    assert out["kind"] == "file"
    assert out["size"] == 8
    assert target.is_file()


def test_config_set_preserves_interpolations_and_refuses_empty_config(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """config set preserves ${...} values and other sections, and refuses read-only built-in defaults."""
    monkeypatch.delenv("UNSET_LAKEFS_ENDPOINT", raising=False)
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "s3-env": {"driver": "s3", "endpoint_url": "${oc.env:UNSET_LAKEFS_ENDPOINT}"},
                },
                "cache": {"root": str(tmp_path / "cache")},
                "projects": {
                    "project://acme/domain/dev/p1": {"kind": "eval", "description": "Kept project"},
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "set", "store", "local-extra", '{"driver": "file"}'],
    )
    assert code == 0, err
    assert out["ok"] is True
    raw = YamlConfig(cfg_path).raw()
    assert raw["stores"]["s3-env"]["endpoint_url"] == "${oc.env:UNSET_LAKEFS_ENDPOINT}"
    assert raw["cache"] == {"root": str(tmp_path / "cache")}
    assert "project://acme/domain/dev/p1" in raw["projects"]

    # No config file in cwd and no PROVCAT_CONFIG -> EmptyConfig is read-only
    empty_dir = tmp_path / "empty_cwd"
    empty_dir.mkdir()
    monkeypatch.chdir(empty_dir)
    monkeypatch.delenv("PROVCAT_CONFIG", raising=False)
    code, _, err = _run_json(capsys, ["config", "set", "store", "local-extra", '{"driver": "file"}'])
    assert code == 1
    assert "read-only" in err


def test_provc_find_pinned_commit_preserves_selector_and_hides_metadata(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """provc find on a pinned S3 commit preserves ?at=commit:... and excludes .provcat metadata."""
    for key, val in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(key, val)

    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="demo")
        s3.put_bucket_versioning(Bucket="demo", VersioningConfiguration={"Status": "Enabled"})

        cfg_path = tmp_path / "provcat.yaml"
        cfg_path.write_text(
            yaml.safe_dump(
                {
                    "schemes": {
                        "dataset": {
                            "parts": ["org", "name"],
                            "rest": "path",
                            "target": "s3://demo/{ref}/{org}/{name}/{path}",
                            "ref": "main",
                        }
                    }
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        cache_dir = tmp_path / "cache"
        cat = Catalog.open(str(cfg_path), cache_root=cache_dir)
        cat.put("dataset://acme/proj/a.txt", b"alpha")
        cat.put("dataset://acme/proj/sub/b.txt", b"beta")
        pinned = cat.commit("dataset://acme/proj", "snapshot v1")
        commit_id = pinned.selector.value  # type: ignore[union-attr]

        pinned_logical = f"dataset://acme/proj?at=commit:{commit_id}"
        code, found, err = _run_json(
            capsys,
            ["--config", str(cfg_path), "--cache", str(cache_dir), "find", pinned_logical],
        )
        assert code == 0, err
        assert found == [
            f"dataset://acme/proj/a.txt?at=commit:{commit_id}",
            f"dataset://acme/proj/sub/b.txt?at=commit:{commit_id}",
        ]


def test_config_set_and_delete_honor_provcat_tenant_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """PROVCAT_TENANT scopes config set/delete to tenants.<name> and blocks --admin escalation."""
    data_root = tmp_path / "data"
    data_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "schemes": {
                    "data": {
                        "parts": ["org", "name"],
                        "rest": "path",
                        "target": "file:///{org}/{name}/{path}",
                        "tenant": "org",
                        "match": {"org": "[a-z0-9]+"},
                    }
                },
                "tenants": {
                    "acme": {
                        "stores": {
                            "local-acme": {"driver": "file", "root": str(data_root)},
                        }
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    monkeypatch.setenv("PROVCAT_TENANT", "acme")

    # Writes under tenants.acme.entries, not top-level shared entries
    code, out, err = _run_json(
        capsys,
        [
            "--config",
            str(cfg_path),
            "config",
            "set",
            "entry",
            "data://acme/private",
            json.dumps({"target": "local-acme://acme/private/{path}"}),
        ],
    )
    assert code == 0, err
    assert out["scope"] == "tenant:acme"
    raw = YamlConfig(cfg_path).raw()
    assert "entries" not in raw
    assert "data://acme/private" in raw["tenants"]["acme"]["entries"]

    # Tenant-scoped shell cannot escalate to --admin
    code, _, err = _run_json(
        capsys,
        [
            "--config",
            str(cfg_path),
            "config",
            "set",
            "store",
            "audit-store",
            json.dumps({"driver": "file", "root": str(data_root)}),
            "--admin",
        ],
    )
    assert code == 1
    assert "cannot combine" in err
    assert "admin" not in YamlConfig(cfg_path).raw()

    # Delete also refuses --admin when PROVCAT_TENANT is set
    code, _, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "store", "local-acme", "--admin"],
    )
    assert code == 1
    assert "cannot combine" in err

    # Delete without flags honors PROVCAT_TENANT and removes from tenants.acme
    code, out, err = _run_json(
        capsys,
        ["--config", str(cfg_path), "config", "delete", "entry", "data://acme/private"],
    )
    assert code == 0, err
    assert out["scope"] == "tenant:acme"
    assert "entries" not in YamlConfig(cfg_path).raw()["tenants"]["acme"]


def test_yaml_config_save_preserves_mode_locks_and_protects_bak(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """YamlConfig.save preserves POSIX file mode, holds advisory flock, and keeps .bak intact on write failure."""
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text("stores:\n  local-a:\n    driver: file\n", encoding="utf-8")
    os.chmod(cfg_path, 0o644)
    assert stat.S_IMODE(cfg_path.stat().st_mode) == 0o644

    source = YamlConfig(cfg_path, writable=True)
    lock_path = cfg_path.with_name("provcat.yaml.lock")

    # Re-entrant locked() + save() preserves 0o644 mode and holds exclusive flock on sibling .lock file
    with source.locked():
        probe_fd = os.open(str(lock_path), os.O_RDWR)
        try:
            with pytest.raises(BlockingIOError):
                fcntl.flock(probe_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(probe_fd)
        source.save({"stores": {"local-a": {"driver": "file"}, "local-b": {"driver": "file"}}})

    assert stat.S_IMODE(cfg_path.stat().st_mode) == 0o644
    assert lock_path.is_file()

    # After exiting locked(), another descriptor can acquire the flock
    probe_fd = os.open(str(lock_path), os.O_RDWR)
    try:
        fcntl.flock(probe_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(probe_fd, fcntl.LOCK_UN)
    finally:
        os.close(probe_fd)

    # A failure during fsync cleans up the temp file and does not clobber existing .bak
    bak_path = cfg_path.with_name("provcat.yaml.bak")
    bak_path.write_text("sentinel-backup\n", encoding="utf-8")
    before = cfg_path.read_text(encoding="utf-8")

    def _fail_fsync(_fd: int) -> None:
        raise OSError("fsync failed")

    monkeypatch.setattr(os, "fsync", _fail_fsync)
    with pytest.raises(OSError, match="fsync failed"):
        source.save({"stores": {"local-c": {"driver": "file"}}})

    assert bak_path.read_text(encoding="utf-8") == "sentinel-backup\n"
    assert cfg_path.read_text(encoding="utf-8") == before
    assert list(cfg_path.parent.glob(".provcat-*.tmp")) == []


def test_config_delete_scope_hints_missing_targets_and_last_stage(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """config delete gives admin/tenant scope hints, handles missing scopes/keys/stages, and prunes last stage."""
    data_root = tmp_path / "data"
    data_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "local-data": {"driver": "file", "root": str(data_root)},
                },
                "schemes": {
                    "data": {
                        "parts": ["org", "name"],
                        "rest": "path",
                        "target": "local-data:///{org}/{name}/{path}",
                        "tenant": "org",
                        "match": {"org": "[a-z0-9]+"},
                    }
                },
                "stages": {
                    "data://acme/ds": {"prod": "branch:main"},
                },
                "admin": {
                    "stores": {
                        "audit-store": {"driver": "file", "root": str(data_root)},
                    }
                },
                "tenants": {
                    "acme": {
                        "stores": {
                            "local-acme": {"driver": "file", "root": str(data_root)},
                        }
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    # Deleting from shared scope hints when key lives in admin or tenants.<name>
    code, _, err = _run_json(capsys, ["--config", str(cfg_path), "config", "delete", "store", "audit-store"])
    assert code == 1
    assert "admin (pass --admin)" in err

    code, _, err = _run_json(capsys, ["--config", str(cfg_path), "config", "delete", "store", "local-acme"])
    assert code == 1
    assert "tenants.acme (pass --tenant acme)" in err

    # Unknown tenant, missing key in existing admin/tenant scopes, and missing stage name
    code, _, err = _run_json(
        capsys, ["--config", str(cfg_path), "config", "delete", "store", "local-acme", "--tenant", "ghost"]
    )
    assert code == 1
    assert "tenant 'ghost' not found" in err

    code, _, err = _run_json(capsys, ["--config", str(cfg_path), "config", "delete", "store", "nonexistent", "--admin"])
    assert code == 1
    assert "not found in admin.stores" in err

    code, _, err = _run_json(
        capsys, ["--config", str(cfg_path), "config", "delete", "store", "nonexistent", "--tenant", "acme"]
    )
    assert code == 1
    assert "not found in tenants.acme.stores" in err

    code, _, err = _run_json(
        capsys, ["--config", str(cfg_path), "config", "delete", "stage", "data://acme/ds", "--stage", "ghost"]
    )
    assert code == 1
    assert "stage 'ghost' not found for data://acme/ds" in err

    # Deleting the last remaining stage pointer removes the URI entry and empty stages section
    code, out, err = _run_json(
        capsys, ["--config", str(cfg_path), "config", "delete", "stage", "data://acme/ds", "--stage", "prod"]
    )
    assert code == 0, err
    assert out["stage"] == "prod"
    assert "stages" not in YamlConfig(cfg_path).raw()


def test_provc_find_fallback_single_file_and_skips_meta(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """provc find fallback (without fsspec) handles single files and skips .provcat metadata entries."""
    root = tmp_path / "root"
    (root / "acme" / "ds" / ".provcat").mkdir(parents=True)
    (root / "acme" / "ds" / ".provcat" / "commits.json").write_text("{}", encoding="utf-8")
    (root / "acme" / "ds" / "a.txt").write_text("a", encoding="utf-8")

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(root)}},
                "schemes": {
                    "data": {
                        "parts": ["org", "name"],
                        "rest": "path",
                        "target": "local:///{org}/{name}/{path}",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    def _no_fs(self, **_kw):
        raise ImportError("no fsspec")

    monkeypatch.setattr(Catalog, "fs", _no_fs)

    code, found, err = _run_json(capsys, ["--config", str(cfg_path), "find", "data://acme/ds/a.txt"])
    assert code == 0, err
    assert found == ["data://acme/ds/a.txt"]

    code, found, err = _run_json(capsys, ["--config", str(cfg_path), "find", "data://acme/ds"])
    assert code == 0, err
    assert found == ["data://acme/ds/a.txt"]


def test_yaml_config_locked_closes_fd_when_flock_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """YamlConfig.locked closes the opened lock file descriptor when fcntl.flock raises."""
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text("stores: {}\n", encoding="utf-8")
    source = YamlConfig(cfg_path, writable=True)

    captured_fds: list[int] = []

    def _fail_flock(fd: int, _op: int) -> None:
        captured_fds.append(fd)
        raise OSError("flock failed")

    monkeypatch.setattr(fcntl, "flock", _fail_flock)

    with pytest.raises(OSError, match="flock failed"):
        with source.locked():
            pass

    assert len(captured_fds) == 1
    with pytest.raises(OSError):
        os.fstat(captured_fds[0])


def test_validate_config_and_delete_impact_edge_cases() -> None:
    """validate_config rejects malformed names/sections and config_delete_impact matches direct/malformed targets."""
    impact = config_delete_impact(
        {
            "schemes": {
                "plain": {"target": "local:///{a}"},
                "broken": {"target": "not-a-uri"},
            }
        },
        "store",
        "local",
    )
    assert impact["schemes"] == ["plain"]

    bad_configs = [
        ({"schemes": {"BAD_SCHEME": {"parts": ["a"], "target": "file:///{a}"}}}, "invalid scheme name"),
        ({"stores": {"BAD_STORE": {"driver": "file"}}}, "invalid store name"),
        ({"stores": {"local": "not-a-dict"}}, "must be a mapping"),
        (
            {"stores": {"s3-env": {"driver": "bogus_driver", "endpoint_url": "${oc.env:UNSET_VAR}"}}},
            "unknown driver 'bogus_driver'",
        ),
        ({"stages": {parse("file:///a/b"): {"prod": "branch:main"}}}, "must be a URI string"),
        ({"stages": {"file:///a/b?at=branch:main": {"prod": "branch:main"}}}, r"must not carry \?at="),
        ({"stages": {"file:///a/b": "not-a-dict"}}, "must be a mapping"),
        ({"stages": {"file:///a/b": {"": "branch:main"}}}, "stage name must be a non-empty string"),
        ({"stages": {"file:///a/b": {"prod": ""}}}, "selector must be a non-empty string"),
        ({"cache": {"root": "/tmp/cache", "extra": 1}}, "unknown keys"),
    ]
    for cfg, pattern in bad_configs:
        with pytest.raises(ConfigError, match=pattern):
            validate_config(cfg)
