"""Comprehensive tests for Phase 2 provui catalog, app://, lineage APIs and hardening."""

from __future__ import annotations

import base64
from pathlib import Path

import boto3
import httpx
import pytest
import yaml
from fastapi import APIRouter
from moto import mock_aws

import provui.cli as provui_cli
from provcat import Catalog, EmptyConfig, Hooks, YamlConfig
from provcat.hooks import AccessDenied
from provcat.uri import parse
from provevi import EvidenceEvent, SqliteStore, sha256_bytes
from provrun.access import Grant
from provui import (
    ActionRequest,
    AllowAllBroker,
    AppConfig,
    ConfigError,
    PasswordFileAuthProvider,
    RouteGuardError,
    add_user,
    create_app,
    create_app_from_env,
    load_users_file,
    sanitize_store_options,
)

SECRET = "phase2-test-secret-0123456789abcdef"


def _make_provider(tmp_path: Path) -> tuple[PasswordFileAuthProvider, dict[str, str]]:
    users_file = tmp_path / "users.yaml"
    rec = add_user(
        users_file,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="correct-horse-battery",
    )
    provider = PasswordFileAuthProvider(users_file=users_file, session_secret=SECRET)
    token = provider.issue_bearer_token(rec.principal)
    return provider, {"Authorization": f"Bearer {token}"}


def _write_lineage_db(tmp_path: Path, staged_uri: str, pinned_uri: str) -> Path:
    db_path = tmp_path / "evidence.db"
    store = SqliteStore(db_path, create=True)
    run_folder = tmp_path / "runs" / "run-001"
    (run_folder / "evidence").mkdir(parents=True)
    writer = store.open_run("run-001", run_folder / "evidence")
    prev = None
    events = [
        (
            "run_created",
            {
                "org": "acme",
                "domain": "risk",
                "env": "dev",
                "mode": "strict",
                "agent": "qa-agent",
                "backend": "litellm",
                "spec": {"name": "qa-agent", "backend": "litellm", "model": "m"},
            },
        ),
        (
            "input_staged",
            (staged_uri, pinned_uri),
            {
                "sha256": "a" * 64,
                "agent_path": "/input/report.txt",
            },
        ),
        ("run_completed", ("run://acme/risk/dev/run-001",), {}),
    ]
    for seq, item in enumerate(events):
        if len(item) == 2:
            etype, data = item
            refs = ("run://acme/risk/dev/run-001",)
        else:
            etype, refs, data = item
        line = EvidenceEvent(
            "run-001",
            seq,
            f"2026-11-10T00:00:0{seq}.000000Z",
            etype,
            "RunContext",
            "alice@example.com",
            refs,
            data,
            None,
            "observed",
            prev,
        ).line()
        writer.append(line)
        prev = sha256_bytes(line.encode())
    writer.close()
    writer.seal(
        {"run_id": "run-001", "events": len(events), "last": prev, "payloads": [], "complete": True, "problems": []}
    )
    return db_path


class _SelectiveDenyBroker(AllowAllBroker):
    """Test broker that denies actions on any resource containing 'forbidden'."""

    name = "selective_deny"

    def decide_action(self, req: ActionRequest) -> Grant:
        if "forbidden" in req.resource:
            return Grant(
                id="grant-deny-body",
                uri=req.resource,
                mode=req.mode or req.action,
                decision="deny",
                reason="blocked by selective broker",
                expires_at=None,
                policy="selective",
            )
        return super().decide_action(req)


def test_sanitize_store_options_and_phase1_hardening(tmp_path: Path) -> None:
    sanitized = sanitize_store_options(
        {
            "endpoint_url": "https://user:pass@lakefs.example.com:8443/api",
            "ipv6_url": "https://user:pass@[::1]:9000/api",
            "plain_url": "https://plain.example.com/api",
            "no_userinfo_at": "https://example.com/path@v1",
            "secret_key": "topsecret",
            "root": "/var/lib/provcat/data",
            "nested": {"api_token": "tok-123", "region": "us-east-1"},
            "timeout": 10,
        }
    )
    assert sanitized["endpoint_url"] == "https://***@lakefs.example.com:8443/api"
    assert sanitized["ipv6_url"] == "https://***@[::1]:9000/api"
    assert sanitized["plain_url"] == "https://plain.example.com/api"
    assert sanitized["no_userinfo_at"] == "https://example.com/path@v1"
    assert sanitized["secret_key"] == "***"
    assert sanitized["root"] == "(rooted)"
    assert sanitized["nested"] == {"api_token": "***", "region": "us-east-1"}
    assert sanitized["timeout"] == 10

    # Forged _provui_spa_fallback attribute must NOT bypass verify_route_guards.
    provider, _ = _make_provider(tmp_path)
    spoof = APIRouter()

    async def evil() -> dict[str, str]:
        return {"leak": "yes"}

    setattr(evil, "_provui_spa_fallback", True)
    spoof.add_api_route("/api/v1/spoofed", evil, methods=["GET"])
    with pytest.raises(RouteGuardError, match="/api/v1/spoofed"):
        create_app(auth_provider=provider, extra_routers=[spoof])

    # load_users_file rejects null/non-string fields and falsy non-list groups.
    bad_users = tmp_path / "bad-users.yaml"
    pw_hash = "scrypt$16384$8$1$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
    bad_users.write_text(
        yaml.safe_dump(
            {"users": [{"id": None, "actor": "a@b", "org": "acme", "roles": ["user"], "password_hash": pw_hash}]}
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="id, actor and org as strings"):
        load_users_file(bad_users)

    bad_users.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "u1",
                        "actor": "a@b",
                        "org": "acme",
                        "display_name": 123,
                        "roles": ["user"],
                        "password_hash": pw_hash,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="display_name as a string"):
        load_users_file(bad_users)

    bad_users.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "u1",
                        "actor": "a@b",
                        "org": "acme",
                        "roles": ["user"],
                        "groups": "",
                        "password_hash": pw_hash,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="groups as a list"):
        load_users_file(bad_users)

    # Port bounds validation.
    with pytest.raises(ConfigError, match="between 1 and 65535"):
        AppConfig.from_env(
            {"PROVUI_USERS_FILE": str(tmp_path / "users.yaml"), "PROVUI_SESSION_SECRET": SECRET, "PROVUI_PORT": "70000"}
        )


def test_app_config_and_cli_phase2_options(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    users_file = tmp_path / "users.yaml"
    add_user(
        users_file,
        user_id="bob",
        actor="bob@example.com",
        display_name="Bob",
        org="acme",
        roles=["systems"],
        password="secret-password",
    )
    cfg_file = tmp_path / "provcat.yaml"
    cfg_file.write_text("stores: {}\n", encoding="utf-8")
    db_path = _write_lineage_db(tmp_path, "data://acme/a", "s3://b/a?at=version:1")

    app = create_app_from_env(
        {
            "PROVUI_USERS_FILE": str(users_file),
            "PROVUI_SESSION_SECRET": SECRET,
            "PROVUI_CATALOG_CONFIG": str(cfg_file),
            "PROVUI_CATALOG_WRITABLE": "true",
            "PROVUI_CATALOG_CACHE": str(tmp_path / "cache"),
            "PROVUI_EVIDENCE_DB": str(db_path),
        }
    )
    assert app.state.catalog_source.writable is True
    assert app.state.evidence_store is not None

    # Invalid catalog YAML fails fast at startup.
    bad_cfg = tmp_path / "bad.yaml"
    bad_cfg.write_text("unknown_top: 1\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="invalid PROVUI_CATALOG_CONFIG"):
        create_app_from_env(
            {
                "PROVUI_USERS_FILE": str(users_file),
                "PROVUI_SESSION_SECRET": SECRET,
                "PROVUI_CATALOG_CONFIG": str(bad_cfg),
            }
        )

    # Missing or invalid evidence DB fails fast.
    with pytest.raises(ConfigError, match="evidence database does not exist"):
        create_app_from_env(
            {
                "PROVUI_USERS_FILE": str(users_file),
                "PROVUI_SESSION_SECRET": SECRET,
                "PROVUI_EVIDENCE_DB": str(tmp_path / "nope.db"),
            }
        )
    not_db = tmp_path / "not.db"
    not_db.write_text("not sqlite", encoding="utf-8")
    with pytest.raises(ConfigError, match="cannot open PROVUI_EVIDENCE_DB"):
        create_app_from_env(
            {"PROVUI_USERS_FILE": str(users_file), "PROVUI_SESSION_SECRET": SECRET, "PROVUI_EVIDENCE_DB": str(not_db)}
        )

    # etcd:// config URL is constructed via open_config without contacting etcd yet.
    etcd_app = create_app_from_env(
        {
            "PROVUI_USERS_FILE": str(users_file),
            "PROVUI_SESSION_SECRET": SECRET,
            "PROVUI_CATALOG_CONFIG": "etcd://127.0.0.1:2379/provcat",
        }
    )
    assert etcd_app.state.catalog_source.location.startswith("etcd://")

    # CLI serve passes all Phase 2 flags through to AppConfig.
    called: dict[str, object] = {}

    class _FakeUvicorn:
        @staticmethod
        def run(app_obj, host: str, port: int) -> None:
            called["app"] = app_obj
            called["host"] = host
            called["port"] = port

    monkeypatch.setenv("PROVUI_SESSION_SECRET", SECRET)
    monkeypatch.setitem(__import__("sys").modules, "uvicorn", _FakeUvicorn)
    rc = provui_cli.main(
        [
            "serve",
            "--users",
            str(users_file),
            "--catalog",
            str(cfg_file),
            "--catalog-writable",
            "--catalog-cache",
            str(tmp_path / "cache"),
            "--evidence-db",
            str(db_path),
            "--port",
            "8123",
        ]
    )
    assert rc == 0
    assert called["port"] == 8123


@pytest.mark.anyio
async def test_catalog_config_resolve_browse_write_and_delete(tmp_path: Path) -> None:
    provider, headers = _make_provider(tmp_path)
    root_dir = tmp_path / "rooted-store"
    (root_dir / "acme" / "demo").mkdir(parents=True)
    (root_dir / "acme" / "demo" / "hello.txt").write_text("hello world\n", encoding="utf-8")
    (root_dir / "acme" / "demo" / "bin.dat").write_bytes(b"\xff\xfe\x00\x01")

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "localdata": {"driver": "file", "root": str(root_dir)},
                },
                "admin": {
                    "stores": {"s3-admin": {"driver": "s3", "region": "us-east-1"}},
                },
                "tenants": {
                    "acme": {
                        "stores": {
                            "gh-acme": {"driver": "github", "api_url": "https://user:secret@api.github.example"}
                        },
                        "stages": {"data://acme/demo/hello.txt": {"prod": "branch:main"}},
                    }
                },
                "schemes": {
                    "data": {
                        "parts": ["org", "domain"],
                        "rest": "path",
                        "target": "localdata:///{org}/{domain}/{path}",
                        "tenant": "org",
                    },
                    "ghref": {
                        "parts": ["org", "repo"],
                        "rest": "path",
                        "target": "gh-acme://{org}/{repo}/{path}",
                    },
                },
                "entries": {
                    "data://acme/intro": {"target": "localdata:///acme/demo"},
                    "data://acme/refentry": {"target": "localdata:///acme/{ref}", "ref": "demo"},
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    source = YamlConfig(cfg_path, writable=True)
    app = create_app(
        auth_provider=provider,
        broker=_SelectiveDenyBroker(),
        catalog_source=source,
        catalog_cache=tmp_path / "cache",
    )

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # Unauthenticated request blocked on Phase 2 endpoints.
        assert (await client.get("/api/v1/catalog/config")).status_code == 401

        # System health reflects Phase 2 metadata.
        health = await client.get("/api/v1/system/health", headers=headers)
        assert health.status_code == 200
        assert health.json()["phase"] == 2
        assert health.json()["catalog_writable"] is True

        # Config listing redacts secrets and roots, supports tenant filter.
        cfg_res = await client.get("/api/v1/catalog/config", headers=headers)
        assert cfg_res.status_code == 200
        cfg_body = cfg_res.json()
        assert cfg_body["writable"] is True
        assert cfg_body["tenants"] == ["acme"]
        stores_by_name = {s["name"]: s for s in cfg_body["stores"]}
        assert stores_by_name["localdata"]["options"]["root"] == "(rooted)"
        assert stores_by_name["gh-acme"]["options"]["api_url"] == "https://***@api.github.example"
        assert stores_by_name["gh-acme"]["read_only"] is True

        acme_cfg = await client.get("/api/v1/catalog/config?tenant=acme", headers=headers)
        assert acme_cfg.status_code == 200 and acme_cfg.json()["tenant"] == "acme"
        assert acme_cfg.json()["tenants"] == ["acme"]

        bad_tenant = await client.get("/api/v1/catalog/config?tenant=nobody", headers=headers)
        assert bad_tenant.status_code == 400

        # Resolve logical URI + pin.
        res = await client.get("/api/v1/catalog/resolve?uri=data://acme/demo/hello.txt&pin=true", headers=headers)
        assert res.status_code == 200
        assert res.json()["physical"] == "localdata:///acme/demo/hello.txt"
        assert res.json()["pinned"] == "localdata:///acme/demo/hello.txt"

        # Resolve unrooted file:// reports pin_error rather than touching host filesystem.
        file_res = await client.get("/api/v1/catalog/resolve?uri=file:///etc/hosts&pin=true", headers=headers)
        assert file_res.status_code == 200
        assert "cannot be pinned" in file_res.json()["pin_error"]

        # Unrooted file:// blocked on ls/stat/cat/put/delete!
        assert (await client.get("/api/v1/catalog/ls?uri=file:///etc", headers=headers)).status_code == 403
        assert (await client.get("/api/v1/catalog/stat?uri=file:///etc/hosts", headers=headers)).status_code == 403
        assert (await client.get("/api/v1/catalog/cat?uri=file:///etc/hosts", headers=headers)).status_code == 403

        # ls, stat, cat (text, truncated, binary).
        ls = await client.get("/api/v1/catalog/ls?uri=data://acme/demo", headers=headers)
        assert ls.status_code == 200
        names = [e["name"] for e in ls.json()["entries"]]
        assert "hello.txt" in names and "bin.dat" in names

        st = await client.get("/api/v1/catalog/stat?uri=data://acme/demo/hello.txt", headers=headers)
        assert st.status_code == 200 and st.json()["kind"] == "file"

        cat_full = await client.get("/api/v1/catalog/cat?uri=data://acme/demo/hello.txt", headers=headers)
        assert cat_full.status_code == 200
        assert cat_full.json()["is_text"] is True
        assert cat_full.json()["text"] == "hello world\n"
        assert cat_full.json()["truncated"] is False
        assert cat_full.json()["complete_sha256"] == cat_full.json()["sample_sha256"]

        cat_trunc = await client.get("/api/v1/catalog/cat?uri=data://acme/demo/hello.txt&max_bytes=5", headers=headers)
        assert cat_trunc.status_code == 200
        assert cat_trunc.json()["truncated"] is True
        assert cat_trunc.json()["text"] == "hello"
        assert cat_trunc.json()["complete_sha256"] is None

        cat_bin = await client.get("/api/v1/catalog/cat?uri=data://acme/demo/bin.dat", headers=headers)
        assert cat_bin.status_code == 200
        assert cat_bin.json()["is_text"] is False
        assert base64.b64decode(cat_bin.json()["content_b64"]) == b"\xff\xfe\x00\x01"

        assert (
            await client.get("/api/v1/catalog/stat?uri=data://acme/demo/missing.txt", headers=headers)
        ).status_code == 404
        assert (await client.get("/api/v1/catalog/resolve?uri=unknown://x", headers=headers)).status_code == 400

        # Permissions endpoint for store, scheme, entry, stage, uri (resolvable + unresolvable).
        for query in [
            "uri=gh-acme&kind=store",
            "uri=data&kind=scheme",
            "uri=data://acme/intro&kind=entry",
            "uri=data://acme/demo/hello.txt&kind=stage",
            "uri=data://acme/demo/hello.txt&kind=uri",
            "uri=nonexistent://a/b&kind=uri",
        ]:
            perm = await client.get(f"/api/v1/catalog/permissions?{query}", headers=headers)
            assert perm.status_code == 200
            body = perm.json()
            assert body["policy_rules"] == []
            assert "allow" in body["policy_placeholder"] or "selective" in body["policy_placeholder"]

        gh_perm = (await client.get("/api/v1/catalog/permissions?uri=gh-acme&kind=store", headers=headers)).json()
        assert gh_perm["read_only"] is True
        assert gh_perm["resource"] == "store:gh-acme"

        # Unrooted file:// blocked on permissions too (both bare and store:-prefixed).
        assert (
            await client.get("/api/v1/catalog/permissions?uri=file:///etc/hosts&kind=uri", headers=headers)
        ).status_code == 403
        assert (await client.get("/api/v1/catalog/permissions?uri=file&kind=store", headers=headers)).status_code == 403
        assert (
            await client.get("/api/v1/catalog/permissions?uri=store:file&kind=store", headers=headers)
        ).status_code == 403
        # Unresolvable entry still reflects config writability.
        unres_entry = await client.get("/api/v1/catalog/permissions?uri=unknown://x&kind=entry", headers=headers)
        assert unres_entry.status_code == 200 and unres_entry.json()["scope"]["store"] is None

        # Object upload (text + base64 + errors + body-level broker check).
        put_ok = await client.post(
            "/api/v1/catalog/elements?uri=data://acme/demo/new.txt",
            headers=headers,
            json={"kind": "object", "uri": "data://acme/demo/new.txt", "content": "created"},
        )
        assert put_ok.status_code == 200 and put_ok.json()["size"] == 7

        put_b64 = await client.post(
            "/api/v1/catalog/elements?uri=data://acme/demo/b64.txt",
            headers=headers,
            json={"kind": "object", "uri": "data://acme/demo/b64.txt", "content_b64": base64.b64encode(b"hi").decode()},
        )
        assert put_b64.status_code == 200

        # Concrete body URI denied by broker even without ?uri= or with a benign query URI!
        denied_body = await client.post(
            "/api/v1/catalog/elements?uri=data://acme/demo/ok.txt",
            headers=headers,
            json={"kind": "object", "uri": "data://acme/demo/forbidden.txt", "content": "x"},
        )
        assert denied_body.status_code == 403
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={"kind": "store", "name": "forbidden-s3", "driver": "s3"},
            )
        ).status_code == 403
        assert (
            await client.post(
                "/api/v1/catalog/commit",
                headers=headers,
                json={"uri": "data://acme/demo/forbidden", "message": "nope"},
            )
        ).status_code == 403
        # Malformed / non-dict JSON body hits 422 cleanly without crashing extractor.
        assert (await client.post("/api/v1/catalog/commit", headers=headers, content=b"{bad json")).status_code == 422
        assert (await client.post("/api/v1/catalog/commit", headers=headers, content=b"[]")).status_code == 422
        assert (await client.post("/api/v1/catalog/commit", headers=headers, content=b"")).status_code == 422
        assert (
            await client.post("/api/v1/catalog/commit", headers=headers, json={"message": "missing uri"})
        ).status_code == 422

        assert (
            await client.post("/api/v1/catalog/elements", headers=headers, json={"kind": "object", "content": "x"})
        ).status_code == 400
        assert (
            await client.post(
                "/api/v1/catalog/elements", headers=headers, json={"kind": "object", "uri": "data://acme/demo/x"}
            )
        ).status_code == 400
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={"kind": "object", "uri": "data://acme/demo/x", "content_b64": "!!!not-b64!!!"},
            )
        ).status_code == 400
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={"kind": "object", "uri": "data://acme/demo/big", "content": "a" * (2 * 1024 * 1024 + 1)},
            )
        ).status_code == 413
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={"kind": "object", "uri": "ghref://org/repo/file.txt", "content": "no"},
            )
        ).status_code == 400

        # Object delete (dry_run, real delete, read-only store refused).
        del_dry = await client.delete(
            "/api/v1/catalog/elements?kind=object&uri=data://acme/demo/new.txt&dry_run=true", headers=headers
        )
        assert del_dry.status_code == 200 and del_dry.json()["dry_run"] is True

        del_obj = await client.delete(
            "/api/v1/catalog/elements?kind=object&uri=data://acme/demo/new.txt", headers=headers
        )
        assert del_obj.status_code == 200 and del_obj.json()["dry_run"] is False
        assert (
            await client.delete("/api/v1/catalog/elements?kind=object&uri=ghref://org/repo/file.txt", headers=headers)
        ).status_code == 400

        # Config element writes: entry, stage, scheme, store + validations.
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={"kind": "entry", "prefix": "data://acme/bad", "target": "localdata://${oc.env:HOME}"},
            )
        ).status_code == 400
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={"kind": "store", "name": "evil", "driver": "file", "options": {"root": "/etc"}},
            )
        ).status_code == 400
        # Must-Fix #1 & #2: driver override, secret-exfil options, and SSRF URLs blocked!
        for bad_store in [
            {"kind": "store", "name": "hostfs", "driver": "s3", "options": {"driver": "file", "root": "/"}},
            {"kind": "store", "name": "exfil", "driver": "github", "options": {"token_env": ["PROVUI_SESSION_SECRET"]}},
            {"kind": "store", "name": "ghcli", "driver": "github", "options": {"use_gh_cli": True}},
            {"kind": "store", "name": "prof", "driver": "s3", "options": {"profile": "admin"}},
            {
                "kind": "store",
                "name": "ssrf1",
                "driver": "s3",
                "options": {"endpoint_url": "http://169.254.169.254/latest"},
            },
            {"kind": "store", "name": "ssrf2", "driver": "s3", "options": {"endpoint_url": "http://127.0.0.1:2379"}},
            {"kind": "store", "name": "ssrf3", "driver": "s3", "options": {"endpoint_url": "http://localhost:8000"}},
            {"kind": "store", "name": "ssrf4", "driver": "s3", "options": {"endpoint_url": "ftp://example.com"}},
            {"kind": "store", "name": "ssrf5", "driver": "s3", "options": {"endpoint_url": ""}},
            {"kind": "store", "name": "ssrf6", "driver": "s3", "options": {"endpoint_url": "http://127.1:8000"}},
            {"kind": "store", "name": "ssrf7", "driver": "s3", "options": {"endpoint_url": "http://100.64.0.1:8000"}},
            {"kind": "store", "name": "ssrf8", "driver": "s3", "options": {"endpoint_url": "http://[::1"}},
            {
                "kind": "store",
                "name": "ssrf9",
                "driver": "s3",
                "options": {"endpoint_url": "http://{host}.example.com"},
            },
            {
                "kind": "store",
                "name": "ssrf10",
                "driver": "s3",
                "options": {"endpoint_url": "http://169.254.169.254\\@public.com"},
            },
            {
                "kind": "store",
                "name": "ssrf11",
                "driver": "s3",
                "options": {"endpoint_url": "http://%31%32%37%2e%30%2e%30%2e%31:2379"},
            },
            {"kind": "store", "name": "ssrf12", "driver": "s3", "options": {"endpoint_url": "http://example.com\n"}},
            {"kind": "store", "name": "az1", "driver": "azure", "options": {"account_url": "http://{account}/"}},
            {"kind": "store", "name": "az2", "driver": "azure", "options": {"account_url": "http://[::1/{account}"}},
            {
                "kind": "store",
                "name": "az3",
                "driver": "azure",
                "options": {"account_url": "https://{account}.localhost/"},
            },
            {"kind": "store", "name": "az4", "driver": "azure", "options": {"account_url": "http://{account}.:8000"}},
            {
                "kind": "store",
                "name": "az5",
                "driver": "azure",
                "options": {"account_url": "https://{account}.blob.core.windows.net/{extra}"},
            },
            {"kind": "store", "name": "bad_name", "driver": "s3"},
            {"kind": "store", "name": "data", "driver": "s3"},
        ]:
            assert (await client.post("/api/v1/catalog/elements", headers=headers, json=bad_store)).status_code == 400
        # Valid azure account_url with {account}.blob.core.windows.net is accepted by validation.
        az_ok = await client.post(
            "/api/v1/catalog/elements",
            headers=headers,
            json={
                "kind": "store",
                "name": "az-valid",
                "driver": "azure",
                "options": {"account_url": "https://{account}.blob.core.windows.net"},
            },
        )
        assert az_ok.status_code == 200
        assert (
            await client.delete("/api/v1/catalog/elements?kind=store&uri=az-valid", headers=headers)
        ).status_code == 200
        # Must-Fix #4: invalid scheme name, invalid stage selector, stage key with ?at=, unknown entry store.
        for bad_el in [
            {"kind": "scheme", "name": "bad_scheme", "parts": ["org"], "target": "localdata:///{org}"},
            {"kind": "scheme", "name": "s3", "parts": ["org"], "target": "localdata:///{org}"},
            {"kind": "stage", "uri": "data://acme/demo?at=branch:x", "stage": "p", "target": "branch:main"},
            {"kind": "stage", "uri": "data://acme/demo", "stage": "p", "target": "not-a-selector"},
            {"kind": "entry", "prefix": "data://acme/nope", "target": "ghoststore://bucket/path"},
        ]:
            assert (await client.post("/api/v1/catalog/elements", headers=headers, json=bad_el)).status_code == 400
        assert (
            await client.post("/api/v1/catalog/elements", headers=headers, json={"kind": "entry"})
        ).status_code == 400
        assert (
            await client.post("/api/v1/catalog/elements", headers=headers, json={"kind": "stage"})
        ).status_code == 400
        assert (
            await client.post("/api/v1/catalog/elements", headers=headers, json={"kind": "scheme"})
        ).status_code == 400
        assert (
            await client.post("/api/v1/catalog/elements", headers=headers, json={"kind": "store"})
        ).status_code == 400

        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={
                    "kind": "entry",
                    "prefix": "data://acme/added",
                    "target": "localdata:///acme/{ref}",
                    "ref": "demo",
                },
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={
                    "kind": "stage",
                    "uri": "data://acme/added",
                    "stage": "staging",
                    "target": "branch:demo",
                },
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={
                    "kind": "stage",
                    "uri": "data://acme/added-sibling",
                    "stage": "other",
                    "target": "branch:demo",
                },
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={
                    "kind": "scheme",
                    "name": "reports",
                    "parts": ["org", "name"],
                    "rest": "path",
                    "ref": "main",
                    "tenant_part": "org",
                    "match": {"org": "[a-z]+"},
                    "target": "localdata:///{org}/{ref}/{name}/{path}",
                },
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={
                    "kind": "store",
                    "name": "s3-extra",
                    "driver": "s3",
                    "options": {"region": "us-east-1", "endpoint_url": "https://s3.example.com"},
                },
            )
        ).status_code == 200
        # Admin section write and delete.
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={"kind": "store", "name": "s3-admin-extra", "driver": "s3", "tenant": "admin"},
            )
        ).status_code == 200
        # Tenant bucket creation when tenant is new.
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={"kind": "store", "name": "s3-globex", "driver": "s3", "tenant": "globex"},
            )
        ).status_code == 200
        # Bad store driver triggers HTTP 400.
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={"kind": "store", "name": "bad-drv", "driver": "unknown-driver"},
            )
        ).status_code == 400

        # Config element deletes (dry_run + real delete + error paths).
        # Whole-segment matching: deleting data://acme/added must NOT list data://acme/added-sibling!
        entry_dry = await client.delete(
            "/api/v1/catalog/elements?kind=entry&uri=data://acme/added&dry_run=true", headers=headers
        )
        assert entry_dry.status_code == 200
        assert "data://acme/added?at=stage:staging" in entry_dry.json()["affected"]
        assert "data://acme/added-sibling?at=stage:other" not in entry_dry.json()["affected"]

        store_dry = await client.delete(
            "/api/v1/catalog/elements?kind=store&uri=localdata&dry_run=true", headers=headers
        )
        assert store_dry.status_code == 200 and "data://acme/intro" in store_dry.json()["affected"]
        # Deleting a store still referenced by an entry fails validation -> 400!
        assert (
            await client.delete("/api/v1/catalog/elements?kind=store&uri=localdata", headers=headers)
        ).status_code == 400

        # Nonexistent tenant returns 404 and does NOT delete top-level shared items!
        assert (
            await client.delete(
                "/api/v1/catalog/elements?kind=entry&uri=data://acme/intro&tenant=nonexistent", headers=headers
            )
        ).status_code == 404
        assert (
            await client.delete("/api/v1/catalog/elements?kind=store&uri=s3-admin-extra&tenant=admin", headers=headers)
        ).status_code == 200
        assert (
            await client.delete("/api/v1/catalog/elements?kind=store&uri=s3-globex&tenant=globex", headers=headers)
        ).status_code == 200

        scheme_dry = await client.delete(
            "/api/v1/catalog/elements?kind=scheme&uri=reports&dry_run=true", headers=headers
        )
        assert scheme_dry.status_code == 200

        assert (
            await client.delete("/api/v1/catalog/elements?kind=stage&uri=data://acme/added", headers=headers)
        ).status_code == 400
        assert (
            await client.delete("/api/v1/catalog/elements?kind=stage&uri=data://acme/added&stage=nope", headers=headers)
        ).status_code == 404
        stage_dry = await client.delete(
            "/api/v1/catalog/elements?kind=stage&uri=data://acme/added&stage=staging&dry_run=true", headers=headers
        )
        assert stage_dry.status_code == 200
        assert (
            await client.delete(
                "/api/v1/catalog/elements?kind=stage&uri=data://acme/added&stage=staging", headers=headers
            )
        ).status_code == 200
        assert (
            await client.delete(
                "/api/v1/catalog/elements?kind=stage&uri=data://acme/added-sibling&stage=other", headers=headers
            )
        ).status_code == 200

        assert (
            await client.delete("/api/v1/catalog/elements?kind=entry&uri=data://acme/added", headers=headers)
        ).status_code == 200
        assert (
            await client.delete("/api/v1/catalog/elements?kind=entry&uri=data://acme/missing", headers=headers)
        ).status_code == 404
        assert (
            await client.delete("/api/v1/catalog/elements?kind=scheme&uri=reports", headers=headers)
        ).status_code == 200
        assert (
            await client.delete("/api/v1/catalog/elements?kind=store&uri=s3-extra", headers=headers)
        ).status_code == 200

        # Read-only config refuses writes and deletes and reflects read_only in permissions.
        app.state.catalog_source = YamlConfig(cfg_path, writable=False)
        ro_entry_perm = await client.get(
            "/api/v1/catalog/permissions?uri=data://acme/intro&kind=entry", headers=headers
        )
        assert ro_entry_perm.status_code == 200 and ro_entry_perm.json()["read_only"] is True
        assert (
            await client.post(
                "/api/v1/catalog/elements",
                headers=headers,
                json={"kind": "entry", "prefix": "data://acme/ro", "target": "localdata://acme/demo"},
            )
        ).status_code == 400
        assert (
            await client.delete("/api/v1/catalog/elements?kind=entry&uri=data://acme/intro", headers=headers)
        ).status_code == 400


@pytest.mark.anyio
async def test_s3_commit_branch_merge_apps_and_lineage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key, val in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(key, val)

    provider, headers = _make_provider(tmp_path)
    db_path = _write_lineage_db(tmp_path, "app://acme/risk/dev/bot", "app://acme/risk/dev/bot?at=commit:abc")
    evidence_store = SqliteStore(db_path, create=False)

    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="demo-cat")
        s3.put_bucket_versioning(Bucket="demo-cat", VersioningConfiguration={"Status": "Enabled"})

        cfg_path = tmp_path / "s3-provcat.yaml"
        cfg_path.write_text(
            yaml.safe_dump(
                {
                    "schemes": {
                        "app": {
                            "parts": ["org", "team", "env", "name"],
                            "rest": "path",
                            "target": "s3://demo-cat/{ref}/{org}/{team}/{env}/{name}/{path}",
                            "ref": "main",
                        }
                    },
                    "entries": {
                        "app://acme/risk/dev/entry-bot": {"target": "s3://demo-cat/main/acme/risk/dev/entry-bot"},
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )

        # First test unconfigured apps & lineage with EmptyConfig.
        empty_app = create_app(auth_provider=provider, catalog_source=EmptyConfig(), evidence_store=None)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=empty_app), base_url="http://test") as client:
            no_apps = await client.get("/api/v1/apps", headers=headers)
            assert no_apps.status_code == 200 and no_apps.json()["configured"] is False
            no_lin = await client.get("/api/v1/evidence/lineage?uri=app://acme/risk/dev/bot", headers=headers)
            assert no_lin.status_code == 200 and no_lin.json()["configured"] is False

        # Now test full S3 + lineage app.
        app = create_app(
            auth_provider=provider,
            catalog_source=YamlConfig(cfg_path, writable=True),
            catalog_cache=tmp_path / "cache",
            evidence_store=evidence_store,
        )
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            # Upsert app:// via POST /api/v1/apps.
            created = await client.post(
                "/api/v1/apps?uri=app://acme/risk/dev/bot",
                headers=headers,
                json={
                    "uri": "app://acme/risk/dev/bot",
                    "kind": "agent",
                    "description": "Risk assistant",
                    "owner": "alice@example.com",
                    "experiments": ["experiment://acme/risk/dev/credit/q"],
                    "agents": ["acme/risk/dev/qa-agent"],
                    "message": "init bot",
                },
            )
            assert created.status_code == 200
            assert created.json()["app"]["pinned"] is True
            assert "?at=commit:" in created.json()["app"]["pin"]

            # Put a broken app.yaml under entry-bot to exercise apps list error capture.
            s3.put_object(Bucket="demo-cat", Key="main/acme/risk/dev/entry-bot/app.yaml", Body=b"bad: [")
            listed = await client.get("/api/v1/apps", headers=headers)
            assert listed.status_code == 200
            assert listed.json()["configured"] is True
            assert [a["uri"] for a in listed.json()["apps"]] == ["app://acme/risk/dev/bot"]
            assert len(listed.json()["errors"]) == 1

            # Prefix filter on /api/v1/apps.
            filtered = await client.get("/api/v1/apps?prefix=app://acme/risk/dev/bot", headers=headers)
            assert filtered.status_code == 200 and len(filtered.json()["apps"]) == 1
            empty_filter = await client.get("/api/v1/apps?prefix=app://globex", headers=headers)
            assert empty_filter.status_code == 200 and empty_filter.json()["apps"] == []

            # Show app includes commit history.
            shown = await client.get("/api/v1/apps/show?uri=app://acme/risk/dev/bot", headers=headers)
            assert shown.status_code == 200
            assert len(shown.json()["commits"]) == 1
            assert shown.json()["commits"][0]["message"] == "init bot"

            # Invalid app payload -> 400.
            assert (
                await client.post(
                    "/api/v1/apps",
                    headers=headers,
                    json={"uri": "app://acme/risk/dev/bad", "kind": "invalid", "description": "x"},
                )
            ).status_code == 400

            # Commit + stat log + branch on S3 store.
            put_extra = await client.post(
                "/api/v1/catalog/elements?uri=app://acme/risk/dev/bot/notes.txt",
                headers=headers,
                json={"kind": "object", "uri": "app://acme/risk/dev/bot/notes.txt", "content": "hello"},
            )
            assert put_extra.status_code == 200

            committed = await client.post(
                "/api/v1/catalog/commit?uri=app://acme/risk/dev/bot",
                headers=headers,
                json={"uri": "app://acme/risk/dev/bot", "message": "add notes", "metadata": {"ticket": "1"}},
            )
            assert committed.status_code == 200 and "?at=commit:" in committed.json()["pinned"]

            st = await client.get("/api/v1/catalog/stat?uri=app://acme/risk/dev/bot", headers=headers)
            assert st.status_code == 200 and len(st.json()["commits"]) == 2

            branched = await client.post(
                "/api/v1/catalog/branch?uri=s3://demo-cat/feat",
                headers=headers,
                json={"uri": "s3://demo-cat/feat", "source": "main"},
            )
            assert branched.status_code == 200 and branched.json()["physical"] == "s3://demo-cat/feat"

            # S3 has no merge -> 400; mocked merge -> 200.
            no_merge = await client.post(
                "/api/v1/catalog/merge?uri=s3://demo-cat/main",
                headers=headers,
                json={"uri": "s3://demo-cat/main", "source": "feat", "message": "merge"},
            )
            assert no_merge.status_code == 400

            monkeypatch.setattr(
                Catalog,
                "merge",
                lambda self, uri, source, message="", metadata=None, strategy=None: parse("s3://demo-cat/main"),
            )
            ok_merge = await client.post(
                "/api/v1/catalog/merge?uri=s3://demo-cat/main",
                headers=headers,
                json={"uri": "s3://demo-cat/main", "source": "feat", "message": "merge"},
            )
            assert ok_merge.status_code == 200 and ok_merge.json()["pinned"] == "s3://demo-cat/main"

            # Reverse lineage returns run metadata without leaking folder path.
            lineage = await client.get("/api/v1/evidence/lineage?uri=app://acme/risk/dev/bot", headers=headers)
            assert lineage.status_code == 200
            lin_body = lineage.json()
            assert lin_body["configured"] is True
            assert len(lin_body["runs"]) == 1
            run_row = lin_body["runs"][0]
            assert run_row["run_id"] == "run-001"
            assert "folder" not in run_row
            assert run_row["inputs"][0]["pinned"] == "app://acme/risk/dev/bot?at=commit:abc"

            # Resolve with pin error on missing S3 file.
            missing_pin = await client.get(
                "/api/v1/catalog/resolve?uri=app://acme/risk/dev/nope/missing.txt&pin=true", headers=headers
            )
            assert missing_pin.status_code == 200 and missing_pin.json()["pin_error"] is not None

            # AccessDenied hook translation -> 403.
            def _deny_resolve(self, _uri):
                raise AccessDenied("blocked by hook")

            monkeypatch.setattr(Catalog, "resolve", _deny_resolve)
            assert (
                await client.get("/api/v1/catalog/resolve?uri=app://acme/risk/dev/bot", headers=headers)
            ).status_code == 403


@pytest.mark.anyio
async def test_catalog_api_edge_cases(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from provcat import NotFound, OfflineMiss, StoreError
    from provui.catalog_api import _hook_summary, _store_boundary

    for key, val in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(key, val)

    # _store_boundary with endpoint_url and _hook_summary with an active hook.
    def _audit_hook(_ctx, req, nxt):
        return nxt(req)

    cat_with_hook = Catalog(
        {"stores": {"s3ep": {"driver": "s3", "endpoint_url": "https://user:pw@s3.example.com"}}},
        hooks=Hooks({"resolve": [_audit_hook]}),
        cache_root=tmp_path / "cache",
    )
    assert _store_boundary(cat_with_hook.stores["s3ep"]) == "s3 @ https://***@s3.example.com"
    assert _hook_summary(cat_with_hook) == ["resolve:_audit_hook"]

    provider, headers = _make_provider(tmp_path)
    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="edge-cat")
        s3.put_bucket_versioning(Bucket="edge-cat", VersioningConfiguration={"Status": "Enabled"})
        # Folder without app.yaml under app scheme + empty app prefix test.
        s3.put_object(Bucket="edge-cat", Key="main/acme/risk/dev/emptyapp/readme.txt", Body=b"hi")

        cfg_path = tmp_path / "edge.yaml"
        cfg_path.write_text(
            yaml.safe_dump(
                {
                    "schemes": {
                        "app": {
                            "parts": ["org", "team", "env", "name"],
                            "rest": "path",
                            "target": "s3://edge-cat/{ref}/{org}/{team}/{env}/{name}/{path}",
                            "ref": "main",
                        }
                    },
                    "entries": {
                        "app://acme/risk/dev/ro": {"target": "github://org/repo"},
                        "app://acme/risk/dev/unrooted": {"target": "file:///etc"},
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        db_path = _write_lineage_db(tmp_path, "app://acme/risk/dev/bot", "app://acme/risk/dev/bot?at=commit:1")
        evidence_store = SqliteStore(db_path, create=False)
        app = create_app(
            auth_provider=provider,
            catalog_source=YamlConfig(cfg_path, writable=True),
            catalog_cache=tmp_path / "cache",
            evidence_store=evidence_store,
        )

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            # _discover_apps skips folders lacking app.yaml, and list_apps blocks unrooted file:// entries.
            listed = await client.get("/api/v1/apps", headers=headers)
            assert listed.status_code == 200 and listed.json()["apps"] == []
            assert any("unrooted file://" in err["error"] for err in listed.json()["errors"])

            # Delete with ?tenant=admin when no admin section exists -> 404.
            assert (
                await client.delete("/api/v1/catalog/elements?kind=store&uri=nope&tenant=admin", headers=headers)
            ).status_code == 404

            # _discover_apps handles missing static root gracefully.
            s3.delete_object(Bucket="edge-cat", Key="main/acme/risk/dev/emptyapp/readme.txt")
            with monkeypatch.context() as mp:
                mp.setattr(Catalog, "list", lambda _self, _uri: (_ for _ in ()).throw(NotFound("missing root")))
                listed_empty = await client.get("/api/v1/apps", headers=headers)
            assert listed_empty.status_code == 200 and listed_empty.json()["apps"] == []

            # Read-only store refused on POST /api/v1/apps.
            ro_app = await client.post(
                "/api/v1/apps?uri=app://acme/risk/dev/ro",
                headers=headers,
                json={"uri": "app://acme/risk/dev/ro", "kind": "agent", "description": "Read only"},
            )
            assert ro_app.status_code == 400 and "read-only" in ro_app.json()["detail"]

            # Create one app, then force cat.log() to fail to test graceful log fallback in stat and apps/show.
            ok_app = await client.post(
                "/api/v1/apps?uri=app://acme/risk/dev/bot",
                headers=headers,
                json={"uri": "app://acme/risk/dev/bot", "kind": "agent", "description": "Bot"},
            )
            assert ok_app.status_code == 200

            def _fail_log(self, _uri, limit=20):
                raise StoreError("log temporarily unavailable")

            monkeypatch.setattr(Catalog, "log", _fail_log)
            st = await client.get("/api/v1/catalog/stat?uri=app://acme/risk/dev/bot", headers=headers)
            assert st.status_code == 200 and st.json()["log_error"] == "log temporarily unavailable"
            shown = await client.get("/api/v1/apps/show?uri=app://acme/risk/dev/bot", headers=headers)
            assert shown.status_code == 200 and shown.json()["commits"] == []

            # Evidence lineage skips run_id when store.run() returns None.
            monkeypatch.setattr(evidence_store, "run", lambda _run_id: None)
            lin = await client.get("/api/v1/evidence/lineage?uri=app://acme/risk/dev/bot", headers=headers)
            assert lin.status_code == 200 and lin.json()["runs"] == []

            # OfflineMiss translates to HTTP 503.
            def _offline(_self, _uri):
                raise OfflineMiss("cache miss offline")

            with monkeypatch.context() as mp:
                mp.setattr(Catalog, "stat", _offline)
                off = await client.get("/api/v1/catalog/stat?uri=app://acme/risk/dev/bot", headers=headers)
            assert off.status_code == 503

    # Round 2 Must-Fix #2 & #3: rooted-local app:// discovery, parameterized bucket skip, and AccessDenied -> 403.
    local_root = tmp_path / "local-apps"
    (local_root / "acme" / "risk" / "dev" / "localbot").mkdir(parents=True)
    (local_root / "acme" / "risk" / "dev" / "localbot" / "app.yaml").write_text(
        "kind: agent\ndescription: Local app\n", encoding="utf-8"
    )
    # Directory named app.yaml is reported in errors instead of crashing with HTTP 500.
    (local_root / "acme" / "risk" / "dev" / "dirapp" / "app.yaml").mkdir(parents=True)
    local_cfg = tmp_path / "local-apps.yaml"
    local_cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {"localapps": {"driver": "file", "root": str(local_root)}},
                "schemes": {
                    "app": {
                        "parts": ["org", "team", "env", "name"],
                        "rest": "path",
                        "target": "localapps:///{org}/{team}/{env}/{name}/{path}",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    local_app = create_app(
        auth_provider=provider, catalog_source=YamlConfig(local_cfg), catalog_cache=tmp_path / "cache"
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=local_app), base_url="http://test") as client:
        res = await client.get("/api/v1/apps", headers=headers)
        assert res.status_code == 200
        assert [a["uri"] for a in res.json()["apps"]] == ["app://acme/risk/dev/localbot"]
        assert any(e["uri"] == "app://acme/risk/dev/dirapp" for e in res.json()["errors"])

        # AccessDenied from pin/resolve returns 403 (never 500).
        with monkeypatch.context() as mp:
            mp.setattr(Catalog, "pin", lambda _self, _uri: (_ for _ in ()).throw(AccessDenied("pin denied")))
            denied_pin = await client.get(
                "/api/v1/catalog/resolve?uri=app://acme/risk/dev/localbot&pin=true", headers=headers
            )
        assert denied_pin.status_code == 403

        with monkeypatch.context() as mp:
            mp.setattr(Catalog, "resolve", lambda _self, _uri: (_ for _ in ()).throw(AccessDenied("resolve denied")))
            denied_perm = await client.get(
                "/api/v1/catalog/permissions?uri=app://acme/risk/dev/localbot&kind=uri", headers=headers
            )
        assert denied_perm.status_code == 403

    # Parameterized bucket app:// scheme skips static walk cleanly without HTTP 500.
    param_cfg = tmp_path / "param-apps.yaml"
    param_cfg.write_text(
        yaml.safe_dump(
            {
                "schemes": {
                    "app": {
                        "parts": ["org", "name"],
                        "rest": "path",
                        "target": "s3://{org}-apps/{name}/{path}",
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    param_app = create_app(
        auth_provider=provider, catalog_source=YamlConfig(param_cfg), catalog_cache=tmp_path / "cache"
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=param_app), base_url="http://test") as client:
        res = await client.get("/api/v1/apps", headers=headers)
        assert res.status_code == 200 and res.json()["apps"] == []
