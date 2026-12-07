"""Tests for provui AppConfig, core endpoints, SPA serving and provu CLI."""

from __future__ import annotations

import getpass
import sys
import types

import httpx
import pytest

from provui import (
    ROLES,
    TOURS,
    AppConfig,
    ConfigError,
    PasswordFileAuthProvider,
    add_user,
    create_app,
    create_app_from_env,
)
from provui.cli import main

SECRET = "app-cli-test-secret-0123456789abcdef"


def _seed_users(tmp_path):
    users = tmp_path / "users.yaml"
    add_user(
        users,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice",
        org="acme",
        roles=["researcher", "compliance"],
        password="secret",
    )
    return users


def test_app_config_from_env_validation(tmp_path):
    users = _seed_users(tmp_path)
    cfg = AppConfig.from_env(
        {
            "PROVUI_USERS_FILE": str(users),
            "PROVUI_SESSION_SECRET": SECRET,
            "PROVUI_SESSION_TTL_SECONDS": "3600",
            "PROVUI_SECURE_COOKIE": "true",
            "PROVUI_FRONTEND_DIST": str(tmp_path / "dist"),
            "PROVUI_HOST": "0.0.0.0",
            "PROVUI_PORT": "9000",
        }
    )
    assert cfg.users_file == users and cfg.port == 9000 and cfg.secure_cookie is True
    assert cfg.frontend_dist == tmp_path / "dist"

    with pytest.raises(ConfigError, match="unsupported PROVUI_AUTH_MODE"):
        AppConfig.from_env(
            {"PROVUI_AUTH_MODE": "entra", "PROVUI_USERS_FILE": str(users), "PROVUI_SESSION_SECRET": SECRET}
        )
    with pytest.raises(ConfigError, match="PROVUI_USERS_FILE is required"):
        AppConfig.from_env({"PROVUI_SESSION_SECRET": SECRET})
    with pytest.raises(ConfigError, match="PROVUI_SESSION_SECRET is required"):
        AppConfig.from_env({"PROVUI_USERS_FILE": str(users)})
    with pytest.raises(ConfigError, match="must be an integer"):
        AppConfig.from_env(
            {"PROVUI_USERS_FILE": str(users), "PROVUI_SESSION_SECRET": SECRET, "PROVUI_SESSION_TTL_SECONDS": "abc"}
        )
    with pytest.raises(ConfigError, match="at least 60"):
        AppConfig.from_env(
            {"PROVUI_USERS_FILE": str(users), "PROVUI_SESSION_SECRET": SECRET, "PROVUI_SESSION_TTL_SECONDS": "10"}
        )
    with pytest.raises(ConfigError, match="PROVUI_PORT must be an integer"):
        AppConfig.from_env({"PROVUI_USERS_FILE": str(users), "PROVUI_SESSION_SECRET": SECRET, "PROVUI_PORT": "nope"})


@pytest.mark.anyio
async def test_core_endpoints_tours_and_spa_serving(tmp_path):
    users = _seed_users(tmp_path)
    dist = tmp_path / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text("<!doctype html><title>MahaCata</title>", encoding="utf-8")
    (dist / "assets" / "app.js").write_text("console.log('ok');", encoding="utf-8")
    outside = tmp_path / "secret.txt"
    outside.write_text("do-not-serve", encoding="utf-8")

    app = create_app_from_env(
        {
            "PROVUI_USERS_FILE": str(users),
            "PROVUI_SESSION_SECRET": SECRET,
            "PROVUI_FRONTEND_DIST": str(dist),
        }
    )

    # Trigger ASGI lifespan startup guard verification as well as HTTP calls.
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            health = await client.get("/healthz")
            assert health.status_code == 200 and health.json() == {"status": "ok"}

            # Public static assets and /login stay accessible without a session.
            asset = await client.get("/assets/app.js")
            assert asset.status_code == 200 and "console.log" in asset.text
            login_page = await client.get("/login")
            assert login_page.status_code == 200 and "MahaCata" in login_page.text
            # Unauthenticated non-HTML gets 401; browser HTML redirects to /login?next=...
            assert (await client.get("/")).status_code == 401
            redir = await client.get("/evaluations", headers={"Accept": "text/html"}, follow_redirects=False)
            assert redir.status_code == 302 and redir.headers["location"] == "/login?next=%2Fevaluations"
            assert (await client.get("/api/v1/does-not-exist")).status_code == 404
            assert (await client.get("http://test//api/v1/does-not-exist")).status_code == 404
            assert (await client.get("/foo%00bar")).status_code == 404

            # Sign in and exercise SPA routes and all Phase 1 guarded /api/v1 routes.
            assert (
                await client.post("/auth/login", json={"username": "alice", "password": "secret"})
            ).status_code == 200
            root = await client.get("/")
            assert root.status_code == 200 and "MahaCata" in root.text
            spa_route = await client.get("/workspace/runs")
            assert spa_route.status_code == 200 and "MahaCata" in spa_route.text
            traversal = await client.get("/..%2Fsecret.txt")
            assert traversal.status_code == 200 and "do-not-serve" not in traversal.text

            sys_health = await client.get("/api/v1/system/health")
            assert sys_health.status_code == 200
            assert sys_health.json()["broker"] == "allow_all"

            for role in ROLES:
                dash = await client.get(f"/api/v1/dashboard/{role}")
                assert dash.status_code == 200 and dash.json()["role"] == role
            assert (await client.get("/api/v1/dashboard/unknown")).status_code == 404

            tours_res = await client.get("/api/v1/tours")
            assert tours_res.status_code == 200
            assert len(tours_res.json()["tours"]) == len(TOURS)

            one = await client.get("/api/v1/tours/provrun")
            assert one.status_code == 200 and one.json()["tour"]["supports_online"] is True
            assert (await client.get("/api/v1/tours/no-such-tour")).status_code == 404

    # Missing index.html in frontend_dist leaves app working without mounting SPA.
    empty_dist = tmp_path / "empty_dist"
    empty_dist.mkdir()
    no_spa = create_app(auth_provider=PasswordFileAuthProvider(users, SECRET), frontend_dist=empty_dist)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=no_spa), base_url="http://test") as client:
        assert (await client.get("/")).status_code == 404


def test_provu_cli_user_management_and_serve(tmp_path, monkeypatch, capsys):
    users = tmp_path / "users.yaml"

    rc = main(
        [
            "user",
            "add",
            "--file",
            str(users),
            "--id",
            "alice",
            "--actor",
            "alice@example.com",
            "--name",
            "Alice",
            "--org",
            "acme",
            "--roles",
            "researcher,systems",
            "--groups",
            "core",
            "--password",
            "first-pass",
        ]
    )
    assert rc == 0
    assert "added user alice" in capsys.readouterr().out

    # Interactive prompt mismatch returns exit 1.
    prompts = iter(["one", "two"])
    monkeypatch.setattr(getpass, "getpass", lambda _p="": next(prompts))
    assert main(["user", "passwd", "--file", str(users), "--id", "alice"]) == 1
    assert "do not match" in capsys.readouterr().err

    # Interactive prompt match updates password.
    prompts = iter(["second-pass", "second-pass"])
    monkeypatch.setattr(getpass, "getpass", lambda _p="": next(prompts))
    assert main(["user", "passwd", "--file", str(users), "--id", "alice"]) == 0
    assert "updated password for alice" in capsys.readouterr().out

    # List prints metadata and never prints password hashes.
    assert main(["user", "list", "--file", str(users)]) == 0
    listed = capsys.readouterr().out
    assert "alice\talice@example.com\tacme\tresearcher,systems" in listed
    assert "scrypt$" not in listed

    # Duplicate user fails cleanly with exit 1.
    assert (
        main(
            [
                "user",
                "add",
                "--file",
                str(users),
                "--id",
                "alice",
                "--actor",
                "alice@example.com",
                "--name",
                "Alice",
                "--org",
                "acme",
                "--roles",
                "user",
                "--password",
                "x",
            ]
        )
        == 1
    )
    assert "already exists" in capsys.readouterr().err

    # provu serve forwards host, port, users and frontend_dist to uvicorn.run.
    called: dict[str, object] = {}
    fake_uvicorn = types.ModuleType("uvicorn")

    def fake_run(app, *, host, port):
        called.update(app=app, host=host, port=port)

    fake_uvicorn.run = fake_run
    monkeypatch.setitem(sys.modules, "uvicorn", fake_uvicorn)
    monkeypatch.setenv("PROVUI_SESSION_SECRET", SECRET)

    rc_serve = main(
        [
            "serve",
            "--users",
            str(users),
            "--host",
            "127.0.0.1",
            "--port",
            "8765",
            "--frontend-dist",
            str(tmp_path),
        ]
    )
    assert rc_serve == 0
    assert called["host"] == "127.0.0.1" and called["port"] == 8765
