"""Tests for provui identity types, scrypt hashing, tokens and PasswordFileAuthProvider."""

from __future__ import annotations

import os
import stat
import time
from datetime import timedelta
from pathlib import Path

import httpx
import pytest
import yaml

from provui import (
    ROLES,
    AuthError,
    AuthProvider,
    ConfigError,
    PasswordFileAuthProvider,
    Principal,
    UserRecord,
    add_user,
    create_app,
    hash_password,
    is_valid_password_hash,
    load_users_file,
    save_users_file,
    set_user_password,
    sign_token,
    verify_password,
    verify_token,
)

SECRET = "test-session-secret-0123456789abcdef"


def _make_users_file(tmp_path: Path, suffix: str = ".yaml") -> Path:
    path = tmp_path / f"users{suffix}"
    add_user(
        path,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice Researcher",
        org="acme",
        roles=["researcher", "systems"],
        groups=["ml-team"],
        password="correct-horse-battery-staple",
    )
    return path


def test_principal_validation_and_serialization():
    p = Principal(
        id="alice",
        actor="alice@example.com",
        display_name="Alice",
        org="acme",
        roles=("researcher", "researcher", "user"),
        groups=("g1",),
    )
    assert p.roles == ("researcher", "user")
    assert p.primary_role == "researcher"
    assert p.as_dict()["primary_role"] == "researcher"
    assert p.as_dict()["groups"] == ["g1"]

    with pytest.raises(ValueError, match="id"):
        Principal(id=" ", actor="a@b", display_name="A", org="acme", roles=("user",))
    with pytest.raises(ValueError, match="actor"):
        Principal(id="a", actor="", display_name="A", org="acme", roles=("user",))
    with pytest.raises(ValueError, match="org"):
        Principal(id="a", actor="a@b", display_name="A", org=" ", roles=("user",))
    with pytest.raises(ValueError, match="at least one role"):
        Principal(id="a", actor="a@b", display_name="A", org="acme", roles=())
    with pytest.raises(ValueError, match="unknown role"):
        Principal(id="a", actor="a@b", display_name="A", org="acme", roles=("superuser",))


def test_scrypt_password_hashing_and_validation():
    h = hash_password("s3cret-pass")
    assert h.startswith("scrypt$16384$8$1$")
    assert is_valid_password_hash(h)
    assert verify_password("s3cret-pass", h)
    assert not verify_password("wrong-pass", h)
    assert not verify_password("", h)
    assert not verify_password("s3cret-pass", "plaintext")

    with pytest.raises(AuthError, match="empty"):
        hash_password("")

    for bad in (
        "plaintext",
        "scrypt$100$8$1$AAAA$BBBB",
        "scrypt$1025$8$1$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "scrypt$65536$1$1$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "scrypt$65536$8$1$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "scrypt$1048576$8$1$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "scrypt$16384$8$100$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "scrypt$16384$8$1$not-base64!$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "scrypt$16384$8$1$AAAA$BBBB",
        123,
    ):
        assert not is_valid_password_hash(bad)  # type: ignore[arg-type]

    # Boundary-valid scrypt parameters accepted by is_valid_password_hash must run in verify_password without error.
    boundary_ok = "scrypt$32768$8$1$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
    assert is_valid_password_hash(boundary_ok)
    assert verify_password("pw", boundary_ok) is False


def test_signed_tokens_enforce_signature_and_expiry():
    secret = SECRET.encode()
    now = time.time()
    tok = sign_token(secret, {"sub": "alice", "kind": "session", "exp": now + 60})
    claims = verify_token(secret, tok, now=now)
    assert claims is not None and claims["sub"] == "alice"

    assert verify_token(secret, tok, now=now + 61) is None
    assert verify_token(b"different-secret-0123456789abcdef", tok, now=now) is None
    assert verify_token(secret, "no-dot-here", now=now) is None
    assert verify_token(secret, "a.b.c", now=now) is None
    assert verify_token(secret, "bad-b64.!!!", now=now) is None
    assert verify_token(secret, "h\u00e9llo.world", now=now) is None
    assert verify_token(secret, sign_token(secret, {"sub": "alice", "exp": float("nan")}), now=now) is None
    assert verify_token(secret, sign_token(secret, {"sub": "alice", "exp": True}), now=now) is None

    # Non-dict JSON payload and non-JSON bytes signed with valid key are rejected.
    import base64
    import hashlib
    import hmac

    for raw_body in (b"[1,2,3]", b"{not-json"):
        body = base64.urlsafe_b64encode(raw_body).rstrip(b"=").decode()
        sig = base64.urlsafe_b64encode(hmac.new(secret, body.encode(), hashlib.sha256).digest()).rstrip(b"=").decode()
        assert verify_token(secret, f"{body}.{sig}", now=now) is None


def test_users_file_load_save_and_rejection_cases(tmp_path):
    yaml_path = _make_users_file(tmp_path, ".yaml")
    mode = stat.S_IMODE(os.stat(yaml_path).st_mode)
    assert mode == 0o600
    loaded = load_users_file(yaml_path)
    assert "alice" in loaded and loaded["alice"].principal.org == "acme"

    json_path = _make_users_file(tmp_path, ".json")
    assert "alice" in load_users_file(json_path)

    with pytest.raises(ConfigError, match="already exists"):
        add_user(
            yaml_path,
            user_id="alice",
            actor="alice@example.com",
            display_name="Alice",
            org="acme",
            roles=["user"],
            password="pw",
        )
    with pytest.raises(ConfigError, match="unknown role"):
        add_user(
            yaml_path,
            user_id="bob",
            actor="bob@example.com",
            display_name="Bob",
            org="acme",
            roles=["invalid"],
            password="pw",
        )
    with pytest.raises(ConfigError, match="no user"):
        set_user_password(yaml_path, "missing", "new-pass")

    with pytest.raises(ConfigError, match="does not exist"):
        load_users_file(tmp_path / "nope.yaml")

    bad_yaml = tmp_path / "bad.yaml"
    bad_yaml.write_text("::::\n  - [unclosed", encoding="utf-8")
    with pytest.raises(ConfigError, match="cannot read"):
        load_users_file(bad_yaml)

    bad_utf8 = tmp_path / "bad_utf8.yaml"
    bad_utf8.write_bytes(b"\xff\xfe\x00invalid")
    with pytest.raises(ConfigError, match="cannot read"):
        load_users_file(bad_utf8)

    bad_root = tmp_path / "root.yaml"
    bad_root.write_text("users: not-a-list\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="top-level 'users' list"):
        load_users_file(bad_root)

    bad_entry = tmp_path / "entry.yaml"
    bad_entry.write_text("users:\n  - just-a-string\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="must be a mapping"):
        load_users_file(bad_entry)

    plaintext_file = tmp_path / "plain.yaml"
    plaintext_file.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "bob",
                        "actor": "bob@example.com",
                        "org": "acme",
                        "roles": ["user"],
                        "password_hash": "plaintext-password",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="plaintext is rejected"):
        load_users_file(plaintext_file)

    bad_roles = tmp_path / "bad_roles.yaml"
    bad_roles.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "bob",
                        "actor": "bob@example.com",
                        "org": "acme",
                        "roles": "user",
                        "password_hash": hash_password("pw"),
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="roles as a list"):
        load_users_file(bad_roles)

    bad_groups = tmp_path / "bad_groups.yaml"
    bad_groups.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "bob",
                        "actor": "bob@example.com",
                        "org": "acme",
                        "roles": ["user"],
                        "groups": "ops",
                        "password_hash": hash_password("pw"),
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="groups as a list"):
        load_users_file(bad_groups)

    bad_principal = tmp_path / "bad_principal.yaml"
    bad_principal.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "",
                        "actor": "bob@example.com",
                        "org": "acme",
                        "roles": ["user"],
                        "password_hash": hash_password("pw"),
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="principal id"):
        load_users_file(bad_principal)

    dup_file = tmp_path / "dup.yaml"
    pw = hash_password("pw")
    dup_file.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {"id": "bob", "actor": "b1@x", "org": "acme", "roles": ["user"], "password_hash": pw},
                    {"id": "bob", "actor": "b2@x", "org": "acme", "roles": ["user"], "password_hash": pw},
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="duplicate user id"):
        load_users_file(dup_file)


def test_save_users_file_cleans_temp_on_replace_failure(tmp_path, monkeypatch):
    target = tmp_path / "users.yaml"
    rec = UserRecord(
        principal=Principal(id="u", actor="u@x", display_name="U", org="acme", roles=("user",)),
        password_hash=hash_password("pw"),
    )

    def fail_replace(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(os, "replace", fail_replace)
    with pytest.raises(OSError, match="disk full"):
        save_users_file(target, {"u": rec})
    assert list(tmp_path.glob(".users-*.tmp")) == []


def test_base_auth_provider_default_login_routes():
    class MinimalProvider(AuthProvider):
        name = "minimal"

        async def authenticate_credentials(self, username, password):
            return None

        async def resolve_request(self, request):
            return None

        async def issue_session(self, response, principal):
            return None

        async def clear_session(self, response):
            return None

    assert MinimalProvider().login_routes().routes == []


@pytest.mark.anyio
async def test_password_file_login_cookie_bearer_logout_and_reload(tmp_path):
    users_file = _make_users_file(tmp_path)
    with pytest.raises(ConfigError, match="at least 16 bytes"):
        PasswordFileAuthProvider(users_file, "too-short")
    with pytest.raises(ConfigError, match="does not exist"):
        PasswordFileAuthProvider(tmp_path / "missing.yaml", SECRET)

    provider = PasswordFileAuthProvider(users_file, SECRET, session_ttl=timedelta(hours=1))
    app = create_app(auth_provider=provider)
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Unauthenticated requests fail with 401.
        assert (await client.get("/auth/me")).status_code == 401
        assert (await client.get("/api/v1/system/health")).status_code == 401

        # Unknown user and wrong password both return 401.
        assert (await client.post("/auth/login", json={"username": "nobody", "password": "x"})).status_code == 401
        assert (await client.post("/auth/login", json={"username": "alice", "password": "wrong"})).status_code == 401
        assert (await client.post("/auth/token", json={"username": "alice", "password": "wrong"})).status_code == 401

        # Valid login sets HTTP-only cookie and unlocks /auth/me + /api/v1/*.
        login_res = await client.post(
            "/auth/login",
            json={"username": "alice", "password": "correct-horse-battery-staple"},
        )
        assert login_res.status_code == 200
        set_cookie = login_res.headers.get("set-cookie", "")
        assert "httponly" in set_cookie.lower() and "samesite=lax" in set_cookie.lower()
        assert login_res.json()["active_role"] == "researcher"
        assert login_res.json()["available_roles"] == list(ROLES)

        me_res = await client.get("/auth/me")
        assert me_res.status_code == 200
        assert me_res.json()["principal"]["actor"] == "alice@example.com"

        # Cookie token cannot be replayed as a Bearer token (kind mismatch).
        cookie_token = client.cookies.get("provui_session")
        assert cookie_token is not None
        assert (await client.get("/auth/me", headers={"Authorization": f"Bearer {cookie_token}"})).status_code == 401

        # Logout clears the session cookie.
        out_res = await client.post("/auth/logout")
        assert out_res.status_code == 200 and out_res.json() == {"ok": True}
        assert (await client.get("/auth/me")).status_code == 401

        # Bearer token works for API automation.
        tok_res = await client.post(
            "/auth/token",
            json={"username": "alice", "password": "correct-horse-battery-staple"},
        )
        assert tok_res.status_code == 200
        bearer = tok_res.json()["access_token"]
        authed = await client.get("/api/v1/system/health", headers={"Authorization": f"Bearer {bearer}"})
        assert authed.status_code == 200
        assert authed.json()["principal"]["id"] == "alice"

        # Non-string sub claim is rejected cleanly.
        bad_sub = sign_token(SECRET.encode(), {"sub": 123, "kind": "bearer", "exp": time.time() + 60})
        assert (await client.get("/auth/me", headers={"Authorization": f"Bearer {bad_sub}"})).status_code == 401

        # Updating password on disk reloads automatically.
        set_user_password(users_file, "alice", "rotated-secret-pass")
        assert (
            await client.post("/auth/login", json={"username": "alice", "password": "correct-horse-battery-staple"})
        ).status_code == 401
        assert (
            await client.post("/auth/login", json={"username": "alice", "password": "rotated-secret-pass"})
        ).status_code == 200

        # Removing the user from the password file revokes active tokens immediately.
        save_users_file(users_file, {})
        assert (await client.get("/auth/me", headers={"Authorization": f"Bearer {bearer}"})).status_code == 401

        # Corrupting users_file with invalid UTF-8 or deleting it post-startup fails closed with 401 (never 500).
        users_file.write_bytes(b"\xff\xfe\x00corrupt")
        assert (await client.get("/auth/me", headers={"Authorization": f"Bearer {bearer}"})).status_code == 401
        users_file.unlink()
        assert (await client.get("/auth/me", headers={"Authorization": f"Bearer {bearer}"})).status_code == 401
        assert (await client.post("/auth/login", json={"username": "alice", "password": "x"})).status_code == 401
        assert (
            await client.get("/auth/me", headers=[(b"authorization", "Bearer h\u00e9llo.world".encode("latin-1"))])
        ).status_code == 401

    # reload_on_mtime=False continues serving cached users without stat() even if file is deleted.
    users_cached = _make_users_file(tmp_path / "cached")
    static_provider = PasswordFileAuthProvider(users_cached, SECRET, reload_on_mtime=False, secure_cookie=True)
    users_cached.unlink()
    static_app = create_app(auth_provider=static_provider)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=static_app), base_url="http://test") as client:
        login_res = await client.post(
            "/auth/login", json={"username": "alice", "password": "correct-horse-battery-staple"}
        )
        assert login_res.status_code == 200
        assert "secure" in login_res.headers.get("set-cookie", "").lower()
        out_res = await client.post("/auth/logout")
        assert out_res.status_code == 200
        assert "secure" in out_res.headers.get("set-cookie", "").lower()
