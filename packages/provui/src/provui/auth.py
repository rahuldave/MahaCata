"""Authentication interfaces, scrypt password hashing and password-file provider."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import math
import os
import secrets
import stat
import tempfile
import time
from abc import ABC, abstractmethod
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]

import yaml
from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel

from .errors import AuthError, ConfigError
from .identity import ROLES, Principal

__all__ = [
    "AuthProvider",
    "PasswordFileAuthProvider",
    "UserRecord",
    "add_user",
    "delete_user",
    "hash_password",
    "is_valid_password_hash",
    "load_users_file",
    "save_users_file",
    "set_user_password",
    "sign_token",
    "update_user",
    "verify_password",
    "verify_token",
]

_SCRYPT_N = 16384
_SCRYPT_R = 8
_SCRYPT_P = 1
_SCRYPT_DKLEN = 32
_SCRYPT_MAXMEM = 64 * 1024 * 1024
_SCRYPT_MAX_N = 65536
_SCRYPT_MAX_R = 16
_SCRYPT_MAX_P = 4
_MIN_SECRET_BYTES = 16
_LOGGER = logging.getLogger("provui.auth")
_DUMMY_HASH = "scrypt$16384$8$1$AAAAAAAAAAAAAAAAAAAAAA==$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="


def _b64url_encode(raw: bytes) -> str:
    """Encode raw bytes using unpadded URL-safe base64."""
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(text: str) -> bytes:
    """Decode unpadded URL-safe base64 text to bytes."""
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def hash_password(
    password: str,  # Plaintext password to hash; must not be empty
    *,
    salt: bytes | None = None,  # Optional 16-byte salt; None generates a random salt
) -> str:  # Encoded scrypt hash string
    """Hash a password with scrypt and a per-user random salt."""
    if not password:
        raise AuthError("password must not be empty")
    raw_salt = secrets.token_bytes(16) if salt is None else salt
    derived = hashlib.scrypt(
        password.encode("utf-8"),
        salt=raw_salt,
        n=_SCRYPT_N,
        r=_SCRYPT_R,
        p=_SCRYPT_P,
        maxmem=_SCRYPT_MAXMEM,
        dklen=_SCRYPT_DKLEN,
    )
    salt_b64 = base64.b64encode(raw_salt).decode("ascii")
    dk_b64 = base64.b64encode(derived).decode("ascii")
    return f"scrypt${_SCRYPT_N}${_SCRYPT_R}${_SCRYPT_P}${salt_b64}${dk_b64}"


def _parse_scrypt_hash(value: str) -> tuple[int, int, int, bytes, bytes] | None:
    """Parse an encoded scrypt hash into parameters, salt and derived key."""
    if not isinstance(value, str):
        return None
    parts = value.split("$")
    if len(parts) != 6 or parts[0] != "scrypt":
        return None
    try:
        n_val, r_val, p_val = int(parts[1]), int(parts[2]), int(parts[3])
        if (
            n_val < 1024
            or n_val > _SCRYPT_MAX_N
            or (n_val & (n_val - 1)) != 0
            or r_val < 1
            or r_val > _SCRYPT_MAX_R
            or p_val < 1
            or p_val > _SCRYPT_MAX_P
            or (r_val == 1 and n_val >= 65536)
            or 128 * r_val * (n_val + p_val + 2) + 4096 > _SCRYPT_MAXMEM
        ):
            return None
        salt = base64.b64decode(parts[4], validate=True)
        dk = base64.b64decode(parts[5], validate=True)
    except (ValueError, TypeError):
        return None
    if not (8 <= len(salt) <= 64) or not (16 <= len(dk) <= 64):
        return None
    return n_val, r_val, p_val, salt, dk


def is_valid_password_hash(
    value: str,  # Candidate password hash string from a users file
) -> bool:  # True when value is a well-formed scrypt hash string
    """Return True when value is a valid encoded scrypt password hash."""
    return _parse_scrypt_hash(value) is not None


def verify_password(
    password: str,  # Plaintext password supplied by a caller
    stored_hash: str,  # Encoded scrypt password hash to check against
) -> bool:  # True when the password matches stored_hash
    """Verify a plaintext password against an encoded scrypt hash."""
    parsed = _parse_scrypt_hash(stored_hash)
    if parsed is None or not password:
        return False
    n_val, r_val, p_val, salt, expected = parsed
    derived = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=n_val,
        r=r_val,
        p=p_val,
        maxmem=_SCRYPT_MAXMEM,
        dklen=len(expected),
    )
    return hmac.compare_digest(derived, expected)


def sign_token(
    secret: bytes,  # Signing key bytes for HMAC-SHA256
    payload: Mapping[str, Any],  # JSON-serializable claims dictionary
) -> str:  # Dot-separated base64url payload and HMAC signature
    """Sign a JSON claims mapping into a compact HMAC-SHA256 token."""
    raw_body = json.dumps(dict(payload), separators=(",", ":"), sort_keys=True).encode("utf-8")
    body = _b64url_encode(raw_body)
    sig = hmac.new(secret, body.encode("ascii"), hashlib.sha256).digest()
    return f"{body}.{_b64url_encode(sig)}"


def verify_token(
    secret: bytes,  # Signing key bytes used to verify the token
    token: str,  # Compact token string from a cookie or bearer header
    *,
    now: float | None = None,  # Optional Unix timestamp override for testing
) -> dict[str, Any] | None:  # Verified claims dict, or None when invalid or expired
    """Verify a signed token and enforce its expiry claim."""
    if not token or "." not in token:
        return None
    parts = token.split(".")
    if len(parts) != 2:
        return None
    body, sig_b64 = parts
    try:
        expected = hmac.new(secret, body.encode("ascii"), hashlib.sha256).digest()
        given = _b64url_decode(sig_b64)
        if not hmac.compare_digest(expected, given):
            return None
        claims = json.loads(_b64url_decode(body).decode("utf-8"))
    except (ValueError, UnicodeError):
        return None
    if not isinstance(claims, dict):
        return None
    exp = claims.get("exp")
    current = time.time() if now is None else now
    if isinstance(exp, bool) or not isinstance(exp, (int, float)) or not math.isfinite(exp) or exp <= current:
        return None
    return claims


@dataclass(frozen=True)
class UserRecord:
    """One user entry stored in the password file."""

    principal: Principal  # Identity and roles for this user
    password_hash: str  # Encoded scrypt hash; plaintext passwords are rejected


def load_users_file(
    path: str | Path,  # Path to a YAML or JSON users file on disk
) -> dict[str, UserRecord]:  # Mapping of user ID to validated UserRecord
    """Load and validate user entries from a YAML or JSON password file.

    Rejects plaintext passwords, unknown roles and duplicate user IDs.
    """
    file_path = Path(path)
    if not file_path.is_file():
        raise ConfigError(f"users file does not exist: {file_path}")
    try:
        raw = yaml.safe_load(file_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
        raise ConfigError(f"cannot read users file {file_path}: {exc}") from exc
    if not isinstance(raw, dict) or not isinstance(raw.get("users"), list):
        raise ConfigError(f"users file {file_path} must contain a top-level 'users' list")
    records: dict[str, UserRecord] = {}
    for index, entry in enumerate(raw["users"]):
        if not isinstance(entry, dict):
            raise ConfigError(f"users[{index}] in {file_path} must be a mapping")
        pw_hash = entry.get("password_hash")
        if not isinstance(pw_hash, str) or not is_valid_password_hash(pw_hash):
            raise ConfigError(
                f"users[{index}] in {file_path} must have an encoded scrypt password_hash; plaintext is rejected"
            )
        roles = entry.get("roles")
        if not isinstance(roles, list) or not all(isinstance(r, str) for r in roles):
            raise ConfigError(f"users[{index}] in {file_path} must define roles as a list of strings")
        raw_groups = entry.get("groups")
        groups = [] if raw_groups is None else raw_groups
        if not isinstance(groups, list) or not all(isinstance(g, str) for g in groups):
            raise ConfigError(f"users[{index}] in {file_path} must define groups as a list of strings")
        user_id = entry.get("id")
        actor = entry.get("actor")
        org = entry.get("org")
        raw_display = entry.get("display_name")
        if not isinstance(user_id, str) or not isinstance(actor, str) or not isinstance(org, str):
            raise ConfigError(f"users[{index}] in {file_path} must define id, actor and org as strings")
        if raw_display is not None and not isinstance(raw_display, str):
            raise ConfigError(f"users[{index}] in {file_path} must define display_name as a string")
        try:
            principal = Principal(
                id=user_id,
                actor=actor,
                display_name=raw_display if raw_display else user_id,
                org=org,
                roles=tuple(roles),
                groups=tuple(groups),
                auth_source="password_file",
            )
        except ValueError as exc:
            raise ConfigError(f"users[{index}] in {file_path}: {exc}") from exc
        if principal.id in records:
            raise ConfigError(f"duplicate user id {principal.id!r} in {file_path}")
        records[principal.id] = UserRecord(principal=principal, password_hash=pw_hash)
    return records


@contextmanager
def _users_file_lock(file_path: Path) -> Iterator[None]:
    """Acquire an exclusive advisory flock on a sibling <filename>.lock file."""
    file_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = file_path.parent / f"{file_path.name}.lock"
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def save_users_file(
    path: str | Path,  # Destination YAML or JSON path
    users: Mapping[str, UserRecord],  # Mapping of user ID to UserRecord to persist
) -> None:  # Nothing
    """Atomically write user records, preserving existing file mode (default 0o600) with fsync."""
    file_path = Path(path)
    file_path.parent.mkdir(parents=True, exist_ok=True)
    mode = 0o600
    try:
        mode = stat.S_IMODE(file_path.stat().st_mode)
    except FileNotFoundError:
        pass
    serialized = {
        "users": [
            {
                "id": rec.principal.id,
                "actor": rec.principal.actor,
                "display_name": rec.principal.display_name,
                "org": rec.principal.org,
                "roles": list(rec.principal.roles),
                "groups": list(rec.principal.groups),
                "password_hash": rec.password_hash,
            }
            for _, rec in sorted(users.items())
        ]
    }
    if file_path.suffix.lower() == ".json":
        text = json.dumps(serialized, indent=2) + "\n"
    else:
        text = yaml.safe_dump(serialized, sort_keys=False)
    fd, tmp_name = tempfile.mkstemp(dir=file_path.parent, prefix=".users-", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        os.chmod(fd, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, file_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def add_user(
    path: str | Path,  # Users file to create or update
    *,
    user_id: str,  # Unique user ID
    actor: str,  # Email or actor recorded in provrun evidence
    display_name: str,  # Human-readable display name
    org: str,  # Default org or tenant
    roles: Iterable[str],  # One or more roles from ROLES
    password: str,  # Plaintext password to hash with scrypt
    groups: Iterable[str] = (),  # Optional group identifiers
) -> UserRecord:  # Newly created UserRecord
    """Add a new hashed user entry to a password file."""
    file_path = Path(path)
    with _users_file_lock(file_path):
        users = load_users_file(file_path) if file_path.is_file() else {}
        if user_id in users:
            raise ConfigError(f"user {user_id!r} already exists in {file_path}")
        try:
            principal = Principal(
                id=user_id,
                actor=actor,
                display_name=display_name,
                org=org,
                roles=tuple(roles),
                groups=tuple(groups),
                auth_source="password_file",
            )
        except ValueError as exc:
            raise ConfigError(str(exc)) from exc
        record = UserRecord(principal=principal, password_hash=hash_password(password))
        users[user_id] = record
        save_users_file(file_path, users)
        return record


def set_user_password(
    path: str | Path,  # Existing users file to update
    user_id: str,  # Existing user ID whose password changes
    password: str,  # New plaintext password to hash with scrypt
) -> UserRecord:  # Updated UserRecord
    """Replace the password hash of an existing user in a password file."""
    file_path = Path(path)
    with _users_file_lock(file_path):
        users = load_users_file(file_path)
        if user_id not in users:
            raise ConfigError(f"no user {user_id!r} in {file_path}")
        existing = users[user_id]
        updated = UserRecord(principal=existing.principal, password_hash=hash_password(password))
        users[user_id] = updated
        save_users_file(file_path, users)
        return updated


def update_user(
    path: str | Path,  # Existing users file to update
    user_id: str,  # Existing user ID to modify
    *,
    actor: str | None = None,  # Optional replacement actor email
    display_name: str | None = None,  # Optional replacement display name
    org: str | None = None,  # Optional replacement default org or tenant
    roles: Iterable[str] | None = None,  # Optional replacement roles from ROLES
    groups: Iterable[str] | None = None,  # Optional replacement group identifiers
) -> UserRecord:  # Updated UserRecord persisted atomically
    """Update metadata, roles or groups of an existing user in a password file."""
    file_path = Path(path)
    with _users_file_lock(file_path):
        users = load_users_file(file_path)
        if user_id not in users:
            raise ConfigError(f"no user {user_id!r} in {file_path}")
        existing = users[user_id]
        old = existing.principal
        try:
            principal = Principal(
                id=old.id,
                actor=old.actor if actor is None else actor,
                display_name=old.display_name if display_name is None else display_name,
                org=old.org if org is None else org,
                roles=old.roles if roles is None else tuple(roles),
                groups=old.groups if groups is None else tuple(groups),
                auth_source=old.auth_source,
            )
        except ValueError as exc:
            raise ConfigError(str(exc)) from exc
        updated = UserRecord(principal=principal, password_hash=existing.password_hash)
        users[user_id] = updated
        save_users_file(file_path, users)
        return updated


def delete_user(
    path: str | Path,  # Existing users file to update
    user_id: str,  # Existing user ID to remove
) -> UserRecord:  # Removed UserRecord
    """Remove an existing user entry atomically from a password file."""
    file_path = Path(path)
    with _users_file_lock(file_path):
        users = load_users_file(file_path)
        if user_id not in users:
            raise ConfigError(f"no user {user_id!r} in {file_path}")
        removed = users.pop(user_id)
        save_users_file(file_path, users)
        return removed


class _LoginPayload(BaseModel):
    """Request body for username and password sign-in."""

    username: str
    password: str


class AuthProvider(ABC):
    """Abstract authentication provider turning HTTP requests into principals."""

    name: str  # Short provider identifier, such as "password_file"

    @abstractmethod
    async def authenticate_credentials(
        self,
        username: str,  # User ID or login name
        password: str,  # Secret password supplied by the caller
    ) -> Principal | None:  # Authenticated Principal, or None on bad credentials
        """Verify direct credentials when the provider supports password login."""

    @abstractmethod
    async def resolve_request(
        self,
        request: Request,  # Incoming FastAPI request
    ) -> Principal | None:  # Authenticated Principal, or None when unauthenticated
        """Read the session cookie or bearer token and return the signed-in principal."""

    @abstractmethod
    async def issue_session(
        self,
        response: Response,  # Outgoing FastAPI response to attach the cookie to
        principal: Principal,  # Authenticated principal to sign into the session
    ) -> None:  # Nothing
        """Attach a signed HTTP-only session cookie to the response."""

    @abstractmethod
    async def clear_session(
        self,
        response: Response,  # Outgoing FastAPI response to clear the cookie on
    ) -> None:  # Nothing
        """Remove the session cookie on sign-out."""

    def login_routes(self) -> APIRouter:  # FastAPI router holding auth endpoints
        """Return provider-specific routes such as /auth/login and /auth/logout."""
        return APIRouter()


class PasswordFileAuthProvider(AuthProvider):
    """Password-file authentication provider backed by scrypt and signed cookies."""

    name: str = "password_file"

    def __init__(
        self,
        users_file: str | Path,  # Path to YAML or JSON users file
        session_secret: str,  # Signing secret of at least 16 characters
        *,
        cookie_name: str = "provui_session",  # Name of the HTTP-only session cookie
        session_ttl: timedelta = timedelta(hours=12),  # Session and token lifetime
        secure_cookie: bool = False,  # Set True when served over HTTPS
        reload_on_mtime: bool = True,  # Reload users when the file changes on disk
    ):
        secret_bytes = session_secret.encode("utf-8")
        if len(secret_bytes) < _MIN_SECRET_BYTES:
            raise ConfigError(f"session_secret must be at least {_MIN_SECRET_BYTES} bytes")
        self.users_file = Path(users_file)
        self._secret = secret_bytes
        self.cookie_name = cookie_name
        self.session_ttl = session_ttl
        self.secure_cookie = secure_cookie
        self.reload_on_mtime = reload_on_mtime
        self._stamp: tuple[int, int, int] | None = None
        self._users: dict[str, UserRecord] = {}
        self._load_users()

    def _file_stamp(self) -> tuple[int, int, int]:
        """Return the modification time, byte size and inode of users_file."""
        stat = self.users_file.stat()
        return stat.st_mtime_ns, stat.st_size, stat.st_ino

    def _load_users(self) -> dict[str, UserRecord]:
        """Load or reload user records from users_file when needed."""
        if self._stamp is not None and not self.reload_on_mtime:
            return self._users
        if self._stamp is None:
            self._users = load_users_file(self.users_file)
            self._stamp = self._file_stamp()
            return self._users
        try:
            stamp = self._file_stamp()
            if stamp != self._stamp:
                self._users = load_users_file(self.users_file)
                self._stamp = stamp
        except (OSError, ConfigError) as exc:
            _LOGGER.warning("failed to reload users file %s; failing closed: %s", self.users_file, exc)
            return {}
        return self._users

    def _make_token(self, principal: Principal, *, kind: str) -> str:
        """Create a signed session or bearer token for principal."""
        now = int(time.time())
        ttl = max(1, int(self.session_ttl.total_seconds()))
        return sign_token(
            self._secret,
            {
                "sub": principal.id,
                "kind": kind,
                "iat": now,
                "exp": now + ttl,
                "jti": secrets.token_hex(8),
            },
        )

    def issue_bearer_token(
        self,
        principal: Principal,  # Authenticated principal to issue a bearer token for
    ) -> str:  # Signed bearer token string
        """Issue a signed bearer token for API automation."""
        return self._make_token(principal, kind="bearer")

    async def authenticate_credentials(
        self,
        username: str,  # User ID to authenticate
        password: str,  # Plaintext password to check
    ) -> Principal | None:  # Authenticated Principal, or None on invalid credentials
        """Verify username and password against the scrypt password file."""
        users = self._load_users()
        record = users.get(username)
        if record is None:
            verify_password(password, _DUMMY_HASH)
            return None
        if not verify_password(password, record.password_hash):
            return None
        return record.principal

    async def resolve_request(
        self,
        request: Request,  # Incoming HTTP request
    ) -> Principal | None:  # Authenticated Principal, or None when unauthenticated
        """Resolve a signed-in principal from a bearer header or session cookie."""
        token: str | None = None
        expected_kind: str | None = None
        auth_header = request.headers.get("authorization", "")
        if auth_header.lower().startswith("bearer "):
            token = auth_header[7:].strip()
            expected_kind = "bearer"
        else:
            cookie_val = request.cookies.get(self.cookie_name)
            if cookie_val:
                token = cookie_val
                expected_kind = "session"
        if not token:
            return None
        claims = verify_token(self._secret, token)
        if claims is None or claims.get("kind") != expected_kind:
            return None
        sub = claims.get("sub")
        if not isinstance(sub, str):
            return None
        record = self._load_users().get(sub)
        return record.principal if record is not None else None

    async def issue_session(
        self,
        response: Response,  # HTTP response that receives the Set-Cookie header
        principal: Principal,  # Authenticated principal to sign
    ) -> None:  # Nothing
        """Attach a signed HTTP-only SameSite=Lax session cookie."""
        token = self._make_token(principal, kind="session")
        response.set_cookie(
            key=self.cookie_name,
            value=token,
            httponly=True,
            samesite="lax",
            secure=self.secure_cookie,
            max_age=max(1, int(self.session_ttl.total_seconds())),
            path="/",
        )

    async def clear_session(
        self,
        response: Response,  # HTTP response that clears the session cookie
    ) -> None:  # Nothing
        """Delete the session cookie on sign-out."""
        response.delete_cookie(
            key=self.cookie_name,
            path="/",
            httponly=True,
            samesite="lax",
            secure=self.secure_cookie,
        )

    def login_routes(self) -> APIRouter:  # Router exposing /auth/login, /auth/token, /auth/logout and /auth/me
        """Build the FastAPI router for password-file sign-in and session lookup."""
        router = APIRouter(prefix="/auth", tags=["auth"])
        provider = self

        @router.post("/login")
        async def login(payload: _LoginPayload, response: Response) -> dict[str, object]:
            """Authenticate credentials and set an HTTP-only session cookie."""
            principal = await provider.authenticate_credentials(payload.username, payload.password)
            if principal is None:
                raise HTTPException(status_code=401, detail="invalid username or password")
            await provider.issue_session(response, principal)
            return {
                "principal": principal.as_dict(),
                "active_role": principal.primary_role,
                "available_roles": list(ROLES),
                "auth_provider": provider.name,
            }

        @router.post("/token")
        async def token(payload: _LoginPayload) -> dict[str, object]:
            """Authenticate credentials and return a signed bearer token."""
            principal = await provider.authenticate_credentials(payload.username, payload.password)
            if principal is None:
                raise HTTPException(status_code=401, detail="invalid username or password")
            return {
                "access_token": provider.issue_bearer_token(principal),
                "token_type": "bearer",
                "expires_in": max(1, int(provider.session_ttl.total_seconds())),
                "principal": principal.as_dict(),
            }

        @router.post("/logout")
        async def logout(response: Response) -> dict[str, bool]:
            """Clear the session cookie for the current browser."""
            await provider.clear_session(response)
            return {"ok": True}

        @router.get("/me")
        async def me(request: Request) -> dict[str, object]:
            """Return the signed-in principal or HTTP 401 when unauthenticated."""
            principal = await provider.resolve_request(request)
            if principal is None:
                raise HTTPException(status_code=401, detail="authentication required")
            return {
                "principal": principal.as_dict(),
                "active_role": principal.primary_role,
                "available_roles": list(ROLES),
                "auth_provider": provider.name,
            }

        return router
