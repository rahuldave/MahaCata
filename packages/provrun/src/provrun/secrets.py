"""Host-side SecretsManager abstraction for resolving credential references without ambient secrets.

Secrets are resolved strictly on the host into time-bounded `SecretLease` objects whose
`repr()` and `redacted_dict()` never expose raw secret values. Supported schemes are
`env:`, `local-vault:`, `azure-kv:`, `vault:`, `role:` and `auth-file:`.
"""

from __future__ import annotations

import base64
import contextlib
import errno
import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets as std_secrets
import shutil
import struct
import tempfile
import threading
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path, PurePosixPath
from typing import Any

from .errors import ProvrunError

__all__ = [
    "AzureKeyVaultSecretsManager",
    "ChainedSecretsManager",
    "LocalEncryptedSecretsManager",
    "LocalEnvSecretsManager",
    "SecretError",
    "SecretLease",
    "SecretsManager",
    "VALID_CREDENTIAL_SCHEMES",
    "default_secrets_manager",
    "parse_credential_ref",
    "worker_secrets_manager",
]

VALID_CREDENTIAL_SCHEMES: frozenset[str] = frozenset({"env", "local-vault", "azure-kv", "vault", "role", "auth-file"})
_VAULT_VERSION = 2
_VAULT_SUPPORTED_VERSIONS = frozenset({1, 2})
_VAULT_SALT_LEN = 16
_VAULT_NONCE_LEN = 16
_AZURE_VAULT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9-]{1,22}[A-Za-z0-9]$")
_AZURE_SECRET_RE = re.compile(r"^[A-Za-z0-9-]+$")


class SecretError(ProvrunError):
    """Raised when a credential reference is invalid, missing or cannot be decrypted."""


def parse_credential_ref(
    ref: str,  # Credential reference string such as env:OPENAI_API_KEY or local-vault:openai
) -> tuple[str, str]:  # (scheme, target) pair with whitespace trimmed
    """Parse and validate a `scheme:target` credential reference."""
    if not isinstance(ref, str) or ":" not in ref:
        raise SecretError(f"invalid credential reference {ref!r}; expected <scheme>:<target>")
    scheme, target = ref.split(":", 1)
    scheme = scheme.strip().lower()
    target = target.strip()
    if scheme not in VALID_CREDENTIAL_SCHEMES or not target:
        allowed = ", ".join(sorted(VALID_CREDENTIAL_SCHEMES))
        raise SecretError(f"unsupported credential reference {ref!r}; scheme must be one of {allowed}")
    return scheme, target


def _check_env_key(key: str) -> str:
    """Validate an environment variable name before inserting it into a SecretLease."""
    clean = key.strip()
    if not clean or any(ch in clean for ch in ("=", "\x00", "\r", "\n")):
        raise SecretError(f"invalid environment variable name {key!r}")
    return clean


def _lease_expiry(ttl_seconds: int) -> str:
    """Compute an ISO-8601 UTC expiry timestamp ttl_seconds from now."""
    if ttl_seconds < 1:
        raise SecretError(f"ttl_seconds must be >= 1; got {ttl_seconds!r}")
    return (datetime.now(timezone.utc) + timedelta(seconds=ttl_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class SecretLease:
    """Time-bounded, redacted handle carrying resolved host credentials or read-only auth mounts."""

    ref: str  # Original credential_ref URI (never contains raw secret values)
    scheme: str  # Scheme portion of ref (env, local-vault, azure-kv, auth-file, ...)
    env_vars: Mapping[str, str] = field(default_factory=dict)  # Resolved env variables to inject
    mount_paths: tuple[tuple[Path, str], ...] = ()  # Read-only (host_path, container_target) mounts
    expires_at: str | None = None  # ISO-8601 UTC expiry timestamp
    backend: str = ""  # Name of the SecretsManager that issued this lease
    lease_id: str = field(default_factory=lambda: f"lease-{uuid.uuid4().hex[:12]}")  # Unique lease identifier
    metadata: Mapping[str, Any] = field(default_factory=dict)  # Non-secret audit metadata

    def __repr__(self) -> str:
        """Return a safe representation that never exposes secret values."""
        keys = sorted(self.env_vars)
        targets = [t for _, t in self.mount_paths]
        return (
            f"SecretLease(lease_id={self.lease_id!r}, ref={self.ref!r}, backend={self.backend!r}, "
            f"env_keys={keys!r}, mount_targets={targets!r}, expires_at={self.expires_at!r})"
        )

    def redacted_dict(self) -> dict[str, Any]:  # JSON-safe audit summary without secret values
        """Return a JSON-safe audit summary without any secret values."""
        return {
            "lease_id": self.lease_id,
            "ref": self.ref,
            "scheme": self.scheme,
            "backend": self.backend,
            "env_keys": sorted(self.env_vars),
            "mount_targets": [target for _, target in self.mount_paths],
            "expires_at": self.expires_at,
            "metadata": dict(self.metadata),
        }


_STATE_INIT_LOCK = threading.Lock()


class SecretsManager(ABC):
    """Abstract host-side manager that resolves credential references into SecretLease objects."""

    name: str = "secrets"

    def _lease_state(self) -> tuple[threading.Lock, set[str], dict[str, list[Path]]]:
        """Lazily initialize per-manager lease revocation and temp-path cleanup state."""
        lock = getattr(self, "_revocation_lock", None)
        if lock is None:
            with _STATE_INIT_LOCK:
                lock = getattr(self, "_revocation_lock", None)
                if lock is None:
                    lock = threading.Lock()
                    self._revocation_lock = lock
                    self._revoked_lease_ids: set[str] = set()
                    self._lease_temp_paths: dict[str, list[Path]] = {}
        return lock, self._revoked_lease_ids, self._lease_temp_paths

    def register_temp_path(
        self,
        lease_id: str,  # Lease identifier owning the temporary host auth path
        path: str | Path,  # Host temporary file or directory removed on revoke()
    ) -> None:  # Nothing
        """Associate a temporary host auth path (such as an ephemeral DOCKER_CONFIG dir) with ``lease_id``."""
        target = Path(path)
        lock, revoked, temp_paths = self._lease_state()
        already_revoked = False
        with lock:
            if lease_id in revoked:
                already_revoked = True
            else:
                temp_paths.setdefault(lease_id, []).append(target)
        if already_revoked:
            _purge_temp_auth_path(target)

    def is_revoked(
        self,
        lease_id: SecretLease | str,  # Lease object or lease_id string to query
    ) -> bool:  # True when revoke() was called for lease_id
        """Return True when ``lease_id`` has been revoked on this manager."""
        lid = lease_id.lease_id if isinstance(lease_id, SecretLease) else str(lease_id)
        lock, revoked, _ = self._lease_state()
        with lock:
            return lid in revoked

    @abstractmethod
    def supports(
        self,
        ref: str,  # Credential reference string to check
    ) -> bool:  # True when this manager handles the reference scheme
        """Return True when this manager can resolve ref."""

    @abstractmethod
    def resolve(
        self,
        ref: str,  # Credential reference URI (for example env:OPENAI_API_KEY)
        *,
        target_env: str | None = None,  # Optional environment variable name to bind the secret under
        ttl_seconds: int = 900,  # Lease lifetime in seconds
    ) -> SecretLease:  # Time-bounded SecretLease carrying env_vars or mount_paths
        """Resolve ref into a time-bounded SecretLease or raise SecretError."""

    def revoke(
        self,
        lease: SecretLease,  # Lease previously returned by resolve()
    ) -> None:  # Nothing
        """Mark ``lease`` revoked and delete any temporary host auth directories registered for it."""
        lock, revoked, temp_paths = self._lease_state()
        with lock:
            revoked.add(lease.lease_id)
            paths = temp_paths.pop(lease.lease_id, [])
        for p in paths:
            _purge_temp_auth_path(p)


def _purge_temp_auth_path(path: Path) -> None:
    """Securely remove a host temporary auth file or directory without following symlinks."""
    with contextlib.suppress(OSError):
        if path.is_symlink() or path.is_file():
            path.unlink(missing_ok=True)
        elif path.is_dir():
            shutil.rmtree(path, ignore_errors=True)


class LocalEnvSecretsManager(SecretsManager):
    """Resolve `env:<VAR>` from a host environment mapping and `auth-file:<PATH>` as a read-only mount."""

    name = "local_env"

    def __init__(
        self,
        environ: Mapping[str, str] | None = None,  # Optional environment mapping; None reads os.environ
        *,
        allowed_auth_roots: Sequence[Path] | None = None,  # Optional allowed host roots for auth-file: mounts
        preleased_refs: Mapping[str, Sequence[str]] | None = None,  # Optional ref -> env var names leased by host
        restrict_to_preleased: bool = False,  # When True, refuse any ref not explicitly listed in preleased_refs
    ) -> None:
        self._environ = environ
        self._allowed_auth_roots = tuple(Path(p).expanduser().resolve() for p in (allowed_auth_roots or ()))
        self._restrict_to_preleased = bool(restrict_to_preleased)
        self._preleased_refs: dict[str, tuple[str, ...]] = {
            str(ref).strip(): tuple(str(k).strip() for k in keys if isinstance(k, str) and k.strip())
            for ref, keys in (preleased_refs or {}).items()
            if isinstance(ref, str) and ref.strip()
        }

    def supports(
        self,
        ref: str,  # Credential reference string to check
    ) -> bool:  # True for env:, auth-file:, or host pre-leased references
        """Return True for `env:`, `auth-file:`, or explicitly pre-leased credential references."""
        if isinstance(ref, str) and ref.strip() in self._preleased_refs:
            return True
        if self._restrict_to_preleased:
            return False
        try:
            scheme, _ = parse_credential_ref(ref)
        except SecretError:
            return False
        return scheme in {"env", "auth-file"}

    def resolve(
        self,
        ref: str,  # Credential reference string (env:<VAR>, auth-file:<PATH>, or pre-leased ref)
        *,
        target_env: str | None = None,  # Optional env variable name overriding the default target
        ttl_seconds: int = 900,  # Lease lifetime in seconds
    ) -> SecretLease:  # Time-bounded SecretLease carrying env_vars or read-only mount_paths
        """Resolve an `env:` variable, a host pre-leased ref, or validate an `auth-file:` path."""
        scheme, target = parse_credential_ref(ref)
        expires = _lease_expiry(ttl_seconds)
        clean_ref = ref.strip()
        if clean_ref in self._preleased_refs:
            env = os.environ if self._environ is None else self._environ
            keys = self._preleased_refs[clean_ref]
            found: dict[str, str] = {}
            for key in keys:
                val = env.get(key)
                if not val:
                    raise SecretError(f"pre-leased environment variable {key!r} for {ref!r} is not set or empty")
                dest = _check_env_key(
                    target_env.strip() if len(keys) == 1 and isinstance(target_env, str) and target_env.strip() else key
                )
                found[dest] = val
            return SecretLease(
                ref=ref,
                scheme=scheme,
                env_vars=found,
                expires_at=expires,
                backend=self.name,
            )
        if self._restrict_to_preleased:
            raise SecretError(f"credential reference {ref!r} was not pre-leased by the host orchestrator")
        if scheme == "env":
            env = os.environ if self._environ is None else self._environ
            val = env.get(target)
            if not val:
                raise SecretError(f"environment variable {target!r} for {ref!r} is not set or empty")
            env_key = _check_env_key(
                target_env.strip() if isinstance(target_env, str) and target_env.strip() else target
            )
            return SecretLease(
                ref=ref,
                scheme=scheme,
                env_vars={env_key: val},
                expires_at=expires,
                backend=self.name,
            )
        if scheme == "auth-file":
            host_spec, _, container_target = target.partition("->")
            host_spec = host_spec.strip()
            if not host_spec:
                raise SecretError(f"auth-file path for {ref!r} is empty")
            if not self._allowed_auth_roots:
                raise SecretError(
                    f"auth-file resolution for {ref!r} requires explicit allowed_auth_roots on LocalEnvSecretsManager"
                )
            host_path = Path(host_spec).expanduser().resolve()
            if not host_path.is_file():
                raise SecretError(f"auth-file path for {ref!r} does not exist or is not a regular file")
            if not any(host_path.is_relative_to(root) for root in self._allowed_auth_roots):
                raise SecretError(f"auth-file path for {ref!r} is outside allowed_auth_roots")
            mount_target = container_target.strip() or f"/run/secrets/{host_path.name}"
            if (
                not mount_target.startswith("/")
                or "\\" in mount_target
                or any(ord(ch) < 32 for ch in mount_target)
                or ".." in PurePosixPath(mount_target).parts
            ):
                raise SecretError(
                    f"auth-file container target {mount_target!r} must be a normalized absolute POSIX path without '..'"
                )
            return SecretLease(
                ref=ref,
                scheme=scheme,
                mount_paths=((host_path, mount_target),),
                expires_at=expires,
                backend=self.name,
                metadata={"read_only": True},
            )
        raise SecretError(f"{self.name} does not support {ref!r}")


def _derive_keys(passphrase: str, salt: bytes) -> tuple[bytes, bytes]:
    """Derive independent 32-byte encryption and MAC keys from passphrase and salt using scrypt."""
    raw = hashlib.scrypt(passphrase.encode("utf-8"), salt=salt, n=2**14, r=8, p=1, dklen=64)
    return raw[:32], raw[32:]


def _ctr_xor(key: bytes, nonce: bytes, data: bytes) -> bytes:
    """Apply a SHA-256 counter-mode keystream XOR to data."""
    out = bytearray(len(data))
    counter = 0
    pos = 0
    while pos < len(data):
        block = hashlib.sha256(key + nonce + counter.to_bytes(8, "big")).digest()
        chunk = data[pos : pos + len(block)]
        for idx, b in enumerate(chunk):
            out[pos + idx] = b ^ block[idx]
        pos += len(chunk)
        counter += 1
    return bytes(out)


class LocalEncryptedSecretsManager(SecretsManager):
    """Encrypted local file vault resolving `local-vault:<KEY>` with scrypt and Encrypt-then-MAC."""

    name = "local_encrypted"

    def __init__(
        self,
        vault_path: str | Path,  # Path to the encrypted JSON vault file (saved with 0600 permissions)
        passphrase: str,  # Master passphrase used to derive encryption and authentication keys
    ) -> None:
        if not isinstance(passphrase, str) or not passphrase:
            raise SecretError("vault passphrase must be a non-empty string")
        raw_path = Path(vault_path).expanduser()
        if raw_path.is_symlink():
            raise SecretError("encrypted vault path must not be a symlink")
        self._raw_vault_path = raw_path
        self.vault_path = raw_path.parent.resolve() / raw_path.name
        self._passphrase = passphrase

    def _check_not_symlink(self) -> None:
        """Reject symlinked vault paths before reading, locking, or writing."""
        if self._raw_vault_path.is_symlink() or self.vault_path.is_symlink():
            raise SecretError("encrypted vault path must not be a symlink")

    @contextlib.contextmanager
    def _vault_lock(self, *, exclusive: bool) -> Iterator[None]:
        """Acquire a shared or exclusive flock on a non-symlink sibling lock file."""
        self._check_not_symlink()
        lock_path = self.vault_path.parent / f"{self.vault_path.name}.lock"
        if lock_path.is_symlink():
            raise SecretError("encrypted vault lock path must not be a symlink")
        nofollow = getattr(os, "O_NOFOLLOW", 0)
        fd: int | None = None
        if exclusive:
            try:
                fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR | nofollow, 0o600)
                os.chmod(fd, 0o600)
            except OSError as exc:
                if fd is not None:
                    os.close(fd)
                raise SecretError(f"cannot open encrypted vault lock file: {exc}") from exc
        else:
            try:
                fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR | nofollow, 0o600)
            except OSError as exc:
                if exc.errno not in (errno.EROFS, errno.EACCES, errno.EPERM):
                    raise SecretError(f"cannot open encrypted vault lock file: {exc}") from exc
                # Read-only vault mount: lock existing lock file read-only or proceed unlocked if absent.
                try:
                    fd = os.open(str(lock_path), os.O_RDONLY | nofollow)
                except FileNotFoundError:
                    yield
                    return
                except OSError as ro_exc:
                    raise SecretError(f"cannot open encrypted vault lock file: {ro_exc}") from ro_exc
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
            except OSError as exc:
                raise SecretError(f"cannot lock encrypted vault: {exc}") from exc
            try:
                yield
            finally:
                with contextlib.suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    @staticmethod
    def _mac_input(version: int, salt: bytes, nonce: bytes, ciphertext: bytes) -> bytes:
        """Build domain- and length-framed MAC input for v2 or fixed-width legacy v1."""
        if version == 2:
            return struct.pack(">IIII", version, len(salt), len(nonce), len(ciphertext)) + salt + nonce + ciphertext
        return salt + nonce + ciphertext

    def supports(
        self,
        ref: str,  # Credential reference string to check
    ) -> bool:  # True for local-vault: references
        """Return True for `local-vault:` credential references."""
        try:
            scheme, _ = parse_credential_ref(ref)
        except SecretError:
            return False
        return scheme == "local-vault"

    def _read_all(self) -> dict[str, str]:
        """Decrypt and return all secrets stored in vault_path, or {} if the vault does not exist yet."""
        self._check_not_symlink()
        if not self.vault_path.exists():
            return {}
        try:
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(self.vault_path, flags)
            with os.fdopen(fd, "r", encoding="utf-8") as fh:
                envelope = json.load(fh)
        except (OSError, ValueError) as exc:
            raise SecretError(f"cannot read encrypted vault: {exc}") from exc
        version = envelope.get("v") if isinstance(envelope, dict) else None
        if (
            not isinstance(envelope, dict)
            or not isinstance(version, int)
            or isinstance(version, bool)
            or version not in _VAULT_SUPPORTED_VERSIONS
        ):
            raise SecretError("encrypted vault has an unsupported format or version")
        try:
            salt = base64.b64decode(envelope["salt"])
            nonce = base64.b64decode(envelope["nonce"])
            ciphertext = base64.b64decode(envelope["ciphertext"])
            mac = base64.b64decode(envelope["mac"])
        except (KeyError, TypeError, ValueError) as exc:
            raise SecretError("encrypted vault is missing required cryptographic fields") from exc
        if len(salt) != _VAULT_SALT_LEN or len(nonce) != _VAULT_NONCE_LEN:
            raise SecretError("encrypted vault has invalid salt or nonce length")
        enc_key, mac_key = _derive_keys(self._passphrase, salt)
        expected_mac = hmac.new(mac_key, self._mac_input(version, salt, nonce, ciphertext), hashlib.sha256).digest()
        if not hmac.compare_digest(expected_mac, mac):
            raise SecretError("encrypted vault authentication failed (wrong passphrase or tampered file)")
        plaintext = _ctr_xor(enc_key, nonce, ciphertext)
        try:
            data = json.loads(plaintext.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:  # pragma: no cover - post-MAC corruption guard
            raise SecretError("encrypted vault payload is corrupt") from exc
        if not isinstance(data, dict):  # pragma: no cover - post-MAC type guard
            raise SecretError("encrypted vault payload must be a mapping")
        return {str(k): str(v) for k, v in data.items()}

    def _write_all(self, data: Mapping[str, str]) -> None:
        """Encrypt data with a fresh salt and nonce and atomically write vault_path with 0600 mode."""
        self._check_not_symlink()
        self.vault_path.parent.mkdir(parents=True, exist_ok=True)
        salt = std_secrets.token_bytes(_VAULT_SALT_LEN)
        nonce = std_secrets.token_bytes(_VAULT_NONCE_LEN)
        enc_key, mac_key = _derive_keys(self._passphrase, salt)
        plaintext = json.dumps(dict(data), sort_keys=True).encode("utf-8")
        ciphertext = _ctr_xor(enc_key, nonce, plaintext)
        mac = hmac.new(mac_key, self._mac_input(_VAULT_VERSION, salt, nonce, ciphertext), hashlib.sha256).digest()
        envelope = {
            "v": _VAULT_VERSION,
            "salt": base64.b64encode(salt).decode("ascii"),
            "nonce": base64.b64encode(nonce).decode("ascii"),
            "ciphertext": base64.b64encode(ciphertext).decode("ascii"),
            "mac": base64.b64encode(mac).decode("ascii"),
        }
        fd, tmp_name = tempfile.mkstemp(prefix=".vault-", dir=str(self.vault_path.parent))
        tmp_path = Path(tmp_name)
        try:
            os.chmod(tmp_path, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(envelope, fh, indent=2, sort_keys=True)
            self._check_not_symlink()
            os.replace(tmp_path, self.vault_path)
            os.chmod(self.vault_path, 0o600)
        except BaseException:  # pragma: no cover - atomic write cleanup guard
            tmp_path.unlink(missing_ok=True)
            raise

    def set_secret(
        self,
        key: str,  # Secret key name (stored under local-vault:<key>)
        value: str,  # Secret value to encrypt at rest
    ) -> None:  # Nothing
        """Store or update one secret in the local encrypted vault."""
        clean_key = key.strip()
        if not clean_key or not isinstance(value, str) or not value:
            raise SecretError("secret key and value must be non-empty strings")
        self.vault_path.parent.mkdir(parents=True, exist_ok=True)
        with self._vault_lock(exclusive=True):
            data = self._read_all()
            data[clean_key] = value
            self._write_all(data)

    def delete_secret(
        self,
        key: str,  # Secret key name to remove
    ) -> bool:  # True if the key existed and was removed
        """Remove one secret key from the local encrypted vault."""
        self._check_not_symlink()
        clean_key = key.strip()
        if not clean_key or not self.vault_path.parent.exists():
            return False
        with self._vault_lock(exclusive=True):
            data = self._read_all()
            if clean_key not in data:
                return False
            del data[clean_key]
            self._write_all(data)
            return True

    def list_keys(self) -> list[str]:  # Sorted secret key names (never values)
        """Return the sorted list of secret key names stored in the vault."""
        self._check_not_symlink()
        if not self.vault_path.parent.exists():
            return []
        with self._vault_lock(exclusive=False):
            return sorted(self._read_all())

    def resolve(
        self,
        ref: str,  # Credential reference shaped local-vault:<KEY>
        *,
        target_env: str | None = None,  # Optional env variable name overriding the default target
        ttl_seconds: int = 900,  # Lease lifetime in seconds
    ) -> SecretLease:  # Time-bounded SecretLease carrying decrypted secret env var
        """Decrypt and lease one `local-vault:<KEY>` secret."""
        scheme, target = parse_credential_ref(ref)
        if scheme != "local-vault":
            raise SecretError(f"{self.name} does not support {ref!r}")
        self._check_not_symlink()
        if not self.vault_path.parent.exists():
            raise SecretError(f"secret {target!r} was not found in local encrypted vault")
        with self._vault_lock(exclusive=False):
            data = self._read_all()
        if target not in data:
            raise SecretError(f"secret {target!r} was not found in local encrypted vault")
        env_key = _check_env_key(
            target_env.strip()
            if isinstance(target_env, str) and target_env.strip()
            else target.upper().replace("/", "_").replace("-", "_")
        )
        return SecretLease(
            ref=ref,
            scheme=scheme,
            env_vars={env_key: data[target]},
            expires_at=_lease_expiry(ttl_seconds),
            backend=self.name,
        )


class AzureKeyVaultSecretsManager(SecretsManager):
    """Azure Key Vault seam resolving `azure-kv:<VAULT_NAME>/<SECRET_NAME>` references."""

    name = "azure_key_vault"

    def __init__(
        self,
        *,
        client_factory: Callable[[str], Any] | None = None,  # Optional factory taking vault_url -> SecretClient
    ) -> None:
        self._client_factory = client_factory
        self._clients: dict[str, Any] = {}

    def supports(
        self,
        ref: str,  # Credential reference string to check
    ) -> bool:  # True for azure-kv: references
        """Return True for `azure-kv:` credential references."""
        try:
            scheme, _ = parse_credential_ref(ref)
        except SecretError:
            return False
        return scheme == "azure-kv"

    def _client_for(self, vault_name: str) -> Any:
        """Return or construct a Key Vault SecretClient for vault_name."""
        vault_url = f"https://{vault_name}.vault.azure.net"
        if vault_url in self._clients:
            return self._clients[vault_url]
        if self._client_factory is not None:
            client = self._client_factory(vault_url)
        else:  # pragma: no cover - optional azure-keyvault-secrets SDK import
            try:
                from azure.identity import DefaultAzureCredential
                from azure.keyvault.secrets import SecretClient
            except ImportError as exc:
                raise SecretError(
                    "azure-keyvault-secrets and azure-identity are required to resolve azure-kv: references"
                ) from exc
            client = SecretClient(vault_url=vault_url, credential=DefaultAzureCredential())
        self._clients[vault_url] = client
        return client

    def resolve(
        self,
        ref: str,  # Credential reference shaped azure-kv:<VAULT>/<SECRET>
        *,
        target_env: str | None = None,  # Optional env variable name overriding the default target
        ttl_seconds: int = 900,  # Lease lifetime in seconds
    ) -> SecretLease:  # Time-bounded SecretLease carrying fetched Key Vault secret
        """Resolve an `azure-kv:<VAULT>/<SECRET>` reference into a SecretLease."""
        scheme, target = parse_credential_ref(ref)
        if scheme != "azure-kv":
            raise SecretError(f"{self.name} does not support {ref!r}")
        vault_name, sep, secret_name = target.partition("/")
        vault_name = vault_name.strip()
        secret_name = secret_name.strip()
        if not sep or not vault_name or not secret_name:
            raise SecretError(f"invalid azure-kv reference {ref!r}; expected azure-kv:<vault>/<secret>")
        if not _AZURE_VAULT_RE.match(vault_name):
            raise SecretError(f"invalid Azure Key Vault name {vault_name!r}; must be 3-24 alphanumeric/hyphen chars")
        if not _AZURE_SECRET_RE.match(secret_name):
            raise SecretError(f"invalid Azure Key Vault secret name {secret_name!r}; must match [A-Za-z0-9-]+")
        client = self._client_for(vault_name)
        try:
            secret_obj = client.get_secret(secret_name)
            val = getattr(secret_obj, "value", None)
        except Exception as exc:
            raise SecretError(f"failed to fetch {ref!r} from Azure Key Vault: {exc}") from exc
        if not isinstance(val, str) or not val:
            raise SecretError(f"Azure Key Vault secret {ref!r} is empty")
        env_key = _check_env_key(
            target_env.strip()
            if isinstance(target_env, str) and target_env.strip()
            else secret_name.upper().replace("-", "_")
        )
        return SecretLease(
            ref=ref,
            scheme=scheme,
            env_vars={env_key: val},
            expires_at=_lease_expiry(ttl_seconds),
            backend=self.name,
            metadata={"vault": vault_name},
        )


class ChainedSecretsManager(SecretsManager):
    """Route credential references across an ordered chain of SecretsManager backends."""

    name = "chained"

    def __init__(
        self,
        managers: Sequence[SecretsManager],  # Ordered SecretsManager instances consulted in sequence
    ) -> None:
        self.managers = tuple(managers)

    def supports(
        self,
        ref: str,  # Credential reference string to check
    ) -> bool:  # True when any manager in the chain supports ref
        """Return True if any manager in the chain supports ref."""
        return any(m.supports(ref) for m in self.managers)

    def resolve(
        self,
        ref: str,  # Credential reference string to route across the chain
        *,
        target_env: str | None = None,  # Optional env variable name overriding the default target
        ttl_seconds: int = 900,  # Lease lifetime in seconds
    ) -> SecretLease:  # Time-bounded SecretLease issued by the first matching manager
        """Resolve ref using the first supporting manager in the chain."""
        parse_credential_ref(ref)
        for mgr in self.managers:
            if mgr.supports(ref):
                return mgr.resolve(ref, target_env=target_env, ttl_seconds=ttl_seconds)
        raise SecretError(f"no configured SecretsManager supports {ref!r}")

    def revoke(
        self,
        lease: SecretLease,  # Lease previously returned by resolve()
    ) -> None:  # Nothing
        """Revoke ``lease`` on this chain and forward revocation to every child manager."""
        super().revoke(lease)
        for mgr in self.managers:
            mgr.revoke(lease)

    def register_temp_path(
        self,
        lease_id: str,  # Lease identifier owning the temporary host auth path
        path: str | Path,  # Host temporary file or directory removed on revoke()
    ) -> None:  # Nothing
        """Register a temp auth path, deleting immediately if revoked on this chain or any child manager."""
        if any(mgr.is_revoked(lease_id) for mgr in self.managers):
            _purge_temp_auth_path(Path(path))
            return
        super().register_temp_path(lease_id, path)

    def is_revoked(
        self,
        lease_id: SecretLease | str,  # Lease object or lease_id string to query
    ) -> bool:  # True when revoked on this chain or any child manager
        """Return True when ``lease_id`` has been revoked on this chain or any child manager."""
        return super().is_revoked(lease_id) or any(mgr.is_revoked(lease_id) for mgr in self.managers)


def default_secrets_manager(
    *,
    vault_path: str | Path | None = None,  # Optional path to a local encrypted vault file
    passphrase: str | None = None,  # Master passphrase for local encrypted vault (or PROVRUN_VAULT_PASSPHRASE)
    environ: Mapping[str, str] | None = None,  # Optional environment mapping override
    allowed_auth_roots: Sequence[Path] | None = None,  # Optional allowed host roots for auth-file: mounts
    azure_client_factory: Callable[[str], Any] | None = None,  # Optional Azure Key Vault client factory
) -> ChainedSecretsManager:  # Configured ChainedSecretsManager covering local env, vault and Azure seam
    """Build the default host-side ChainedSecretsManager from explicit args or environment settings."""
    env = os.environ if environ is None else environ
    managers: list[SecretsManager] = [LocalEnvSecretsManager(environ=env, allowed_auth_roots=allowed_auth_roots)]
    eff_vault = vault_path or env.get("PROVRUN_VAULT_PATH")
    eff_pass = passphrase or env.get("PROVRUN_VAULT_PASSPHRASE")
    if eff_vault and eff_pass:
        managers.append(LocalEncryptedSecretsManager(eff_vault, eff_pass))
    managers.append(AzureKeyVaultSecretsManager(client_factory=azure_client_factory))
    return ChainedSecretsManager(managers)


def worker_secrets_manager(
    environ: Mapping[str, str] | None = None,  # Optional worker environment mapping; None reads os.environ
) -> LocalEnvSecretsManager:  # LocalEnvSecretsManager backed only by the worker's sanitized leased env
    """Build a worker-side SecretsManager restricted to pre-leased and sanitized worker env vars."""
    env = os.environ if environ is None else environ
    raw = env.get("PROVRUN_LEASED_REFS")
    preleased: dict[str, list[str]] = {}
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = {}
        if isinstance(parsed, dict):
            for ref, keys in parsed.items():
                if isinstance(ref, str) and ref.strip() and isinstance(keys, list):
                    clean_keys = [k.strip() for k in keys if isinstance(k, str) and k.strip()]
                    if clean_keys:
                        preleased[ref.strip()] = clean_keys
    return LocalEnvSecretsManager(environ=env, preleased_refs=preleased, restrict_to_preleased=True)
