"""Credential-free remote node staging over short-lived presigned URLs.

The control plane pins each catalog URI, snapshots its verified files, and builds
a ``StagingManifest`` carrying per-file SHA-256 digests and short-lived presigned
read URLs. A worker node running ``RemoteStagingTransport`` holds no long-lived
catalog or object-store credentials. It checks its local ``NodeBlobCache`` first,
downloads missing blobs from presigned URLs, verifies every blob SHA-256 and
folder ``tree_digest`` before atomic install, and returns verified ``Snapshot``
objects for ``LocalBindStager``.
"""

from __future__ import annotations

import hashlib
import http.client
import os
import re
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from provcat.cache import _sha256, find_twins, tree_digest
from provcat.errors import StoreError
from provcat.node_cache import NodeBlobCache
from provcat.uri import parse as parse_uri

from .resolve import Snapshot
from .stagers import _RESERVED_INPUT_NAMES, InputCheckError

if TYPE_CHECKING:
    from provcat import Catalog

__all__ = [
    "STAGING_MANIFEST_VERSION",
    "STAGING_ROLES",
    "RemoteStagingTransport",
    "StagingEntry",
    "StagingFileRef",
    "StagingManifest",
    "build_staging_manifest",
    "redact_presigned_url",
]

STAGING_MANIFEST_VERSION: int = 1
STAGING_ROLES: tuple[str, ...] = ("input", "skill", "context_pack")

_SHA256_RE = re.compile(r"^[0-9a-f]{64}\Z")
_LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "localhost", "::1"})
_CHUNK_BYTES = 1 << 20


def _validate_sha256(value: str, label: str) -> str:
    """Validate and normalize a 64-character lowercase hex SHA-256 digest."""
    if not isinstance(value, str):
        raise ValueError(f"{label} must be a SHA-256 hex string")
    clean = value.strip().lower()
    if not _SHA256_RE.fullmatch(clean):
        raise ValueError(f"{label} must be a 64-character hex SHA-256 digest, got {value!r}")
    return clean


def _validate_single_name(name: str, *, role: str) -> str:
    """Validate one top-level entry name staged under /input, /skills, or /context/packs."""
    if (
        not isinstance(name, str)
        or not name
        or name in (".", "..")
        or "/" in name
        or "\\" in name
        or any(ord(ch) < 32 or ord(ch) == 127 for ch in name)
    ):
        raise ValueError(f"{role} name {name!r} is empty or not a safe single path segment")
    if role == "input" and name.casefold() in _RESERVED_INPUT_NAMES:
        raise ValueError(f"{role} name {name!r} is reserved")
    return name


def _validate_rel_posix(path: str, label: str) -> str:
    """Validate a non-empty relative POSIX path without traversal, backslashes, or control characters."""
    if not isinstance(path, str) or not path or path.startswith("/") or path.endswith("/") or "\\" in path:
        raise ValueError(f"{label} must be a relative POSIX path, got {path!r}")
    parts = path.split("/")
    for part in parts:
        if part in ("", ".", "..") or any(ord(ch) < 32 or ord(ch) == 127 for ch in part):
            raise ValueError(f"{label} contains unsafe segment {part!r} in {path!r}")
    return path


def redact_presigned_url(
    url: str,  # Presigned HTTP or HTTPS URL whose query parameters may carry signatures or tokens
) -> str:  # URL with credentials, query string, and fragment removed for safe logging and evidence
    """Strip query parameters, userinfo, and fragments from a presigned URL before logging."""
    try:
        parsed = urllib.parse.urlsplit(url)
    except ValueError:
        return "<invalid-url>"
    host = parsed.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    try:
        port = parsed.port
    except ValueError:
        port = None
    netloc = f"{host}:{port}" if port is not None else host
    query = "redacted" if parsed.query else ""
    return urllib.parse.urlunsplit((parsed.scheme, netloc, parsed.path, query, ""))


@dataclass(frozen=True)
class StagingFileRef:
    """One verified file blob referenced inside a ``StagingEntry``."""

    rel_path: str  # Relative POSIX path inside a folder entry, or "" for a single-file entry
    sha256: str  # Expected 64-character lowercase hex SHA-256 digest of the raw file bytes
    size: int  # Expected byte length of the file
    presigned_url: str  # Short-lived read URL used only on NodeBlobCache miss

    def __post_init__(self) -> None:
        if not isinstance(self.rel_path, str):
            raise ValueError("rel_path must be a string")
        if self.rel_path:
            _validate_rel_posix(self.rel_path, "rel_path")
        clean = _validate_sha256(self.sha256, "sha256")
        object.__setattr__(self, "sha256", clean)
        if isinstance(self.size, bool) or not isinstance(self.size, int) or self.size < 0:
            raise ValueError(f"size must be a non-negative integer, got {self.size!r}")
        if not isinstance(self.presigned_url, str) or not self.presigned_url.strip():
            raise ValueError("presigned_url must be a non-empty string")
        if any(ord(ch) <= 32 or ord(ch) == 127 for ch in self.presigned_url):
            raise ValueError(
                f"presigned_url contains whitespace or control characters: {redact_presigned_url(self.presigned_url)}"
            )
        try:
            parsed = urllib.parse.urlsplit(self.presigned_url)
            _ = parsed.port
        except ValueError as exc:
            raise ValueError(f"invalid presigned_url {redact_presigned_url(self.presigned_url)}: {exc}") from None
        if not parsed.scheme:
            raise ValueError(f"presigned_url missing scheme: {redact_presigned_url(self.presigned_url)}")

    def to_dict(self) -> dict[str, Any]:  # Wire-format dictionary including presigned_url for transport
        """Serialize this file reference for control-plane-to-worker manifest transport."""
        return {
            "rel_path": self.rel_path,
            "sha256": self.sha256,
            "size": self.size,
            "presigned_url": self.presigned_url,
        }

    def redacted_dict(self) -> dict[str, Any]:  # Safe dictionary with presigned query credentials redacted
        """Serialize this file reference with presigned query parameters stripped for evidence or logs."""
        return {
            "rel_path": self.rel_path,
            "sha256": self.sha256,
            "size": self.size,
            "presigned_url": redact_presigned_url(self.presigned_url),
        }

    @classmethod
    def from_dict(
        cls,
        data: Mapping[str, Any],  # Deserialized JSON mapping for one file reference
    ) -> StagingFileRef:  # Validated StagingFileRef instance
        """Parse and validate a ``StagingFileRef`` from a mapping."""
        if not isinstance(data, Mapping):
            raise ValueError("file reference must be a mapping")
        return cls(
            rel_path=data.get("rel_path", ""),
            sha256=data.get("sha256", ""),
            size=data.get("size", -1),
            presigned_url=data.get("presigned_url", ""),
        )


@dataclass(frozen=True)
class StagingEntry:
    """One pinned catalog input, skill, or context pack in a ``StagingManifest``."""

    name: str  # Single-segment name staged under /input, /skills, or /context/packs
    role: str  # Staging role: "input", "skill", or "context_pack"
    uri: str  # Original requested catalog URI
    pinned_uri: str  # Immutable pinned physical URI
    kind: str  # Entry kind: "file" or "folder"
    digest: str  # Expected SHA-256 tree_digest of the file or folder
    files: tuple[StagingFileRef, ...]  # Verified file blob references in deterministic order
    empty_dirs: tuple[str, ...] = ()  # Relative POSIX paths of empty directories in folder entries

    def __post_init__(self) -> None:
        if self.role not in STAGING_ROLES:
            raise ValueError(f"role must be one of {STAGING_ROLES}, got {self.role!r}")
        _validate_single_name(self.name, role=self.role)
        if not isinstance(self.uri, str) or not self.uri.strip():
            raise ValueError("uri must be a non-empty string")
        if not isinstance(self.pinned_uri, str) or not self.pinned_uri.strip():
            raise ValueError("pinned_uri must be a non-empty string")
        if self.kind not in ("file", "folder"):
            raise ValueError(f"kind must be 'file' or 'folder', got {self.kind!r}")
        clean = _validate_sha256(self.digest, "digest")
        object.__setattr__(self, "digest", clean)
        files = tuple(self.files)
        empty_dirs = tuple(self.empty_dirs)
        object.__setattr__(self, "files", files)
        object.__setattr__(self, "empty_dirs", empty_dirs)
        if self.kind == "file":
            if len(files) != 1 or files[0].rel_path != "":
                raise ValueError(f"file staging entry {self.name!r} must have exactly one file with empty rel_path")
            if empty_dirs:
                raise ValueError(f"file staging entry {self.name!r} cannot declare empty_dirs")
        else:
            seen_rel: set[str] = set()
            rel_tuples: list[tuple[str, ...]] = []
            for ref in files:
                if not ref.rel_path:
                    raise ValueError(f"folder staging entry {self.name!r} file must have a non-empty rel_path")
                if ref.rel_path in seen_rel:
                    raise ValueError(f"folder staging entry {self.name!r} has duplicate rel_path {ref.rel_path!r}")
                seen_rel.add(ref.rel_path)
                rel_tuples.append(tuple(ref.rel_path.split("/")))
            for rel_dir in empty_dirs:
                _validate_rel_posix(rel_dir, "empty_dir")
                rel_tuples.append(tuple(rel_dir.split("/")))
            twins = find_twins(rel_tuples)
            if twins is not None:
                raise ValueError(
                    f"folder staging entry {self.name!r} has colliding paths {twins[0]!r} and {twins[1]!r}"
                )
            dir_prefixes: set[tuple[str, ...]] = set()
            for tup in rel_tuples:
                for depth in range(1, len(tup)):
                    dir_prefixes.add(tup[:depth])
            for ref in files:
                file_tup = tuple(ref.rel_path.split("/"))
                if file_tup in dir_prefixes:
                    raise ValueError(
                        f"folder staging entry {self.name!r} has file/directory collision at {ref.rel_path!r}"
                    )

    def to_dict(self) -> dict[str, Any]:  # Wire-format dictionary including presigned URLs
        """Serialize this staging entry for manifest transport."""
        return {
            "name": self.name,
            "role": self.role,
            "uri": self.uri,
            "pinned_uri": self.pinned_uri,
            "kind": self.kind,
            "digest": self.digest,
            "files": [f.to_dict() for f in self.files],
            "empty_dirs": list(self.empty_dirs),
        }

    def redacted_dict(self) -> dict[str, Any]:  # Safe dictionary with presigned query credentials redacted
        """Serialize this staging entry with presigned query strings stripped for evidence or logs."""
        return {
            "name": self.name,
            "role": self.role,
            "uri": self.uri,
            "pinned_uri": self.pinned_uri,
            "kind": self.kind,
            "digest": self.digest,
            "files": [f.redacted_dict() for f in self.files],
            "empty_dirs": list(self.empty_dirs),
        }

    @classmethod
    def from_dict(
        cls,
        data: Mapping[str, Any],  # Deserialized JSON mapping for one staging entry
    ) -> StagingEntry:  # Validated StagingEntry instance
        """Parse and validate a ``StagingEntry`` from a mapping."""
        if not isinstance(data, Mapping):
            raise ValueError("staging entry must be a mapping")
        raw_files = data.get("files")
        raw_empty = data.get("empty_dirs", ())
        if not isinstance(raw_files, Sequence) or isinstance(raw_files, (str, bytes)):
            raise ValueError("staging entry files must be a list")
        if not isinstance(raw_empty, Sequence) or isinstance(raw_empty, (str, bytes)):
            raise ValueError("staging entry empty_dirs must be a list")
        return cls(
            name=data.get("name", ""),
            role=data.get("role", ""),
            uri=data.get("uri", ""),
            pinned_uri=data.get("pinned_uri", ""),
            kind=data.get("kind", ""),
            digest=data.get("digest", ""),
            files=tuple(StagingFileRef.from_dict(item) for item in raw_files),
            empty_dirs=tuple(raw_empty),
        )


@dataclass(frozen=True)
class StagingManifest:
    """Versioned manifest describing all pinned inputs, skills, and packs for remote node staging."""

    run_id: str  # Run identifier that owns this staging manifest
    entries: tuple[StagingEntry, ...]  # Pinned entries to materialize on the worker node
    version: int = STAGING_MANIFEST_VERSION  # Manifest schema version (currently 1)

    def __post_init__(self) -> None:
        if isinstance(self.version, bool) or self.version != STAGING_MANIFEST_VERSION:
            raise ValueError(f"unsupported staging manifest version {self.version!r}")
        if not isinstance(self.run_id, str) or not self.run_id.strip():
            raise ValueError("run_id must be a non-empty string")
        entries = tuple(self.entries)
        object.__setattr__(self, "entries", entries)
        by_role: dict[str, list[str]] = {role: [] for role in STAGING_ROLES}
        for entry in entries:
            if entry.name in by_role[entry.role]:
                raise ValueError(f"duplicate {entry.role} name {entry.name!r} in staging manifest")
            by_role[entry.role].append(entry.name)
        for role, names in by_role.items():
            twins = find_twins((n,) for n in names)
            if twins is not None:
                raise ValueError(f"{role} names {twins[0]!r} and {twins[1]!r} collide under case/Unicode folding")

    def to_dict(self) -> dict[str, Any]:  # Wire-format dictionary including presigned URLs
        """Serialize the manifest for control-plane-to-worker transport."""
        return {
            "version": self.version,
            "run_id": self.run_id,
            "entries": [entry.to_dict() for entry in self.entries],
        }

    def redacted_dict(self) -> dict[str, Any]:  # Safe dictionary with presigned URLs redacted
        """Serialize the manifest with presigned query credentials redacted for logs or evidence."""
        return {
            "version": self.version,
            "run_id": self.run_id,
            "entries": [entry.redacted_dict() for entry in self.entries],
        }

    @classmethod
    def from_dict(
        cls,
        data: Mapping[str, Any],  # Deserialized JSON mapping for a staging manifest
    ) -> StagingManifest:  # Validated StagingManifest instance
        """Parse and validate a ``StagingManifest`` from a mapping."""
        if not isinstance(data, Mapping):
            raise ValueError("staging manifest must be a mapping")
        raw_entries = data.get("entries")
        if not isinstance(raw_entries, Sequence) or isinstance(raw_entries, (str, bytes)):
            raise ValueError("staging manifest entries must be a list")
        return cls(
            version=data.get("version", -1),
            run_id=data.get("run_id", ""),
            entries=tuple(StagingEntry.from_dict(item) for item in raw_entries),
        )


def _child_pinned_uri(folder_pinned_uri: str, rel_posix: str) -> str:
    """Append relative POSIX path segments to a pinned folder URI while preserving its selector."""
    parsed = parse_uri(folder_pinned_uri)
    for part in rel_posix.split("/"):
        parsed = parsed.child(part)
    return str(parsed)


def build_staging_manifest(
    catalog: Catalog,  # Control-plane Catalog holding store credentials to pin URIs and issue presigned URLs
    run_id: str,  # Run identifier recorded on the emitted manifest
    *,
    inputs: Sequence[tuple[str, str]] = (),  # (name, uri) pairs for /input
    skills: Sequence[tuple[str, str]] = (),  # (name, uri) pairs for /skills
    context_packs: Sequence[tuple[str, str]] = (),  # (name, uri) pairs for /context/packs
    expires_seconds: int = 300,  # Short-lived presigned read URL lifetime in seconds
    url_issuer: Callable[[str, str, str], str] | None = None,  # Optional (pinned_file_uri, rel_path, sha256) -> url
) -> StagingManifest:  # Manifest carrying digests and short-lived presigned read URLs
    """Pin each URI on the control plane and emit a ``StagingManifest`` for credential-free remote staging."""

    def _issue(snap_obj: Any, pinned_file_uri: str, rel_path: str, sha256: str) -> str:
        """Issue one presigned read URL via custom url_issuer or Catalog.issue_presigned_read_for_snapshot."""
        if url_issuer is not None:
            return url_issuer(pinned_file_uri, rel_path, sha256)
        return catalog.issue_presigned_read_for_snapshot(snap_obj, rel_path=rel_path, expires_seconds=expires_seconds)

    entries: list[StagingEntry] = []
    for role, pairs in (("input", inputs), ("skill", skills), ("context_pack", context_packs)):
        for name, uri in pairs:
            _validate_single_name(name, role=role)
            snap = catalog.snapshot(uri)
            pinned_str = str(snap.pinned)
            if snap.kind == "file":
                size = snap.path.stat().st_size
                sha256 = _sha256(snap.path)
                url = _issue(snap, pinned_str, "", sha256)
                file_refs = (StagingFileRef(rel_path="", sha256=sha256, size=size, presigned_url=url),)
                empty_dirs: tuple[str, ...] = ()
            else:
                refs: list[StagingFileRef] = []
                empty: list[str] = []
                for item in sorted(snap.path.rglob("*"), key=lambda p: p.relative_to(snap.path).as_posix()):
                    rel = item.relative_to(snap.path).as_posix()
                    if item.is_dir():
                        if not any(item.iterdir()):
                            empty.append(rel)
                    elif item.is_file():
                        sha256 = _sha256(item)
                        size = item.stat().st_size
                        child_uri = _child_pinned_uri(pinned_str, rel)
                        url = _issue(snap, child_uri, rel, sha256)
                        refs.append(StagingFileRef(rel_path=rel, sha256=sha256, size=size, presigned_url=url))
                file_refs = tuple(refs)
                empty_dirs = tuple(empty)
            entries.append(
                StagingEntry(
                    name=name,
                    role=role,
                    uri=uri,
                    pinned_uri=pinned_str,
                    kind=snap.kind,
                    digest=snap.digest,
                    files=file_refs,
                    empty_dirs=empty_dirs,
                )
            )
    return StagingManifest(run_id=run_id, entries=tuple(entries))


class _ValidatedRedirectHandler(urllib.request.HTTPRedirectHandler):
    """HTTP redirect handler that validates every redirect target and blocks HTTPS downgrades."""

    def __init__(self, validator: Callable[[str], str]) -> None:
        super().__init__()
        self._validator = validator

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001, ANN201
        """Validate the redirect target URL and forbid https-to-http protocol downgrade."""
        resolved = urllib.parse.urljoin(req.full_url, newurl)
        src_scheme = urllib.parse.urlsplit(req.full_url).scheme.lower()
        dst_scheme = urllib.parse.urlsplit(resolved).scheme.lower()
        if src_scheme == "https" and dst_scheme != "https":
            raise InputCheckError(
                f"disallowed presigned redirect downgrade from https to {dst_scheme or 'unknown'}: "
                f"{redact_presigned_url(resolved)}"
            )
        self._validator(resolved)
        return super().redirect_request(req, fp, code, msg, headers, resolved)


class RemoteStagingTransport:
    """Materializes a ``StagingManifest`` on a worker node with zero store credentials.

    Blobs already present in ``NodeBlobCache`` are reused with zero network
    calls. Missing blobs are fetched from short-lived presigned URLs, verified
    against expected byte size and SHA-256 before entering the cache, and
    assembled into immutable ``trees/<kind>/<digest>/<name>`` snapshots.
    """

    def __init__(
        self,
        cache: NodeBlobCache,  # Worker node's lock-free content-addressed blob cache
        *,
        fetcher: Callable[[str], bytes] | None = None,  # Optional custom downloader for tests or gateways
        timeout_seconds: float = 60.0,  # Per-blob HTTP request timeout in seconds
        max_blob_bytes: int = 512 * 1024 * 1024,  # Maximum allowed byte size per downloaded blob
        allow_http_loopback: bool = False,  # Permit http:// only for loopback hosts (127.0.0.1/localhost/::1)
    ) -> None:
        if isinstance(timeout_seconds, bool) or timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if isinstance(max_blob_bytes, bool) or not isinstance(max_blob_bytes, int) or max_blob_bytes <= 0:
            raise ValueError("max_blob_bytes must be a positive integer")
        self.cache = cache
        self._fetcher = fetcher
        self.timeout_seconds = float(timeout_seconds)
        self.max_blob_bytes = max_blob_bytes
        self.allow_http_loopback = allow_http_loopback

    def _validate_download_url(self, url: str) -> str:
        """Require HTTPS (or loopback HTTP only when explicitly enabled) for presigned downloads."""
        if any(ord(ch) <= 32 or ord(ch) == 127 for ch in url):
            raise InputCheckError(
                f"presigned URL contains whitespace or control characters: {redact_presigned_url(url)}"
            )
        parsed = urllib.parse.urlsplit(url)
        try:
            port = parsed.port
        except ValueError:
            raise InputCheckError(f"presigned URL has invalid port: {redact_presigned_url(url)}") from None
        if port is not None and port == 0:
            raise InputCheckError(f"presigned URL port must be 1..65535: {redact_presigned_url(url)}")
        if parsed.username is not None or parsed.password is not None:
            raise InputCheckError(f"presigned URL must not contain userinfo: {redact_presigned_url(url)}")
        scheme = parsed.scheme.lower()
        host = (parsed.hostname or "").lower()
        if not host:
            raise InputCheckError(f"presigned URL missing hostname: {redact_presigned_url(url)}")
        if scheme == "https":
            return url
        if scheme == "http" and self.allow_http_loopback and host in _LOOPBACK_HOSTS:
            return url
        raise InputCheckError(f"disallowed presigned download URL {redact_presigned_url(url)} (HTTPS required)")

    def _default_fetch(self, url: str) -> bytes:
        """Download a blob over validated HTTPS without ambient proxies and with a strict byte cap."""
        self._validate_download_url(url)
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            _ValidatedRedirectHandler(self._validate_download_url),
        )
        req = urllib.request.Request(url, method="GET")
        chunks: list[bytes] = []
        total = 0
        try:
            with opener.open(req, timeout=self.timeout_seconds) as resp:
                while True:
                    chunk = resp.read(_CHUNK_BYTES)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > self.max_blob_bytes:
                        raise InputCheckError(
                            f"presigned blob from {redact_presigned_url(url)} exceeds max_blob_bytes "
                            f"({self.max_blob_bytes})"
                        )
                    chunks.append(chunk)
        except InputCheckError:
            raise
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            raise InputCheckError(f"failed to fetch presigned blob {redact_presigned_url(url)}: HTTP {code}") from None
        except (urllib.error.URLError, http.client.HTTPException, OSError, ValueError) as exc:
            detail = type(exc).__name__
            raise InputCheckError(f"failed to fetch presigned blob {redact_presigned_url(url)}: {detail}") from None
        return b"".join(chunks)

    def _stream_fetch_to_file(
        self,
        url: str,
        dest: Path,
        *,
        expected_size: int | None = None,
    ) -> tuple[int, str]:
        """Stream a blob to dest over validated HTTPS without buffering the whole payload in memory."""
        self._validate_download_url(url)
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            _ValidatedRedirectHandler(self._validate_download_url),
        )
        req = urllib.request.Request(url, method="GET")
        hasher = hashlib.sha256()
        total = 0
        try:
            with opener.open(req, timeout=self.timeout_seconds) as resp, dest.open("wb") as fh:
                while True:
                    chunk = resp.read(_CHUNK_BYTES)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > self.max_blob_bytes:
                        raise InputCheckError(
                            f"presigned blob from {redact_presigned_url(url)} exceeds max_blob_bytes "
                            f"({self.max_blob_bytes})"
                        )
                    if expected_size is not None and total > expected_size:
                        raise InputCheckError(
                            f"presigned blob from {redact_presigned_url(url)} exceeds expected size ({expected_size})"
                        )
                    fh.write(chunk)
                    hasher.update(chunk)
        except InputCheckError:
            raise
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            raise InputCheckError(f"failed to fetch presigned blob {redact_presigned_url(url)}: HTTP {code}") from None
        except (urllib.error.URLError, http.client.HTTPException, OSError, ValueError) as exc:
            detail = type(exc).__name__
            raise InputCheckError(f"failed to fetch presigned blob {redact_presigned_url(url)}: {detail}") from None
        return total, hasher.hexdigest()

    def fetch_blob(
        self,
        ref: StagingFileRef,  # Verified file descriptor with expected size, SHA-256, and presigned URL
    ) -> Path:  # Immutable 0o444 blob path inside NodeBlobCache
        """Return a verified blob from ``NodeBlobCache``, streaming and checking SHA-256 on miss."""
        cached = self.cache.get_blob(ref.sha256)
        if cached is not None:
            try:
                if cached.stat().st_size == ref.size:
                    return cached
            except OSError:
                pass
        if ref.size > self.max_blob_bytes:
            raise InputCheckError(
                f"blob {ref.sha256} declared size {ref.size} exceeds max_blob_bytes ({self.max_blob_bytes})"
            )
        if self._fetcher is not None:
            raw = self._fetcher(ref.presigned_url)
            if len(raw) != ref.size:
                raise InputCheckError(
                    f"blob {ref.sha256} downloaded {len(raw)} bytes != expected {ref.size} "
                    f"from {redact_presigned_url(ref.presigned_url)}"
                )
            actual_sha = hashlib.sha256(raw).hexdigest()
            if actual_sha != ref.sha256:
                raise InputCheckError(
                    f"blob SHA-256 mismatch from {redact_presigned_url(ref.presigned_url)}: "
                    f"got {actual_sha}, expected {ref.sha256}"
                )
            blob_path, _ = self.cache.put_blob_bytes(raw)
            return blob_path

        fd, tmp_name = tempfile.mkstemp(dir=self.cache._tmpdir(), prefix="dl-")
        os.close(fd)
        tmp_path = Path(tmp_name)
        try:
            total, actual_sha = self._stream_fetch_to_file(ref.presigned_url, tmp_path, expected_size=ref.size)
            if total != ref.size:
                raise InputCheckError(
                    f"blob {ref.sha256} downloaded {total} bytes != expected {ref.size} "
                    f"from {redact_presigned_url(ref.presigned_url)}"
                )
            if actual_sha != ref.sha256:
                raise InputCheckError(
                    f"blob SHA-256 mismatch from {redact_presigned_url(ref.presigned_url)}: "
                    f"got {actual_sha}, expected {ref.sha256}"
                )
            blob_path, _ = self.cache.put_blob(tmp_path)
            return blob_path
        finally:
            tmp_path.unlink(missing_ok=True)

    def materialize_entry(
        self,
        entry: StagingEntry,  # One manifest entry to assemble into a verified read-only Snapshot
    ) -> Snapshot:  # Verified Snapshot pointing into NodeBlobCache trees/
        """Fetch missing blobs for one entry, verify tree_digest, and return a ``Snapshot``."""
        for ref in entry.files:
            self.fetch_blob(ref)
        try:
            snap_path = self.cache.materialize_from_blobs(
                entry.name,
                entry.kind,
                entry.digest,
                files=[(ref.rel_path, ref.sha256) for ref in entry.files],
                empty_dirs=entry.empty_dirs,
            )
            verified_digest = tree_digest(snap_path)
        except StoreError as exc:
            raise InputCheckError(f"failed to materialize {entry.role} {entry.name!r}: {exc}") from exc
        if verified_digest != entry.digest:
            raise InputCheckError(
                f"{entry.role} {entry.name!r} digest {verified_digest} != manifest digest {entry.digest}"
            )
        return Snapshot(
            uri=entry.uri,
            pinned=entry.pinned_uri,
            path=snap_path,
            digest=verified_digest,
            kind=entry.kind,
        )

    def materialize_manifest(
        self,
        manifest: StagingManifest,  # Manifest emitted by the control plane
    ) -> dict[str, list[tuple[str, Snapshot]]]:  # Mapping of role -> list of (name, Snapshot) pairs
        """Materialize every entry in ``manifest`` into verified ``Snapshot`` pairs grouped by role."""
        grouped: dict[str, list[tuple[str, Snapshot]]] = {role: [] for role in STAGING_ROLES}
        for entry in manifest.entries:
            grouped[entry.role].append((entry.name, self.materialize_entry(entry)))
        return grouped
