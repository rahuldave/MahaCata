"""Cataloged ``image://`` container manifest schema, URI normalization, admission, and discovery.

First-party container images live at ``image://<org>/<domain>/<env>/<name>/image.yaml``
(4 segments, with ``ext`` reserved). External container images live at
``image://<org>/<domain>/<env>/ext/<registry>/<repo...>/<tag>/image.yaml`` (7 or more
segments), produced deterministically from raw OCI references by
``canonicalize_external_image_uri``.

Manifests use ``api_version: provcat.image/v1`` and never carry raw tokens or passwords.
Registry credentials come from tenant-scoped ``registries:`` configuration or an
explicit ``SecretsManager`` ``credential_ref`` resolved only on the host.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from .discover import discover_manifest_folders_detailed
from .errors import (
    CommitsNotSupported,
    ConfigError,
    ImageNotFoundError,
    NotFound,
    NothingToCommit,
    ProvcatError,
    StoreError,
    UriError,
)
from .hooks import AccessDenied
from .shared import CREDENTIAL_REF_RE as _CRED_REF_RE
from .shared import DOCKER_HUB_ALIASES as _DOCKER_HUB_ALIASES
from .uri import Selector, Uri, _check_segment, parse, parse_selector

if TYPE_CHECKING:
    from .catalog import Catalog

__all__ = [
    "IMAGE_API_VERSION",
    "IMAGE_ATTESTATION_KINDS",
    "IMAGE_KINDS",
    "IMAGE_MANIFEST_FILENAME",
    "IMAGE_SOURCE_KINDS",
    "LOCAL_DAEMON_TRANSPORTS",
    "AdmissionCheck",
    "ImageAdmission",
    "ImageAttestation",
    "ImageLineage",
    "ImageManifest",
    "ImageSource",
    "ParsedImageUri",
    "canonicalize_external_image_uri",
    "list_images",
    "parse_image_manifest",
    "read_image",
    "validate_image_uri",
    "write_image",
]

IMAGE_API_VERSION: str = "provcat.image/v1"
IMAGE_MANIFEST_FILENAME: str = "image.yaml"
IMAGE_KINDS: tuple[str, ...] = ("worker", "base", "harness", "tool", "service")
IMAGE_SOURCE_KINDS: tuple[str, ...] = ("registry", "local_daemon")
LOCAL_DAEMON_TRANSPORTS: tuple[str, ...] = ("local_only",)
IMAGE_ATTESTATION_KINDS: tuple[str, ...] = ("none", "mounted_source", "cosign", "slsa")

_OWN_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,127}\Z")
_EXT_REPO_SEG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}\Z")
_EXT_TAG_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}\Z")
_REGISTRY_HOST_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{0,252}(?::[0-9]{1,5})?\Z")
_SHA256_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}\Z")
_USER_RE = re.compile(r"^[0-9]+:[0-9]+\Z")
_MIRROR_REF_RE = re.compile(
    r"^[a-z0-9][a-z0-9.-]{0,252}(?::[0-9]{1,5})?(?:/[a-z0-9][a-z0-9._-]{0,127})*"
    r"(?::[A-Za-z0-9_][A-Za-z0-9._-]{0,127})?(?:@sha256:[0-9a-f]{64})?\Z"
)
_HEX_COMMIT_RE = re.compile(r"^[0-9a-f]{40,64}\Z")
_FORBIDDEN_SECRET_KEY_PARTS: tuple[str, ...] = (
    "token",
    "secret",
    "password",
    "passwd",
    "key",
    "bearer",
    "credential",
    "cookie",
    "value",
)
_TOP_KEYS = frozenset(
    {
        "api_version",
        "kind",
        "name",
        "description",
        "digest",
        "image_id",
        "platforms",
        "user",
        "wire_protocol",
        "source",
        "lineage",
        "attestation",
        "admission",
    }
)
_SOURCE_KEYS = frozenset({"kind", "ref", "registry", "mirrors", "credential_ref", "transport"})
_LINEAGE_KEYS = frozenset({"source_code", "dockerfile", "lockfile_sha256", "base_image"})
_ATTESTATION_KEYS = frozenset({"kind", "issuer", "subject", "sbom_uri"})
_ADMISSION_KEYS = frozenset({"admitted_at", "checks"})
_CHECK_KEYS = frozenset({"hook", "status", "details"})
_SHA256_LOG_SCAN_LIMIT = 64


def _check_section_keys(section: str, raw: Mapping[str, Any], allowed: frozenset[str]) -> None:
    """Reject unknown keys inside a manifest section."""
    unknown = sorted(str(k) for k in raw if k not in allowed)
    if unknown:
        raise ConfigError(f"image.yaml {section} has unknown keys: {unknown}")


def _check_no_raw_secret_keys(
    section: str, raw: Mapping[str, Any], *, allowed_ref_keys: frozenset[str] = frozenset()
) -> None:
    """Reject raw-secret key names in an image manifest section."""
    for key in raw:
        key_lower = str(key).lower()
        if key_lower in allowed_ref_keys:
            continue
        if any(part in key_lower for part in _FORBIDDEN_SECRET_KEY_PARTS):
            raise ConfigError(f"image.yaml {section} forbids raw secret key {key!r}; use credential_ref instead")


def _clean_opt_str(raw: Any, field_name: str) -> str | None:
    """Normalize an optional string field, converting blank values to None."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise ConfigError(f"image.yaml {field_name} must be null or a string")
    clean = raw.strip()
    return clean or None


def _check_digest(raw: Any, field_name: str) -> str | None:
    """Validate an optional ``sha256:<64-hex>`` digest string."""
    val = _clean_opt_str(raw, field_name)
    if val is None:
        return None
    if not _SHA256_DIGEST_RE.fullmatch(val):
        raise ConfigError(f"image.yaml {field_name} must match sha256:<64 lowercase hex>, got {raw!r}")
    return val


def _check_cred_ref(raw: Any, field_name: str) -> str | None:
    """Validate an optional host SecretsManager credential reference."""
    val = _clean_opt_str(raw, field_name)
    if val is None:
        return None
    if not _CRED_REF_RE.fullmatch(val):
        raise ConfigError(
            f"image.yaml {field_name} must use env:, local-vault:, azure-kv:, vault:, role:, or auth-file: "
            "(never a raw secret)"
        )
    return val


def _check_oci_ref_string(raw: Any, field_name: str) -> str:
    """Validate a raw OCI image reference without allowing CLI flags or path traversal segments."""
    if not isinstance(raw, str) or not raw.strip():
        raise ConfigError(f"{field_name} must be a non-empty OCI image reference")
    if raw != raw.strip():
        raise ConfigError(f"{field_name} must not have leading or trailing whitespace: {raw!r}")
    ref = raw
    if ref.startswith("-") or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in ref):
        raise ConfigError(f"{field_name} contains disallowed characters: {raw!r}")
    if "//" in ref or ref.startswith("/") or ref.endswith("/"):
        raise ConfigError(f"{field_name} has invalid slash structure: {raw!r}")
    head = ref.split("@", 1)[0]
    parts = head.split("/")
    for idx, seg in enumerate(parts):
        check_seg = seg.rsplit(":", 1)[0] if idx == len(parts) - 1 and ":" in seg else seg
        if check_seg in ("", ".", ".."):
            raise ConfigError(f"{field_name} contains invalid path segment {seg!r}")
    return ref


@dataclass(frozen=True)
class ParsedImageUri:
    """Validated logical ``image://`` URI split into origin, folder URI, file URI, and parts."""

    uri: str  # Canonical folder URI keeping any ?at= selector
    folder_uri: str  # Selectorless canonical image:// folder URI
    file_uri: str  # Canonical image://.../image.yaml URI keeping any ?at= selector
    origin: str  # "own" for 4-segment first-party images or "ext" for 7+-segment external images
    org: str  # Tenant authority segment
    domain: str  # Domain segment
    env: str  # Lifecycle environment segment
    name: str  # Final leaf segment (own image name, or ext tag / _digest)
    registry: str | None = None  # Canonical registry host for ext images; None for own
    repo: tuple[str, ...] = ()  # Repository path segments for ext images; empty for own
    selector: Selector | None = None  # Parsed ?at= selector, or None


def validate_image_uri(
    uri: str | Uri,  # Logical image:// URI (folder or .../image.yaml, optional ?at= selector)
) -> ParsedImageUri:  # Validated ParsedImageUri; raises ConfigError on malformed image:// URIs
    """Validate an ``image://`` URI for either own (4 parts) or external (7+ parts under ``ext/``) form."""
    try:
        parsed = parse(uri)
        if not parsed.authority:
            raise UriError("empty authority")
        _check_segment(parsed.authority)
        for seg in parsed.segments:
            _check_segment(seg)
        if parsed.selector is not None:
            parse_selector(str(parsed.selector))
    except UriError as exc:
        raise ConfigError(f"invalid image URI {uri!r}: {exc}") from exc
    if parsed.scheme != "image":
        raise ConfigError(f"image URI must use scheme image://, got {uri!r}")

    segs = list(parsed.segments)
    if segs and segs[-1].lower().endswith((".yaml", ".yml")):
        if segs[-1] != IMAGE_MANIFEST_FILENAME:
            raise ConfigError(f"image manifest file URI must end with {IMAGE_MANIFEST_FILENAME!r}, got {uri!r}")
        segs = segs[:-1]

    if not parsed.authority or len(segs) < 3:
        raise ConfigError(
            f"image URI must use image://org/domain/env/<name> or "
            f"image://org/domain/env/ext/<registry>/<repo...>/<tag>, got {uri!r}"
        )

    org = parsed.authority
    domain, env = segs[0], segs[1]
    tail = segs[2:]
    if tail[0] == "ext":
        if len(tail) < 4:
            raise ConfigError(
                f"external image URI must have at least 7 parts "
                f"(image://org/domain/env/ext/<registry>/<repo...>/<tag>), got {uri!r}"
            )
        registry = tail[1]
        repo = tuple(tail[2:-1])
        tag = tail[-1]
        if not _REGISTRY_HOST_RE.fullmatch(registry) or ".." in registry:
            raise ConfigError(f"external image URI has invalid registry host {registry!r}: {uri!r}")
        for seg in repo:
            if not _EXT_REPO_SEG_RE.fullmatch(seg) or seg in (".", ".."):
                raise ConfigError(f"external image URI has invalid repository segment {seg!r}: {uri!r}")
        if not _EXT_TAG_RE.fullmatch(tag) or tag in (".", ".."):
            raise ConfigError(f"external image URI has invalid tag segment {tag!r}: {uri!r}")
        origin = "ext"
        name = tag
    else:
        if len(tail) != 1:
            raise ConfigError(
                f"first-party image URI must have exactly 4 parts (image://org/domain/env/<name>), got {uri!r}"
            )
        name = tail[0]
        if not _OWN_NAME_RE.fullmatch(name):
            raise ConfigError(
                f"first-party image name {name!r} must match ^[a-z0-9][a-z0-9-]{{0,127}}$ and cannot be 'ext'"
            )
        origin = "own"
        registry = None
        repo = ()

    folder_obj = Uri("image", org, tuple(segs), None)
    folder_uri = str(folder_obj)
    full_obj = folder_obj.with_selector(parsed.selector)
    file_obj = folder_obj.child(IMAGE_MANIFEST_FILENAME).with_selector(parsed.selector)
    return ParsedImageUri(
        uri=str(full_obj),
        folder_uri=folder_uri,
        file_uri=str(file_obj),
        origin=origin,
        org=org,
        domain=domain,
        env=env,
        name=name,
        registry=registry,
        repo=repo,
        selector=parsed.selector,
    )


def canonicalize_external_image_uri(
    raw_ref: str,  # Raw OCI image reference (for example python:3.13-slim or mcr.microsoft.com/...)
    *,
    org: str,  # Tenant org segment
    domain: str,  # Domain segment
    env: str,  # Lifecycle environment segment
    mode: str = "lenient",  # Evidence mode: "lenient" (defaults bare tag to latest) or "strict" (rejects bare refs)
) -> str:  # Canonical image://<org>/<domain>/<env>/ext/<registry>/<repo...>/<tag>[?at=sha256:<hex>] URI
    """Convert any raw OCI image reference deterministically into a canonical external ``image://`` URI."""
    clean_mode = mode.strip().lower() if isinstance(mode, str) else ""
    if clean_mode not in ("lenient", "strict"):
        raise ConfigError(f"mode must be 'lenient' or 'strict', got {mode!r}")

    for label, part in (("org", org), ("domain", domain), ("env", env)):
        if not isinstance(part, str) or not part.strip():
            raise ConfigError(f"{label} must be a non-empty URI segment, got {part!r}")
        try:
            _check_segment(part.strip())
        except UriError as exc:
            raise ConfigError(f"invalid {label} segment {part!r}: {exc}") from exc

    ref = _check_oci_ref_string(raw_ref, "raw image ref")

    digest_hex: str | None = None
    if "@" in ref:
        ref_part, dig_part = ref.split("@", 1)
        if not _SHA256_DIGEST_RE.fullmatch(dig_part):
            raise ConfigError(f"raw image ref has invalid digest {dig_part!r}; expected sha256:<64 lowercase hex>")
        digest_hex = dig_part.split(":", 1)[1]
        ref = ref_part
        if not ref or ref.endswith("/"):  # pragma: no cover - guarded earlier by _check_oci_ref_string
            raise ConfigError(f"raw image ref is missing repository before digest: {raw_ref!r}")

    if "/" in ref:
        first, rest = ref.split("/", 1)
        first_lower = first.lower()
        if "." in first or ":" in first or first_lower == "localhost":
            registry = first_lower
            repo_and_tag = rest
        else:
            registry = "docker.io"
            repo_and_tag = ref
    else:
        registry = "docker.io"
        repo_and_tag = ref

    if registry in _DOCKER_HUB_ALIASES:
        registry = "docker.io"

    if (
        not repo_and_tag or repo_and_tag.startswith("/") or repo_and_tag.endswith("/")
    ):  # pragma: no cover - guarded earlier
        raise ConfigError(f"raw image ref is missing repository path: {raw_ref!r}")

    repo_parts = repo_and_tag.split("/")
    last_seg = repo_parts[-1]
    if ":" in last_seg:
        last_repo, tag = last_seg.rsplit(":", 1)
        if not last_repo or not tag:
            raise ConfigError(f"raw image ref has empty repository name or tag: {raw_ref!r}")
        repo_parts[-1] = last_repo
    elif digest_hex is not None:
        tag = "_digest"
    elif clean_mode == "strict":
        raise ConfigError(f"strict mode forbids untagged and undigested raw image ref {raw_ref!r}")
    else:
        tag = "latest"

    if registry == "docker.io" and len(repo_parts) == 1:
        repo_parts = ["library", repo_parts[0]]

    if not _REGISTRY_HOST_RE.fullmatch(registry) or ".." in registry:
        raise ConfigError(f"raw image ref has invalid registry host {registry!r}: {raw_ref!r}")
    for seg in repo_parts:
        if seg in ("", ".", "..") or not _EXT_REPO_SEG_RE.fullmatch(seg):
            raise ConfigError(
                f"raw image ref has invalid repository segment {seg!r} (must be lowercase OCI name): {raw_ref!r}"
            )
    if tag in ("", ".", "..") or not _EXT_TAG_RE.fullmatch(tag):
        raise ConfigError(f"raw image ref has invalid tag {tag!r}: {raw_ref!r}")

    sel = Selector("sha256", digest_hex) if digest_hex is not None else None
    try:
        built = Uri("image", org.strip(), (domain.strip(), env.strip(), "ext", registry, *repo_parts, tag), sel)
    except UriError as exc:
        raise ConfigError(f"cannot build canonical image URI for {raw_ref!r}: {exc}") from exc
    return validate_image_uri(built).uri


@dataclass(frozen=True)
class ImageSource:
    """Distribution source metadata for a cataloged container image."""

    kind: str  # Source kind: "registry" or "local_daemon"
    ref: str  # Canonical OCI reference (registry) or local Docker tag/ref (local_daemon)
    registry: str | None = None  # Normalized registry host lookup key for provcat registries:
    mirrors: tuple[str, ...] = ()  # Optional mirror image references pulled by digest before canonical ref
    credential_ref: str | None = None  # Optional SecretsManager credential reference override
    transport: str | None = None  # Transport for local_daemon ("local_only" in Part 1)

    def __post_init__(self) -> None:
        clean_kind = self.kind.strip().lower() if isinstance(self.kind, str) else ""
        if clean_kind not in IMAGE_SOURCE_KINDS:
            raise ConfigError(f"image.yaml source.kind must be one of {IMAGE_SOURCE_KINDS}, not {self.kind!r}")
        clean_ref = _check_oci_ref_string(self.ref, "image.yaml source.ref")
        clean_reg = _clean_opt_str(self.registry, "source.registry")
        if clean_reg is not None:
            clean_reg = clean_reg.lower()
            if clean_reg in _DOCKER_HUB_ALIASES:
                clean_reg = "docker.io"
            if not _REGISTRY_HOST_RE.fullmatch(clean_reg) or ".." in clean_reg:
                raise ConfigError(f"image.yaml source.registry {self.registry!r} is not a valid registry hostname")
        clean_cred = _check_cred_ref(self.credential_ref, "source.credential_ref")
        clean_transport = _clean_opt_str(self.transport, "source.transport")

        raw_mirrors = self.mirrors
        if isinstance(raw_mirrors, (str, bytes)) or not isinstance(raw_mirrors, Sequence):
            raise ConfigError("image.yaml source.mirrors must be a sequence of mirror image references")
        mirrors_out: list[str] = []
        for idx, item in enumerate(raw_mirrors):
            m = _check_oci_ref_string(item, f"image.yaml source.mirrors[{idx}]")
            if not _MIRROR_REF_RE.fullmatch(m):
                raise ConfigError(f"image.yaml source.mirrors[{idx}] {item!r} is not a valid mirror OCI reference")
            mirrors_out.append(m)

        if clean_kind == "registry":
            if clean_transport is not None:
                raise ConfigError("image.yaml source.transport is only valid when source.kind is 'local_daemon'")
            first_part = clean_ref.split("@", 1)[0]
            if "/" in first_part:
                cand = first_part.split("/", 1)[0].lower()
                if "." in cand or ":" in cand or cand == "localhost":
                    inferred_reg = "docker.io" if cand in _DOCKER_HUB_ALIASES else cand
                else:
                    inferred_reg = "docker.io"
            else:
                inferred_reg = "docker.io"
            if clean_reg is None:
                clean_reg = inferred_reg
            elif clean_reg != inferred_reg:
                raise ConfigError(
                    f"image.yaml source.registry {clean_reg!r} does not match source.ref host {inferred_reg!r}"
                )
        else:
            if clean_reg is not None:
                raise ConfigError("image.yaml source.registry is only valid when source.kind is 'registry'")
            if mirrors_out:
                raise ConfigError("image.yaml source.mirrors is only valid when source.kind is 'registry'")
            if clean_cred is not None:
                raise ConfigError("image.yaml source.credential_ref is only valid when source.kind is 'registry'")
            eff_transport = (clean_transport or "local_only").lower()
            if eff_transport not in LOCAL_DAEMON_TRANSPORTS:
                raise ConfigError(
                    f"image.yaml source.transport must be one of {LOCAL_DAEMON_TRANSPORTS}, not {self.transport!r}"
                )
            clean_transport = eff_transport

        object.__setattr__(self, "kind", clean_kind)
        object.__setattr__(self, "ref", clean_ref)
        object.__setattr__(self, "registry", clean_reg)
        object.__setattr__(self, "mirrors", tuple(mirrors_out))
        object.__setattr__(self, "credential_ref", clean_cred)
        object.__setattr__(self, "transport", clean_transport)

    def to_dict(self) -> dict[str, Any]:  # Plain dict for YAML serialization
        """Serialize this ImageSource to a YAML-friendly mapping."""
        out: dict[str, Any] = {"kind": self.kind, "ref": self.ref}
        if self.kind == "registry":
            out["registry"] = self.registry
            if self.mirrors:
                out["mirrors"] = list(self.mirrors)
            if self.credential_ref is not None:
                out["credential_ref"] = self.credential_ref
        else:
            out["transport"] = self.transport
        return out


@dataclass(frozen=True)
class ImageLineage:
    """Optional build provenance links connecting an image to source code and its base image."""

    source_code: str | None = None  # Optional pinned code+pkg:// or code:// URI
    dockerfile: str | None = None  # Optional relative Dockerfile path inside source_code
    lockfile_sha256: str | None = None  # Optional 64-hex SHA-256 of lockfile
    base_image: str | None = None  # Optional pinned image:// URI of the base image

    def __post_init__(self) -> None:
        src = _clean_opt_str(self.source_code, "lineage.source_code")
        if src is not None:
            try:
                u = parse(src)
            except UriError as exc:
                raise ConfigError(f"image.yaml lineage.source_code is invalid: {exc}") from exc
            if u.scheme not in ("code+pkg", "code", "github", "hf"):
                raise ConfigError(
                    f"image.yaml lineage.source_code must use code+pkg://, code://, github://, or hf://, got {src!r}"
                )
        df = _clean_opt_str(self.dockerfile, "lineage.dockerfile")
        if df is not None:
            if df.startswith("/") or ".." in Path(df).parts or "\\" in df:
                raise ConfigError(f"image.yaml lineage.dockerfile must be a safe relative path, got {df!r}")
        lf_sha = _clean_opt_str(self.lockfile_sha256, "lineage.lockfile_sha256")
        if lf_sha is not None and not re.fullmatch(r"^[0-9a-f]{64}\Z", lf_sha):
            raise ConfigError(f"image.yaml lineage.lockfile_sha256 must be 64 lowercase hex chars, got {lf_sha!r}")
        base = _clean_opt_str(self.base_image, "lineage.base_image")
        if base is not None:
            validate_image_uri(base)
        object.__setattr__(self, "source_code", src)
        object.__setattr__(self, "dockerfile", df)
        object.__setattr__(self, "lockfile_sha256", lf_sha)
        object.__setattr__(self, "base_image", base)

    def to_dict(self) -> dict[str, Any]:  # Plain dict for YAML serialization
        """Serialize non-empty lineage metadata to a mapping."""
        out: dict[str, Any] = {}
        if self.source_code is not None:
            out["source_code"] = self.source_code
        if self.dockerfile is not None:
            out["dockerfile"] = self.dockerfile
        if self.lockfile_sha256 is not None:
            out["lockfile_sha256"] = self.lockfile_sha256
        if self.base_image is not None:
            out["base_image"] = self.base_image
        return out


@dataclass(frozen=True)
class ImageAttestation:
    """Cryptographic or source-correspondence attestation metadata for a cataloged image."""

    kind: str = "none"  # Attestation kind: none, mounted_source, cosign, or slsa
    issuer: str | None = None  # Optional OIDC issuer URL for keyless cosign verification
    subject: str | None = None  # Optional certificate identity regexp for keyless cosign verification
    sbom_uri: str | None = None  # Optional pinned data:// URI to an SPDX or CycloneDX SBOM

    def __post_init__(self) -> None:
        clean_kind = self.kind.strip().lower() if isinstance(self.kind, str) else ""
        if clean_kind not in IMAGE_ATTESTATION_KINDS:
            raise ConfigError(
                f"image.yaml attestation.kind must be one of {IMAGE_ATTESTATION_KINDS}, not {self.kind!r}"
            )
        issuer = _clean_opt_str(self.issuer, "attestation.issuer")
        subject = _clean_opt_str(self.subject, "attestation.subject")
        sbom = _clean_opt_str(self.sbom_uri, "attestation.sbom_uri")
        if sbom is not None:
            try:
                u = parse(sbom)
            except UriError as exc:
                raise ConfigError(f"image.yaml attestation.sbom_uri is invalid: {exc}") from exc
            if u.scheme != "data":
                raise ConfigError(f"image.yaml attestation.sbom_uri must use data://, got {sbom!r}")
        object.__setattr__(self, "kind", clean_kind)
        object.__setattr__(self, "issuer", issuer)
        object.__setattr__(self, "subject", subject)
        object.__setattr__(self, "sbom_uri", sbom)

    def to_dict(self) -> dict[str, Any]:  # Plain dict for YAML serialization
        """Serialize attestation settings to a mapping."""
        out: dict[str, Any] = {"kind": self.kind}
        if self.issuer is not None:
            out["issuer"] = self.issuer
        if self.subject is not None:
            out["subject"] = self.subject
        if self.sbom_uri is not None:
            out["sbom_uri"] = self.sbom_uri
        return out


@dataclass(frozen=True)
class AdmissionCheck:
    """One admission hook verdict stamped onto a committed ``image.yaml`` manifest."""

    hook: str  # Entry-point or hook identifier (for example provcat.image_basic_gate)
    status: str  # Outcome status (for example passed)
    details: str = ""  # Short human-readable summary of the check

    def __post_init__(self) -> None:
        h = _clean_opt_str(self.hook, "admission.checks[].hook")
        s = _clean_opt_str(self.status, "admission.checks[].status")
        if not h:
            raise ConfigError("image.yaml admission.checks[].hook must be a non-empty string")
        if not s:
            raise ConfigError("image.yaml admission.checks[].status must be a non-empty string")
        d = self.details.strip() if isinstance(self.details, str) else ""
        if not isinstance(self.details, str):
            raise ConfigError("image.yaml admission.checks[].details must be a string")
        object.__setattr__(self, "hook", h)
        object.__setattr__(self, "status", s)
        object.__setattr__(self, "details", d)

    def to_dict(self) -> dict[str, str]:  # Plain dict for YAML serialization
        """Serialize this AdmissionCheck to a mapping."""
        return {"hook": self.hook, "status": self.status, "details": self.details}


@dataclass(frozen=True)
class ImageAdmission:
    """Audit record of admission hooks that ran when an image entered the catalog."""

    admitted_at: str | None = None  # UTC ISO-8601 timestamp when admission completed
    checks: tuple[AdmissionCheck, ...] = ()  # Ordered hook check verdicts

    def __post_init__(self) -> None:
        ts = _clean_opt_str(self.admitted_at, "admission.admitted_at")
        raw_checks = self.checks
        if isinstance(raw_checks, (str, bytes)) or not isinstance(raw_checks, Sequence):
            raise ConfigError("image.yaml admission.checks must be a sequence")
        parsed_checks: list[AdmissionCheck] = []
        for idx, item in enumerate(raw_checks):
            if isinstance(item, AdmissionCheck):
                parsed_checks.append(item)
            elif isinstance(item, Mapping):
                _check_section_keys(f"admission.checks[{idx}]", item, _CHECK_KEYS)
                parsed_checks.append(
                    AdmissionCheck(
                        hook=item.get("hook", ""),
                        status=item.get("status", ""),
                        details=item.get("details", ""),
                    )
                )
            else:
                raise ConfigError(f"image.yaml admission.checks[{idx}] must be a mapping")
        object.__setattr__(self, "admitted_at", ts)
        object.__setattr__(self, "checks", tuple(parsed_checks))

    def to_dict(self) -> dict[str, Any]:  # Plain dict for YAML serialization
        """Serialize admission audit metadata to a mapping."""
        out: dict[str, Any] = {}
        if self.admitted_at is not None:
            out["admitted_at"] = self.admitted_at
        if self.checks:
            out["checks"] = [c.to_dict() for c in self.checks]
        return out


@dataclass(frozen=True)
class ImageManifest:
    """Validated ``image.yaml`` manifest for a cataloged ``image://`` container artifact."""

    kind: str  # Image kind: worker, base, harness, tool, or service
    name: str  # Leaf name matching the final URI segment
    source: ImageSource  # Registry or local_daemon distribution metadata
    description: str = ""  # Short human-readable summary
    digest: str | None = None  # Immutable OCI manifest or image-index sha256:<64-hex>
    image_id: str | None = None  # Local Docker image ID sha256:<64-hex> (required for local_daemon)
    platforms: tuple[str, ...] = ()  # Optional OCI platforms such as linux/amd64, linux/arm64
    user: str = "1000:1000"  # Default non-root numeric uid:gid
    wire_protocol: str | None = None  # Optional default wire protocol (for example provrun-worker-v1)
    lineage: ImageLineage = field(default_factory=ImageLineage)  # Optional source/base provenance
    attestation: ImageAttestation = field(default_factory=ImageAttestation)  # Attestation configuration
    admission: ImageAdmission = field(default_factory=ImageAdmission)  # Admission hook audit record
    api_version: str = IMAGE_API_VERSION  # Schema version string
    uri: str = ""  # Canonical selectorless image:// folder URI
    pinned_uri: str = ""  # Resolved pinned catalog URI (for example ?at=commit:...)
    sha256: str = ""  # SHA-256 hex digest of raw image.yaml bytes
    origin: str = ""  # "own" or "ext" (populated from uri or explicitly)

    def __post_init__(self) -> None:
        if self.api_version != IMAGE_API_VERSION:
            raise ConfigError(f"image.yaml api_version must be {IMAGE_API_VERSION!r}, not {self.api_version!r}")
        clean_kind = self.kind.strip().lower() if isinstance(self.kind, str) else ""
        if clean_kind not in IMAGE_KINDS:
            raise ConfigError(f"image.yaml kind must be one of {IMAGE_KINDS}, not {self.kind!r}")
        if not isinstance(self.name, str) or not self.name.strip():
            raise ConfigError("image.yaml name must be a non-empty string")
        clean_name = self.name.strip()

        eff_origin = self.origin.strip().lower() if isinstance(self.origin, str) else ""
        if eff_origin not in ("", "own", "ext"):
            raise ConfigError(f"image.yaml origin must be 'own' or 'ext', not {self.origin!r}")
        clean_uri = self.uri.strip() if isinstance(self.uri, str) else ""
        if clean_uri:
            parsed_u = validate_image_uri(clean_uri)
            clean_uri = parsed_u.folder_uri
            if not eff_origin:
                eff_origin = parsed_u.origin
            elif eff_origin != parsed_u.origin:
                raise ConfigError(f"image.yaml origin {eff_origin!r} does not match URI origin {parsed_u.origin!r}")
        if eff_origin == "own":
            if clean_name == "ext" or not _OWN_NAME_RE.fullmatch(clean_name):
                raise ConfigError(
                    f"own image.yaml name {clean_name!r} must match ^[a-z0-9][a-z0-9-]{{0,127}}$ and cannot be 'ext'"
                )
        elif eff_origin == "ext":
            if clean_name in (".", "..") or not _EXT_TAG_RE.fullmatch(clean_name):
                raise ConfigError(f"ext image.yaml name {clean_name!r} must be a valid OCI tag or '_digest'")
        else:
            if clean_name in (".", "..") or not _EXT_TAG_RE.fullmatch(clean_name):
                raise ConfigError(f"image.yaml name {clean_name!r} is invalid")

        if not isinstance(self.description, str):
            raise ConfigError("image.yaml description must be a string")
        clean_digest = _check_digest(self.digest, "digest")
        clean_image_id = _check_digest(self.image_id, "image_id")
        if self.source.kind == "local_daemon" and clean_image_id is None:
            raise ConfigError("image.yaml image_id is required when source.kind is 'local_daemon'")

        raw_platforms = self.platforms
        if isinstance(raw_platforms, (str, bytes)) or not isinstance(raw_platforms, Sequence):
            raise ConfigError("image.yaml platforms must be a sequence of platform strings")
        plats: list[str] = []
        for idx, p in enumerate(raw_platforms):
            if not isinstance(p, str) or not p.strip() or "/" not in p.strip():
                raise ConfigError(f"image.yaml platforms[{idx}] must look like os/arch, got {p!r}")
            plats.append(p.strip())

        clean_user = self.user.strip() if isinstance(self.user, str) and self.user.strip() else ""
        if not _USER_RE.fullmatch(clean_user):
            raise ConfigError(f"image.yaml user must be numeric uid:gid, got {self.user!r}")
        wp = _clean_opt_str(self.wire_protocol, "wire_protocol")

        if clean_uri and self.lineage.base_image:
            base_folder = validate_image_uri(self.lineage.base_image).folder_uri
            if base_folder == clean_uri:
                raise ConfigError(f"image.yaml lineage.base_image cannot reference itself ({clean_uri!r})")

        object.__setattr__(self, "kind", clean_kind)
        object.__setattr__(self, "name", clean_name)
        object.__setattr__(self, "digest", clean_digest)
        object.__setattr__(self, "image_id", clean_image_id)
        object.__setattr__(self, "platforms", tuple(plats))
        object.__setattr__(self, "user", clean_user)
        object.__setattr__(self, "wire_protocol", wp)
        object.__setattr__(self, "uri", clean_uri)
        object.__setattr__(self, "origin", eff_origin)

    def to_dict(self) -> dict[str, Any]:  # Plain dict for YAML serialization
        """Serialize this ImageManifest to a YAML-friendly dictionary."""
        out: dict[str, Any] = {
            "api_version": self.api_version,
            "kind": self.kind,
            "name": self.name,
        }
        if self.description:
            out["description"] = self.description
        if self.digest is not None:
            out["digest"] = self.digest
        if self.image_id is not None:
            out["image_id"] = self.image_id
        if self.platforms:
            out["platforms"] = list(self.platforms)
        out["user"] = self.user
        if self.wire_protocol is not None:
            out["wire_protocol"] = self.wire_protocol
        out["source"] = self.source.to_dict()
        lineage_d = self.lineage.to_dict()
        if lineage_d:
            out["lineage"] = lineage_d
        out["attestation"] = self.attestation.to_dict()
        admission_d = self.admission.to_dict()
        if admission_d:
            out["admission"] = admission_d
        return out


def parse_image_manifest(
    data: str | bytes | Mapping[str, Any],  # YAML text, UTF-8 bytes, or mapping parsed from image.yaml
    *,
    uri: str = "",  # Canonical selectorless image:// folder URI
    pinned_uri: str = "",  # Resolved pinned catalog URI
    sha256: str = "",  # SHA-256 hex digest of raw image.yaml bytes
    origin: str | None = None,  # Optional explicit origin ("own" or "ext") when uri is omitted
) -> ImageManifest:  # Validated ImageManifest
    """Parse and strictly validate an ``image.yaml`` document."""
    if isinstance(data, bytes):
        try:
            doc = yaml.safe_load(data.decode("utf-8"))
        except (UnicodeDecodeError, yaml.YAMLError) as exc:
            raise ConfigError(f"invalid image.yaml: {exc}") from exc
    elif isinstance(data, str):
        try:
            doc = yaml.safe_load(data)
        except yaml.YAMLError as exc:
            raise ConfigError(f"invalid image.yaml: {exc}") from exc
    elif isinstance(data, Mapping):
        doc = dict(data)
    else:
        raise ConfigError("image.yaml input must be YAML text, bytes, or a mapping")

    if not isinstance(doc, Mapping):
        raise ConfigError("image.yaml must be a YAML mapping")
    unknown = sorted(str(k) for k in doc if k not in _TOP_KEYS)
    if unknown:
        raise ConfigError(f"image.yaml has unknown top-level keys: {unknown}")

    raw_source = doc.get("source")
    if not isinstance(raw_source, Mapping):
        raise ConfigError("image.yaml source must be a mapping")
    _check_no_raw_secret_keys("source", raw_source, allowed_ref_keys=frozenset({"credential_ref"}))
    _check_section_keys("source", raw_source, _SOURCE_KEYS)
    raw_mirrors = raw_source.get("mirrors")
    source = ImageSource(
        kind=raw_source.get("kind", ""),
        ref=raw_source.get("ref", ""),
        registry=raw_source.get("registry"),
        mirrors=() if raw_mirrors is None else raw_mirrors,
        credential_ref=raw_source.get("credential_ref"),
        transport=raw_source.get("transport"),
    )

    raw_lineage = doc.get("lineage")
    if raw_lineage is None:
        lineage = ImageLineage()
    else:
        if not isinstance(raw_lineage, Mapping):
            raise ConfigError("image.yaml lineage must be a mapping")
        _check_section_keys("lineage", raw_lineage, _LINEAGE_KEYS)
        lineage = ImageLineage(
            source_code=raw_lineage.get("source_code"),
            dockerfile=raw_lineage.get("dockerfile"),
            lockfile_sha256=raw_lineage.get("lockfile_sha256"),
            base_image=raw_lineage.get("base_image"),
        )

    raw_att = doc.get("attestation")
    if raw_att is None:
        attestation = ImageAttestation()
    else:
        if not isinstance(raw_att, Mapping):
            raise ConfigError("image.yaml attestation must be a mapping")
        _check_no_raw_secret_keys("attestation", raw_att)
        _check_section_keys("attestation", raw_att, _ATTESTATION_KEYS)
        attestation = ImageAttestation(
            kind=raw_att.get("kind", "none"),
            issuer=raw_att.get("issuer"),
            subject=raw_att.get("subject"),
            sbom_uri=raw_att.get("sbom_uri"),
        )

    raw_adm = doc.get("admission")
    if raw_adm is None:
        admission = ImageAdmission()
    else:
        if not isinstance(raw_adm, Mapping):
            raise ConfigError("image.yaml admission must be a mapping")
        _check_section_keys("admission", raw_adm, _ADMISSION_KEYS)
        raw_checks = raw_adm.get("checks")
        admission = ImageAdmission(
            admitted_at=raw_adm.get("admitted_at"),
            checks=() if raw_checks is None else raw_checks,
        )

    raw_api_version = doc["api_version"] if "api_version" in doc else IMAGE_API_VERSION
    raw_platforms = doc.get("platforms")
    return ImageManifest(
        api_version=raw_api_version,
        kind=doc.get("kind", ""),
        name=doc.get("name", ""),
        description=doc.get("description", ""),
        digest=doc.get("digest"),
        image_id=doc.get("image_id"),
        platforms=() if raw_platforms is None else raw_platforms,
        user=doc.get("user", "1000:1000"),
        wire_protocol=doc.get("wire_protocol"),
        source=source,
        lineage=lineage,
        attestation=attestation,
        admission=admission,
        uri=uri,
        pinned_uri=pinned_uri,
        sha256=sha256,
        origin=origin or "",
    )


def _preserve_pin_selector(folder: str, pinned_physical: Uri) -> str:
    """Attach the pinned version or commit selector from a physical URI onto a logical folder URI."""
    parsed_folder = parse(folder)
    if pinned_physical.selector is not None:
        return str(parsed_folder.with_selector(pinned_physical.selector))
    if pinned_physical.segments and _HEX_COMMIT_RE.fullmatch(pinned_physical.segments[0]):
        return str(parsed_folder.with_selector(Selector(kind="commit", value=pinned_physical.segments[0])))
    return folder


def _snapshot_and_parse_image(
    catalog: Catalog,
    parsed_uri: ParsedImageUri,
    file_uri: str,
) -> ImageManifest:
    """Snapshot one ``image.yaml`` URI, hash its raw bytes, and return the validated manifest."""
    try:
        snap = catalog.snapshot(file_uri)
    except AccessDenied:
        raise
    except (NotFound, FileNotFoundError) as exc:
        raise ImageNotFoundError(f"cannot read image manifest {file_uri}: {exc}") from exc
    except ProvcatError as exc:
        raise ConfigError(f"cannot read image manifest {file_uri}: {exc}") from exc
    pinned = _preserve_pin_selector(parsed_uri.folder_uri, snap.pinned)
    snap_path = Path(snap.path)
    if snap_path.is_symlink() or not snap_path.is_file():
        raise ConfigError(f"image manifest {file_uri} is not a regular file")
    raw_bytes = snap_path.read_bytes()
    digest = hashlib.sha256(raw_bytes).hexdigest()
    manifest = parse_image_manifest(
        raw_bytes,
        uri=parsed_uri.folder_uri,
        pinned_uri=pinned,
        sha256=digest,
        origin=parsed_uri.origin,
    )
    if manifest.name != parsed_uri.name:
        raise ConfigError(f"image.yaml name {manifest.name!r} does not match URI leaf segment {parsed_uri.name!r}")
    return manifest


def _read_image_by_sha256(
    catalog: Catalog,
    parsed_uri: ParsedImageUri,
    target_digest: str,
) -> ImageManifest:
    """Find the committed ``image.yaml`` revision whose ``digest`` matches ``target_digest``."""
    base_file = str(parse(parsed_uri.folder_uri).child(IMAGE_MANIFEST_FILENAME))
    had_existing_manifest = False
    saw_malformed = False
    unpinned_latest = False
    try:
        latest = _snapshot_and_parse_image(catalog, parsed_uri, base_file)
    except AccessDenied:
        raise
    except ImageNotFoundError:
        latest = None
    except ConfigError:
        latest = None
        had_existing_manifest = True
        saw_malformed = True
    if latest is not None:
        had_existing_manifest = True
        unpinned_latest = "?at=commit:" not in latest.pinned_uri
        if not unpinned_latest and latest.digest == target_digest:
            return latest

    try:
        commits = catalog.log(parsed_uri.folder_uri, limit=_SHA256_LOG_SCAN_LIMIT)
    except AccessDenied:
        raise
    except NotFound as exc:
        err_cls: type[ConfigError] = (
            ImageNotFoundError if (not had_existing_manifest and not saw_malformed) else ConfigError
        )
        raise err_cls(f"image manifest {parsed_uri.folder_uri} has no commit matching {target_digest}: {exc}") from exc
    except (StoreError, ProvcatError) as exc:
        raise ConfigError(
            f"image manifest {parsed_uri.folder_uri} has no commit matching {target_digest}: {exc}"
        ) from exc

    for idx, info in enumerate(commits):
        commit_sel = Selector("commit", info.id)
        commit_file = str(parse(parsed_uri.folder_uri).child(IMAGE_MANIFEST_FILENAME).with_selector(commit_sel))
        try:
            cand = _snapshot_and_parse_image(catalog, parsed_uri, commit_file)
        except AccessDenied:
            raise
        except ImageNotFoundError:
            continue
        except ConfigError:
            had_existing_manifest = True
            saw_malformed = True
            continue
        had_existing_manifest = True
        latest_sel = parse(latest.pinned_uri).selector if latest is not None else None
        if (
            idx == 0
            and unpinned_latest
            and latest is not None
            and latest_sel is not None
            and latest_sel.kind == "version"
        ):
            if cand.sha256 == latest.sha256:
                unpinned_latest = False
        if cand.digest == target_digest:
            return cand
    miss_msg = (
        f"no committed image.yaml under {parsed_uri.folder_uri} matches digest {target_digest} "
        f"(checked latest + {len(commits)} prior commits)"
    )
    if (not had_existing_manifest and not saw_malformed and len(commits) < _SHA256_LOG_SCAN_LIMIT) or (
        parsed_uri.name == "_digest"
        and not saw_malformed
        and not unpinned_latest
        and len(commits) < _SHA256_LOG_SCAN_LIMIT
    ):
        raise ImageNotFoundError(miss_msg)
    raise ConfigError(miss_msg)


def _read_image_by_stage(
    catalog: Catalog,
    parsed_uri: ParsedImageUri,
) -> ImageManifest:
    """Resolve an ``image://...?at=stage:<name>`` folder stage pointer to its ``commit:`` and read ``image.yaml``."""
    try:
        res = catalog.resolve(parsed_uri.uri)
    except AccessDenied:
        raise
    except (NotFound, ProvcatError) as exc:
        raise ConfigError(f"cannot resolve image stage {parsed_uri.uri}: {exc}") from exc
    pinned_folder = _preserve_pin_selector(parsed_uri.folder_uri, res.physical)
    resolved_sel = parse(pinned_folder).selector
    if resolved_sel is None or resolved_sel.kind != "commit":
        raise ConfigError(f"image stage {parsed_uri.uri} must resolve to a commit: selector, got {pinned_folder!r}")
    commit_file = str(parse(parsed_uri.folder_uri).child(IMAGE_MANIFEST_FILENAME).with_selector(resolved_sel))
    return _snapshot_and_parse_image(catalog, parsed_uri, commit_file)


def read_image(
    catalog: Catalog,  # Open provcat Catalog resolving image://
    uri: str | Uri,  # Logical image:// URI (optional ?at=commit:, ?at=stage:, or ?at=sha256:)
    *,
    mode: str = "lenient",  # Evidence mode: "lenient" or "strict"
) -> ImageManifest:  # Validated ImageManifest with uri, pinned_uri, and sha256 populated
    """Read, snapshot, hash, and validate ``image.yaml`` for an ``image://`` URI.

    Raises ``ImageNotFoundError`` (subclass of ``NotFound`` and ``ConfigError``) when no
    manifest exists, propagates ``AccessDenied`` from read hooks, and raises ``ConfigError``
    for malformed manifests or ``strict``-mode violations.
    """
    clean_mode = mode.strip().lower() if isinstance(mode, str) else ""
    if clean_mode not in ("lenient", "strict"):
        raise ConfigError(f"mode must be 'lenient' or 'strict', got {mode!r}")

    parsed_uri = validate_image_uri(uri)
    if parsed_uri.selector is not None and parsed_uri.selector.kind == "sha256":
        target_digest = f"sha256:{parsed_uri.selector.value}"
        manifest = _read_image_by_sha256(catalog, parsed_uri, target_digest)
    elif parsed_uri.selector is not None and parsed_uri.selector.kind == "stage":
        manifest = _read_image_by_stage(catalog, parsed_uri)
    else:
        manifest = _snapshot_and_parse_image(catalog, parsed_uri, parsed_uri.file_uri)

    if clean_mode == "strict":
        if "?at=" not in manifest.pinned_uri:
            raise ConfigError(f"strict mode requires a pinned commit or version for image manifest {uri}")
        if manifest.source.kind == "local_daemon":
            raise ConfigError(f"strict mode forbids local_daemon image {uri}")
        if not manifest.digest:
            raise ConfigError(f"strict mode requires a sha256 digest in image.yaml for {uri}")
        uid_str, _, gid_str = manifest.user.partition(":")
        if int(uid_str) == 0 or int(gid_str) == 0:
            raise ConfigError(f"strict mode forbids root container user {manifest.user!r} in {uri}")
    return manifest


def write_image(
    catalog: Catalog,  # Writable provcat Catalog resolving image://
    uri: str | Uri,  # Selectorless logical image:// URI
    manifest: ImageManifest | Mapping[str, Any],  # Validated ImageManifest or raw image.yaml mapping
    *,
    message: str = "commit image manifest",  # Commit message when the backing store supports commits
    mode: str = "lenient",  # Admission/evidence mode passed to admit hooks
    auto_registered: bool = False,  # True when minted automatically on cache/catalog miss
    policy: Any = None,  # Optional governance policy forwarded to admit hooks
    policies: Sequence[Any] = (),  # Optional stacked governance policies forwarded to admit hooks
    registry_credentials: Any = None,  # Optional host registry credentials forwarded to admit hooks
) -> tuple[str, str]:  # (pinned_uri, sha256) of the committed image.yaml
    """Validate, run catalog ``admit`` hooks, write, and commit ``image.yaml`` under an ``image://`` folder."""
    clean_mode = mode.strip().lower() if isinstance(mode, str) else ""
    if clean_mode not in ("lenient", "strict"):
        raise ConfigError(f"mode must be 'lenient' or 'strict', got {mode!r}")
    parsed_uri = validate_image_uri(uri)
    if parsed_uri.selector is not None:
        raise ConfigError(f"write_image requires a selectorless URI, got {uri!r}")
    if not isinstance(message, str) or not message.strip():
        raise ConfigError("write_image requires a non-empty commit message")

    parsed = (
        replace(manifest, uri=parsed_uri.folder_uri, origin=parsed_uri.origin)
        if isinstance(manifest, ImageManifest)
        else parse_image_manifest(manifest, uri=parsed_uri.folder_uri, origin=parsed_uri.origin)
    )
    if parsed.name != parsed_uri.name:
        raise ConfigError(f"image.yaml name {parsed.name!r} must match URI leaf segment {parsed_uri.name!r}")

    folder_obj = parse(parsed_uri.folder_uri)
    physical_folder = catalog.resolve(folder_obj).physical
    if clean_mode == "strict":
        store = catalog._driver(physical_folder)
        if not (callable(getattr(store, "commit", None)) and bool(getattr(store, "supports_commits", False))):
            raise ConfigError(f"strict mode requires a versioned store for image manifest {parsed_uri.folder_uri}")
    checks_accumulator: list[dict[str, str]] = []

    def _commit_work(req: Any) -> tuple[str, str]:
        """Stamp admission verdicts, write image.yaml bytes, and commit the folder."""
        raw_checks = req.args.get("checks") or []
        final_manifest = parsed
        if raw_checks:
            added = [
                c
                if isinstance(c, AdmissionCheck)
                else AdmissionCheck(
                    hook=str(c.get("hook", "")),
                    status=str(c.get("status", "")),
                    details=str(c.get("details", "")),
                )
                for c in raw_checks
            ]
            admitted_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            final_manifest = replace(
                parsed,
                admission=ImageAdmission(admitted_at=admitted_at, checks=tuple(added)),
            )
        else:
            final_manifest = replace(parsed, admission=ImageAdmission())
        raw_bytes = yaml.safe_dump(final_manifest.to_dict(), sort_keys=False, allow_unicode=True).encode("utf-8")
        digest = hashlib.sha256(raw_bytes).hexdigest()
        catalog.put(parsed_uri.file_uri, raw_bytes)
        try:
            commit_uri = catalog.commit(parsed_uri.folder_uri, message)
            pinned = _preserve_pin_selector(parsed_uri.folder_uri, commit_uri)
        except NothingToCommit:
            pinned = _preserve_pin_selector(parsed_uri.folder_uri, catalog.pin(parsed_uri.folder_uri))
        except CommitsNotSupported:
            if clean_mode == "strict":
                raise
            pinned = parsed_uri.file_uri
        except StoreError as exc:
            msg = str(exc).lower()
            if "nothing to commit" in msg or "no changes" in msg:
                pinned = _preserve_pin_selector(parsed_uri.folder_uri, catalog.pin(parsed_uri.folder_uri))
            elif clean_mode != "strict" and (
                "has no commits" in msg or "does not support" in msg or "not versioned" in msg
            ):
                pinned = parsed_uri.file_uri
            else:
                raise
        return pinned, digest

    admit_manifest_dict = parsed.to_dict()
    admit_manifest_dict.pop("admission", None)
    admit_kwargs: dict[str, Any] = {
        "kind": "image",
        "manifest": admit_manifest_dict,
        "origin": parsed_uri.origin,
        "mode": clean_mode,
        "auto_registered": bool(auto_registered),
        "checks": checks_accumulator,
    }
    if policy is not None:
        admit_kwargs["policy"] = policy
    if policies:
        admit_kwargs["policies"] = tuple(policies)
    if registry_credentials is not None:
        admit_kwargs["registry_credentials"] = registry_credentials
    return catalog._run("admit", folder_obj, physical_folder, _commit_work, **admit_kwargs)


_ORG_STORE_VALUE_RE = re.compile(r"^[a-z0-9]+\Z")


def _dynamic_image_roots(
    catalog: Catalog,
    *,
    tenant: str | None = None,
    max_visits: int = 256,
    max_items: int = 500,
) -> list[tuple[str, str]]:
    """Derive bounded ``(image://<org>/<domain>/<env>, "scheme")`` roots for ``{org}`` store templates."""
    from .discover import _scheme_static_root

    schemes = catalog.config.get("schemes") or {}
    spec = schemes.get("image")
    if not isinstance(spec, Mapping):
        return []
    target = str(spec.get("target") or "")
    store_tmpl = target.split("://", 1)[0] if "://" in target else ""
    if "{org}" not in store_tmpl:
        return []
    store_prefix, _, store_suffix = store_tmpl.partition("{org}")
    orgs: set[str] = set()
    if tenant:
        if _ORG_STORE_VALUE_RE.fullmatch(tenant):
            orgs.add(tenant)
    elif catalog.tenant:
        if _ORG_STORE_VALUE_RE.fullmatch(catalog.tenant):
            orgs.add(catalog.tenant)
    else:
        for store_name in catalog.stores:
            if store_name.startswith(store_prefix) and store_name.endswith(store_suffix):
                mid = store_name[len(store_prefix) : len(store_name) - len(store_suffix) if store_suffix else None]
                if mid and _ORG_STORE_VALUE_RE.fullmatch(mid):
                    orgs.add(mid)
    roots: list[tuple[str, str]] = []
    visits = 0
    for org in sorted(orgs):
        if visits >= max_visits or len(roots) >= max_items:
            break
        concrete_store = f"{store_prefix}{org}{store_suffix}"
        if concrete_store not in catalog.stores:
            continue
        concrete_target = target.replace("{org}", org)
        static_root, placeholders = _scheme_static_root(
            concrete_target,
            default_ref=spec.get("ref"),
            rest_name=spec.get("rest"),
        )
        if static_root is None:
            continue
        stack: list[tuple[str, tuple[str, ...]]] = [(static_root, ())]
        depth = len(placeholders)
        while stack:
            if visits >= max_visits or len(roots) >= max_items:
                break
            visits += 1
            cur_uri, collected = stack.pop()
            if len(collected) == depth:
                by_name = dict(zip(placeholders, collected))
                dom = by_name.get("domain")
                ev = by_name.get("env")
                if dom and ev:
                    roots.append((f"image://{org}/{dom}/{ev}", "scheme"))
                continue
            try:
                entries = catalog.list(cur_uri)
            except Exception:
                continue
            for child in entries:
                if child.kind != "folder" or not child.uri.segments:
                    continue
                seg = child.uri.segments[-1]
                if seg.startswith("."):
                    continue
                stack.append((str(child.uri), (*collected, seg)))
    return roots


def list_images(
    catalog: Catalog,  # Open provcat Catalog
    *,
    prefix: str | None = None,  # Optional logical image:// URI prefix filter
    tenant: str | None = None,  # Optional tenant org filter
    origin: str | None = None,  # Optional origin filter: "own" or "ext"
    env: str | None = None,  # Optional lifecycle environment filter
    kind: str | None = None,  # Optional manifest kind filter: worker, base, harness, tool, or service
    max_depth: int = 16,  # Directory recursion depth passed to discover_manifest_folders_detailed
) -> list[str]:  # Sorted canonical image:// folder URIs containing image.yaml
    """Discover registered ``image://`` folders holding an ``image.yaml`` manifest."""
    if origin is not None and origin not in ("own", "ext"):
        raise ConfigError(f"origin filter must be 'own' or 'ext', got {origin!r}")
    if kind is not None and kind not in IMAGE_KINDS:
        raise ConfigError(f"kind filter must be one of {IMAGE_KINDS}, got {kind!r}")

    extra_roots = _dynamic_image_roots(catalog, tenant=tenant) if not prefix else ()
    discovery = discover_manifest_folders_detailed(
        catalog,
        "image",
        IMAGE_MANIFEST_FILENAME,
        prefix=prefix,
        max_depth=max_depth,
        extra_roots=extra_roots,
    )
    canonical: list[str] = []
    for folder in discovery.folders:
        try:
            parsed_u = validate_image_uri(folder)
        except ConfigError:
            continue
        if tenant is not None and parsed_u.org != tenant:
            continue
        if origin is not None and parsed_u.origin != origin:
            continue
        if env is not None and parsed_u.env != env:
            continue
        try:
            entry = catalog.stat(parsed_u.file_uri)
        except (NotFound, FileNotFoundError, ProvcatError):
            continue
        if entry.kind != "file":
            continue
        if kind is not None:
            try:
                manifest = read_image(catalog, parsed_u.folder_uri, mode="lenient")
            except ConfigError:
                continue
            if manifest.kind != kind:
                continue
        canonical.append(parsed_u.folder_uri)
    return sorted(dict.fromkeys(canonical))
