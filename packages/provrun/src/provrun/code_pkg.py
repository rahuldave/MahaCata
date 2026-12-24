"""Cataloged runnable code packages (``code+pkg://org/domain/env/name``).

A code package stores ``code.yaml`` in a commit-capable catalog store. Its
``source`` section pins a forge commit (or catalog folder commit) and
``uv.lock`` SHA-256, and its ``runtime`` section declares local ``uv`` sandbox
settings for ``dev`` alongside a digest-pinned container image for ``staging``
and ``prod``.
"""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from provcat import CommitsNotSupported, NotFound, NothingToCommit, ProvcatError, StoreError, UriError, parse
from provcat.discover import discover_manifest_folders

from .backends import backend_supports
from .errors import ProvrunError, RunSettingError

if TYPE_CHECKING:
    from provcat import Catalog

__all__ = [
    "ALLOWED_CODE_SOURCE_SCHEMES",
    "ATTESTATION_MODES",
    "ATTESTATION_STRENGTH",
    "CODE_API_VERSION",
    "CODE_KINDS",
    "LOCAL_SANDBOX_MODES",
    "WIRE_PROTOCOLS",
    "CodeManifest",
    "CodeSource",
    "ContainerRuntime",
    "LocalUvRuntime",
    "ResolvedContainerRuntime",
    "hash_code_tree",
    "list_code_pkgs",
    "parse_code_manifest",
    "read_code_pkg",
    "resolve_code_pkg_uri",
    "resolve_container_runtime",
    "resolve_local_sandbox",
    "write_code_pkg",
]

CODE_API_VERSION = "provrun.code/v1"
CODE_KINDS: tuple[str, ...] = ("workflow", "agent", "tool", "harness")
LOCAL_SANDBOX_MODES: tuple[str, ...] = ("bwrap", "sandbox_exec", "none")
ATTESTATION_MODES: tuple[str, ...] = ("cosign", "slsa", "mounted_source")
ATTESTATION_STRENGTH: Mapping[str, int] = {"none": 0, "mounted_source": 1, "cosign": 2, "slsa": 2}
WIRE_PROTOCOLS: tuple[str, ...] = ("provrun-worker-v1",)
ALLOWED_CODE_SOURCE_SCHEMES: tuple[str, ...] = ("code+pkg", "code", "github", "hf")

_GIT_SHA_RE = re.compile(r"^[0-9a-f]{40}\Z")
_COMMIT_SHA_RE = re.compile(r"^[0-9a-f]{40}\Z|^[0-9a-f]{64}\Z")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}\Z")
_OCI_IMAGE_RE = re.compile(
    r"^(?:[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?(?::[0-9]{1,5})?/)?"
    r"[A-Za-z0-9][A-Za-z0-9._/-]*(?::[A-Za-z0-9_][A-Za-z0-9._-]{0,127})?"
    r"(?:@sha256:[0-9a-f]{64})?\Z"
)
_IMAGE_DIGEST_RE = re.compile(r"@sha256:[0-9a-f]{64}\Z")
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_SKIP_TREE_DIRS = frozenset({".git", "__pycache__", ".venv", ".pytest_cache", ".mypy_cache", ".ruff_cache"})


def _check_rel_subdir(value: str, *, field_name: str) -> str:
    """Validate an optional relative subdirectory path without traversal or NUL bytes."""
    clean = value.strip()
    if not clean:
        return ""
    if clean.startswith("/") or clean.startswith("\\") or "\x00" in clean:
        raise RunSettingError(f"code.yaml {field_name} must be a relative path, not {value!r}")
    parts = Path(clean).parts
    if any(p in ("", ".", "..") for p in parts):
        raise RunSettingError(f"code.yaml {field_name} contains disallowed path segment: {value!r}")
    return "/".join(parts)


def _check_entrypoint(raw: Any, *, field_name: str) -> tuple[str, ...]:
    """Validate a non-empty command argv tuple."""
    if not isinstance(raw, (list, tuple)) or not raw:
        raise RunSettingError(f"code.yaml {field_name} must be a non-empty list of strings")
    out: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip() or "\x00" in item:
            raise RunSettingError(f"code.yaml {field_name} entries must be non-empty strings without NUL bytes")
        out.append(item)
    return tuple(out)


@dataclass(frozen=True)
class CodeSource:
    """Immutable source pin inside a ``code.yaml`` manifest."""

    repo: str  # Repository or catalog source URI (for example github://org/repo or code+pkg://...)
    commit: str  # Pinned 40-char Git SHA (or 64-char provcat folder commit SHA for catalog-bundled code)
    subdir: str = ""  # Optional relative package directory inside the repository
    lockfile: str = "uv.lock"  # Relative lockfile name inside subdir
    lockfile_sha256: str = ""  # Optional 64-char hex SHA-256 digest of the lockfile

    def __post_init__(self) -> None:
        repo = self.repo.strip() if isinstance(self.repo, str) else ""
        if not repo or "://" not in repo:
            raise RunSettingError(f"code.yaml source.repo must be a URI, not {self.repo!r}")
        scheme = repo.split("://", 1)[0].lower()
        if scheme not in ALLOWED_CODE_SOURCE_SCHEMES:
            raise RunSettingError(
                f"code.yaml source.repo scheme must be one of {ALLOWED_CODE_SOURCE_SCHEMES}, not {scheme!r}"
            )
        commit = self.commit.strip().lower() if isinstance(self.commit, str) else ""
        if repo.startswith("github://"):
            if not _GIT_SHA_RE.fullmatch(commit):
                raise RunSettingError(
                    f"code.yaml source.commit for github:// must be a 40-char hex SHA, not {self.commit!r}"
                )
        elif not _COMMIT_SHA_RE.fullmatch(commit):
            raise RunSettingError(
                f"code.yaml source.commit must be a 40-char Git SHA or 64-char commit SHA, not {self.commit!r}"
            )
        subdir = _check_rel_subdir(self.subdir, field_name="source.subdir")
        lockfile = _check_rel_subdir(self.lockfile, field_name="source.lockfile") if self.lockfile else ""
        lock_sha = self.lockfile_sha256.strip().lower() if isinstance(self.lockfile_sha256, str) else ""
        if lock_sha and not _SHA256_RE.fullmatch(lock_sha):
            raise RunSettingError(
                f"code.yaml source.lockfile_sha256 must be 64 hex characters, not {self.lockfile_sha256!r}"
            )
        object.__setattr__(self, "repo", repo)
        object.__setattr__(self, "commit", commit)
        object.__setattr__(self, "subdir", subdir)
        object.__setattr__(self, "lockfile", lockfile)
        object.__setattr__(self, "lockfile_sha256", lock_sha)

    def pinned_source_uri(self) -> str:  # Catalog URI pinned to source.commit and optional subdir
        """Return the pinned catalog URI for this package's source tree."""
        base = self.repo.split("?", 1)[0].rstrip("/")
        if self.subdir:
            base = f"{base}/{self.subdir}"
        return f"{base}?at=commit:{self.commit}"

    def to_dict(self) -> dict[str, Any]:  # JSON/YAML-serializable mapping
        """Serialize this CodeSource to a plain dictionary."""
        out: dict[str, Any] = {"repo": self.repo, "commit": self.commit}
        if self.subdir:
            out["subdir"] = self.subdir
        if self.lockfile:
            out["lockfile"] = self.lockfile
        if self.lockfile_sha256:
            out["lockfile_sha256"] = self.lockfile_sha256
        return out


@dataclass(frozen=True)
class LocalUvRuntime:
    """Local isolated ``uv`` and sandbox runtime settings for rapid dev iteration."""

    entrypoint: tuple[str, ...]  # Command argv executed inside the sandbox
    python: str = ">=3.11"  # Python version specifier for the cached uv venv
    sandbox: str = "bwrap"  # Local sandbox driver: bwrap, sandbox_exec, or none (dev-only)

    def __post_init__(self) -> None:
        ep = _check_entrypoint(self.entrypoint, field_name="runtime.local_uv.entrypoint")
        sb = self.sandbox.strip().lower() if isinstance(self.sandbox, str) else ""
        if sb not in LOCAL_SANDBOX_MODES:
            raise RunSettingError(
                f"code.yaml runtime.local_uv.sandbox must be one of {LOCAL_SANDBOX_MODES}, not {self.sandbox!r}"
            )
        py = self.python.strip() if isinstance(self.python, str) and self.python.strip() else ">=3.11"
        object.__setattr__(self, "entrypoint", ep)
        object.__setattr__(self, "sandbox", sb)
        object.__setattr__(self, "python", py)

    def to_dict(self) -> dict[str, Any]:  # JSON/YAML-serializable mapping
        """Serialize this LocalUvRuntime to a plain dictionary."""
        return {"python": self.python, "entrypoint": list(self.entrypoint), "sandbox": self.sandbox}


def _validate_oci_image_ref(raw: Any, *, field_name: str = "code.yaml runtime.container.image") -> str:
    """Validate an OCI image reference (or ``image://`` URI) and reject flag injection or traversal."""
    img = raw.strip() if isinstance(raw, str) else ""
    if not img or img.startswith("-"):
        raise RunSettingError(f"{field_name} must be a valid image ref, not {raw!r}")
    if img.startswith("image://"):
        from provcat import ConfigError, validate_image_uri

        try:
            return validate_image_uri(img).uri
        except ConfigError as exc:
            raise RunSettingError(f"{field_name} invalid image:// URI: {exc}") from exc
    if "//" in img or ":@" in img or img.endswith("/") or not _OCI_IMAGE_RE.fullmatch(img):
        raise RunSettingError(f"{field_name} must be a valid image ref, not {raw!r}")
    head = img.split("@", 1)[0]
    parts = head.split("/")
    for idx, seg in enumerate(parts):
        check_seg = seg.rsplit(":", 1)[0] if idx == len(parts) - 1 and ":" in seg else seg
        if check_seg in ("", ".", ".."):
            raise RunSettingError(f"{field_name} must be a valid image ref, not {raw!r}")
    return img


@dataclass(frozen=True)
class ContainerRuntime:
    """Immutable OCI container runtime settings for staging and production."""

    image: str  # Cataloged image:// URI or raw OCI image reference (must pin digest in strict mode)
    entrypoint: tuple[str, ...]  # Command argv executed inside the container
    attestation: str | None = None  # Source correspondence proof (None inherits from image.yaml when image://)
    user: str | None = None  # Non-root UID:GID (None inherits from image.yaml when image://)

    def __post_init__(self) -> None:
        img = _validate_oci_image_ref(self.image)
        ep = _check_entrypoint(self.entrypoint, field_name="runtime.container.entrypoint")
        is_catalog_uri = img.startswith("image://")

        if self.attestation is None:
            att: str | None = None if is_catalog_uri else "mounted_source"
        else:
            clean_att = self.attestation.strip().lower() if isinstance(self.attestation, str) else ""
            if clean_att not in ATTESTATION_MODES:
                raise RunSettingError(
                    f"code.yaml runtime.container.attestation must be one of {ATTESTATION_MODES}, "
                    f"not {self.attestation!r}"
                )
            att = clean_att

        if self.user is None:
            usr: str | None = None if is_catalog_uri else "1000:1000"
        elif not isinstance(self.user, str):
            raise RunSettingError(f"code.yaml runtime.container.user must be numeric uid:gid, got {self.user!r}")
        else:
            clean_usr = self.user.strip()
            if not clean_usr:
                if is_catalog_uri:
                    usr = None
                else:
                    raise RunSettingError(
                        f"code.yaml runtime.container.user must be numeric uid:gid, got {self.user!r}"
                    )
            elif not re.fullmatch(r"^[0-9]+:[0-9]+\Z", clean_usr):
                raise RunSettingError(f"code.yaml runtime.container.user must be numeric uid:gid, got {self.user!r}")
            else:
                usr = clean_usr

        object.__setattr__(self, "image", img)
        object.__setattr__(self, "entrypoint", ep)
        object.__setattr__(self, "attestation", att)
        object.__setattr__(self, "user", usr)

    def is_catalog_image(self) -> bool:  # True when image is a cataloged image:// URI
        """Return True when ``image`` references a cataloged ``image://`` manifest."""
        return self.image.startswith("image://")

    def has_digest_pin(self) -> bool:  # True when image ends with @sha256:<64 hex> or ?at=sha256:<64 hex>
        """Return True when the container image carries an immutable SHA-256 digest pin."""
        return _IMAGE_DIGEST_RE.search(self.image) is not None or "?at=sha256:" in self.image

    def to_dict(self) -> dict[str, Any]:  # JSON/YAML-serializable mapping
        """Serialize this ContainerRuntime to a plain dictionary."""
        out: dict[str, Any] = {
            "image": self.image,
            "entrypoint": list(self.entrypoint),
        }
        if self.attestation is not None:
            out["attestation"] = self.attestation
        if self.user is not None:
            out["user"] = self.user
        return out


@dataclass(frozen=True)
class ResolvedContainerRuntime:
    """Effective non-None container runtime settings after resolving any ``image://`` reference."""

    image: str  # Original image ref or image:// URI
    resolved_ref: str  # Effective OCI ref (with @sha256:<digest> when pinned in image.yaml)
    digest: str  # Verified sha256:<64-hex> digest or empty string
    entrypoint: tuple[str, ...]  # Container argv entrypoint
    attestation: str  # Effective attestation kind (mounted_source, cosign, slsa, or none)
    user: str  # Effective numeric uid:gid
    image_manifest: Any = None  # Resolved provcat.ImageManifest when image:// was used


def resolve_container_runtime(
    manifest: CodeManifest,  # Validated CodeManifest declaring runtime.container
    *,
    catalog: Catalog | None = None,  # Open provcat Catalog required when image is image://
    mode: str = "lenient",  # Evidence mode: "lenient" or "strict"
    image_override: str | None = None,  # Optional explicit container image override
) -> ResolvedContainerRuntime:  # Effective non-None container runtime fields and optional ImageManifest
    """Resolve ``manifest.container`` against ``image.yaml`` (when ``image://``), enforcing strict inheritance rules."""
    if manifest.container is None:
        raise RunSettingError(f"code package {manifest.name!r} has no runtime.container section")
    ct = manifest.container
    target_image = (
        _validate_oci_image_ref(image_override, field_name="container_image")
        if image_override is not None
        else ct.image
    )

    if not target_image.startswith("image://"):
        eff_user = ct.user or "1000:1000"
        if mode == "strict":
            uid_s, gid_s = eff_user.split(":", 1)
            if int(uid_s) == 0 or int(gid_s) == 0:
                raise RunSettingError(
                    f"strict mode forbids root container user {eff_user!r} on raw image {target_image!r}"
                )
        dig_match = _IMAGE_DIGEST_RE.search(target_image)
        dig = dig_match.group(0)[1:] if dig_match else ""
        return ResolvedContainerRuntime(
            image=target_image,
            resolved_ref=target_image,
            digest=dig,
            entrypoint=ct.entrypoint,
            attestation=ct.attestation or "mounted_source",
            user=eff_user,
            image_manifest=None,
        )

    if catalog is None:
        raise RunSettingError(f"catalog is required to resolve container image {target_image!r}")
    from provcat import ConfigError, read_image

    try:
        img_manifest = read_image(catalog, target_image, mode=mode)
    except ConfigError as exc:
        raise RunSettingError(f"cannot resolve container image {target_image!r}: {exc}") from exc

    img_user = img_manifest.user
    if ct.user is not None:
        if mode == "strict" and ct.user != img_user:
            raise RunSettingError(
                f"strict mode requires code.yaml runtime.container.user {ct.user!r} to match "
                f"image.yaml user {img_user!r}"
            )
        eff_user = ct.user
    else:
        eff_user = img_user
    if mode == "strict":
        uid_s, _, gid_s = eff_user.partition(":")
        if int(uid_s) == 0 or int(gid_s) == 0:
            raise RunSettingError(f"strict mode forbids root container user {eff_user!r}")

    img_att = img_manifest.attestation.kind
    if ct.attestation is not None:
        if mode == "strict" and ATTESTATION_STRENGTH.get(ct.attestation, -1) < ATTESTATION_STRENGTH.get(img_att, 0):
            raise RunSettingError(
                f"strict mode forbids weakening image.yaml attestation {img_att!r} to {ct.attestation!r} in code.yaml"
            )
        eff_att = ct.attestation
    else:
        eff_att = img_att
    if mode == "strict" and eff_att not in ATTESTATION_MODES:
        raise RunSettingError(
            f"strict mode requires attestation in {ATTESTATION_MODES}, got {eff_att!r} from {target_image!r}"
        )

    dig = img_manifest.digest or ""
    if img_manifest.source.kind == "registry":
        head = img_manifest.source.ref.split("@", 1)[0]
        if "/" in head:
            pref, last = head.rsplit("/", 1)
            base_no_tag = f"{pref}/{last.rsplit(':', 1)[0]}" if ":" in last else head
        else:
            base_no_tag = head.split(":", 1)[0]
        resolved_ref = f"{base_no_tag}@{dig}" if dig else img_manifest.source.ref
    else:
        resolved_ref = img_manifest.image_id or img_manifest.source.ref

    return ResolvedContainerRuntime(
        image=target_image,
        resolved_ref=resolved_ref,
        digest=dig,
        entrypoint=ct.entrypoint,
        attestation=eff_att,
        user=eff_user,
        image_manifest=img_manifest,
    )


@dataclass(frozen=True)
class CodeManifest:
    """Validated ``code.yaml`` manifest for a ``code+pkg://org/domain/env/name`` package."""

    kind: str  # Package kind: workflow, agent, tool, or harness
    name: str  # Logical package name matching the final URI segment
    source: CodeSource  # Immutable repository and commit pin
    description: str = ""  # Short human-readable summary
    local_uv: LocalUvRuntime | None = None  # Optional local uv+bwrap/sandbox_exec runtime
    container: ContainerRuntime | None = None  # Optional OCI container runtime
    wire_protocol: str = "provrun-worker-v1"  # Worker wire contract version
    io_schema: Mapping[str, str] = field(default_factory=dict)  # Optional input/output catalog schema URIs
    workspace_uri: str | None = None  # Optional default catalog folder URI projected writable at /workspace
    workspace_mode: str | None = None  # Optional default workspace mode ("writable")
    workspace_export_patch: bool = False  # When True, host exports /output/workspace.patch before sealing
    llm_models: tuple[str, ...] = ()  # Optional cataloged model:// URIs exposed via Host LLM Egress Proxy
    otel_ingest: bool = False  # Opt-in flag to start BrokerGateway OTLP ingest even without MCP or LLM models
    api_version: str = CODE_API_VERSION  # Schema version string
    uri: str = ""  # Canonical selectorless code+pkg:// folder URI
    pinned_uri: str = ""  # Resolved pinned catalog URI for code.yaml or folder commit
    sha256: str = ""  # SHA-256 hex digest of raw code.yaml bytes

    def __post_init__(self) -> None:
        if self.api_version != CODE_API_VERSION:
            raise RunSettingError(f"code.yaml api_version must be {CODE_API_VERSION!r}, not {self.api_version!r}")
        if self.kind not in CODE_KINDS:
            raise RunSettingError(f"code.yaml kind must be one of {CODE_KINDS}, not {self.kind!r}")
        clean_name = self.name.strip() if isinstance(self.name, str) else ""
        if not _NAME_RE.fullmatch(clean_name):
            raise RunSettingError(f"code.yaml name {self.name!r} is invalid")
        if self.local_uv is None and self.container is None:
            raise RunSettingError("code.yaml runtime must declare at least one of local_uv or container")
        if self.wire_protocol not in WIRE_PROTOCOLS:
            raise RunSettingError(
                f"code.yaml wire_protocol must be one of {WIRE_PROTOCOLS}, not {self.wire_protocol!r}"
            )
        if self.workspace_uri is not None:
            if not isinstance(self.workspace_uri, str) or not self.workspace_uri.strip():
                raise RunSettingError("code.yaml workspace_uri must be a non-empty URI string")
            try:
                parse(self.workspace_uri.strip())
            except UriError as exc:
                raise RunSettingError(f"code.yaml workspace_uri is not a valid URI: {exc}") from None
            object.__setattr__(self, "workspace_uri", self.workspace_uri.strip())
        if self.workspace_mode is not None:
            if not isinstance(self.workspace_mode, str) or self.workspace_mode.strip().lower() != "writable":
                raise RunSettingError(f"code.yaml workspace_mode must be 'writable', not {self.workspace_mode!r}")
            object.__setattr__(self, "workspace_mode", "writable")
        if not isinstance(self.workspace_export_patch, bool):
            raise RunSettingError("code.yaml workspace_export_patch must be true or false")
        if not isinstance(self.llm_models, tuple):
            if isinstance(self.llm_models, list):
                object.__setattr__(self, "llm_models", tuple(self.llm_models))
            else:
                raise RunSettingError("code.yaml llm_models must be a list of model:// URIs")
        clean_llms: list[str] = []
        for raw_m in self.llm_models:
            if not isinstance(raw_m, str) or not raw_m.strip():
                raise RunSettingError("code.yaml llm_models entries must be non-empty model:// URI strings")
            cm = raw_m.strip()
            try:
                pm = parse(cm)
            except UriError as exc:
                raise RunSettingError(f"code.yaml llm_models entry {cm!r} is not a valid URI: {exc}") from None
            if pm.scheme != "model":
                raise RunSettingError(f"code.yaml llm_models entry {cm!r} must use the model:// scheme")
            clean_llms.append(cm)
        object.__setattr__(self, "llm_models", tuple(clean_llms))
        if not isinstance(self.otel_ingest, bool):
            raise RunSettingError("code.yaml otel_ingest must be true or false")
        object.__setattr__(self, "name", clean_name)

    def to_dict(self) -> dict[str, Any]:  # JSON/YAML-serializable code.yaml mapping
        """Serialize this CodeManifest to a YAML-compatible dictionary."""
        runtime_doc: dict[str, Any] = {}
        if self.local_uv is not None:
            runtime_doc["local_uv"] = self.local_uv.to_dict()
        if self.container is not None:
            runtime_doc["container"] = self.container.to_dict()
        out: dict[str, Any] = {
            "api_version": self.api_version,
            "kind": self.kind,
            "name": self.name,
            "description": self.description,
            "source": self.source.to_dict(),
            "runtime": runtime_doc,
            "wire_protocol": self.wire_protocol,
        }
        if self.io_schema:
            out["io_schema"] = dict(self.io_schema)
        if self.workspace_uri is not None:
            out["workspace_uri"] = self.workspace_uri
        if self.workspace_mode is not None:
            out["workspace_mode"] = self.workspace_mode
        if self.workspace_export_patch:
            out["workspace_export_patch"] = True
        if self.llm_models:
            out["llm_models"] = list(self.llm_models)
        if self.otel_ingest:
            out["otel_ingest"] = True
        return out


def parse_code_manifest(
    doc: Mapping[str, Any],  # Parsed YAML mapping from code.yaml
    *,
    uri: str = "",  # Optional canonical selectorless code+pkg:// URI
    pinned_uri: str = "",  # Optional resolved pinned catalog URI
    sha256: str = "",  # Optional SHA-256 hex digest of raw code.yaml bytes
) -> CodeManifest:  # Validated CodeManifest
    """Validate and construct a ``CodeManifest`` from a parsed ``code.yaml`` mapping."""
    if not isinstance(doc, Mapping):
        raise RunSettingError("code.yaml must be a YAML mapping")
    allowed = {
        "api_version",
        "kind",
        "name",
        "description",
        "source",
        "runtime",
        "wire_protocol",
        "io_schema",
        "workspace_uri",
        "workspace_mode",
        "workspace_export_patch",
        "llm_models",
        "otel_ingest",
    }
    unknown = sorted(set(doc) - allowed)
    if unknown:
        raise RunSettingError(f"code.yaml has unknown keys: {', '.join(unknown)}")
    raw_source = doc.get("source")
    if not isinstance(raw_source, Mapping):
        raise RunSettingError("code.yaml requires a 'source' mapping")
    unknown_src = sorted(set(raw_source) - {"repo", "commit", "subdir", "lockfile", "lockfile_sha256"}, key=repr)
    if unknown_src:
        raise RunSettingError(f"code.yaml source has unknown keys: {', '.join(map(str, unknown_src))}")
    raw_lockfile = raw_source.get("lockfile", "uv.lock")
    source = CodeSource(
        repo=str(raw_source.get("repo") or ""),
        commit=str(raw_source.get("commit") or ""),
        subdir=str(raw_source.get("subdir") or ""),
        lockfile="" if raw_lockfile is None else str(raw_lockfile),
        lockfile_sha256=str(raw_source.get("lockfile_sha256") or ""),
    )
    raw_runtime = doc.get("runtime")
    if not isinstance(raw_runtime, Mapping):
        raise RunSettingError("code.yaml requires a 'runtime' mapping")
    unknown_rt = sorted(set(raw_runtime) - {"local_uv", "container"}, key=repr)
    if unknown_rt:
        raise RunSettingError(f"code.yaml runtime has unknown keys: {', '.join(map(str, unknown_rt))}")
    local_uv: LocalUvRuntime | None = None
    if raw_runtime.get("local_uv") is not None:
        lu = raw_runtime["local_uv"]
        if not isinstance(lu, Mapping):
            raise RunSettingError("code.yaml runtime.local_uv must be a mapping")
        unknown_lu = sorted(set(lu) - {"entrypoint", "python", "sandbox"}, key=repr)
        if unknown_lu:
            raise RunSettingError(f"code.yaml runtime.local_uv has unknown keys: {', '.join(map(str, unknown_lu))}")
        raw_lu_ep = lu.get("entrypoint")
        if not isinstance(raw_lu_ep, (list, tuple)):
            raise RunSettingError("code.yaml runtime.local_uv.entrypoint must be a non-empty list of strings")
        raw_lu_py = lu.get("python")
        raw_lu_sb = lu.get("sandbox")
        local_uv = LocalUvRuntime(
            entrypoint=tuple(raw_lu_ep),
            python=">=3.11" if raw_lu_py is None else str(raw_lu_py),
            sandbox="bwrap" if raw_lu_sb is None else str(raw_lu_sb),
        )
    container: ContainerRuntime | None = None
    if raw_runtime.get("container") is not None:
        ct = raw_runtime["container"]
        if not isinstance(ct, Mapping):
            raise RunSettingError("code.yaml runtime.container must be a mapping")
        unknown_ct = sorted(set(ct) - {"image", "entrypoint", "attestation", "user"}, key=repr)
        if unknown_ct:
            raise RunSettingError(f"code.yaml runtime.container has unknown keys: {', '.join(map(str, unknown_ct))}")
        raw_ct_ep = ct.get("entrypoint")
        if not isinstance(raw_ct_ep, (list, tuple)):
            raise RunSettingError("code.yaml runtime.container.entrypoint must be a non-empty list of strings")
        raw_ct_att = ct.get("attestation")
        raw_ct_user = ct.get("user")
        container = ContainerRuntime(
            image=str(ct.get("image") or ""),
            entrypoint=tuple(raw_ct_ep),
            attestation=None if raw_ct_att is None else str(raw_ct_att),
            user=None if raw_ct_user is None else str(raw_ct_user),
        )
    raw_io = doc.get("io_schema") or {}
    if not isinstance(raw_io, Mapping):
        raise RunSettingError("code.yaml io_schema must be a mapping")
    io_schema: dict[str, str] = {}
    for k, v in raw_io.items():
        if v is None:
            continue
        if not isinstance(v, str) or not v.strip():
            raise RunSettingError(f"code.yaml io_schema.{k} must be a valid URI string")
        try:
            parse(v.strip())
        except UriError as exc:
            raise RunSettingError(f"code.yaml io_schema.{k} is not a valid URI: {exc}") from None
        io_schema[str(k)] = v.strip()
    raw_api_ver = doc.get("api_version")
    raw_wire = doc.get("wire_protocol")
    raw_ws_uri = doc.get("workspace_uri")
    if raw_ws_uri is not None and not isinstance(raw_ws_uri, str):
        raise RunSettingError("code.yaml workspace_uri must be a string")
    raw_ws_mode = doc.get("workspace_mode")
    if raw_ws_mode is not None and not isinstance(raw_ws_mode, str):
        raise RunSettingError("code.yaml workspace_mode must be a string")
    raw_ws_patch = doc.get("workspace_export_patch", False)
    if not isinstance(raw_ws_patch, bool):
        raise RunSettingError("code.yaml workspace_export_patch must be true or false")
    raw_llm_models = doc.get("llm_models") if doc.get("llm_models") is not None else []
    if not isinstance(raw_llm_models, (list, tuple)):
        raise RunSettingError("code.yaml llm_models must be a list of model:// URIs")
    raw_otel = doc.get("otel_ingest", False)
    if not isinstance(raw_otel, bool):
        raise RunSettingError("code.yaml otel_ingest must be true or false")
    return CodeManifest(
        api_version=CODE_API_VERSION if raw_api_ver is None else str(raw_api_ver),
        kind=str(doc.get("kind") or ""),
        name=str(doc.get("name") or ""),
        description=str(doc.get("description") or ""),
        source=source,
        local_uv=local_uv,
        container=container,
        wire_protocol="provrun-worker-v1" if raw_wire is None else str(raw_wire),
        io_schema=io_schema,
        workspace_uri=None if raw_ws_uri is None else str(raw_ws_uri),
        workspace_mode=None if raw_ws_mode is None else str(raw_ws_mode),
        workspace_export_patch=raw_ws_patch,
        llm_models=tuple(raw_llm_models),
        otel_ingest=raw_otel,
        uri=uri,
        pinned_uri=pinned_uri,
        sha256=sha256,
    )


def _split_code_folder_and_file(uri: str) -> tuple[str, str]:
    """Return (selectorless folder URI, code.yaml file URI preserving selector) for code+pkg://."""
    clean = uri.strip()
    try:
        parsed = parse(clean)
    except UriError as exc:
        raise RunSettingError(f"invalid code+pkg URI {uri!r}: {exc}") from exc
    if parsed.scheme != "code+pkg":
        raise RunSettingError(f"code package URI must use scheme 'code+pkg://', got {uri!r}")
    base = str(parsed.without_selector()).rstrip("/")
    if base.lower().endswith("/code.yaml"):
        folder = base[: -len("/code.yaml")]
        parsed_folder = parse(folder)
    else:
        folder = base
        parsed_folder = parsed.without_selector()
    if not parsed_folder.authority or len(parsed_folder.segments) != 3:
        raise RunSettingError(f"code+pkg URI must use 4 segments code+pkg://org/domain/env/name, got {uri!r}")
    file_base = f"{folder}/code.yaml"
    if parsed.selector is not None:
        return folder, f"{file_base}?at={parsed.selector}"
    return folder, file_base


def read_code_pkg(
    catalog: Catalog,  # Open provcat Catalog resolving code+pkg://
    uri: str,  # Logical code+pkg://org/domain/env/name[?at=commit:...] URI
    *,
    mode: str = "lenient",  # Evidence mode: "strict" requires a pinned commit or version
) -> CodeManifest:  # Validated CodeManifest with pinned_uri and sha256 populated
    """Read, pin, and validate ``code.yaml`` for a ``code+pkg://`` package."""
    folder, file_uri = _split_code_folder_and_file(uri)
    try:
        logical_pin = catalog.fs(register=False).pin(file_uri)
        snap = catalog.snapshot(logical_pin)
    except (NotFound, FileNotFoundError, ProvcatError) as exc:
        raise RunSettingError(f"cannot read code package {uri}: {exc}") from exc
    if "?at=" in logical_pin:
        sel = logical_pin.split("?at=", 1)[1]
        pinned = f"{folder}?at={sel}"
    else:
        pinned = folder
    if mode == "strict" and "?at=" not in pinned:
        raise RunSettingError(f"strict mode requires a pinned commit for code package {uri}")
    snap_path = Path(snap.path)
    if getattr(snap, "kind", "file") != "file" or snap_path.is_dir():
        raise RunSettingError(f"cannot read code package {uri}: code.yaml must be a file, not a directory")
    raw_bytes = snap_path.read_bytes()
    digest = hashlib.sha256(raw_bytes).hexdigest()
    try:
        parsed_yaml = yaml.safe_load(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, yaml.YAMLError) as exc:
        raise RunSettingError(f"invalid YAML in {file_uri}: {exc}") from exc
    return parse_code_manifest(parsed_yaml, uri=folder, pinned_uri=pinned, sha256=digest)


def write_code_pkg(
    catalog: Catalog,  # Writable provcat Catalog resolving code+pkg://
    uri: str,  # Logical code+pkg://org/domain/env/name folder URI
    manifest: CodeManifest | Mapping[str, Any],  # Validated CodeManifest or raw code.yaml dict
    *,
    message: str = "commit code package",  # Commit message when the backing store supports commits
) -> tuple[str, str]:  # (pinned_uri, sha256) of the written code.yaml
    """Validate, write, and commit ``code.yaml`` under a ``code+pkg://`` folder."""
    folder, file_uri = _split_code_folder_and_file(uri)
    if "?at=" in file_uri:
        raise RunSettingError(f"write_code_pkg requires a selectorless URI, got {uri!r}")
    parsed = manifest if isinstance(manifest, CodeManifest) else parse_code_manifest(manifest, uri=folder)
    raw_bytes = yaml.safe_dump(parsed.to_dict(), sort_keys=False, allow_unicode=True).encode("utf-8")
    digest = hashlib.sha256(raw_bytes).hexdigest()
    fs = catalog.fs(register=False)
    catalog.put(file_uri, raw_bytes)
    try:
        commit_uri = fs.commit(folder, message)
    except NothingToCommit:
        pin_uri = fs.pin(folder)
        commit_sel = pin_uri.split("?at=", 1)[1] if "?at=" in pin_uri else ""
        pinned = f"{folder}?at={commit_sel}" if commit_sel else folder
    except CommitsNotSupported:
        pinned = file_uri
    except StoreError as exc:
        msg = str(exc).lower()
        if "nothing to commit" in msg or "no changes" in msg:
            pin_uri = fs.pin(folder)
            commit_sel = pin_uri.split("?at=", 1)[1] if "?at=" in pin_uri else ""
            pinned = f"{folder}?at={commit_sel}" if commit_sel else folder
        elif "has no commits" in msg or "does not support" in msg or "not versioned" in msg:
            pinned = file_uri
        else:
            raise
    else:
        commit_sel = commit_uri.split("?at=", 1)[1] if "?at=" in commit_uri else ""
        pinned = f"{folder}?at={commit_sel}" if commit_sel else folder
    return pinned, digest


def list_code_pkgs(
    catalog: Catalog,  # Open provcat Catalog
    *,
    prefix: str | None = None,  # Optional logical URI prefix filter
) -> list[str]:  # Sorted canonical code+pkg:// folder URIs containing code.yaml
    """Discover ``code+pkg://`` folders containing ``code.yaml`` in the catalog."""
    return list(discover_manifest_folders(catalog, "code+pkg", "code.yaml", prefix=prefix))


def resolve_code_pkg_uri(
    backend: str,  # Agent backend name (must be "workflow" for code+pkg:// or code_dir)
    model: str,  # Agent model string (may be a code+pkg:// URI)
    settings: Mapping[str, Any],  # Agent settings mapping (may contain "code_pkg" or "workflow")
    *,
    has_code_dir: bool = False,  # True when a dev --code-dir override was supplied
) -> str | None:  # Canonical stripped code+pkg:// URI, or None when not a code+pkg run
    """Extract and validate a ``code+pkg://`` reference, rejecting conflicting backends or model URIs."""
    clean_model = model.strip() if isinstance(model, str) else ""
    code_pkg_uri: str | None = None
    if clean_model.startswith("code+pkg://"):
        code_pkg_uri = clean_model
        if "code_pkg" in settings and str(settings["code_pkg"]).strip() != code_pkg_uri:
            raise RunSettingError(
                f"workflow backend: settings['code_pkg'] ({settings['code_pkg']!r}) "
                f"conflicts with agent.model ({code_pkg_uri!r})"
            )
    elif "code_pkg" in settings and settings["code_pkg"] is not None:
        raw_setting = settings["code_pkg"]
        if not isinstance(raw_setting, str) or not raw_setting.strip():
            raise RunSettingError("settings['code_pkg'] must be a non-empty code+pkg:// URI")
        code_pkg_uri = raw_setting.strip()
        if not code_pkg_uri.startswith("code+pkg://"):
            raise RunSettingError(f"settings['code_pkg'] must start with code+pkg://, got {code_pkg_uri!r}")

    if code_pkg_uri is not None or has_code_dir:
        if not backend_supports(backend, "supports_code_pkg"):
            raise RunSettingError(f"code+pkg:// and --code-dir require a code-package-capable backend, not {backend!r}")
        if clean_model.startswith("model://"):
            raise RunSettingError("code+pkg:// and --code-dir cannot be combined with a cataloged model:// URI")
        if "workflow" in settings:
            raise RunSettingError("workflow backend: settings['workflow'] cannot override a code+pkg:// URI")
    return code_pkg_uri


def resolve_local_sandbox(
    manifest: CodeManifest,  # Validated CodeManifest for the code package
    settings: Mapping[str, Any],  # Agent settings mapping (optional 'sandbox' override)
    *,
    mode: str,  # Effective evidence mode ("lenient" or "strict")
) -> str | None:  # Validated local sandbox driver name, or None when manifest has no local_uv
    """Resolve and validate the effective local sandbox driver for a ``code+pkg://`` package."""
    if manifest.local_uv is None:
        return None
    raw_sb = settings.get("sandbox")
    if raw_sb is None or (isinstance(raw_sb, str) and not raw_sb.strip()):
        return manifest.local_uv.sandbox
    if not isinstance(raw_sb, str):
        raise RunSettingError(f"settings['sandbox'] must be a string, got {type(raw_sb).__name__}")
    clean_sb = raw_sb.strip().lower()
    if clean_sb not in LOCAL_SANDBOX_MODES:
        raise RunSettingError(f"unsupported sandbox {raw_sb!r}; expected one of {LOCAL_SANDBOX_MODES}")
    if mode == "strict" and clean_sb != manifest.local_uv.sandbox:
        raise RunSettingError(
            f"strict mode forbids overriding code.yaml sandbox {manifest.local_uv.sandbox!r} to {clean_sb!r}"
        )
    return clean_sb


def hash_code_tree(
    code_dir: str | Path,  # Local directory containing package source files
) -> str:  # Deterministic 64-char hex SHA-256 over relative POSIX paths and file contents
    """Compute a deterministic SHA-256 digest of a local code tree, rejecting symlinks."""
    root = Path(code_dir).expanduser().resolve()
    if not root.is_dir():
        raise ProvrunError(f"code directory does not exist: {root}")
    hasher = hashlib.sha256()
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        cur_dir = Path(dirpath)
        dirnames[:] = sorted(d for d in dirnames if d not in _SKIP_TREE_DIRS)
        for dname in dirnames:
            if (cur_dir / dname).is_symlink():
                raise ProvrunError(f"code directory contains disallowed symlink: {cur_dir / dname}")
        for fname in sorted(filenames):
            if fname.endswith(".pyc"):
                continue
            fpath = cur_dir / fname
            if fpath.is_symlink():
                raise ProvrunError(f"code directory contains disallowed symlink: {fpath}")
            rel = fpath.relative_to(root).as_posix()
            data = fpath.read_bytes()
            hasher.update(rel.encode("utf-8"))
            hasher.update(b"\x00")
            hasher.update(str(len(data)).encode("ascii"))
            hasher.update(b"\x00")
            hasher.update(data)
            hasher.update(b"\n")
    return hasher.hexdigest()
