"""Host-side container image authorization, ephemeral ``DOCKER_CONFIG`` auth, mirror pull, and admission hooks.

``ImageResolver`` bridges cataloged ``image://`` manifests (``provcat.images``),
tenant-scoped ``registries:`` configuration, ``SecretsManager`` credential leases,
and Docker / ``cosign`` verification before any container worker starts with
``docker run --pull=never``.
"""

from __future__ import annotations

import base64
import contextlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from provcat import (
    DOCKER_HUB_ALIASES,
    AccessDenied,
    Catalog,
    ConfigError,
    ImageManifest,
    ImageNotFoundError,
    ImageSource,
    ProvcatError,
    canonicalize_external_image_uri,
    normalize_registry_host,
    parse_image_manifest,
    read_image,
    validate_image_uri,
    write_image,
)
from provevi import ProfilePolicy, ProveviError

from .errors import ProvrunError, RunSettingError
from .secrets import SecretError, SecretLease, SecretsManager

if TYPE_CHECKING:
    from .access import Grant

__all__ = [
    "ATTESTATION_VERIFIERS",
    "AttestationRequest",
    "DOCKER_HUB_AUTH_KEYS",
    "ImageResolver",
    "ResolvedImageContext",
    "ephemeral_docker_config",
    "extract_credentials_from_lease",
    "extract_slsa_commit_matches",
    "get_attestation_verifier",
    "image_attestation_gate",
    "image_registry_gate",
    "map_ref_to_mirror",
    "register_attestation_verifier",
    "resolve_registry_host",
    "verify_attestation",
]

DOCKER_HUB_AUTH_KEYS: tuple[str, ...] = ("https://index.docker.io/v1/", "index.docker.io")
_DOCKER_HUB_ALIASES: frozenset[str] = DOCKER_HUB_ALIASES | {"docker.io"}
_SHA256_RE = re.compile(r"sha256:[0-9a-f]{64}")
_ALLOWED_PASSTHROUGH_ENV: tuple[str, ...] = (
    "PATH",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
    "DOCKER_HOST",
    "DOCKER_TLS_VERIFY",
    "DOCKER_CERT_PATH",
)


def resolve_registry_host(
    ref: str,  # OCI image reference (for example python:3.13-slim or ghcr.io/org/app:v1)
) -> str:  # Normalized registry hostname (defaulting to docker.io)
    """Return the normalized OCI registry hostname for an image reference (defaulting to ``docker.io``)."""
    clean = ref.strip().split("@", 1)[0]
    if "/" not in clean:
        return "docker.io"
    first = clean.split("/", 1)[0].lower()
    if "." in first or ":" in first or first == "localhost":
        return normalize_registry_host(first)
    return "docker.io"


def _effective_registry_host(source: ImageSource) -> str:
    """Return the verified registry host of ``source``, refusing mismatches between ``source.registry`` and ``ref``."""
    ref_host = resolve_registry_host(source.ref)
    if source.registry:
        norm_reg = normalize_registry_host(source.registry)
        if norm_reg != ref_host:
            raise RunSettingError(
                f"image source.registry ({source.registry!r}) does not match source.ref host ({ref_host!r})"
            )
    return ref_host


def _safe_registry_config(
    catalog: Catalog | None,
    reg_host: str,
    *,
    tenant: str | None = None,
) -> dict[str, Any]:
    """Read tenant-scoped ``registries:`` config, translating ``ProvcatError`` to ``RunSettingError``."""
    if catalog is None:
        return {}
    try:
        return dict(catalog.registry_config(reg_host, tenant=tenant) or {})
    except ProvcatError as exc:
        raise RunSettingError(str(exc)) from exc


def _check_registry_and_mirrors_http_policy(
    catalog: Catalog | None,
    reg_host: str,
    mapped_mirrors: Sequence[str],
    *,
    tenant: str | None = None,
    env: str = "dev",
    mode: str = "lenient",
) -> None:
    """Reject ``insecure_http: true`` on ``reg_host`` or any mapped mirror host outside ``dev``/``lenient``."""
    clean_mode = mode.strip().lower() if isinstance(mode, str) else ""
    if clean_mode not in ("lenient", "strict"):
        raise RunSettingError(f"invalid evidence mode {mode!r}; expected 'lenient' or 'strict'")
    if catalog is None or (clean_mode != "strict" and env == "dev"):
        return
    checked: set[str] = set()
    for host in (reg_host, *(resolve_registry_host(m) for m in mapped_mirrors)):
        if host in checked:
            continue
        checked.add(host)
        cfg = _safe_registry_config(catalog, host, tenant=tenant)
        if cfg.get("insecure_http") is True:
            raise RunSettingError(f"registries.{host}.insecure_http=true is forbidden outside dev/lenient mode")


def _check_raw_oci_http_policy(
    catalog: Catalog | None,
    raw_ref: str,
    *,
    tenant: str | None = None,
    env: str = "dev",
    mode: str = "lenient",
) -> None:
    """Reject ``insecure_http: true`` on a raw OCI ref's host or configured mirrors outside ``dev``/``lenient``."""
    clean_mode = mode.strip().lower() if isinstance(mode, str) else ""
    if clean_mode not in ("lenient", "strict"):
        raise RunSettingError(f"invalid evidence mode {mode!r}; expected 'lenient' or 'strict'")
    if catalog is None or (clean_mode != "strict" and env == "dev"):
        return
    reg_host = resolve_registry_host(raw_ref)
    reg_cfg = _safe_registry_config(catalog, reg_host, tenant=tenant)
    mapped = [
        map_ref_to_mirror(raw_ref, str(m).strip())
        for m in (reg_cfg.get("mirrors") or ())
        if isinstance(m, str) and m.strip()
    ]
    _check_registry_and_mirrors_http_policy(catalog, reg_host, mapped, tenant=tenant, env=env, mode=clean_mode)


def _verify_resolved_image_matches_runtime(
    resolved_image: ResolvedImageContext,
    eff_ct: Any = None,
    *,
    image_ref_or_uri: str | None = None,
    image_manifest: ImageManifest | None = None,
    catalog: Catalog | None = None,
    org: str | None = None,
    env: str = "dev",
    mode: str = "lenient",
    expected_user: str | None = None,
    expected_attestation: str | None = None,
    strict_match_user: bool = False,
) -> tuple[str | None, str | None, str, tuple[str, ...]]:
    """Verify every security-relevant field of ``resolved_image`` against manifest/runtime (fail closed).

    Returns ``(policy_image_uri, origin, source_kind, mapped_mirrors)`` ready for ``ProfilePolicy.check_image()``.
    """
    from .code_pkg import ATTESTATION_MODES, ATTESTATION_STRENGTH, _validate_oci_image_ref
    from .docker_orchestrator import _validate_container_user, extract_image_digest

    if resolved_image.image_source_kind not in ("registry", "local_daemon"):
        raise RunSettingError(f"invalid resolved_image source_kind {resolved_image.image_source_kind!r}")
    if mode == "strict" and resolved_image.image_source_kind != "registry":
        raise RunSettingError(
            f"strict mode requires image_source_kind='registry', got {resolved_image.image_source_kind!r}"
        )
    if not _SHA256_RE.fullmatch(resolved_image.image_id or ""):
        raise RunSettingError(f"resolved_image must carry a valid sha256 image_id; got {resolved_image.image_id!r}")
    if resolved_image.image_digest and not _SHA256_RE.fullmatch(resolved_image.image_digest):
        raise RunSettingError(
            f"resolved_image image_digest must be sha256:<64-hex>; got {resolved_image.image_digest!r}"
        )
    if mode == "strict" and not resolved_image.image_digest:
        raise RunSettingError("strict mode requires a SHA-256 digest on resolved_image")

    eff_user = _validate_container_user(resolved_image.user, mode=mode)
    img_m = eff_ct.image_manifest if eff_ct is not None else image_manifest
    target_ref = (
        eff_ct.image
        if eff_ct is not None
        else (_validate_oci_image_ref(image_ref_or_uri, field_name="container_image") if image_ref_or_uri else "")
    )
    exp_user = eff_ct.user if eff_ct is not None else (expected_user or (img_m.user if img_m is not None else None))
    if exp_user is not None:
        if (eff_ct is not None or strict_match_user or mode == "strict") and eff_user != exp_user:
            raise RunSettingError(
                f"resolved_image user ({eff_user!r}) conflicts with container runtime user ({exp_user!r})"
            )

    exp_att = (
        eff_ct.attestation
        if eff_ct is not None
        else (expected_attestation or (img_m.attestation.kind if img_m is not None else None))
    )
    att = resolved_image.attestation_kind
    if eff_ct is not None and att != eff_ct.attestation:
        raise RunSettingError(
            f"resolved_image attestation ({att!r}) conflicts with "
            f"container runtime attestation ({eff_ct.attestation!r})"
        )
    if eff_ct is None and exp_att is not None and mode == "strict":
        if ATTESTATION_STRENGTH.get(att, -1) < ATTESTATION_STRENGTH.get(exp_att, 0):
            raise RunSettingError(f"strict mode forbids weakening attestation {exp_att!r} to {att!r} in resolved_image")
    if mode == "strict":
        if att not in ATTESTATION_MODES:
            raise RunSettingError(
                f"strict mode forbids container attestation kind {att!r}; allowed: {ATTESTATION_MODES}"
            )
        if att in ("cosign", "slsa") and not resolved_image.attestation_verified:
            raise RunSettingError(f"strict mode requires host-verified {att} attestation on resolved_image")

    mapped_mirrors: tuple[str, ...] = ()
    if target_ref.startswith("image://"):
        parsed_u = validate_image_uri(target_ref)
        if resolved_image.image_uri != parsed_u.folder_uri:
            raise RunSettingError(
                f"resolved_image URI ({resolved_image.image_uri!r}) conflicts with "
                f"container image URI ({parsed_u.folder_uri!r})"
            )
        if parsed_u.selector is not None and parsed_u.selector.kind == "sha256":
            expected_digest = f"sha256:{parsed_u.selector.value}"
            if resolved_image.image_digest != expected_digest:
                raise RunSettingError(
                    f"resolved_image digest ({resolved_image.image_digest!r}) conflicts with "
                    f"container image selector ({parsed_u.uri!r})"
                )
        if resolved_image.image_pinned_uri:
            parsed_pin = validate_image_uri(resolved_image.image_pinned_uri)
            if parsed_pin.folder_uri != parsed_u.folder_uri:
                raise RunSettingError(
                    f"resolved_image pinned URI ({resolved_image.image_pinned_uri!r}) conflicts with "
                    f"container image URI ({parsed_u.folder_uri!r})"
                )
            if (
                parsed_u.selector is not None
                and parsed_u.selector.kind == "commit"
                and parsed_pin.selector != parsed_u.selector
            ):
                raise RunSettingError(
                    f"resolved_image pinned URI ({resolved_image.image_pinned_uri!r}) selector conflicts with "
                    f"container image ({parsed_u.uri!r})"
                )
        elif parsed_u.selector is not None and parsed_u.selector.kind == "commit":
            raise RunSettingError(
                f"resolved_image pinned URI is missing for commit-pinned container image ({parsed_u.uri!r})"
            )
        if img_m is not None:
            if resolved_image.image_pinned_uri != img_m.pinned_uri:
                raise RunSettingError(
                    f"resolved_image pinned URI ({resolved_image.image_pinned_uri!r}) conflicts with "
                    f"container image pinned URI ({img_m.pinned_uri!r})"
                )
            if img_m.sha256 and resolved_image.image_yaml_sha256 != img_m.sha256:
                raise RunSettingError(
                    f"resolved_image image_yaml_sha256 ({resolved_image.image_yaml_sha256!r}) conflicts with "
                    f"catalog manifest ({img_m.sha256!r})"
                )
            if resolved_image.image_source_kind != img_m.source.kind:
                raise RunSettingError(
                    f"resolved_image source_kind ({resolved_image.image_source_kind!r}) conflicts with "
                    f"catalog manifest ({img_m.source.kind!r})"
                )
            exp_dig = img_m.digest or ""
            if resolved_image.image_digest != exp_dig:
                raise RunSettingError(
                    f"resolved_image digest ({resolved_image.image_digest!r}) conflicts with "
                    f"container image digest ({exp_dig!r})"
                )
            if img_m.source.kind == "local_daemon":
                if img_m.image_id and resolved_image.image_id != img_m.image_id:
                    raise RunSettingError(
                        f"resolved_image image_id ({resolved_image.image_id!r}) conflicts with "
                        f"catalog manifest ({img_m.image_id!r})"
                    )
                allowed_local = {resolved_image.image_id, img_m.source.ref}
                if img_m.image_id:
                    allowed_local.add(img_m.image_id)
                if resolved_image.image_resolved_ref not in allowed_local:
                    raise RunSettingError(
                        f"resolved_image ref ({resolved_image.image_resolved_ref!r}) conflicts with "
                        f"local_daemon manifest ({img_m.source.ref!r})"
                    )
            else:
                reg_host = _effective_registry_host(img_m.source)
                allowed_repos = _repo_aliases(img_m.source.ref)
                raw_mirrors: list[str] = list(img_m.source.mirrors)
                tenant = org or parsed_u.org
                if catalog is not None:
                    reg_cfg = _safe_registry_config(catalog, reg_host, tenant=tenant)
                    for cfg_m in reg_cfg.get("mirrors") or ():
                        if isinstance(cfg_m, str) and cfg_m.strip():
                            raw_mirrors.append(cfg_m.strip())
                m_list: list[str] = []
                for m_entry in raw_mirrors:
                    mapped_m = map_ref_to_mirror(img_m.source.ref, m_entry, digest=exp_dig or None)
                    if mapped_m not in m_list:
                        m_list.append(mapped_m)
                    allowed_repos |= _repo_aliases(mapped_m)
                mapped_mirrors = tuple(m_list)
                _check_registry_and_mirrors_http_policy(
                    catalog, reg_host, mapped_mirrors, tenant=tenant, env=env, mode=mode
                )
                res_ref = resolved_image.image_resolved_ref.strip()
                if exp_dig:
                    if not res_ref.endswith(f"@{exp_dig}"):
                        raise RunSettingError(f"resolved_image ref ({res_ref!r}) must be pinned to @{exp_dig}")
                elif "@" in res_ref:
                    raise RunSettingError(
                        f"resolved_image ref ({res_ref!r}) carries unexpected digest for unpinned manifest"
                    )
                if _strip_tag_and_digest(res_ref) not in allowed_repos:
                    raise RunSettingError(
                        f"resolved_image ref ({res_ref!r}) does not match catalog image source or configured mirrors"
                    )
        else:
            res_ref = resolved_image.image_resolved_ref.strip()
            if not res_ref:
                raise RunSettingError("resolved_image ref must be non-empty")
            if resolved_image.image_source_kind == "registry":
                _validate_oci_image_ref(res_ref, field_name="resolved_image")
                if resolved_image.image_digest and not res_ref.endswith(f"@{resolved_image.image_digest}"):
                    raise RunSettingError(
                        f"resolved_image ref ({res_ref!r}) must be pinned to @{resolved_image.image_digest}"
                    )
                if not resolved_image.image_digest and "@" in res_ref:
                    raise RunSettingError(f"resolved_image ref ({res_ref!r}) carries unexpected digest")
        return (
            resolved_image.image_pinned_uri or parsed_u.uri,
            parsed_u.origin,
            resolved_image.image_source_kind,
            mapped_mirrors,
        )

    # Legacy raw OCI ref path
    if resolved_image.image_uri or resolved_image.image_pinned_uri:
        raise RunSettingError(
            f"uncataloged container run cannot claim cataloged image URI {resolved_image.image_uri!r}"
        )
    if resolved_image.image_source_kind != "registry":
        raise RunSettingError(
            f"uncataloged container run requires image_source_kind='registry', got {resolved_image.image_source_kind!r}"
        )
    exp_raw_ref = eff_ct.resolved_ref if eff_ct is not None else target_ref
    exp_dig = eff_ct.digest if eff_ct is not None else (extract_image_digest(exp_raw_ref) or "")
    if mode == "strict" and not exp_dig:
        raise RunSettingError(
            f"strict mode requires a SHA-256 digest-pinned container image (@sha256:...); got {exp_raw_ref!r}"
        )
    if resolved_image.image_digest != exp_dig:
        raise RunSettingError(
            f"resolved_image digest ({resolved_image.image_digest!r}) conflicts with "
            f"container image digest ({exp_dig!r})"
        )
    res_ref = resolved_image.image_resolved_ref.strip()
    if not res_ref:
        raise RunSettingError("resolved_image ref must be non-empty")
    if exp_dig:
        if not res_ref.endswith(f"@{exp_dig}"):
            raise RunSettingError(f"resolved_image ref ({res_ref!r}) must be pinned to @{exp_dig}")
    elif "@" in res_ref:
        raise RunSettingError(f"resolved_image ref ({res_ref!r}) carries unexpected digest for unpinned image")
    if exp_raw_ref and _strip_tag_and_digest(res_ref) not in _repo_aliases(exp_raw_ref):
        raise RunSettingError(f"resolved_image ref ({res_ref!r}) conflicts with container image ({exp_raw_ref!r})")
    _check_raw_oci_http_policy(catalog, res_ref, tenant=org, env=env, mode=mode)
    return None, None, "registry", ()


def _strip_tag_and_digest(ref: str) -> str:
    """Return ``<registry>/<repo>`` with any ``@sha256:...`` digest and final ``:<tag>`` removed."""
    head = ref.strip().split("@", 1)[0]
    if "/" not in head:
        return head.split(":", 1)[0]
    prefix, last = head.rsplit("/", 1)
    if ":" in last:
        last = last.rsplit(":", 1)[0]
    return f"{prefix}/{last}"


def _canonical_repo_path(ref: str) -> tuple[str, str]:
    """Return ``(normalized_registry_host, repo_path_without_tag_or_digest)`` for an OCI reference."""
    no_tag = _strip_tag_and_digest(ref)
    if "/" not in no_tag:
        return "docker.io", f"library/{no_tag}"
    first, rest = no_tag.split("/", 1)
    first_low = first.lower()
    if "." in first or ":" in first or first_low == "localhost":
        reg = "docker.io" if first_low in _DOCKER_HUB_ALIASES else first_low
        if reg == "docker.io" and "/" not in rest:
            return reg, f"library/{rest}"
        return reg, rest
    return "docker.io", no_tag


def map_ref_to_mirror(
    canonical_ref: str,  # Canonical OCI ref (for example docker.io/library/python:3.13-slim)
    mirror_entry: str,  # Mirror host/prefix (mirror.gcr.io) or full mirror ref (mirror.gcr.io/library/python:3.13-slim)
    *,
    digest: str | None = None,  # Optional pinned sha256:<64-hex> digest to append
) -> str:  # Mirror pull reference pinned by @sha256:... when digest is given
    """Map ``canonical_ref`` onto ``mirror_entry``, pinning by ``@sha256:...`` when ``digest`` is provided."""
    clean_mirror = mirror_entry.strip().rstrip("/")
    if not clean_mirror:
        raise RunSettingError("mirror entry must be a non-empty string")
    # If mirror_entry already ends with the repo/tag (from image.yaml source.mirrors), strip its tag and pin digest.
    _, repo_path = _canonical_repo_path(canonical_ref)
    mirror_no_tag = _strip_tag_and_digest(clean_mirror)
    if mirror_no_tag.endswith(f"/{repo_path}") or (
        repo_path.startswith("library/") and mirror_no_tag.endswith(f"/{repo_path[len('library/') :]}")
    ):
        target_base = mirror_no_tag
    else:
        target_base = f"{clean_mirror}/{repo_path}"
    if digest:
        return f"{target_base}@{digest}"
    return clean_mirror if target_base == mirror_no_tag else target_base


def extract_credentials_from_lease(
    lease: SecretLease,  # Host SecretLease resolved via SecretsManager
    *,
    default_username: str | None = None,  # Optional username from registries: config
    registry_host: str = "docker.io",  # Target registry hostname for sensible username defaults
) -> tuple[str, str]:  # (username, password_or_token) pair; never logged or serialized to evidence
    """Extract ``(username, password)`` from a ``SecretLease`` supporting JSON, ``user:pass``, or raw token values."""
    vals = list(lease.env_vars.values())
    if not vals:
        if lease.mount_paths:
            host_path = lease.mount_paths[0][0]
            try:
                raw_text = Path(host_path).read_text(encoding="utf-8").strip()
            except OSError as exc:
                raise SecretError(f"cannot read auth-file lease {lease.lease_id}: {exc}") from exc
            vals = [raw_text]
        else:
            raise SecretError(f"registry credential lease {lease.lease_id} carries no secret value")

    raw = vals[0].strip()
    if raw.startswith("{"):
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = None
        if isinstance(parsed, Mapping):
            u = parsed.get("username") or parsed.get("user") or default_username
            p = parsed.get("password") or parsed.get("token")
            if isinstance(u, str) and u.strip() and isinstance(p, str) and p.strip():
                return u.strip(), p.strip()
            raise SecretError(
                f"JSON registry secret in lease {lease.lease_id} must contain username and password/token"
            )

    if default_username and default_username.strip():
        return default_username.strip(), raw
    if ":" in raw:
        u_part, p_part = raw.split(":", 1)
        if u_part.strip() and p_part.strip():
            return u_part.strip(), p_part.strip()
    norm_host = registry_host.strip().lower()
    if norm_host == "ghcr.io":
        return "x-access-token", raw
    raise SecretError(
        f"registry credential lease {lease.lease_id} for {norm_host!r} needs a username in registries: config "
        "or a JSON/user:token secret value"
    )


def _sanitized_host_env(
    docker_config_dir: Path | None,
    *,
    ambient_credentials_allowed: bool,
    base_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build a minimal host subprocess env with explicit ``DOCKER_CONFIG`` isolation."""
    src = os.environ if base_env is None else base_env
    if ambient_credentials_allowed and docker_config_dir is None:
        return dict(src)
    env: dict[str, str] = {k: src[k] for k in _ALLOWED_PASSTHROUGH_ENV if k in src}
    if "PATH" not in env:
        env["PATH"] = os.defpath
    if docker_config_dir is not None:
        env["DOCKER_CONFIG"] = str(docker_config_dir)
        env["HOME"] = str(docker_config_dir)
    return env


@contextlib.contextmanager
def _isolated_docker_inspect_env(*, ambient_credentials_allowed: bool) -> Iterator[dict[str, str] | None]:
    """Yield an isolated host env with an empty ``DOCKER_CONFIG`` when ambient credentials are disallowed."""
    if ambient_credentials_allowed:
        yield None
        return
    with ephemeral_docker_config() as cfg_dir:
        yield _sanitized_host_env(cfg_dir, ambient_credentials_allowed=False)


def _write_docker_config_atomic(config_dir: Path, payload: Mapping[str, Any]) -> Path:
    """Atomically write ``config.json`` with mode ``0o600`` inside a ``0o700`` host directory."""
    if config_dir.is_symlink():
        raise ProvrunError(f"refusing to write DOCKER_CONFIG into symlink: {config_dir}")
    target = config_dir / "config.json"
    if target.is_symlink():
        raise ProvrunError(f"refusing to overwrite symlinked DOCKER_CONFIG file: {target}")
    data = json.dumps(payload, indent=2).encode("utf-8")
    fd, tmp_name = tempfile.mkstemp(prefix=".config-", suffix=".tmp", dir=str(config_dir))
    tmp_path = Path(tmp_name)
    try:
        os.fchmod(fd, 0o600)
        os.write(fd, data)
    finally:
        os.close(fd)
    os.replace(tmp_path, target)
    os.chmod(target, 0o600)
    return target


@contextlib.contextmanager
def ephemeral_docker_config(
    *,
    registry_host: str | None = None,  # Single target registry host (for example docker.io, ghcr.io, localhost:5000)
    credentials: tuple[str, str] | None = None,  # Optional (username, password) pair for registry_host only
    secrets_manager: SecretsManager | None = None,  # Optional SecretsManager tracking lease temp paths
    lease_id: str | None = None,  # Optional SecretLease.lease_id to register for revoke() cleanup
) -> Iterator[Path]:  # Yields path to host-only 0o700 temp dir containing 0o600 config.json
    """Create a per-host ephemeral ``DOCKER_CONFIG`` directory and delete it unconditionally on exit."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="mc-docker-auth-"))
    os.chmod(tmp_dir, 0o700)
    if secrets_manager is not None and lease_id:
        secrets_manager.register_temp_path(lease_id, tmp_dir)
    try:
        auths: dict[str, dict[str, str]] = {}
        if registry_host and credentials is not None:
            user, passwd = credentials
            encoded = base64.b64encode(f"{user}:{passwd}".encode("utf-8")).decode("ascii")
            norm_host = registry_host.strip().lower()
            if norm_host in _DOCKER_HUB_ALIASES:
                for key in DOCKER_HUB_AUTH_KEYS:
                    auths[key] = {"auth": encoded}
            else:
                auths[norm_host] = {"auth": encoded}
        _write_docker_config_atomic(tmp_dir, {"auths": auths})
        yield tmp_dir
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


@dataclass(frozen=True)
class ResolvedImageContext:
    """Host-verified container image metadata passed into ``RunSpec``, ``ExecutionPlan``, and isolated workers."""

    image_resolved_ref: str  # Verified pulled RepoDigest or local image ref passed to docker run --pull=never
    image_id: str  # Verified local Docker daemon image ID (sha256:<64-hex>)
    image_uri: str = ""  # Selectorless logical image:// folder URI (empty for legacy raw refs)
    image_pinned_uri: str = ""  # Pinned image://...?at=commit:<sha> URI (empty for legacy raw refs)
    image_yaml_sha256: str = ""  # SHA-256 hex digest of committed image.yaml bytes
    image_source_kind: str = "registry"  # "registry" or "local_daemon"
    image_digest: str = ""  # Verified OCI manifest digest sha256:<64-hex>
    user: str = "1000:1000"  # Effective non-root numeric uid:gid
    attestation_kind: str = "mounted_source"  # Effective attestation kind
    attestation_verified: bool = False  # True when attestation passed host verification
    admission_checks: tuple[dict[str, str], ...] = ()  # Admission hook checks from image.yaml
    registry_lease_id: str | None = None  # Redacted SecretLease.lease_id (never a raw token)

    def to_dict(self) -> dict[str, Any]:  # JSON-serializable dict for worker_doc / spec.json / cell_payload
        """Serialize this ResolvedImageContext to a JSON-safe mapping."""
        return {
            "image_resolved_ref": self.image_resolved_ref,
            "image_id": self.image_id,
            "image_uri": self.image_uri,
            "image_pinned_uri": self.image_pinned_uri,
            "image_yaml_sha256": self.image_yaml_sha256,
            "image_source_kind": self.image_source_kind,
            "image_digest": self.image_digest,
            "user": self.user,
            "attestation_kind": self.attestation_kind,
            "attestation_verified": self.attestation_verified,
            "admission_checks": [dict(c) for c in self.admission_checks],
            "registry_lease_id": self.registry_lease_id,
        }

    @classmethod
    def from_dict(
        cls,
        raw: Mapping[str, Any],  # Mapping serialized by to_dict()
    ) -> ResolvedImageContext:  # Reconstructed ResolvedImageContext
        """Deserialize a ``ResolvedImageContext`` from a plain dictionary."""
        if not isinstance(raw, Mapping):
            raise RunSettingError("resolved image context must be a mapping")
        checks_raw = raw.get("admission_checks") or ()
        checks = tuple({str(k): str(v) for k, v in item.items()} for item in checks_raw if isinstance(item, Mapping))
        raw_uri = str(raw.get("image_uri") or "").strip()
        if raw_uri:
            try:
                raw_uri = validate_image_uri(raw_uri).folder_uri
            except ConfigError as exc:
                raise RunSettingError(f"invalid resolved image_uri {raw_uri!r}: {exc}") from exc
        raw_pinned = str(raw.get("image_pinned_uri") or "").strip()
        if raw_pinned:
            try:
                vp = validate_image_uri(raw_pinned)
            except ConfigError as exc:
                raise RunSettingError(f"invalid resolved image_pinned_uri {raw_pinned!r}: {exc}") from exc
            raw_pinned = f"{vp.folder_uri}?at={vp.selector}" if vp.selector is not None else vp.folder_uri
        raw_att_v = raw.get("attestation_verified", False)
        att_v = raw_att_v if isinstance(raw_att_v, bool) else str(raw_att_v).strip().lower() == "true"
        return cls(
            image_resolved_ref=str(raw.get("image_resolved_ref") or ""),
            image_id=str(raw.get("image_id") or ""),
            image_uri=raw_uri,
            image_pinned_uri=raw_pinned,
            image_yaml_sha256=str(raw.get("image_yaml_sha256") or ""),
            image_source_kind=str(raw.get("image_source_kind") or "registry"),
            image_digest=str(raw.get("image_digest") or ""),
            user=str(raw.get("user") or "1000:1000"),
            attestation_kind=str(raw.get("attestation_kind") or "mounted_source"),
            attestation_verified=att_v,
            admission_checks=checks,
            registry_lease_id=str(raw["registry_lease_id"]) if raw.get("registry_lease_id") else None,
        )

    def run_created_fields(self) -> dict[str, Any]:  # Static catalog provenance fields for run_created event
        """Return static catalog provenance fields recorded on ``run_created``."""
        out: dict[str, Any] = {}
        if self.image_pinned_uri or self.image_uri:
            out["image_uri"] = self.image_pinned_uri or self.image_uri
        if self.image_yaml_sha256:
            out["image_yaml_sha256"] = self.image_yaml_sha256
        if self.image_source_kind:
            out["image_source_kind"] = self.image_source_kind
        if self.image_digest:
            out["image_digest"] = self.image_digest
        if self.admission_checks:
            out["admission_checks"] = [dict(c) for c in self.admission_checks]
        return out

    def sandbox_started_fields(self) -> dict[str, Any]:  # Runtime pull/verify fields for sandbox_started event
        """Return runtime pull, inspect, and verification fields recorded on ``sandbox_started``."""
        out: dict[str, Any] = {
            "image_resolved_ref": self.image_resolved_ref,
            "image_id": self.image_id,
            "attestation_verified": self.attestation_verified,
            "attestation_kind": self.attestation_kind,
        }
        if self.image_digest:
            out["image_digest"] = self.image_digest
        if self.registry_lease_id:
            out["registry_lease_id"] = self.registry_lease_id
        return out


def _docker_inspect_json(docker_bin: str, ref: str, *, env: Mapping[str, str] | None = None) -> dict[str, Any] | None:
    """Run ``docker image inspect`` and return the first image record dict, or None when absent."""
    proc = subprocess.run(
        [docker_bin, "image", "inspect", ref],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
        env=dict(env) if env is not None else None,
    )
    if proc.returncode != 0:
        return None
    try:
        parsed = json.loads(proc.stdout or "[]")
    except ValueError:
        return None
    if isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
        return parsed[0]
    return None


def _repo_aliases(ref: str) -> set[str]:
    """Return allowed Docker daemon repository strings (canonical + Docker Hub short forms) for ``ref``."""
    reg, repo = _canonical_repo_path(ref)
    out = {f"{reg}/{repo}"}
    if reg == "docker.io":
        out.add(repo)
        if repo.startswith("library/"):
            out.add(repo[len("library/") :])
    return out


def _normalize_repo_digest(rd: str, target_ref: str, digest: str) -> str:
    """Normalize Docker Engine short Hub RepoDigests (``python@sha256:...``) back to canonical ``target_ref``."""
    repo_part = rd.split("@", 1)[0].strip()
    if repo_part in _repo_aliases(target_ref):
        base = _strip_tag_and_digest(target_ref)
        reg, repo = _canonical_repo_path(target_ref)
        if reg == "docker.io" and not base.startswith("docker.io/"):
            return f"docker.io/{repo}@{digest}"
        return f"{base}@{digest}"
    return rd


def _find_local_image_by_digest(
    docker_bin: str,
    digest: str,
    candidate_refs: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
) -> tuple[str, str] | None:
    """Find a local daemon image matching ``digest`` strictly among ``candidate_refs`` repositories."""
    allowed_map: dict[str, str] = {}
    for ref in candidate_refs:
        for alias in _repo_aliases(ref):
            allowed_map.setdefault(alias, ref)

    for ref in candidate_refs:
        info = _docker_inspect_json(docker_bin, ref, env=env)
        if info is None:
            continue
        img_id = str(info.get("Id") or "").strip()
        repo_digests = [str(d).strip() for d in (info.get("RepoDigests") or []) if isinstance(d, str)]
        for rd in repo_digests:
            if rd.endswith(f"@{digest}") and rd.split("@", 1)[0].strip() in allowed_map:
                return _normalize_repo_digest(rd, allowed_map[rd.split("@", 1)[0].strip()], digest), img_id
        if img_id == digest:
            return ref, img_id

    proc = subprocess.run(
        [docker_bin, "images", "--digests", "--no-trunc", "--format", "{{.Repository}}@{{.Digest}}\t{{.ID}}"],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
        env=dict(env) if env is not None else None,
    )
    if proc.returncode == 0:
        for line in (proc.stdout or "").splitlines():
            if "\t" not in line:
                continue
            rd, img_id = line.split("\t", 1)
            rd = rd.strip()
            img_id = img_id.strip()
            repo_part = rd.split("@", 1)[0].strip()
            if rd.endswith(f"@{digest}") and not rd.startswith("<none>") and repo_part in allowed_map:
                return _normalize_repo_digest(rd, allowed_map[repo_part], digest), img_id
    return None


def _resolve_remote_digest_via_docker(
    docker_bin: str,
    ref: str,
    *,
    env: Mapping[str, str],
) -> str:
    """Resolve the current OCI manifest ``sha256:<64-hex>`` digest of ``ref`` via ``docker manifest inspect``."""
    proc = subprocess.run(
        [docker_bin, "manifest", "inspect", "--verbose", ref],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
        env=dict(env),
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
        raise ProvrunError(f"cannot resolve remote digest for {ref!r}: {detail}")
    text = proc.stdout or ""
    try:
        parsed = json.loads(text)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict):
        desc = parsed.get("Descriptor")
        if isinstance(desc, dict) and isinstance(desc.get("digest"), str):
            m = _SHA256_RE.fullmatch(desc["digest"].strip())
            if m:
                return m.group(0)
    elif isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
        desc = parsed[0].get("Descriptor")
        if isinstance(desc, dict) and isinstance(desc.get("digest"), str):
            m = _SHA256_RE.fullmatch(desc["digest"].strip())
            if m:
                return m.group(0)
    raise ProvrunError(f"docker manifest inspect returned no structured sha256 digest for {ref!r}")


def _resolve_registry_username(
    reg_cfg: Mapping[str, Any],
    secrets_manager: SecretsManager | None,
) -> str | None:
    """Resolve explicit ``username`` or host ``username_ref`` from a registry config entry."""
    raw_user = reg_cfg.get("username")
    if isinstance(raw_user, str) and raw_user.strip():
        return raw_user.strip()
    user_ref = reg_cfg.get("username_ref")
    if isinstance(user_ref, str) and user_ref.strip():
        if secrets_manager is None:
            raise RunSettingError(f"SecretsManager required to resolve registries username_ref {user_ref!r}")
        user_lease = secrets_manager.resolve(user_ref.strip())
        try:
            vals = [v.strip() for v in user_lease.env_vars.values() if isinstance(v, str) and v.strip()]
            if not vals:
                raise RunSettingError(f"registries username_ref {user_ref!r} resolved to an empty value")
            return vals[0]
        finally:
            secrets_manager.revoke(user_lease)
    return None


def _require_valid_image_id(image_id: str, label: str) -> str:
    """Validate that a Docker daemon image ID is a non-empty ``sha256:<64-hex>`` digest."""
    clean = image_id.strip()
    if not _SHA256_RE.fullmatch(clean):
        raise ProvrunError(f"Docker image {label!r} returned invalid image_id {image_id!r}")
    return clean


def _canonical_hub_source_ref(raw_ref: str) -> str:
    """Normalize Docker Hub short and legacy alias refs for committed ``source.ref`` metadata."""
    head = raw_ref.strip().split("@", 1)[0]
    if "/" not in head:
        return f"docker.io/library/{head}"
    first, rest = head.split("/", 1)
    first_low = first.lower()
    if "." in first or ":" in first or first_low == "localhost":
        if normalize_registry_host(first) == "docker.io":
            return f"docker.io/library/{rest}" if "/" not in rest else f"docker.io/{rest}"
        return head
    return f"docker.io/{head}"


def _validate_safe_cosign_arg(value: str, *, label: str) -> str:
    """Reject leading dashes or control characters on cosign CLI option arguments."""
    clean = value.strip() if isinstance(value, str) else ""
    if not clean or clean.startswith("-") or any(ch in clean for ch in ("\x00", "\r", "\n")):
        raise RunSettingError(f"invalid {label} {value!r}")
    return clean


def extract_slsa_commit_matches(
    stdout: str,  # JSON-lines output from `cosign verify-attestation --type slsaprovenance`
    expected_commit: str,  # Expected source commit hash declared by the manifest
) -> bool:  # True when at least one decoded DSSE payload mentions expected_commit
    """Return True when cosign SLSA attestation output references ``expected_commit``."""
    needle = expected_commit.strip().lower()
    if not needle:
        return False
    for line in stdout.splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            doc = json.loads(text)
        except json.JSONDecodeError:
            continue
        payload_b64 = doc.get("payload") if isinstance(doc, dict) else None
        if isinstance(payload_b64, str):
            try:
                decoded = base64.b64decode(payload_b64).decode("utf-8", errors="replace").lower()
            except ValueError:
                continue
            if needle in decoded:
                return True
        elif needle in json.dumps(doc).lower():
            return True
    return False


@dataclass(frozen=True)
class AttestationRequest:
    """Unified inputs for verifying a container image attestation through ``ATTESTATION_VERIFIERS``."""

    kind: str  # Attestation kind ("mounted_source", "cosign", or "slsa")
    image_ref: str  # Validated digest-pinned OCI image reference
    code_dir: Path | None = None  # Verified local code snapshot directory for mounted_source
    package_name: str = ""  # Optional code package name for error messages
    cosign_bin: str | None = None  # Optional explicit cosign binary path
    cosign_key: str | None = None  # Optional cosign --key path or URI
    certificate_identity: str | None = None  # Optional exact OIDC certificate identity
    certificate_identity_regexp: str | None = None  # Optional OIDC certificate identity regex
    certificate_oidc_issuer: str | None = None  # Optional OIDC certificate issuer URL
    expected_source_commit: str | None = None  # Expected git/catalog commit for SLSA provenance
    env: Mapping[str, str] | None = None  # Optional explicit subprocess environment
    custom_verifier: Callable[[str], bool] | None = None  # Optional custom verification hook
    issuer_label: str = "certificate_oidc_issuer"  # Error label for invalid issuer option values
    subject_label: str = "certificate_identity_regexp"  # Error label for invalid subject regexp values
    failure_noun: str = "verification"  # Noun used in failed cosign subprocess error messages


AttestationVerifier = Callable[[AttestationRequest], None]
ATTESTATION_VERIFIERS: dict[str, AttestationVerifier] = {}


def register_attestation_verifier(
    kind: str,  # Attestation kind name such as "mounted_source", "cosign", or "slsa"
    verifier: AttestationVerifier,  # Callable raising RunSettingError on failed verification
) -> None:  # Nothing
    """Register a container attestation verifier under ``kind`` in ``ATTESTATION_VERIFIERS``."""
    ATTESTATION_VERIFIERS[kind.strip().lower()] = verifier


def get_attestation_verifier(
    kind: str,  # Attestation kind name
) -> AttestationVerifier | None:  # Registered verifier callable, or None if unsupported
    """Look up a registered container attestation verifier by ``kind``."""
    return ATTESTATION_VERIFIERS.get(kind.strip().lower())


def verify_attestation(
    request: AttestationRequest,  # Attestation verification request
) -> None:  # Nothing; raises RunSettingError when verification fails or kind is unknown
    """Dispatch container attestation verification through the registered verifier for ``request.kind``."""
    verifier = get_attestation_verifier(request.kind)
    if verifier is None:
        raise RunSettingError(
            f"strict mode forbids container attestation kind {request.kind!r} for {request.image_ref!r}; "
            f"allowed: {tuple(sorted(ATTESTATION_VERIFIERS))}"
        )
    verifier(request)


def _verify_mounted_source_attestation(req: AttestationRequest) -> None:
    """Verify that a verified local source snapshot directory is mounted for the container."""
    if req.code_dir is None or not Path(req.code_dir).is_dir():
        label = req.package_name or req.image_ref
        raise RunSettingError(
            f"container attestation 'mounted_source' requires a verified source snapshot for {label!r}"
        )


def _verify_cosign_or_slsa_request(req: AttestationRequest) -> None:
    """Verify a ``cosign`` signature or ``slsa`` provenance attestation using host ``cosign``."""
    from .code_pkg import _validate_oci_image_ref

    clean_kind = req.kind.strip().lower()
    if clean_kind not in ("cosign", "slsa"):
        raise RunSettingError(
            f"strict mode forbids container attestation kind {req.kind!r} for {req.image_ref!r}; "
            "expected 'cosign' or 'slsa'"
        )
    safe_ref = _validate_oci_image_ref(req.image_ref, field_name="canonical_digest_ref")
    if req.custom_verifier is not None:
        if not req.custom_verifier(safe_ref):
            raise RunSettingError(f"container {clean_kind} attestation verification failed for {safe_ref!r}")
        return
    cb = req.cosign_bin or shutil.which("cosign")
    if not cb:
        raise RunSettingError(
            f"strict mode requires verified {clean_kind} attestation for {safe_ref!r}, "
            "but cosign is not installed; install cosign or use attestation: mounted_source"
        )
    flags: list[str] = []
    if req.cosign_key:
        flags.extend(["--key", _validate_safe_cosign_arg(req.cosign_key, label="cosign_key")])
    elif req.certificate_identity and req.certificate_oidc_issuer:
        flags.extend(
            [
                "--certificate-identity",
                _validate_safe_cosign_arg(req.certificate_identity, label="certificate_identity"),
                "--certificate-oidc-issuer",
                _validate_safe_cosign_arg(req.certificate_oidc_issuer, label=req.issuer_label),
            ]
        )
    elif req.certificate_identity_regexp and req.certificate_oidc_issuer:
        flags.extend(
            [
                "--certificate-identity-regexp",
                _validate_safe_cosign_arg(req.certificate_identity_regexp, label=req.subject_label),
                "--certificate-oidc-issuer",
                _validate_safe_cosign_arg(req.certificate_oidc_issuer, label=req.issuer_label),
            ]
        )
    else:
        raise RunSettingError(
            f"{clean_kind} verification for {safe_ref!r} requires cosign_key, "
            "certificate_identity/certificate_identity_regexp + certificate_oidc_issuer, "
            "or an explicit attestation_verifier"
        )
    if clean_kind == "cosign":
        cmd = [cb, "verify", *flags, safe_ref]
    else:
        cmd = [cb, "verify-attestation", "--type", "slsaprovenance", *flags, safe_ref]
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
        env=dict(req.env) if req.env is not None else None,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
        raise RunSettingError(f"container {clean_kind} {req.failure_noun} failed for {safe_ref!r}: {detail}")
    if clean_kind == "slsa" and req.expected_source_commit is not None:
        if not extract_slsa_commit_matches(proc.stdout or "", req.expected_source_commit):
            raise RunSettingError(
                f"container slsa provenance for {safe_ref!r} does not match "
                f"source.commit {req.expected_source_commit!r}"
            )


register_attestation_verifier("mounted_source", _verify_mounted_source_attestation)
register_attestation_verifier("cosign", _verify_cosign_or_slsa_request)
register_attestation_verifier("slsa", _verify_cosign_or_slsa_request)


def _verify_cosign_or_slsa(
    *,
    attestation_kind: str,
    canonical_digest_ref: str,
    issuer: str | None,
    subject: str | None,
    expected_source_commit: str | None,
    cosign_bin: str | None,
    cosign_key: str | None,
    env: Mapping[str, str],
    custom_verifier: Callable[[str], bool] | None = None,
) -> None:
    """Run host-side ``cosign verify`` or ``cosign verify-attestation`` under an explicit isolated env."""
    verify_attestation(
        AttestationRequest(
            kind=attestation_kind,
            image_ref=canonical_digest_ref,
            cosign_bin=cosign_bin,
            cosign_key=cosign_key,
            certificate_identity_regexp=subject,
            certificate_oidc_issuer=issuer,
            expected_source_commit=expected_source_commit,
            env=env,
            custom_verifier=custom_verifier,
            issuer_label="attestation.issuer",
            subject_label="attestation.subject",
            failure_noun="verification",
        )
    )


class ImageResolver:
    """Host-side resolver that verifies, pulls (via per-host ``DOCKER_CONFIG``), and pins container images."""

    def __init__(
        self,
        *,
        docker_bin: str | None = None,  # Optional explicit path to the docker CLI binary
        cosign_bin: str | None = None,  # Optional explicit path to the cosign binary
        cosign_key: str | None = None,  # Optional default public key path/URI for cosign verification
        attestation_verifier: Callable[[str], bool] | None = None,  # Optional custom cosign/slsa verifier callback
    ) -> None:
        self.docker_bin = docker_bin
        self.cosign_bin = cosign_bin
        self.cosign_key = cosign_key
        self.attestation_verifier = attestation_verifier

    def _docker(self) -> str:
        """Resolve the Docker CLI executable path or raise ProvrunError."""
        binary = self.docker_bin or shutil.which("docker")
        if not binary:
            raise ProvrunError("docker CLI is not installed on PATH")
        return binary

    def auto_register_external_image(
        self,
        catalog: Catalog,  # Writable provcat Catalog
        raw_ref: str,  # Raw OCI image ref (for example python:3.13-slim)
        *,
        org: str,  # Tenant org segment
        domain: str,  # Domain segment
        env: str,  # Environment segment
        mode: str = "lenient",  # Evidence mode
        policy: ProfilePolicy | None = None,  # Optional ProfilePolicy gating auto-registration
        policies: Sequence[ProfilePolicy] = (),  # Optional stacked ProfilePolicies gating auto-registration
        secrets_manager: SecretsManager | None = None,  # Optional host SecretsManager for remote digest lookup
        kind: str = "base",  # Image kind assigned to minted image.yaml
        user: str = "1000:1000",  # Default non-root user
        ambient_credentials_allowed: bool | None = None,  # Optional explicit ambient cred override when policy is None
    ) -> ImageManifest:  # Newly committed (or existing) ImageManifest
        """Canonicalize ``raw_ref``, check policies, resolve digest, run ``admit`` hooks, and commit ``image.yaml``."""
        clean_mode = mode.strip().lower() if isinstance(mode, str) else ""
        canon_uri = canonicalize_external_image_uri(raw_ref, org=org, domain=domain, env=env, mode=clean_mode)
        parsed_u = validate_image_uri(canon_uri)
        reg_host = parsed_u.registry or "docker.io"
        reg_cfg = _safe_registry_config(catalog, reg_host, tenant=org)
        mirrors = tuple(
            map_ref_to_mirror(raw_ref, str(m))
            for m in (reg_cfg.get("mirrors") or ())
            if isinstance(m, str) and m.strip()
        )
        _check_registry_and_mirrors_http_policy(catalog, reg_host, mirrors, tenant=org, env=env, mode=clean_mode)

        eff_policies: tuple[ProfilePolicy, ...] = tuple(
            dict.fromkeys(([policy] if policy is not None else []) + list(policies))
        )
        for pol in eff_policies:
            pol.check_uri_scheme("image")
            pol.check_image(
                parsed_u.folder_uri,
                raw_ref=raw_ref,
                origin="ext",
                source_kind="registry",
                resolved_ref=raw_ref,
                mirrors=mirrors,
                mode=clean_mode,
                auto_register=True,
            )

        try:
            existing = read_image(catalog, canon_uri, mode=clean_mode)
        except ImageNotFoundError:
            existing = None
        if existing is not None:
            ex_ref: str | None = None
            ex_mirrors: tuple[str, ...] = ()
            if existing.source.kind == "registry":
                ex_host = _effective_registry_host(existing.source)
                ex_ref = (
                    f"{_strip_tag_and_digest(existing.source.ref)}@{existing.digest}"
                    if existing.digest
                    else existing.source.ref
                )
                ex_cfg = _safe_registry_config(catalog, ex_host, tenant=org)
                ex_mirrors = tuple(
                    dict.fromkeys(
                        [
                            *(
                                map_ref_to_mirror(existing.source.ref, m, digest=existing.digest)
                                for m in existing.source.mirrors
                            ),
                            *(
                                map_ref_to_mirror(existing.source.ref, str(m).strip(), digest=existing.digest)
                                for m in (ex_cfg.get("mirrors") or ())
                                if isinstance(m, str) and m.strip()
                            ),
                        ]
                    )
                )
                _check_registry_and_mirrors_http_policy(
                    catalog, ex_host, ex_mirrors, tenant=org, env=env, mode=clean_mode
                )
            for pol in eff_policies:
                pol.check_image(
                    existing.pinned_uri or existing.uri,
                    origin=existing.origin,
                    source_kind=existing.source.kind,
                    resolved_ref=ex_ref,
                    mirrors=ex_mirrors,
                    mode=clean_mode,
                )
            return existing

        if clean_mode == "strict" and (
            not eff_policies or not all(p.effective_image_auto_register(mode="strict") for p in eff_policies)
        ):
            raise RunSettingError("on-the-fly image auto-registration is forbidden in strict mode")

        digest: str | None = (
            f"sha256:{parsed_u.selector.value}"
            if parsed_u.selector is not None and parsed_u.selector.kind == "sha256"
            else None
        )
        if digest is None:
            docker_bin = self._docker()
            ambient_ok = (
                ambient_credentials_allowed
                if ambient_credentials_allowed is not None
                else (
                    all(p.ambient_credentials_allowed for p in eff_policies)
                    if eff_policies
                    else (clean_mode != "strict")
                )
            )
            with _isolated_docker_inspect_env(ambient_credentials_allowed=ambient_ok) as inspect_env:
                local_info = _docker_inspect_json(docker_bin, raw_ref, env=inspect_env)
            if local_info is not None:
                raw_aliases = _repo_aliases(raw_ref)
                for rd in local_info.get("RepoDigests") or []:
                    if isinstance(rd, str) and "@sha256:" in rd:
                        rd_repo, rd_dig_hex = rd.split("@sha256:", 1)
                        cand_dig = "sha256:" + rd_dig_hex.strip()
                        if rd_repo.strip() in raw_aliases and _SHA256_RE.fullmatch(cand_dig):
                            digest = cand_dig
                            break
            if digest is None:
                lease: SecretLease | None = None
                creds: tuple[str, str] | None = None
                cred_ref = reg_cfg.get("credential_ref")
                try:
                    if cred_ref and secrets_manager is not None:
                        lease = secrets_manager.resolve(str(cred_ref))
                        default_user = _resolve_registry_username(reg_cfg, secrets_manager)
                        creds = extract_credentials_from_lease(
                            lease,
                            default_username=default_user,
                            registry_host=reg_host,
                        )
                    with ephemeral_docker_config(
                        registry_host=reg_host if creds else None,
                        credentials=creds,
                        secrets_manager=secrets_manager,
                        lease_id=lease.lease_id if lease else None,
                    ) as cfg_dir:
                        env_map = _sanitized_host_env(
                            cfg_dir if (creds or not ambient_ok) else None,
                            ambient_credentials_allowed=ambient_ok,
                        )
                        digest = _resolve_remote_digest_via_docker(docker_bin, raw_ref, env=env_map)
                finally:
                    if lease is not None and secrets_manager is not None:
                        secrets_manager.revoke(lease)

        clean_ref = _canonical_hub_source_ref(raw_ref)
        manifest = ImageManifest(
            kind=kind,
            name=parsed_u.name,
            digest=digest,
            user=user,
            source=ImageSource(kind="registry", ref=clean_ref, registry=reg_host),
            uri=parsed_u.folder_uri,
            origin="ext",
        )
        pinned, _ = write_image(
            catalog,
            parsed_u.folder_uri,
            manifest,
            message=f"auto-register {raw_ref}",
            mode=clean_mode,
            auto_registered=True,
            policy=eff_policies[0] if eff_policies else None,
            policies=eff_policies,
        )
        return read_image(catalog, pinned, mode=clean_mode)

    def ensure_image(
        self,
        grant: Grant,  # Authorization Grant returned by Broker.authorize_container_image()
        manifest: ImageManifest | None,  # Resolved ImageManifest (or None for legacy raw OCI string)
        lease: SecretLease | None,  # Optional host SecretLease for the canonical registry
        *,
        catalog: Catalog | None = None,  # Optional provcat Catalog for registries: lookup
        env: str = "dev",  # Lifecycle environment
        secrets_manager: SecretsManager | None = None,  # Optional host SecretsManager for revoke() cleanup
        policy: ProfilePolicy | None = None,  # Optional compiled ProfilePolicy
        mode: str = "lenient",  # Evidence mode: "lenient" or "strict"
        raw_image_ref: str | None = None,  # Legacy raw OCI ref when manifest is None
        expected_source_commit: str | None = None,  # Optional Git commit SHA for SLSA provenance matching
        effective_user: str | None = None,  # Optional override/inherited non-root user
        effective_attestation: str | None = None,  # Optional override/inherited attestation kind
        tenant: str | None = None,  # Optional tenant org for registries: lookup on legacy raw refs
        ambient_credentials_allowed: bool | None = None,  # Optional override for ambient DOCKER_CONFIG/env passthrough
    ) -> ResolvedImageContext:  # Verified ResolvedImageContext for RunSpec / docker run --pull=never
        """Verify attestation, pull missing images via per-host ``DOCKER_CONFIG``, and return ResolvedImageContext."""
        if not grant.granted:
            if lease is not None and secrets_manager is not None:
                secrets_manager.revoke(lease)
            raise ProvrunError(f"container image denied by broker: {grant.reason}")

        ambient_ok = (
            ambient_credentials_allowed
            if ambient_credentials_allowed is not None
            else ((mode != "strict") if policy is None else policy.ambient_credentials_allowed)
        )
        lease_id = lease.lease_id if lease is not None else grant.lease_id

        inspect_stack = contextlib.ExitStack()
        try:
            inspect_env = inspect_stack.enter_context(
                _isolated_docker_inspect_env(ambient_credentials_allowed=ambient_ok)
            )
            docker_bin = self._docker()
            # Legacy raw OCI string path (when no cataloged ImageManifest is used)
            if manifest is None:
                from .code_pkg import _validate_oci_image_ref

                if not raw_image_ref or not raw_image_ref.strip():
                    raise RunSettingError("ensure_image requires either an ImageManifest or raw_image_ref")
                clean_raw = _validate_oci_image_ref(raw_image_ref, field_name="raw_image_ref")
                if clean_raw.startswith("image://"):
                    raise RunSettingError("ensure_image legacy raw path cannot accept an unresolved image:// URI")
                raw_dig_match = re.search(r"@(sha256:[0-9a-f]{64})\Z", clean_raw)
                if mode == "strict" and raw_dig_match is None:
                    raise RunSettingError(
                        f"strict mode requires a SHA-256 digest-pinned container image (@sha256:...); got {clean_raw!r}"
                    )
                reg_host = resolve_registry_host(clean_raw)
                reg_cfg = _safe_registry_config(catalog, reg_host, tenant=tenant)
                _check_raw_oci_http_policy(catalog, clean_raw, tenant=tenant, env=env, mode=mode)
                if policy is not None:
                    policy.check_image(
                        None,
                        raw_ref=clean_raw,
                        source_kind="registry",
                        resolved_ref=clean_raw,
                        mode=mode,
                    )
                info = _docker_inspect_json(docker_bin, clean_raw, env=inspect_env)
                if info is None:
                    default_user = _resolve_registry_username(reg_cfg, secrets_manager) if lease is not None else None
                    creds = (
                        extract_credentials_from_lease(lease, default_username=default_user, registry_host=reg_host)
                        if lease is not None
                        else None
                    )
                    with ephemeral_docker_config(
                        registry_host=reg_host if creds else None,
                        credentials=creds,
                        secrets_manager=secrets_manager,
                        lease_id=lease_id,
                    ) as cfg_dir:
                        pull_env = _sanitized_host_env(
                            cfg_dir if (creds or not ambient_ok) else None,
                            ambient_credentials_allowed=ambient_ok,
                        )
                        proc = subprocess.run(
                            [docker_bin, "pull", "-q", clean_raw],
                            capture_output=True,
                            text=True,
                            timeout=180,
                            check=False,
                            env=pull_env,
                        )
                        if proc.returncode != 0:
                            detail = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
                            raise ProvrunError(f"docker pull failed for {clean_raw!r}: {detail}")
                    info = _docker_inspect_json(docker_bin, clean_raw, env=inspect_env)
                    if info is None:
                        raise ProvrunError(f"pulled image {clean_raw!r} not found in local Docker daemon")
                img_id = _require_valid_image_id(str(info.get("Id") or ""), clean_raw)
                dig = ""
                if "@sha256:" in clean_raw:
                    dig = "sha256:" + clean_raw.split("@sha256:", 1)[1].strip()
                return ResolvedImageContext(
                    image_resolved_ref=clean_raw,
                    image_id=img_id,
                    image_source_kind="registry",
                    image_digest=dig,
                    user=effective_user or "1000:1000",
                    attestation_kind=effective_attestation or "mounted_source",
                    attestation_verified=False,
                    registry_lease_id=lease_id,
                )

            eff_user = effective_user or manifest.user
            eff_att = (effective_attestation or manifest.attestation.kind).strip().lower()
            adm_checks = tuple(c.to_dict() for c in manifest.admission.checks)

            # Local daemon path (local_only in Part 1)
            if manifest.source.kind == "local_daemon":
                if policy is not None:
                    policy.check_image(
                        manifest.pinned_uri or manifest.uri or None,
                        origin=manifest.origin,
                        source_kind="local_daemon",
                        resolved_ref=None,
                        mode=mode,
                    )
                if mode == "strict":
                    raise RunSettingError(f"strict mode forbids local_daemon image {manifest.uri or manifest.name!r}")
                info = _docker_inspect_json(docker_bin, manifest.source.ref, env=inspect_env)
                if info is None and manifest.image_id:
                    info = _docker_inspect_json(docker_bin, manifest.image_id, env=inspect_env)
                if info is None:
                    raise ProvrunError(
                        f"local_daemon image {manifest.source.ref!r} ({manifest.image_id}) is not present in Docker"
                    )
                actual_id = _require_valid_image_id(str(info.get("Id") or ""), manifest.source.ref)
                if manifest.image_id and actual_id != manifest.image_id:
                    raise ProvrunError(
                        f"local_daemon image {manifest.source.ref!r} has Id {actual_id!r}, "
                        f"expected {manifest.image_id!r}"
                    )
                return ResolvedImageContext(
                    image_resolved_ref=actual_id or manifest.source.ref,
                    image_id=actual_id,
                    image_uri=manifest.uri,
                    image_pinned_uri=manifest.pinned_uri,
                    image_yaml_sha256=manifest.sha256,
                    image_source_kind="local_daemon",
                    image_digest=manifest.digest or "",
                    user=eff_user,
                    attestation_kind=eff_att,
                    attestation_verified=eff_att == "mounted_source",
                    admission_checks=adm_checks,
                    registry_lease_id=lease_id,
                )

            # Registry path
            reg_host = _effective_registry_host(manifest.source)
            tenant_org = tenant or (validate_image_uri(manifest.uri).org if manifest.uri else None)
            reg_cfg = _safe_registry_config(catalog, reg_host, tenant=tenant_org)

            digest = manifest.digest
            if mode == "strict" and not digest:
                raise RunSettingError(f"strict mode requires a sha256 digest in image.yaml for {manifest.uri!r}")

            base_no_tag = _strip_tag_and_digest(manifest.source.ref)
            canonical_pull_ref = f"{base_no_tag}@{digest}" if digest else manifest.source.ref

            # Collect mirrors from image.yaml and tenant registries: config, enforcing HTTP + registry policy on all
            raw_mirrors: list[str] = list(manifest.source.mirrors)
            for cfg_m in reg_cfg.get("mirrors") or ():
                if isinstance(cfg_m, str) and cfg_m.strip() and cfg_m.strip() not in raw_mirrors:
                    raw_mirrors.append(cfg_m.strip())
            mirror_pull_refs: list[str] = []
            if digest:
                for m_entry in raw_mirrors:
                    mirror_pull_refs.append(map_ref_to_mirror(manifest.source.ref, m_entry, digest=digest))
            _check_registry_and_mirrors_http_policy(
                catalog,
                reg_host,
                mirror_pull_refs or [map_ref_to_mirror(manifest.source.ref, m) for m in raw_mirrors],
                tenant=tenant_org,
                env=env,
                mode=mode,
            )
            if policy is not None:
                policy.check_image(
                    manifest.pinned_uri or manifest.uri or None,
                    origin=manifest.origin,
                    source_kind="registry",
                    resolved_ref=canonical_pull_ref,
                    mirrors=tuple(mirror_pull_refs),
                    mode=mode,
                )

            # Extract canonical registry credentials (never forwarded to third-party mirrors)
            canonical_creds: tuple[str, str] | None = None
            if lease is not None:
                default_user = _resolve_registry_username(reg_cfg, secrets_manager)
                canonical_creds = extract_credentials_from_lease(
                    lease, default_username=default_user, registry_host=reg_host
                )

            # Host-side cosign / slsa attestation verification against canonical ref while lease is live
            att_verified = False
            if eff_att in ("cosign", "slsa"):
                if not digest:
                    raise RunSettingError(f"{eff_att} verification requires a sha256 digest for {manifest.uri!r}")
                with ephemeral_docker_config(
                    registry_host=reg_host if canonical_creds else None,
                    credentials=canonical_creds,
                    secrets_manager=secrets_manager,
                    lease_id=lease_id,
                ) as cosign_cfg_dir:
                    cosign_env = _sanitized_host_env(
                        cosign_cfg_dir if (canonical_creds or not ambient_ok) else None,
                        ambient_credentials_allowed=ambient_ok,
                    )
                    _verify_cosign_or_slsa(
                        attestation_kind=eff_att,
                        canonical_digest_ref=canonical_pull_ref,
                        issuer=manifest.attestation.issuer,
                        subject=manifest.attestation.subject,
                        expected_source_commit=expected_source_commit,
                        cosign_bin=self.cosign_bin,
                        cosign_key=self.cosign_key,
                        env=cosign_env,
                        custom_verifier=self.attestation_verifier,
                    )
                att_verified = True
            elif eff_att == "mounted_source":
                att_verified = True
            elif mode == "strict":
                raise RunSettingError(
                    f"strict mode forbids attestation kind {eff_att!r} for container image {manifest.uri!r}"
                )

            # Check whether the exact digest is already cached in local Docker daemon
            resolved_ref = ""
            actual_id = ""
            if digest:
                cached = _find_local_image_by_digest(
                    docker_bin, digest, [canonical_pull_ref, *mirror_pull_refs], env=inspect_env
                )
                if cached is not None:
                    resolved_ref, actual_id = cached
            else:
                info = _docker_inspect_json(docker_bin, canonical_pull_ref, env=inspect_env)
                if info is not None:
                    cand_id = str(info.get("Id") or "").strip()
                    if not manifest.image_id or cand_id == manifest.image_id:
                        resolved_ref = canonical_pull_ref
                        actual_id = cand_id

            # Pull missing image: try mirrors first (empty DOCKER_CONFIG), then canonical (per-host DOCKER_CONFIG)
            if not actual_id:
                pull_errors: list[str] = []
                for m_ref in mirror_pull_refs:
                    with ephemeral_docker_config(
                        registry_host=None,
                        credentials=None,
                        secrets_manager=secrets_manager,
                        lease_id=lease_id,
                    ) as mirror_cfg_dir:
                        m_env = _sanitized_host_env(mirror_cfg_dir, ambient_credentials_allowed=False)
                        proc = subprocess.run(
                            [docker_bin, "pull", "-q", m_ref],
                            capture_output=True,
                            text=True,
                            timeout=180,
                            check=False,
                            env=m_env,
                        )
                    if proc.returncode == 0:
                        info = _docker_inspect_json(docker_bin, m_ref, env=inspect_env)
                        if info is not None:
                            rds = [str(d).strip() for d in (info.get("RepoDigests") or []) if isinstance(d, str)]
                            m_aliases = _repo_aliases(m_ref)
                            matched_rd = next(
                                (
                                    d
                                    for d in rds
                                    if digest and d.endswith(f"@{digest}") and d.split("@", 1)[0].strip() in m_aliases
                                ),
                                None,
                            )
                            if matched_rd:
                                resolved_ref = _normalize_repo_digest(matched_rd, m_ref, digest)
                                actual_id = _require_valid_image_id(str(info.get("Id") or ""), m_ref)
                                break
                            pull_errors.append(f"mirror {m_ref} digest mismatch (got {rds})")
                    else:
                        pull_errors.append(f"mirror {m_ref}: {(proc.stderr or proc.stdout or '').strip()}")

                if not actual_id:
                    with ephemeral_docker_config(
                        registry_host=reg_host if canonical_creds else None,
                        credentials=canonical_creds,
                        secrets_manager=secrets_manager,
                        lease_id=lease_id,
                    ) as canon_cfg_dir:
                        c_env = _sanitized_host_env(
                            canon_cfg_dir if (canonical_creds or not ambient_ok) else None,
                            ambient_credentials_allowed=ambient_ok,
                        )
                        proc = subprocess.run(
                            [docker_bin, "pull", "-q", canonical_pull_ref],
                            capture_output=True,
                            text=True,
                            timeout=180,
                            check=False,
                            env=c_env,
                        )
                    if proc.returncode != 0:
                        detail = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
                        mirror_note = f"; mirror attempts: {'; '.join(pull_errors)}" if pull_errors else ""
                        raise ProvrunError(f"docker pull failed for {canonical_pull_ref!r}: {detail}{mirror_note}")
                    info = _docker_inspect_json(docker_bin, canonical_pull_ref, env=inspect_env)
                    if info is None:
                        raise ProvrunError(f"pulled image {canonical_pull_ref!r} not found in local Docker daemon")
                    actual_id = _require_valid_image_id(str(info.get("Id") or ""), canonical_pull_ref)
                    rds = [str(d).strip() for d in (info.get("RepoDigests") or []) if isinstance(d, str)]
                    if digest:
                        c_aliases = _repo_aliases(canonical_pull_ref)
                        matched_rd = next(
                            (d for d in rds if d.endswith(f"@{digest}") and d.split("@", 1)[0].strip() in c_aliases),
                            None,
                        )
                        if not matched_rd:
                            raise ProvrunError(
                                f"pulled image {canonical_pull_ref!r} digest mismatch: daemon has {rds!r}, "
                                f"expected @{digest}"
                            )
                        resolved_ref = _normalize_repo_digest(matched_rd, canonical_pull_ref, digest)
                    else:
                        if manifest.image_id and actual_id != manifest.image_id:
                            raise ProvrunError(
                                f"pulled image {canonical_pull_ref!r} image_id mismatch: "
                                f"daemon has {actual_id!r}, expected {manifest.image_id!r}"
                            )
                        resolved_ref = canonical_pull_ref

            return ResolvedImageContext(
                image_resolved_ref=resolved_ref,
                image_id=actual_id,
                image_uri=manifest.uri,
                image_pinned_uri=manifest.pinned_uri,
                image_yaml_sha256=manifest.sha256,
                image_source_kind="registry",
                image_digest=digest or "",
                user=eff_user,
                attestation_kind=eff_att,
                attestation_verified=att_verified,
                admission_checks=adm_checks,
                registry_lease_id=lease_id,
            )
        finally:
            inspect_stack.close()
            if lease is not None and secrets_manager is not None:
                secrets_manager.revoke(lease)


# ---------------------------------------------------------------------------
# provrun admission hooks (registered under provcat.hooks entry points)
# ---------------------------------------------------------------------------


def image_registry_gate(
    ctx: Any,  # provcat.hooks.Context
    req: Any,  # provcat.hooks.Request
    next: Callable[[Any], Any],  # Next hook or work callback
) -> Any:  # Result of next(req); raises AccessDenied when policy/registry checks fail
    """Admission gate checking ``source.ref``, ``source.registry``, and ``source.mirrors`` against ``ProfilePolicy``."""
    if req.spot != "admit" or req.args.get("kind") != "image":
        return next(req)
    gate_policies: list[ProfilePolicy] = []
    single_pol = req.args.get("policy")
    if isinstance(single_pol, ProfilePolicy):
        gate_policies.append(single_pol)
    extra_pols = req.args.get("policies")
    if isinstance(extra_pols, Sequence) and not isinstance(extra_pols, (str, bytes)):
        for p in extra_pols:
            if isinstance(p, ProfilePolicy) and p not in gate_policies:
                gate_policies.append(p)
    if not gate_policies:
        return next(req)
    raw_manifest = req.args.get("manifest")
    if not isinstance(raw_manifest, Mapping) or req.logical is None:
        raise AccessDenied("image_registry_gate requires logical URI and manifest mapping")
    try:
        parsed_u = validate_image_uri(str(req.logical))
        manifest = parse_image_manifest(raw_manifest, uri=parsed_u.folder_uri, origin=parsed_u.origin)
    except ProvcatError as exc:
        raise AccessDenied(f"invalid image manifest for registry gate: {exc}") from exc
    mode = str(req.args.get("mode") or "lenient")
    try:
        mapped_mirrors: tuple[str, ...] = ()
        if manifest.source.kind == "registry":
            _effective_registry_host(manifest.source)
            mapped_mirrors = tuple(
                dict.fromkeys(
                    map_ref_to_mirror(manifest.source.ref, m, digest=manifest.digest) for m in manifest.source.mirrors
                )
            )
        for pol in gate_policies:
            pol.check_image(
                parsed_u.folder_uri,
                origin=parsed_u.origin,
                source_kind=manifest.source.kind,
                resolved_ref=manifest.source.ref if manifest.source.kind == "registry" else None,
                mirrors=mapped_mirrors,
                mode=mode,
                auto_register=bool(req.args.get("auto_registered", False)),
            )
    except (ProveviError, ProvrunError) as exc:
        raise AccessDenied(str(exc)) from exc
    checks = req.args.get("checks")
    if isinstance(checks, list):
        checks.append(
            {
                "hook": "provrun.image_registry_gate",
                "status": "passed",
                "details": f"registry={manifest.source.registry or manifest.source.kind}",
            }
        )
    return next(req)


def image_attestation_gate(
    ctx: Any,  # provcat.hooks.Context
    req: Any,  # provcat.hooks.Request
    next: Callable[[Any], Any],  # Next hook or work callback
) -> Any:  # Result of next(req); raises AccessDenied when cosign/slsa verification fails
    """Admission gate running ``cosign verify`` or ``cosign verify-attestation`` before committing ``image.yaml``."""
    if req.spot != "admit" or req.args.get("kind") != "image":
        return next(req)
    raw_manifest = req.args.get("manifest")
    if not isinstance(raw_manifest, Mapping) or req.logical is None:
        raise AccessDenied("image_attestation_gate requires logical URI and manifest mapping")
    try:
        parsed_u = validate_image_uri(str(req.logical))
        manifest = parse_image_manifest(raw_manifest, uri=parsed_u.folder_uri, origin=parsed_u.origin)
    except ProvcatError as exc:
        raise AccessDenied(f"invalid image manifest for attestation gate: {exc}") from exc

    att_kind = manifest.attestation.kind
    if att_kind not in ("cosign", "slsa"):
        return next(req)
    if not manifest.digest:
        raise AccessDenied(f"{req.logical}: {att_kind} admission gate requires a sha256 digest")

    canonical_ref = f"{_strip_tag_and_digest(manifest.source.ref)}@{manifest.digest}"
    try:
        reg_host = _effective_registry_host(manifest.source)
    except ProvrunError as exc:
        raise AccessDenied(str(exc)) from exc
    creds = req.args.get("registry_credentials")
    ambient_ok = bool(req.args.get("ambient_credentials_allowed", False))
    try:
        with ephemeral_docker_config(
            registry_host=reg_host if creds else None,
            credentials=creds if isinstance(creds, tuple) and len(creds) == 2 else None,
        ) as cfg_dir:
            env_map = _sanitized_host_env(
                cfg_dir if (creds or not ambient_ok) else None,
                ambient_credentials_allowed=ambient_ok,
            )
            _verify_cosign_or_slsa(
                attestation_kind=att_kind,
                canonical_digest_ref=canonical_ref,
                issuer=manifest.attestation.issuer,
                subject=manifest.attestation.subject,
                expected_source_commit=req.args.get("expected_source_commit"),
                cosign_bin=req.args.get("cosign_bin"),
                cosign_key=req.args.get("cosign_key"),
                env=env_map,
                custom_verifier=req.args.get("attestation_verifier"),
            )
    except (ProvrunError, SecretError) as exc:
        raise AccessDenied(str(exc)) from exc

    checks = req.args.get("checks")
    if isinstance(checks, list):
        checks.append(
            {
                "hook": "provrun.image_attestation_gate",
                "status": "passed",
                "details": f"attestation={att_kind} verified for {manifest.digest[:19]}",
            }
        )
    return next(req)
