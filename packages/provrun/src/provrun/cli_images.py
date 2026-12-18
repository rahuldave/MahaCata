"""CLI subcommands for ``provr images`` and host-side container image materialization.

Provides:
- ``provr images list``: list cataloged ``image://`` manifests with origin, env, kind, and source filters.
- ``provr images show``: inspect one ``image://`` manifest as YAML or JSON.
- ``provr images register``: resolve digest or local daemon ID, run ``admit`` hooks, and commit ``image.yaml``.
- ``provr images import``: translate a raw OCI ref to an ``ext/...`` URI, resolve digest, admit, and commit.
- ``provr images refresh``: re-query the upstream tag or local daemon and commit a new revision on change.
- ``provr images uri``: print the canonical ``image://.../ext/...`` URI without mutating the catalog.
- Host-side materialization helpers used by ``provr run --isolated`` and ``provr sweep --isolated``.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import yaml
from provcat import (
    IMAGE_ATTESTATION_KINDS,
    IMAGE_KINDS,
    Catalog,
    ConfigError,
    ImageAttestation,
    ImageLineage,
    ImageManifest,
    ImageSource,
    canonicalize_external_image_uri,
    list_images,
    read_image,
    validate_image_uri,
    write_image,
)
from provevi import ProfilePolicy, compile_profile_policy, read_profile_chain

from .access import ResourceBroker, RunScope
from .code_pkg import (
    _validate_oci_image_ref,
    parse_code_manifest,
    read_code_pkg,
    resolve_code_pkg_uri,
    resolve_container_runtime,
)
from .context import evidence_mode, new_run_id
from .errors import ProvrunError, RunSettingError
from .image_resolver import (
    ImageResolver,
    ResolvedImageContext,
    _docker_inspect_json,
    _isolated_docker_inspect_env,
    _resolve_registry_username,
    _resolve_remote_digest_via_docker,
    _safe_registry_config,
    _sanitized_host_env,
    _strip_tag_and_digest,
    ephemeral_docker_config,
    extract_credentials_from_lease,
    map_ref_to_mirror,
    resolve_registry_host,
)
from .secrets import SecretLease, SecretsManager, default_secrets_manager

__all__ = [
    "add_images_subparser",
    "cmd_images",
    "materialize_host_image",
    "materialize_isolated_sweep_images",
]

_SHA256_SUFFIX_RE = re.compile(r"@(sha256:[0-9a-f]{64})\Z")
_SHA256_FULL_RE = re.compile(r"\Asha256:[0-9a-f]{64}\Z")


def _extract_pinned_digest(raw_ref: str) -> tuple[str, str | None]:
    """Split an optional ``@sha256:<64-hex>`` suffix from ``raw_ref`` and return ``(clean_ref, digest)``."""
    match = _SHA256_SUFFIX_RE.search(raw_ref)
    if match is None:
        return raw_ref, None
    return raw_ref[: match.start()], match.group(1)


def _resolve_registry_digest(
    catalog: Catalog,
    raw_ref: str,
    *,
    org: str,
    env: str,
    mode: str,
    credential_ref: str | None = None,
    policy: ProfilePolicy | None = None,
    secrets_manager: SecretsManager | None = None,
    docker_bin: str | None = None,
    ambient_credentials_allowed: bool | None = None,
) -> str:
    """Resolve the current OCI manifest ``sha256:`` digest for ``raw_ref`` via host ``SecretsManager``."""
    reg_host = resolve_registry_host(raw_ref)
    reg_cfg = _check_registry_http_policy(catalog, reg_host, org=org, env=env, mode=mode)

    eff_cred_ref = credential_ref or (
        reg_cfg.get("credential_ref") if isinstance(reg_cfg.get("credential_ref"), str) else None
    )
    ambient_ok = (
        ambient_credentials_allowed
        if ambient_credentials_allowed is not None
        else ((mode != "strict") if policy is None else policy.ambient_credentials_allowed)
    )
    sm = secrets_manager or (default_secrets_manager() if eff_cred_ref else None)
    resolver = ImageResolver(docker_bin=docker_bin)
    binary = resolver._docker()

    lease: SecretLease | None = None
    creds: tuple[str, str] | None = None
    try:
        if eff_cred_ref:
            if sm is None:  # pragma: no cover - guarded by default_secrets_manager above
                raise RunSettingError(f"SecretsManager required to resolve credential_ref {eff_cred_ref!r}")
            lease = sm.resolve(eff_cred_ref)
            default_user = _resolve_registry_username(reg_cfg, sm)
            creds = extract_credentials_from_lease(lease, default_username=default_user, registry_host=reg_host)
        if creds is None and ambient_ok:
            env_map = _sanitized_host_env(None, ambient_credentials_allowed=True)
            return _resolve_remote_digest_via_docker(binary, raw_ref, env=env_map)
        with ephemeral_docker_config(
            registry_host=reg_host if creds else None,
            credentials=creds,
            secrets_manager=sm,
            lease_id=lease.lease_id if lease else None,
        ) as cfg_dir:
            env_map = _sanitized_host_env(
                cfg_dir if (creds or not ambient_ok) else None,
                ambient_credentials_allowed=ambient_ok,
            )
            return _resolve_remote_digest_via_docker(binary, raw_ref, env=env_map)
    finally:
        if lease is not None and sm is not None:
            sm.revoke(lease)


def _inspect_local_daemon_image(
    local_ref: str,
    *,
    docker_bin: str | None = None,
    ambient_credentials_allowed: bool = True,
) -> tuple[str, str | None]:
    """Inspect ``local_ref`` in the local Docker daemon and return ``(image_id, optional_digest)``."""
    binary = ImageResolver(docker_bin=docker_bin)._docker()
    with _isolated_docker_inspect_env(ambient_credentials_allowed=ambient_credentials_allowed) as inspect_env:
        info = _docker_inspect_json(binary, local_ref, env=inspect_env)
    if info is None:
        raise ProvrunError(f"local Docker image {local_ref!r} not found in daemon")
    image_id = str(info.get("Id") or "").strip()
    if not _SHA256_FULL_RE.fullmatch(image_id):
        raise ProvrunError(f"local Docker image {local_ref!r} returned invalid Id {image_id!r}")
    digest: str | None = None
    for rd in info.get("RepoDigests") or ():
        if isinstance(rd, str) and "@sha256:" in rd:
            cand = "sha256:" + rd.split("@sha256:", 1)[1].strip()
            if _SHA256_FULL_RE.fullmatch(cand):
                digest = cand
                break
    return image_id, digest


def _validate_non_root_user(user: str) -> str:
    """Validate that ``user`` is a non-root numeric ``uid:gid`` string (uid != 0 and gid != 0)."""
    clean = user.strip() if isinstance(user, str) else ""
    parts = clean.split(":")
    if len(parts) != 2 or not (parts[0].isdigit() and parts[1].isdigit()):
        raise RunSettingError(f"--user must be numeric uid:gid, got {user!r}")
    if int(parts[0]) == 0 or int(parts[1]) == 0:
        raise RunSettingError(f"root container user {clean!r} is forbidden; pass a non-root uid:gid")
    return clean


def _check_registry_http_policy(catalog: Catalog, reg_host: str, *, org: str, env: str, mode: str) -> dict[str, Any]:
    """Read tenant ``registries:`` config and forbid ``insecure_http: true`` outside ``dev``/``lenient``."""
    reg_cfg = _safe_registry_config(catalog, reg_host, tenant=org)
    if reg_cfg.get("insecure_http") is True and (mode == "strict" or env != "dev"):
        raise RunSettingError(f"registries.{reg_host}.insecure_http=true is forbidden outside dev/lenient mode")
    return reg_cfg


def _preflight_profile_for_image(
    catalog: Catalog,
    policy: ProfilePolicy | None,
    *,
    uri: str,
    origin: str,
    source_kind: str,
    ref: str | None,
    mirrors: Sequence[str],
    digest: str | None,
    org: str,
    env: str,
    mode: str,
) -> None:
    """Enforce ``insecure_http`` and optional ``ProfilePolicy`` BEFORE leasing secrets or contacting registries."""
    mapped_mirrors: tuple[str, ...] = ()
    resolved_ref: str | None = None
    if source_kind == "registry" and ref:
        if mode == "strict" or env != "dev":
            head = ref.split("@", 1)[0]
            last_seg = head.rsplit("/", 1)[-1]
            tag = last_seg.rsplit(":", 1)[1] if ":" in last_seg else ""
            if not tag and not digest:
                raise RunSettingError(f"non-dev/strict mode forbids untagged and undigested registry ref {ref!r}")
            if tag.lower() == "latest" or (origin == "ext" and validate_image_uri(uri).name.lower() == "latest"):
                raise RunSettingError(f"non-dev/strict mode forbids ':latest' tag on {ref!r}")
        reg_host = resolve_registry_host(ref)
        reg_cfg = _check_registry_http_policy(catalog, reg_host, org=org, env=env, mode=mode)
        all_raw = list(mirrors)
        for cfg_m in reg_cfg.get("mirrors") or ():
            if isinstance(cfg_m, str) and cfg_m.strip() and cfg_m.strip() not in all_raw:
                all_raw.append(cfg_m.strip())
        mapped_mirrors = tuple(dict.fromkeys(map_ref_to_mirror(ref, m, digest=digest) for m in all_raw))
        checked_hosts = {reg_host}
        for mapped_m in mapped_mirrors:
            m_host = resolve_registry_host(mapped_m)
            if m_host not in checked_hosts:
                checked_hosts.add(m_host)
                _check_registry_http_policy(catalog, m_host, org=org, env=env, mode=mode)
        base_no_tag = _strip_tag_and_digest(ref)
        resolved_ref = f"{base_no_tag}@{digest}" if digest else ref
    if policy is None:
        return
    policy.check_uri_scheme("image")
    policy.check_image(
        uri,
        origin=origin,
        source_kind=source_kind,
        resolved_ref=resolved_ref,
        mirrors=mapped_mirrors,
        mode=mode,
    )


def _check_optional_profile(
    catalog: Catalog,
    policy: ProfilePolicy | None,
    manifest: ImageManifest,
    *,
    org: str,
    env: str,
    mode: str,
) -> None:
    """Validate a constructed ``ImageManifest`` against ``insecure_http`` and optional ``ProfilePolicy``."""
    _preflight_profile_for_image(
        catalog,
        policy,
        uri=manifest.uri,
        origin=manifest.origin,
        source_kind=manifest.source.kind,
        ref=manifest.source.ref if manifest.source.kind == "registry" else None,
        mirrors=manifest.source.mirrors if manifest.source.kind == "registry" else (),
        digest=manifest.digest,
        org=org,
        env=env,
        mode=mode,
    )


def _image_summary_dict(manifest: ImageManifest) -> dict[str, Any]:
    """Return a compact JSON-friendly summary mapping for one cataloged ``ImageManifest``."""
    parsed = validate_image_uri(manifest.uri)
    return {
        "uri": manifest.uri,
        "pinned_uri": manifest.pinned_uri,
        "sha256": manifest.sha256,
        "origin": manifest.origin or parsed.origin,
        "env": parsed.env,
        "kind": manifest.kind,
        "name": manifest.name,
        "digest": manifest.digest,
        "image_id": manifest.image_id,
        "user": manifest.user,
        "source": manifest.source.to_dict(),
        "attestation": manifest.attestation.to_dict(),
        "admission": manifest.admission.to_dict(),
    }


def _cmd_images_list(args: argparse.Namespace) -> int:
    """Handle ``provr images list``."""
    catalog = Catalog.open(args.config, tenant=args.tenant)
    uris = list_images(
        catalog,
        prefix=args.prefix,
        tenant=args.tenant,
        origin=args.origin,
        env=args.env,
        kind=args.kind,
    )
    items: list[dict[str, Any]] = []
    for uri in uris:
        try:
            manifest = read_image(catalog, uri, mode="lenient")
        except ConfigError as exc:
            if not args.source_kind:
                items.append(
                    {
                        "uri": uri,
                        "valid": False,
                        "error": str(exc),
                        "origin": "",
                        "kind": "",
                        "digest": None,
                        "image_id": None,
                        "source": {"kind": "invalid"},
                    }
                )
            continue
        if args.source_kind and manifest.source.kind != args.source_kind:
            continue
        items.append(_image_summary_dict(manifest))
    if args.json:
        print(json.dumps({"images": items, "count": len(items)}, indent=2))
    else:
        for item in items:
            if item.get("valid") is False:
                print(f"{item['uri']}  ERROR={item['error']}", file=sys.stderr)
                continue
            pin_ref = item["digest"] or item["image_id"] or "-"
            short_pin = pin_ref[:19] if pin_ref.startswith("sha256:") else pin_ref
            print(
                f"{item['uri']}  origin={item['origin']}  kind={item['kind']}  "
                f"source={item['source']['kind']}  pin={short_pin}"
            )
    return 0


def _cmd_images_show(args: argparse.Namespace) -> int:
    """Handle ``provr images show <image-uri>``."""
    catalog = Catalog.open(args.config, tenant=args.tenant)
    manifest = read_image(catalog, args.uri, mode="lenient")
    doc = {
        "uri": manifest.uri,
        "pinned_uri": manifest.pinned_uri,
        "sha256": manifest.sha256,
        "origin": manifest.origin,
        **manifest.to_dict(),
    }
    if args.json:
        print(json.dumps(doc, indent=2))
    else:
        print(yaml.safe_dump(doc, sort_keys=False, allow_unicode=True), end="")
    return 0


def _cmd_images_uri(args: argparse.Namespace) -> int:
    """Handle ``provr images uri <raw-ref> --org ORG --domain DOMAIN --env ENV``."""
    eff_mode = evidence_mode(args.env, args.mode)
    uri = canonicalize_external_image_uri(
        args.raw_ref,
        org=args.org,
        domain=args.domain,
        env=args.env,
        mode=eff_mode,
    )
    if args.json:
        print(json.dumps({"raw_ref": args.raw_ref, "uri": uri}, indent=2))
    else:
        print(uri)
    return 0


def _cmd_images_register(args: argparse.Namespace) -> int:
    """Handle ``provr images register <image-uri> --from-registry|--from-local``."""
    parsed_uri = validate_image_uri(args.uri)
    if parsed_uri.selector is not None:
        raise RunSettingError(f"provr images register requires a selectorless URI, got {args.uri!r}")
    eff_mode = evidence_mode(parsed_uri.env, args.mode)
    eff_user = _validate_non_root_user(args.user)
    catalog = Catalog.open(args.config, tenant=args.tenant)
    policy_obj = (
        compile_profile_policy(read_profile_chain(catalog, args.profile_pin), profile_pin=args.profile_pin)
        if args.profile_pin
        else None
    )

    eff_kind = args.kind or ("base" if parsed_uri.origin == "ext" else "worker")
    eff_att_kind = args.attestation or ("none" if parsed_uri.origin == "ext" else "mounted_source")
    lineage = ImageLineage(
        source_code=args.source_code,
        dockerfile=args.dockerfile,
        lockfile_sha256=args.lockfile_sha256,
        base_image=args.base_image,
    )
    attestation = ImageAttestation(
        kind=eff_att_kind,
        issuer=args.issuer,
        subject=args.subject,
        sbom_uri=args.sbom_uri,
    )

    if args.from_local:
        if eff_mode == "strict" or parsed_uri.env != "dev":
            raise RunSettingError(
                f"non-dev/strict mode forbids registering local_daemon image {parsed_uri.folder_uri!r}"
            )
        if args.mirror:
            raise RunSettingError("--mirror cannot be combined with --from-local")
        if args.credential_ref:
            raise RunSettingError("--credential-ref cannot be combined with --from-local")
        local_ref = _validate_oci_image_ref(args.from_local, field_name="--from-local")
        _preflight_profile_for_image(
            catalog,
            policy_obj,
            uri=parsed_uri.folder_uri,
            origin=parsed_uri.origin,
            source_kind="local_daemon",
            ref=None,
            mirrors=(),
            digest=None,
            org=parsed_uri.org,
            env=parsed_uri.env,
            mode=eff_mode,
        )
        image_id, local_digest = _inspect_local_daemon_image(
            local_ref,
            ambient_credentials_allowed=(policy_obj.ambient_credentials_allowed if policy_obj is not None else True),
        )
        manifest = ImageManifest(
            kind=eff_kind,
            name=parsed_uri.name,
            description=args.description or "",
            digest=local_digest,
            image_id=image_id,
            user=eff_user,
            wire_protocol=args.wire_protocol,
            source=ImageSource(kind="local_daemon", ref=local_ref, transport="local_only"),
            lineage=lineage,
            attestation=attestation,
            uri=parsed_uri.folder_uri,
            origin=parsed_uri.origin,
        )
    else:
        raw_ref = _validate_oci_image_ref(args.from_registry, field_name="--from-registry")
        clean_ref, pinned_digest = _extract_pinned_digest(raw_ref)
        reg_host = resolve_registry_host(clean_ref)
        pre_source = ImageSource(
            kind="registry",
            ref=clean_ref,
            registry=reg_host,
            mirrors=tuple(args.mirror or ()),
            credential_ref=args.credential_ref,
        )
        ImageManifest(
            kind=eff_kind,
            name=parsed_uri.name,
            description=args.description or "",
            digest=pinned_digest,
            user=eff_user,
            wire_protocol=args.wire_protocol,
            source=pre_source,
            lineage=lineage,
            attestation=attestation,
            uri=parsed_uri.folder_uri,
            origin=parsed_uri.origin,
        )
        _preflight_profile_for_image(
            catalog,
            policy_obj,
            uri=parsed_uri.folder_uri,
            origin=parsed_uri.origin,
            source_kind="registry",
            ref=clean_ref,
            mirrors=tuple(args.mirror or ()),
            digest=pinned_digest,
            org=parsed_uri.org,
            env=parsed_uri.env,
            mode=eff_mode,
        )
        digest = pinned_digest or _resolve_registry_digest(
            catalog,
            raw_ref,
            org=parsed_uri.org,
            env=parsed_uri.env,
            mode=eff_mode,
            credential_ref=args.credential_ref,
            policy=policy_obj,
        )
        manifest = ImageManifest(
            kind=eff_kind,
            name=parsed_uri.name,
            description=args.description or "",
            digest=digest,
            user=eff_user,
            wire_protocol=args.wire_protocol,
            source=pre_source,
            lineage=lineage,
            attestation=attestation,
            uri=parsed_uri.folder_uri,
            origin=parsed_uri.origin,
        )

    _check_optional_profile(catalog, policy_obj, manifest, org=parsed_uri.org, env=parsed_uri.env, mode=eff_mode)
    pinned, sha = write_image(
        catalog,
        parsed_uri.folder_uri,
        manifest,
        message=args.message,
        mode=eff_mode,
        policy=policy_obj,
    )
    out = {
        "uri": parsed_uri.folder_uri,
        "pinned": pinned,
        "sha256": sha,
        "digest": manifest.digest,
        "image_id": manifest.image_id,
        "source_kind": manifest.source.kind,
    }
    if args.json:
        print(json.dumps(out, indent=2))
    else:
        pin_label = manifest.digest or manifest.image_id or ""
        print(f"{pinned}  pin={pin_label[:19]}  sha256={sha[:12]}")
    return 0


def _cmd_images_import(args: argparse.Namespace) -> int:
    """Handle ``provr images import <raw-ref> --org ORG --domain DOMAIN --env ENV``."""
    eff_mode = evidence_mode(args.env, args.mode)
    eff_user = _validate_non_root_user(args.user)
    raw_ref = _validate_oci_image_ref(args.raw_ref, field_name="raw_ref")
    canon_uri = canonicalize_external_image_uri(
        raw_ref,
        org=args.org,
        domain=args.domain,
        env=args.env,
        mode=eff_mode,
    )
    parsed_uri = validate_image_uri(canon_uri)
    catalog = Catalog.open(args.config, tenant=args.tenant)
    policy_obj = (
        compile_profile_policy(read_profile_chain(catalog, args.profile_pin), profile_pin=args.profile_pin)
        if args.profile_pin
        else None
    )
    clean_ref, pinned_digest = _extract_pinned_digest(raw_ref)
    reg_host = parsed_uri.registry or resolve_registry_host(clean_ref)
    pre_source = ImageSource(
        kind="registry",
        ref=clean_ref,
        registry=reg_host,
        mirrors=tuple(args.mirror or ()),
        credential_ref=args.credential_ref,
    )
    pre_att = ImageAttestation(
        kind=args.attestation,
        issuer=args.issuer,
        subject=args.subject,
        sbom_uri=args.sbom_uri,
    )
    ImageManifest(
        kind=args.kind,
        name=parsed_uri.name,
        description=args.description or "",
        digest=pinned_digest,
        user=eff_user,
        source=pre_source,
        attestation=pre_att,
        uri=parsed_uri.folder_uri,
        origin="ext",
    )
    _preflight_profile_for_image(
        catalog,
        policy_obj,
        uri=parsed_uri.folder_uri,
        origin="ext",
        source_kind="registry",
        ref=clean_ref,
        mirrors=tuple(args.mirror or ()),
        digest=pinned_digest,
        org=parsed_uri.org,
        env=parsed_uri.env,
        mode=eff_mode,
    )
    digest = pinned_digest or _resolve_registry_digest(
        catalog,
        raw_ref,
        org=parsed_uri.org,
        env=parsed_uri.env,
        mode=eff_mode,
        credential_ref=args.credential_ref,
        policy=policy_obj,
    )
    manifest = ImageManifest(
        kind=args.kind,
        name=parsed_uri.name,
        description=args.description or "",
        digest=digest,
        user=eff_user,
        source=pre_source,
        attestation=pre_att,
        uri=parsed_uri.folder_uri,
        origin="ext",
    )
    _check_optional_profile(catalog, policy_obj, manifest, org=parsed_uri.org, env=parsed_uri.env, mode=eff_mode)
    pinned, sha = write_image(
        catalog,
        parsed_uri.folder_uri,
        manifest,
        message=args.message or f"import external image {raw_ref}",
        mode=eff_mode,
        policy=policy_obj,
    )
    out = {
        "raw_ref": raw_ref,
        "uri": parsed_uri.folder_uri,
        "pinned": pinned,
        "sha256": sha,
        "digest": digest,
    }
    if args.json:
        print(json.dumps(out, indent=2))
    else:
        print(f"{pinned}  digest={digest[:19]}  sha256={sha[:12]}")
    return 0


def _cmd_images_refresh(args: argparse.Namespace) -> int:
    """Handle ``provr images refresh <image-uri>``."""
    parsed_uri = validate_image_uri(args.uri)
    if parsed_uri.selector is not None:
        raise RunSettingError(f"provr images refresh requires a selectorless image:// URI, got {args.uri!r}")
    eff_mode = evidence_mode(parsed_uri.env, args.mode)
    catalog = Catalog.open(args.config, tenant=args.tenant)
    policy_obj = (
        compile_profile_policy(read_profile_chain(catalog, args.profile_pin), profile_pin=args.profile_pin)
        if args.profile_pin
        else None
    )
    existing = read_image(catalog, parsed_uri.folder_uri, mode=eff_mode)
    _validate_non_root_user(existing.user)
    _check_optional_profile(catalog, policy_obj, existing, org=parsed_uri.org, env=parsed_uri.env, mode=eff_mode)

    if existing.source.kind == "local_daemon":
        if eff_mode == "strict" or parsed_uri.env != "dev":
            raise RunSettingError(
                f"non-dev/strict mode forbids refreshing local_daemon image {parsed_uri.folder_uri!r}"
            )
        new_id, new_digest = _inspect_local_daemon_image(
            existing.source.ref,
            ambient_credentials_allowed=(policy_obj.ambient_credentials_allowed if policy_obj is not None else True),
        )
        changed = (new_id != existing.image_id) or (new_digest is not None and new_digest != existing.digest)
        updated = replace(existing, image_id=new_id, digest=new_digest or existing.digest)
    else:
        last_seg = existing.source.ref.split("@", 1)[0].rsplit("/", 1)[-1]
        if existing.name == "_digest" or ":" not in last_seg:
            raise RunSettingError(
                f"cannot refresh digest-only untagged image {parsed_uri.folder_uri!r} "
                f"(source.ref={existing.source.ref!r}); register or import a tagged ref instead"
            )
        _preflight_profile_for_image(
            catalog,
            policy_obj,
            uri=existing.uri,
            origin=existing.origin,
            source_kind="registry",
            ref=existing.source.ref,
            mirrors=existing.source.mirrors,
            digest=None,
            org=parsed_uri.org,
            env=parsed_uri.env,
            mode=eff_mode,
        )
        new_digest = _resolve_registry_digest(
            catalog,
            existing.source.ref,
            org=parsed_uri.org,
            env=parsed_uri.env,
            mode=eff_mode,
            credential_ref=existing.source.credential_ref,
            policy=policy_obj,
        )
        changed = new_digest != existing.digest
        updated = replace(existing, digest=new_digest)

    if not changed:
        out = {
            "uri": existing.uri,
            "pinned": existing.pinned_uri,
            "sha256": existing.sha256,
            "digest": existing.digest,
            "image_id": existing.image_id,
            "changed": False,
        }
        if args.json:
            print(json.dumps(out, indent=2))
        else:
            pin_val = existing.digest or existing.image_id or ""
            print(f"{existing.pinned_uri}  unchanged ({pin_val[:19]})")
        return 0

    _check_optional_profile(catalog, policy_obj, updated, org=parsed_uri.org, env=parsed_uri.env, mode=eff_mode)
    pinned, sha = write_image(
        catalog,
        parsed_uri.folder_uri,
        updated,
        message=args.message or f"refresh image {parsed_uri.folder_uri}",
        mode=eff_mode,
        policy=policy_obj,
    )
    out = {
        "uri": existing.uri,
        "pinned": pinned,
        "sha256": sha,
        "digest": updated.digest,
        "image_id": updated.image_id,
        "changed": True,
    }
    if args.json:
        print(json.dumps(out, indent=2))
    else:
        pin_val = updated.digest or updated.image_id or ""
        print(f"{pinned}  updated ({pin_val[:19]})  sha256={sha[:12]}")
    return 0


def cmd_images(
    args: argparse.Namespace,  # Parsed CLI namespace for a provr images subcommand
) -> int:  # Process exit code (0 on success)
    """Dispatch ``provr images <list|show|register|import|refresh|uri>`` subcommands."""
    action = args.images_cmd
    if action == "list":
        return _cmd_images_list(args)
    if action == "show":
        return _cmd_images_show(args)
    if action == "uri":
        return _cmd_images_uri(args)
    if action == "register":
        return _cmd_images_register(args)
    if action == "import":
        return _cmd_images_import(args)
    return _cmd_images_refresh(args)


def add_images_subparser(
    sub: argparse._SubParsersAction[Any],  # Root provr argparse subparsers action
) -> None:
    """Register the ``provr images`` command group on the root CLI subparsers."""
    im = sub.add_parser("images", help="list, show, register, import, refresh or canonicalize image:// manifests")
    im_sub = im.add_subparsers(dest="images_cmd", required=True)

    # list
    im_ls = im_sub.add_parser("list", help="list cataloged image:// manifests")
    im_ls.add_argument("--prefix", help="optional logical image:// URI prefix")
    im_ls.add_argument("--origin", choices=["own", "ext"], help="filter by image origin (own or ext)")
    im_ls.add_argument("--env", help="filter by lifecycle environment (for example dev, staging, prod)")
    im_ls.add_argument("--kind", choices=list(IMAGE_KINDS), help="filter by image kind")
    im_ls.add_argument("--source-kind", choices=["registry", "local_daemon"], help="filter by source.kind")
    im_ls.add_argument("--config", help="the provcat configuration")
    im_ls.add_argument("--tenant", help="the provcat tenant")
    im_ls.add_argument("--json", action="store_true", help="output JSON")
    im_ls.set_defaults(fn=cmd_images)

    # show
    im_sh = im_sub.add_parser("show", help="show one image:// manifest from the catalog")
    im_sh.add_argument("uri", help="logical image:// URI (supports ?at=commit:, ?at=stage:, or ?at=sha256:)")
    im_sh.add_argument("--config", help="the provcat configuration")
    im_sh.add_argument("--tenant", help="the provcat tenant")
    im_sh.add_argument("--json", action="store_true", help="output JSON")
    im_sh.set_defaults(fn=cmd_images)

    # register
    im_rg = im_sub.add_parser("register", help="resolve, admit and commit an image:// manifest")
    im_rg.add_argument("uri", help="target selectorless image:// URI")
    src_grp = im_rg.add_mutually_exclusive_group(required=True)
    src_grp.add_argument(
        "--from-registry",
        help="OCI registry ref (for example ghcr.io/org/app:v1 or @sha256:...)",
    )
    src_grp.add_argument("--from-local", help="local Docker daemon image reference (local_only)")
    im_rg.add_argument("--mirror", action="append", help="optional mirror ref or host/prefix (repeatable)")
    im_rg.add_argument("--kind", choices=list(IMAGE_KINDS), help="image kind (default worker for own, base for ext)")
    im_rg.add_argument("--user", default="1000:1000", help="non-root numeric uid:gid (default 1000:1000)")
    im_rg.add_argument("--description", default="", help="short human-readable description")
    im_rg.add_argument("--wire-protocol", help="optional worker wire protocol (for example provrun-worker-v1)")
    im_rg.add_argument("--attestation", choices=list(IMAGE_ATTESTATION_KINDS), help="attestation kind")
    im_rg.add_argument("--issuer", help="optional OIDC issuer URL for cosign or slsa attestation")
    im_rg.add_argument("--subject", help="optional certificate identity regexp for cosign or slsa attestation")
    im_rg.add_argument("--sbom-uri", help="optional pinned data:// URI to an SBOM document")
    im_rg.add_argument("--source-code", help="optional code+pkg:// or code:// lineage URI")
    im_rg.add_argument("--dockerfile", help="optional relative Dockerfile path inside source_code")
    im_rg.add_argument("--lockfile-sha256", help="optional 64-hex SHA-256 of lockfile")
    im_rg.add_argument("--base-image", help="optional pinned image:// URI of the base image")
    im_rg.add_argument("--credential-ref", help="optional SecretsManager credential_ref override")
    im_rg.add_argument("--mode", choices=["strict", "lenient"], help="admission mode (default from URI env)")
    im_rg.add_argument("--profile-pin", help="optional profile:// pin checked before admission")
    im_rg.add_argument("-m", "--message", default="register image manifest", help="commit message")
    im_rg.add_argument("--config", help="the provcat configuration")
    im_rg.add_argument("--tenant", help="the provcat tenant")
    im_rg.add_argument("--json", action="store_true", help="output JSON")
    im_rg.set_defaults(fn=cmd_images)

    # import
    im_im = im_sub.add_parser("import", help="translate a raw OCI ref into ext/... and register it")
    im_im.add_argument("raw_ref", help="raw OCI image reference (for example python:3.13-slim)")
    im_im.add_argument("--org", required=True, help="tenant org segment")
    im_im.add_argument("--domain", required=True, help="domain segment")
    im_im.add_argument("--env", required=True, help="lifecycle environment segment (for example dev, staging, prod)")
    im_im.add_argument("--mirror", action="append", help="optional mirror ref or host/prefix (repeatable)")
    im_im.add_argument("--kind", choices=list(IMAGE_KINDS), default="base", help="image kind (default base)")
    im_im.add_argument("--user", default="1000:1000", help="non-root numeric uid:gid (default 1000:1000)")
    im_im.add_argument("--description", default="", help="short human-readable description")
    im_im.add_argument("--attestation", choices=list(IMAGE_ATTESTATION_KINDS), default="none", help="attestation kind")
    im_im.add_argument("--issuer", help="optional OIDC issuer URL for cosign or slsa attestation")
    im_im.add_argument("--subject", help="optional certificate identity regexp for cosign or slsa attestation")
    im_im.add_argument("--sbom-uri", help="optional pinned data:// URI to an SBOM document")
    im_im.add_argument("--credential-ref", help="optional SecretsManager credential_ref override")
    im_im.add_argument("--mode", choices=["strict", "lenient"], help="admission mode (default from --env)")
    im_im.add_argument("--profile-pin", help="optional profile:// pin checked before admission")
    im_im.add_argument("-m", "--message", help="commit message")
    im_im.add_argument("--config", help="the provcat configuration")
    im_im.add_argument("--tenant", help="the provcat tenant")
    im_im.add_argument("--json", action="store_true", help="output JSON")
    im_im.set_defaults(fn=cmd_images)

    # refresh
    im_rf = im_sub.add_parser("refresh", help="re-query upstream tag or local daemon and commit on digest change")
    im_rf.add_argument("uri", help="logical image:// URI to refresh")
    im_rf.add_argument("--mode", choices=["strict", "lenient"], help="admission mode (default from URI env)")
    im_rf.add_argument("--profile-pin", help="optional profile:// pin checked before admission")
    im_rf.add_argument("-m", "--message", help="commit message when a new digest is committed")
    im_rf.add_argument("--config", help="the provcat configuration")
    im_rf.add_argument("--tenant", help="the provcat tenant")
    im_rf.add_argument("--json", action="store_true", help="output JSON")
    im_rf.set_defaults(fn=cmd_images)

    # uri
    im_ur = im_sub.add_parser("uri", help="print the canonical ext/... image:// URI for a raw OCI ref")
    im_ur.add_argument("raw_ref", help="raw OCI image reference")
    im_ur.add_argument("--org", required=True, help="tenant org segment")
    im_ur.add_argument("--domain", required=True, help="domain segment")
    im_ur.add_argument("--env", required=True, help="lifecycle environment segment")
    im_ur.add_argument("--mode", choices=["strict", "lenient"], help="validation mode (default from --env)")
    im_ur.add_argument("--json", action="store_true", help="output JSON")
    im_ur.set_defaults(fn=cmd_images)


# ---------------------------------------------------------------------------
# Host-side materialization for isolated subprocess runs and sweeps
# ---------------------------------------------------------------------------


def _resolve_code_manifest_for_host(
    catalog: Catalog,
    *,
    backend: str,
    model: str,
    settings: dict[str, Any],
    code_dir: str | Path | None,
    mode: str,
) -> Any:
    """Load the CodeManifest for a single_container run or setup on the host."""
    code_pkg_uri = resolve_code_pkg_uri(backend, model, settings, has_code_dir=(code_dir is not None))
    if code_pkg_uri is not None:
        return read_code_pkg(catalog, code_pkg_uri, mode=mode)
    if code_dir is not None:
        cdir_yaml = Path(code_dir).expanduser().resolve() / "code.yaml"
        if cdir_yaml.is_file():
            import hashlib

            from provevi.telemetry import load_yaml

            raw_bytes = cdir_yaml.read_bytes()
            return parse_code_manifest(
                load_yaml(raw_bytes.decode("utf-8")),
                sha256=hashlib.sha256(raw_bytes).hexdigest(),
            )
    return None


def materialize_host_image(
    catalog: Catalog,  # Open host Catalog
    image_ref_or_uri: str,  # Catalog image:// URI or raw OCI image ref
    *,
    org: str,  # Tenant org
    domain: str,  # Domain
    env: str,  # Lifecycle env
    actor: str,  # Actor performing the run
    mode: str,  # Effective evidence mode ("lenient" or "strict")
    profile: ProfilePolicy | None = None,  # Optional compiled ProfilePolicy
    code_manifest: Any = None,  # Optional CodeManifest supplying user/attestation/source.commit
    allow: Sequence[str] = (),  # Extra broker allowlist entries
    secrets_manager: SecretsManager | None = None,  # Optional host SecretsManager (defaults to default_secrets_manager)
    docker_bin: str | None = None,  # Optional explicit docker CLI path
    ambient_credentials_allowed: bool | None = None,  # Optional override for ambient DOCKER_CONFIG/env passthrough
) -> ResolvedImageContext:  # Host-verified ResolvedImageContext ready for isolated worker payload
    """Authorize and materialize one container image on the host, revoking any registry lease before returning."""
    eff_sm = secrets_manager or default_secrets_manager()
    eff_user: str | None = None
    eff_att: str | None = None
    expected_commit: str | None = None
    code_uri: str | None = None
    if code_manifest is not None and code_manifest.container is not None:
        eff_ct = resolve_container_runtime(
            code_manifest,
            catalog=catalog,
            mode=mode,
            image_override=image_ref_or_uri,
        )
        eff_user = eff_ct.user
        eff_att = eff_ct.attestation
        expected_commit = code_manifest.source.commit or None
        code_uri = code_manifest.pinned_uri or code_manifest.uri or None

    from .runner import _own_resource_uri

    allow_list = list(allow)
    if image_ref_or_uri.startswith("image://"):
        allow_list.extend(_own_resource_uri(image_ref_or_uri))
    broker = ResourceBroker(allow=allow_list, secrets_manager=eff_sm, profile=profile)
    scope = RunScope(new_run_id(), org, domain, env, actor)
    grant, manifest, lease = broker.authorize_container_image(
        scope,
        image_ref_or_uri,
        catalog=catalog,
        env=env,
        code_uri=code_uri,
        mode=mode,
        secrets_manager=eff_sm,
    )
    try:
        return ImageResolver(docker_bin=docker_bin).ensure_image(
            grant,
            manifest,
            lease,
            catalog=catalog,
            env=env,
            secrets_manager=eff_sm,
            policy=profile,
            mode=mode,
            raw_image_ref=None if manifest is not None else image_ref_or_uri,
            expected_source_commit=expected_commit,
            effective_user=eff_user,
            effective_attestation=eff_att,
            tenant=org,
            ambient_credentials_allowed=ambient_credentials_allowed,
        )
    finally:
        if lease is not None:
            eff_sm.revoke(lease)


def materialize_isolated_sweep_images(
    catalog: Catalog,  # Open host Catalog
    spec: Any,  # Validated SweepSpec
    *,
    setup_images: Sequence[tuple[str, str]],  # (setup_name, image_ref_or_uri) pairs from preflight_isolated_sweep
    mode: str,  # Effective evidence mode
    profile: ProfilePolicy | None = None,  # Optional compiled ProfilePolicy
    code_dir: str | Path | None = None,  # Optional dev-only local code directory
    secrets_manager: SecretsManager | None = None,  # Optional host SecretsManager
    docker_bin: str | None = None,  # Optional explicit docker CLI path
    ambient_credentials_allowed: bool | None = None,  # Optional override for ambient DOCKER_CONFIG/env passthrough
) -> dict[str, dict[str, Any]]:  # Mapping setup_name -> ResolvedImageContext.to_dict()
    """Materialize every container image needed by an isolated sweep on the host before spawning the worker."""
    if not setup_images:
        return {}
    from .models import ModelResolver

    mres = ModelResolver()
    setup_by_name = {s.name: s for s in spec.setups}
    eff_sm = secrets_manager or default_secrets_manager()
    cache: dict[tuple[str, str | None, str | None, str | None, str | None], ResolvedImageContext] = {}
    out: dict[str, dict[str, Any]] = {}
    for setup_name, img_ref in setup_images:
        setup = setup_by_name.get(setup_name)
        cm = None
        if setup is not None:
            eff_model = setup.model
            eff_backend = setup.backend or "litellm"
            if setup.agent:
                resolved_agent = mres.resolve_agent(
                    catalog,
                    setup.agent,
                    env=spec.settings.env,
                    mode=mode,
                    validate_model=not bool(setup.model),
                )
                eff_model = setup.model or resolved_agent.model
            cm = _resolve_code_manifest_for_host(
                catalog,
                backend=eff_backend,
                model=eff_model,
                settings=dict(setup.settings),
                code_dir=code_dir,
                mode=mode,
            )
        cache_key = (
            img_ref,
            (cm.pinned_uri or cm.uri) if cm is not None else None,
            cm.container.user if cm is not None and cm.container is not None else None,
            cm.container.attestation if cm is not None and cm.container is not None else None,
            cm.source.commit if cm is not None else None,
        )
        ctx = cache.get(cache_key)
        if ctx is None:
            ctx = materialize_host_image(
                catalog,
                img_ref,
                org=spec.settings.org,
                domain=spec.settings.domain,
                env=spec.settings.env,
                actor=spec.settings.actor,
                mode=mode,
                profile=profile,
                code_manifest=cm,
                allow=spec.settings.allow,
                secrets_manager=eff_sm,
                docker_bin=docker_bin,
                ambient_credentials_allowed=ambient_credentials_allowed,
            )
            cache[cache_key] = ctx
        out[setup_name] = ctx.to_dict()
    return out
